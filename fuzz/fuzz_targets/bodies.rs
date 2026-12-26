// Project:   dfe-archiver
// File:      fuzz/fuzz_targets/bodies.rs
// Purpose:   Fuzz target bodies, shared by the libFuzzer bins and the stable seed smoke
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One function per target, each fed hostile bytes and required not to panic.
//!
//! This file uses `dfe_archiver_core` and `dfe_archiver_io` and their public
//! dependencies only, so the libFuzzer bins in `fuzz/fuzz_targets` and the
//! stable `cargo test` in `crates/archiver/tests/integration/fuzz_seeds.rs`
//! compile the same bodies.

use dfe_archiver_core::KafkaMessage;
use dfe_archiver_core::compression::{Codec, Compression, decompress_block};
use dfe_archiver_core::config::RoutingConfig;
use dfe_archiver_core::routing::{MAX_SEGMENT_BYTES, Router};
use dfe_archiver_io::storage::{blocks_fill, decode_manifest};

/// Largest decompressed block a body asks a codec to produce.
const BLOCK_LIMIT: usize = 64 * 1024;

/// Codecs in the order `block_decode` picks them, from its first input byte.
const CODECS: [Codec; 5] = [
    Codec::None,
    Codec::Zstd,
    Codec::Lz4,
    Codec::Snappy,
    Codec::Gzip,
];

/// Expression fields the routing body routes by, in config order.
const ROUTING_FIELDS: [&str; 2] = ["_org_id", "event.kind"];

/// The most bytes the routing body lets a destination take: room for a topic
/// and one field at their longest, never for both fields.
const DESTINATION_LIMIT: usize = 2 * MAX_SEGMENT_BYTES + 32;

/// The bytes an encoded segment stands for, `None` when the input is not
/// canonical output: an escape without two upper-case hex digits.
fn decode_segment(encoded: &str) -> Option<Vec<u8>> {
    if encoded == "=" {
        return Some(Vec::new());
    }
    let bytes = encoded.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'=' {
            let digits = bytes.get(index + 1..index + 3)?;
            if !digits
                .iter()
                .all(|byte| byte.is_ascii_digit() || (b'A'..=b'F').contains(byte))
            {
                return None;
            }
            let text = std::str::from_utf8(digits).ok()?;
            out.push(u8::from_str_radix(text, 16).ok()?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    Some(out)
}

/// Any UTF-8 value encodes to one segment with no separator or directory name,
/// and the segment decodes back to the value.
pub fn path_segment(data: &[u8]) {
    let Ok(value) = std::str::from_utf8(data) else {
        return;
    };
    let encoded = dfe_archiver_core::routing::path_segment(value);
    let encoded: &str = &encoded;
    assert!(
        !encoded.contains('/'),
        "segment holds a separator: {encoded:?}"
    );
    assert!(
        encoded != "." && encoded != "..",
        "segment names a directory: {encoded:?}"
    );
    assert!(encoded.is_ascii(), "segment is not ASCII: {encoded:?}");
    let decoded = decode_segment(encoded).expect("path_segment wrote a non-canonical segment");
    assert_eq!(
        decoded,
        value.as_bytes(),
        "segment does not decode to its value"
    );
}

/// The first byte picks the mode (even: topic, odd: expression). The topic runs
/// to the first NUL and the rest is the payload.
pub fn routing(data: &[u8]) {
    let Some((&mode, rest)) = data.split_first() else {
        return;
    };
    let Some(split) = rest.iter().position(|&byte| byte == 0) else {
        return;
    };
    let (topic_bytes, payload) = (&rest[..split], &rest[split + 1..]);
    let Ok(topic) = std::str::from_utf8(topic_bytes) else {
        return;
    };

    let expression = mode % 2 == 1;
    let config = RoutingConfig {
        mode: if expression { "expression" } else { "topic" }.to_string(),
        expression_fields: expression.then(|| {
            ROUTING_FIELDS
                .iter()
                .map(|field| (*field).to_string())
                .collect()
        }),
        default_segment: "default".to_string(),
    };
    let router = Router::new(config).with_max_destination(DESTINATION_LIMIT);
    let message = KafkaMessage::for_test(payload.to_vec(), topic, 0, 0);
    let Ok(outcome) = router.route(&message) else {
        return;
    };
    assert!(
        outcome.destination.len() <= DESTINATION_LIMIT,
        "destination is {} bytes",
        outcome.destination.len()
    );

    let segments: Vec<&str> = outcome.destination.split('/').collect();
    for segment in &segments {
        assert!(
            !segment.is_empty(),
            "empty segment in {:?}",
            outcome.destination
        );
        assert!(
            segment.len() <= MAX_SEGMENT_BYTES,
            "encoded segment is {} bytes",
            segment.len()
        );
        assert!(
            decode_segment(segment).is_some(),
            "router wrote a non-canonical segment"
        );
        assert!(
            *segment != "." && *segment != "..",
            "destination names a directory"
        );
    }
    if expression {
        let topic_segment = !topic.is_empty()
            && dfe_archiver_core::routing::path_segment(topic).len() <= MAX_SEGMENT_BYTES;
        let expected = ROUTING_FIELDS.len() + usize::from(topic_segment);
        assert_eq!(
            segments.len(),
            expected,
            "destination {:?}",
            outcome.destination
        );
        assert!(
            outcome
                .fallback_fields
                .iter()
                .all(|index| *index < ROUTING_FIELDS.len())
        );
    } else {
        assert_eq!(
            segments.len(),
            1,
            "topic mode destination {:?}",
            outcome.destination
        );
        assert_eq!(outcome.fallback_fields, Vec::<usize>::new());
    }
}

/// The first 8 bytes are the staged file's size, little-endian, and the rest is
/// the manifest. `blocks_fill` accepts the blocks exactly when their sum, taken
/// without wrapping, equals the size.
pub fn manifest(data: &[u8]) {
    let Some((&size_bytes, body)) = data.split_first_chunk::<8>() else {
        return;
    };
    let size = u64::from_le_bytes(size_bytes);
    let Ok(manifest) = decode_manifest(body) else {
        return;
    };
    let total: u128 = manifest.blocks.iter().map(|len| u128::from(*len)).sum();
    assert_eq!(
        blocks_fill(&manifest.blocks, size),
        total == u128::from(size),
        "blocks_fill disagrees with the exact sum for size {size}"
    );
}

/// The first byte picks the codec and the rest is one compressed block. A block
/// decodes to no more than `BLOCK_LIMIT` bytes or fails.
pub fn block_decode(data: &[u8]) {
    let Some((&selector, block)) = data.split_first() else {
        return;
    };
    let codec = CODECS[usize::from(selector) % CODECS.len()];
    if let Ok(out) = decompress_block(Compression::new(codec), block, BLOCK_LIMIT) {
        assert!(
            out.len() <= BLOCK_LIMIT,
            "{codec} produced {} bytes past the {BLOCK_LIMIT} byte limit",
            out.len()
        );
    }
}
