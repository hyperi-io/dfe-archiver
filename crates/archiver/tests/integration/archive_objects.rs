// Project:   dfe-archiver
// File:      crates/archiver/tests/integration/archive_objects.rs
// Purpose:   Blocks written before archives went through scalo's compression still read
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! `tests/fixtures/archive-blocks` holds four flushes per codec, written by the
//! archiver's own compressors before compression moved to scalo's stream form.
//! An archive already in a store was written that way, so it has to read back
//! through scalo's decoders, and what the writer appends now has to read the
//! same.

use dfe_archiver::compression::{Codec, Compression, compress_block, decompress_block};
use std::io::Read;

const CODECS: [Codec; 4] = [Codec::Zstd, Codec::Gzip, Codec::Lz4, Codec::Snappy];

/// Each fixture's name and what its flush held. `large` is over 128 KiB, more
/// than one block of any codec here holds.
fn flushes() -> [(&'static str, Vec<u8>); 4] {
    let large: Vec<String> = (0..6000)
        .map(|id| format!("{{\"id\":{id},\"event\":\"login\"}}\n"))
        .collect();
    [
        (
            "0",
            b"{\"id\":0,\"event\":\"login\"}\n{\"id\":1,\"event\":\"logout\"}\n".to_vec(),
        ),
        ("1", b"{\"id\":2,\"event\":\"login\"}\n".to_vec()),
        (
            "2",
            b"{\"id\":3,\"event\":\"login\"}\n{\"id\":4,\"event\":\"logout\"}\n{\"id\":5,\"event\":\"login\"}\n".to_vec(),
        ),
        ("large", large.concat().into_bytes()),
    ]
}

fn block(codec: Codec, name: &str) -> Vec<u8> {
    let path = format!(
        "{}/tests/fixtures/archive-blocks/{codec}-{name}.bin",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read(&path).unwrap_or_else(|e| panic!("{path}: {e}"))
}

/// Every flush end to end, as the whole object reads back.
fn records() -> Vec<u8> {
    flushes().into_iter().flat_map(|(_, flush)| flush).collect()
}

/// Each block decompresses on its own to the flush it held, which is how a
/// refused file is read back.
#[test]
fn every_block_an_old_archive_holds_reads_back_to_its_flush() {
    for codec in CODECS {
        for (name, flush) in flushes() {
            let read = decompress_block(Compression::new(codec), &block(codec, name), usize::MAX)
                .unwrap_or_else(|e| panic!("{codec} block {name}: {e}"));
            assert_eq!(read.len(), flush.len(), "{codec} block {name}: length");
            assert!(read == flush, "{codec} block {name}: contents");
        }
    }
}

/// The blocks appended end to end are the object the store holds. scalo's
/// stream decoder reads every flush of it, the way the codec's own tools do.
#[test]
fn an_old_object_reads_whole_through_scalos_decoder() {
    let records = records();
    for codec in CODECS {
        let object: Vec<u8> = flushes()
            .iter()
            .flat_map(|(name, _)| block(codec, name))
            .collect();
        let mut read = Vec::new();
        Compression::new(codec)
            .decoder(&object[..])
            .unwrap_or_else(|e| panic!("{codec}: {e}"))
            .read_to_end(&mut read)
            .unwrap_or_else(|e| panic!("{codec}: {e}"));
        assert_eq!(read.len(), records.len(), "{codec}: length of the object");
        assert!(read == records, "{codec}: contents of the object");
    }
}

/// What the writer appends now reads back the same, and old blocks and a new
/// one read together, so a file begun before the swap and finished after it is
/// one object.
#[test]
fn old_and_new_blocks_read_as_one_object() {
    let records = records();
    for codec in CODECS {
        let compression = Compression::new(codec);
        let object: Vec<u8> = flushes()
            .iter()
            .flat_map(|(name, flush)| match *name {
                "1" => compress_block(compression, flush).expect("compress"),
                old => block(codec, old),
            })
            .collect();
        let read = decompress_block(compression, &object, usize::MAX)
            .unwrap_or_else(|e| panic!("{codec}: {e}"));
        assert_eq!(read.len(), records.len(), "{codec}: length of the object");
        assert!(read == records, "{codec}: contents of the object");
    }
}
