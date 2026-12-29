// Project:   dfe-archiver
// File:      crates/archiver/tests/integration/archive_objects.rs
// Purpose:   Blocks written before archives went through scalo's compression still read
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! `tests/fixtures/archive-blocks` holds four flushes per codec, written by the
//! compressors of v1.7.56 and earlier. An archive in a store can hold them, so
//! scalo's decoders have to read them, alone and beside the writer's own blocks.

use dfe_archiver::compression::{Codec, Compression, compress_block, decompress_block};
use std::io::Read;

const CODECS: [Codec; 4] = [Codec::Zstd, Codec::Gzip, Codec::Lz4, Codec::Snappy];

/// Each fixture's name and what its flush held. `large` is over 128 KiB.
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

/// Old blocks and one of the writer's own, appended end to end, read back as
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

/// `lz4-blocks.bin` is the `large` flush as one frame of 64 KiB blocks, written
/// by liblz4, so a read that stops after a frame's first block comes up short.
#[test]
fn an_lz4_frame_of_several_blocks_reads_whole() {
    let flush = flushes()
        .into_iter()
        .find_map(|(name, flush)| (name == "large").then_some(flush))
        .expect("the large flush");
    let frame = block(Codec::Lz4, "blocks");
    // Byte 5 of the frame header is its block size limit, and 0x40 is 64 KiB.
    assert_eq!(frame[5], 0x40, "the fixture's block size");
    assert!(
        flush.len() > 2 * 64 * 1024,
        "the flush fills several blocks"
    );

    let read =
        decompress_block(Compression::new(Codec::Lz4), &frame, usize::MAX).expect("decompress");
    assert_eq!(read.len(), flush.len(), "length");
    assert!(read == flush, "contents");
}
