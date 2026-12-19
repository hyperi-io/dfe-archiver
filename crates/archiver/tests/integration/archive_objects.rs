// Project:   dfe-archiver
// File:      crates/archiver/tests/integration/archive_objects.rs
// Purpose:   Blocks written before archives went through scalo's compression still read
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! `tests/fixtures/archive-blocks` holds three flushes per codec, written by the
//! archiver's own compressors before compression moved to scalo's stream form.
//! An archive already in a store was written that way, so it has to read back
//! through scalo's decoders, and what the writer appends now has to read the
//! same.

use dfe_archiver::compression::{Codec, Compression, compress_block, decompress_block};
use std::io::Read;

const CODECS: [Codec; 4] = [Codec::Zstd, Codec::Gzip, Codec::Lz4, Codec::Snappy];

/// What each fixture's flush held.
const FLUSHES: [&[u8]; 3] = [
    b"{\"id\":0,\"event\":\"login\"}\n{\"id\":1,\"event\":\"logout\"}\n",
    b"{\"id\":2,\"event\":\"login\"}\n",
    b"{\"id\":3,\"event\":\"login\"}\n{\"id\":4,\"event\":\"logout\"}\n{\"id\":5,\"event\":\"login\"}\n",
];

fn block(codec: Codec, index: usize) -> Vec<u8> {
    let path = format!(
        "{}/tests/fixtures/archive-blocks/{codec}-{index}.bin",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read(&path).unwrap_or_else(|e| panic!("{path}: {e}"))
}

/// Each block decompresses on its own to the flush it held, which is how a
/// refused file is read back.
#[test]
fn every_block_an_old_archive_holds_reads_back_to_its_flush() {
    for codec in CODECS {
        for (index, flush) in FLUSHES.iter().enumerate() {
            let read = decompress_block(Compression::new(codec), &block(codec, index), usize::MAX)
                .unwrap_or_else(|e| panic!("{codec} block {index}: {e}"));
            assert_eq!(read.len(), flush.len(), "{codec} block {index}: length");
            assert_eq!(&read, flush, "{codec} block {index}");
        }
    }
}

/// The blocks appended end to end are the object the store holds. scalo's
/// stream decoder reads every flush of it, the way the codec's own tools do,
/// for each codec but LZ4, whose decoder stops after the first frame until a
/// scalo release that reads every frame.
#[test]
fn an_old_object_reads_whole_through_scalos_decoder() {
    let records: Vec<u8> = FLUSHES.concat();
    for codec in CODECS.into_iter().filter(|c| *c != Codec::Lz4) {
        let object: Vec<u8> = (0..FLUSHES.len())
            .flat_map(|index| block(codec, index))
            .collect();
        let mut read = Vec::new();
        Compression::new(codec)
            .decoder(&object[..])
            .unwrap_or_else(|e| panic!("{codec}: {e}"))
            .read_to_end(&mut read)
            .unwrap_or_else(|e| panic!("{codec}: {e}"));
        assert_eq!(read.len(), records.len(), "{codec}: length of the object");
        assert_eq!(read, records, "{codec}");
    }
}

/// What the writer appends now reads back the same, and an old block and a new
/// one read together, so a file begun before the swap and finished after it is
/// one object.
#[test]
fn old_and_new_blocks_read_as_one_object() {
    let records: Vec<u8> = FLUSHES.concat();
    for codec in CODECS {
        let compression = Compression::new(codec);
        let object: Vec<u8> = [
            block(codec, 0),
            compress_block(compression, FLUSHES[1]).expect("compress"),
            block(codec, 2),
        ]
        .concat();
        let read = decompress_block(compression, &object, usize::MAX)
            .unwrap_or_else(|e| panic!("{codec}: {e}"));
        assert_eq!(read.len(), records.len(), "{codec}: length of the object");
        assert_eq!(read, records, "{codec}");
    }
}
