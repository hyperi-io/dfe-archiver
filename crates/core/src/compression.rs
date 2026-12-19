// Project:   dfe-archiver
// File:      crates/core/src/compression.rs
// Purpose:   One flush as one frame, and a bounded read of what was appended
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

use crate::{Error, Result};
use scalo::compression::Decoder;
pub use scalo::compression::{Codec, Compression};
use std::io::{Read, Write};

/// `data` as one frame or member in the codec's framed format.
///
/// A file is its blocks appended end to end, which is a standard `.zst`,
/// `.lz4`, `.gz` or `.sz` stream.
///
/// # Errors
///
/// Returns [`Error::Compression`] when the codec fails to encode `data`.
pub fn compress_block(compression: Compression, data: &[u8]) -> Result<Vec<u8>> {
    let failed = |e: std::io::Error| {
        Error::Compression(format!("{} compress failed: {e}", compression.codec))
    };
    let mut encoder = compression.encoder(Vec::new()).map_err(failed)?;
    encoder.write_all(data).map_err(failed)?;
    encoder.finish().map_err(failed)
}

/// `data` decompressed, reading no more than `limit` bytes of output.
///
/// `data` is one block, or blocks appended end to end.
///
/// # Errors
///
/// Returns [`Error::Compression`] when `data` is not valid for the codec, or
/// when it decompresses to more than `limit` bytes.
pub fn decompress_block(compression: Compression, data: &[u8], limit: usize) -> Result<Vec<u8>> {
    let mut decompressed = Vec::new();
    if compression.codec == Codec::Lz4 {
        // scalo's LZ4 decoder ends its stream at the end of the first frame.
        let mut rest = data;
        while !rest.is_empty() {
            let decoder = stream_decoder(compression, &mut rest)?;
            read_within(decoder, &mut decompressed, limit, compression.codec)?;
        }
    } else {
        let decoder = stream_decoder(compression, data)?;
        read_within(decoder, &mut decompressed, limit, compression.codec)?;
    }
    Ok(decompressed)
}

fn stream_decoder<R: Read>(compression: Compression, input: R) -> Result<Decoder<R>> {
    compression
        .decoder(input)
        .map_err(|e| Error::Compression(format!("{} decompress failed: {e}", compression.codec)))
}

/// Append what `reader` yields to `out`, failing once `out` passes `limit` bytes.
///
/// Reads at most one byte past the limit, so an output the codec would expand
/// without bound never grows past `limit + 1`.
fn read_within(reader: impl Read, out: &mut Vec<u8>, limit: usize, codec: Codec) -> Result<()> {
    let remaining = u64::try_from(limit - out.len().min(limit)).unwrap_or(u64::MAX);
    reader
        .take(remaining.saturating_add(1))
        .read_to_end(out)
        .map_err(|e| Error::Compression(format!("{codec} decompress failed: {e}")))?;
    if out.len() > limit {
        return Err(Error::Compression(format!(
            "{codec} block expands past the {limit} byte limit"
        )));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    const TEST_LIMIT: usize = 16 * 1024 * 1024;

    /// Every codec, at its default level.
    fn codecs() -> impl Iterator<Item = Compression> {
        Codec::ALL.into_iter().map(Compression::new)
    }

    #[test]
    fn every_codec_round_trips_empty_small_and_large_input() {
        let small = b"hello world this is test data that should compress well when repeated";
        let large = vec![b'X'; 2 * 1024 * 1024];
        for compression in codecs() {
            for data in [&b""[..], &small[..], &large[..]] {
                let block = compress_block(compression, data).expect("compress");
                let back = decompress_block(compression, &block, TEST_LIMIT).expect("decompress");
                assert_eq!(back, data, "{compression}, {} bytes", data.len());
            }
        }
    }

    #[test]
    fn a_block_that_is_not_the_codecs_fails() {
        let garbage = b"this is not compressed data at all";
        for compression in codecs().filter(|c| !c.is_none()) {
            let result = decompress_block(compression, garbage, TEST_LIMIT);
            assert!(result.is_err(), "{compression} should error on garbage");
        }
    }

    /// A file is one compressed call per flush appended end to end, and every
    /// codec reads the whole of it back, not just the first flush.
    #[test]
    fn every_codec_reads_back_a_file_of_appended_flushes() {
        let flushes: [&[u8]; 4] = [
            b"{\"id\":0}\n",
            b"",
            b"{\"id\":1}\n{\"id\":2}\n",
            b"{\"id\":3}\n",
        ];
        for compression in codecs() {
            let file: Vec<u8> = flushes
                .iter()
                .flat_map(|flush| compress_block(compression, flush).expect("compress"))
                .collect();
            assert_eq!(
                decompress_block(compression, &file, TEST_LIMIT)
                    .unwrap_or_else(|e| panic!("{compression}: {e}")),
                flushes.concat(),
                "{compression} reads every flush"
            );
        }
    }

    /// A block is read up to the limit and no further: exactly the limit
    /// passes, one byte more fails, and a block expanding far past it fails
    /// without being read whole.
    #[test]
    fn decompress_stops_at_the_limit_for_every_codec() {
        // A single flush, and a file of appended flushes whose sum passes the limit.
        let flushes: [&[u8]; 2] = [&[b'x'; 1000], &[b'y'; 1000]];
        for compression in codecs() {
            let one = compress_block(compression, flushes[0]).expect("compress");
            let two: Vec<u8> = flushes
                .iter()
                .flat_map(|flush| compress_block(compression, flush).expect("compress"))
                .collect();
            let bomb =
                compress_block(compression, &vec![b'z'; 64 * 1024 * 1024]).expect("compress");
            let cases: [(&[u8], usize, Option<usize>); 8] = [
                (&one, 1000, Some(1000)),
                (&one, 1001, Some(1000)),
                (&one, 999, None),
                (&one, 0, None),
                (&two, 2000, Some(2000)),
                (&two, 1999, None),
                (&two, 1000, None),
                (&bomb, 1024 * 1024, None),
            ];
            for (data, limit, expected) in cases {
                let got = decompress_block(compression, data, limit);
                match expected {
                    Some(len) => {
                        assert_eq!(
                            got.expect("within limit").len(),
                            len,
                            "{compression} {limit}"
                        );
                    }
                    None => assert!(
                        matches!(&got, Err(Error::Compression(m)) if m.contains("limit")),
                        "{compression} limit {limit}: {got:?}"
                    ),
                }
            }
        }
    }
}
