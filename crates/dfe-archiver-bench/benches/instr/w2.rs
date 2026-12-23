// Project:   dfe-archiver
// File:      crates/dfe-archiver-bench/benches/instr/w2.rs
// Purpose:   W2, a staged block compressed by each codec
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One staged block of B newline-joined records, compressed as the writer compresses it. The codec
//! arms don't nest, so they are A/B against one another, and each is the writer's `compress` call
//! on the same block. Each arm adds, and drains to:
//!
//! - `control_copy_block_b1000`: a copy of the block, which no archiver change touches. A copied block.
//! - `zstd3_block_b1000`: zstd at level 3. A compressed block.
//! - `lz4_block_b1000`: lz4. A compressed block.
//! - `snappy_block_b1000`: snappy. A compressed block.
//! - `gzip6_block_b1000`: gzip at level 6. A compressed block.

use bench_harness::Arm;

use crate::sinks::{self, ArmSpec, Block, block_copy_step, compress_step};

/// N: the blocks each arm counts.
const N: usize = 100;

/// B: the records one block carries.
const B: usize = 1_000;

/// Each arm's name, path, step and digest. The digest is the block's bytes, the work each codec
/// takes, because a codec's output size moves with its library. A unit test holds it to the
/// fixtures, and setup round-trips the output through the codec.
const ARMS: [ArmSpec<Block>; 5] = [
    (
        "control_copy_block_b1000",
        "control",
        block_copy_step,
        339_500,
    ),
    ("zstd3_block_b1000", "zstd", compress_step, 339_500),
    ("lz4_block_b1000", "lz4", compress_step, 339_500),
    ("snappy_block_b1000", "snappy", compress_step, 339_500),
    ("gzip6_block_b1000", "gzip", compress_step, 339_500),
];

/// The arm's state, built outside the count.
fn make(arm: &'static str) -> Block {
    Block::new(arm, B)
}

/// The workload's arms.
pub fn arms() -> Vec<Arm> {
    sinks::arms(&ARMS, make, N, B)
}

#[cfg(test)]
mod tests {
    /// A fixture change moves an arm's bytes, and the failure names the digest to commit.
    #[test]
    fn each_arms_digest_is_one_steps_bytes_from_the_fixtures() {
        use super::{ARMS, B};
        use crate::sinks::{records, total};

        // A unit test has no config() to hand the counted process its fixtures.
        let corpus = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");
        temp_env::with_var("BENCH_FIXTURES", Some(corpus), || {
            let block: u64 = records("w1/events.ndjson", B)
                .iter()
                .map(|r| r.len() as u64 + 1)
                .sum();
            for (name, _, _, digest) in ARMS {
                let bytes = total(block, 1);
                assert_eq!(
                    bytes, digest,
                    "{name}: the fixtures make {bytes} bytes a step, so commit {bytes} in ARMS"
                );
            }
        });
    }
}
