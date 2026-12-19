// Project:   dfe-archiver
// File:      crates/dfe-archiver-bench/benches/instr/w1.rs
// Purpose:   W1, a batch of Kafka messages routed and buffered into staged batches
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One poll of B JSON messages, taken a stage further by each arm in the order the archiver runs
//! them. Each arm adds, and drains to:
//!
//! - `control_copy_batch_b100`: a copy of each payload, which no archiver change touches. A copied record.
//! - `route_batch_b100`: the message as the transport hands it, and its destination from the `_org_id` and `event_type` fields. A routed destination.
//! - `buffer_batch_b100`: each message pushed into the buffer under its destination and the buffer flushed. A staged batch.

use bench_harness::Arm;

use crate::sinks::{self, ArmSpec, Intake, buffer_step, copy_step, route_step};

/// N: the batches each arm counts.
const N: usize = 10_000;

/// B: the messages one poll carries.
const B: usize = 100;

/// Each arm's name, path, step and digest. The digest is the bytes one step makes: the payloads
/// for the copy, the destinations for the route, and the newline-joined records for the buffer.
/// A unit test holds it to the fixtures.
const ARMS: [ArmSpec<Intake>; 3] = [
    ("control_copy_batch_b100", "control", copy_step, 33_847),
    ("route_batch_b100", "expression", route_step, 2_074),
    (
        "buffer_batch_b100",
        "expression, buffered",
        buffer_step,
        33_947,
    ),
];

/// The arm's state, built outside the count.
fn make(_arm: &'static str) -> Intake {
    Intake::new(B)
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
            let payloads: u64 = records("w1/events.ndjson", B)
                .iter()
                .map(|r| r.len() as u64)
                .sum();
            let routed: u64 = records("w1/routed.txt", B)
                .iter()
                .map(|r| r.len() as u64)
                .sum();
            let expected = [payloads, routed, payloads + B as u64];
            for ((name, _, _, digest), bytes) in ARMS.into_iter().zip(expected) {
                let bytes = total(bytes, 1);
                assert_eq!(
                    bytes, digest,
                    "{name}: the fixtures make {bytes} bytes a step, so commit {bytes} in ARMS"
                );
            }
        });
    }
}
