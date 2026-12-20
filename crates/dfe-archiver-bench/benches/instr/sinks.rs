// Project:   dfe-archiver
// File:      crates/dfe-archiver-bench/benches/instr/sinks.rs
// Purpose:   The router, buffer and compressors every workload's arms share, and the arm builder
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The archiver's intake as the arms run it: a Kafka message routed by the fields of its JSON
//! record, buffered under its destination until the buffer flushes a staged batch, and the staged
//! block compressed. The writer, its storage and the upload are outside every arm.
//!
//! Each step returns the bytes and the records it made, so teardown's sum is N times the bytes of
//! one step. The compression arms return the block's length, because a codec's output size moves
//! with the library version. Setup round-trips the warm-up's output through the codec instead, so
//! a run that compresses wrongly fails before it counts.

#![allow(
    clippy::panic,
    reason = "a bench panics to fail a run, and every panic names what failed"
)]

use bench_harness::{Arm, BatchIteration, select_all};
use bytes::Bytes;
use dfe_archiver_core::KafkaMessage;
use dfe_archiver_core::buffer::{TieredBufferConfig, TieredBufferManager};
use dfe_archiver_core::compression::{Compressor, create_compressor};
use dfe_archiver_core::config::RoutingConfig;
use dfe_archiver_core::routing::Router;

/// The topic every message arrives on.
pub const TOPIC: &str = "events";

/// The record fields the router builds a destination from.
const FIELDS: [&str; 2] = ["_org_id", "event_type"];

/// One step through an arm's work, returning the bytes and the records it made.
pub type Step<S> = fn(&mut S) -> (u64, u64);

/// One arm: its name, path label, step and committed digest.
pub type ArmSpec<S> = (&'static str, &'static str, Step<S>, u64);

/// The arms of one workload, the control first, each over the state its `make` builds.
pub fn arms<S: 'static>(
    table: &'static [ArmSpec<S>],
    make: fn(&'static str) -> S,
    n: usize,
    b: usize,
) -> Vec<Arm> {
    table
        .iter()
        .enumerate()
        .map(|(at, &(name, path, step, digest))| {
            let arm = Arm::batch(name, n, b, move || build(make(name), step))
                .path(path)
                .expect(digest);
            if at == 0 { arm.control() } else { arm }
        })
        .collect()
}

/// Warm one step outside the count, so lazy statics and first-call work are not counted.
fn build<S: 'static>(mut state: S, step: Step<S>) -> BatchIteration {
    step(&mut state);
    Box::new(move |_| step(&mut state))
}

/// `count` lines of the fixture at `relative`, cycled in order, each without its LF.
pub fn records(relative: &str, count: usize) -> Vec<Vec<u8>> {
    let bytes = bench_harness::fixture(relative);
    let lines: Vec<&[u8]> = bytes
        .split(|&byte| byte == b'\n')
        .filter(|line| !line.is_empty())
        .collect();
    lines
        .iter()
        .cycle()
        .take(count)
        .map(|line| line.to_vec())
        .collect()
}

/// The sum teardown expects of `n` steps that each make `bytes`.
#[allow(
    dead_code,
    reason = "the unit tests call it, and cargo bench compiles them out"
)]
pub fn total(bytes: u64, n: usize) -> u64 {
    bytes * n as u64
}

/// A router on expression mode over [`FIELDS`], as the archiver's default config builds it.
pub fn router() -> Router {
    Router::new(RoutingConfig {
        mode: "expression".to_string(),
        expression_fields: Some(FIELDS.iter().map(ToString::to_string).collect()),
        ..RoutingConfig::default()
    })
}

/// The records of W1: `b` payloads cycled from the fixture, selected for the run's fingerprint.
pub fn payloads(b: usize) -> Vec<Bytes> {
    let lines = records("w1/events.ndjson", b);
    select_all(&lines);
    lines.into_iter().map(Bytes::from).collect()
}

/// Intake state: the payloads, the router and the buffer a message goes through.
pub struct Intake {
    payloads: Vec<Bytes>,
    router: Router,
    buffer: TieredBufferManager,
    out: Vec<Bytes>,
}

impl Intake {
    /// The intake over `b` payloads, with the buffer's default bounds.
    pub fn new(b: usize) -> Self {
        Self {
            payloads: payloads(b),
            router: router(),
            buffer: TieredBufferManager::new(TieredBufferConfig::default()),
            out: Vec::with_capacity(b),
        }
    }

    /// The message a payload arrives as, at `offset` of partition 0.
    #[allow(
        clippy::cast_possible_wrap,
        reason = "an index into a bench's payloads is far below i64::MAX, and a checked conversion would add to the counted instructions"
    )]
    fn message(&self, at: usize) -> KafkaMessage {
        KafkaMessage::for_test(self.payloads[at].clone(), TOPIC, 0, at as i64)
    }
}

/// The copy each W1 arm opens with, which no archiver change touches.
pub fn copy_step(intake: &mut Intake) -> (u64, u64) {
    intake.out.clear();
    for payload in &intake.payloads {
        intake.out.push(Bytes::copy_from_slice(payload));
    }
    let bytes = intake.out.iter().map(|p| p.len() as u64).sum();
    (bytes, intake.out.len() as u64)
}

/// The destination each message routes to, by the fields of its record.
pub fn route_step(intake: &mut Intake) -> (u64, u64) {
    let mut bytes = 0;
    for at in 0..intake.payloads.len() {
        let message = intake.message(at);
        let routed = match intake.router.route(&message) {
            Ok(routed) => routed,
            Err(e) => panic!("route: {e}"),
        };
        bytes += routed.destination.len() as u64;
    }
    (bytes, intake.payloads.len() as u64)
}

/// The messages routed, buffered under their destination and flushed as staged batches.
pub fn buffer_step(intake: &mut Intake) -> (u64, u64) {
    for at in 0..intake.payloads.len() {
        let message = intake.message(at);
        let routed = match intake.router.route(&message) {
            Ok(routed) => routed,
            Err(e) => panic!("route: {e}"),
        };
        // The default bounds hold a step's records, so a push closes no batch.
        drop(intake.buffer.push(&routed.destination, message));
    }
    let (mut bytes, mut records) = (0, 0);
    for batch in intake.buffer.flush_all() {
        bytes += batch.data.len() as u64;
        records += batch.record_count as u64;
    }
    (bytes, records)
}

/// The staged block of W2 and the codec an arm compresses it with.
pub struct Block {
    block: Bytes,
    compressor: Box<dyn Compressor + Send + Sync>,
}

impl Block {
    /// `b` records of the fixture as one newline-joined block, and the codec an arm names.
    ///
    /// # Panics
    ///
    /// When the codec doesn't round-trip the block.
    pub fn new(arm: &str, b: usize) -> Self {
        let lines = records("w1/events.ndjson", b);
        select_all(&lines);
        let mut block = Vec::new();
        for line in &lines {
            block.extend_from_slice(line);
            block.push(b'\n');
        }
        let (codec, level) = match arm {
            "zstd3_block_b1000" => ("zstd", 3),
            "lz4_block_b1000" => ("lz4", 0),
            "snappy_block_b1000" => ("snappy", 0),
            "gzip6_block_b1000" => ("gzip", 6),
            _ => ("none", 0),
        };
        let compressor = match create_compressor(codec, level) {
            Ok(compressor) => compressor,
            Err(e) => panic!("{arm}: {e}"),
        };
        let packed = match compressor.compress(&block) {
            Ok(packed) => packed,
            Err(e) => panic!("{arm}: compress: {e}"),
        };
        let unpacked = match compressor.decompress(&packed, block.len() + 1) {
            Ok(unpacked) => unpacked,
            Err(e) => panic!("{arm}: decompress: {e}"),
        };
        assert!(
            unpacked == block,
            "{arm}: the codec didn't round-trip the block"
        );
        Self {
            block: Bytes::from(block),
            compressor,
        }
    }
}

/// A copy of the block, which no archiver change touches.
pub fn block_copy_step(state: &mut Block) -> (u64, u64) {
    let copy = state.block.to_vec();
    (std::hint::black_box(copy).len() as u64, 1000)
}

/// The block compressed by the arm's codec.
pub fn compress_step(state: &mut Block) -> (u64, u64) {
    let packed = match state.compressor.compress(&state.block) {
        Ok(packed) => packed,
        Err(e) => panic!("compress: {e}"),
    };
    std::hint::black_box(packed);
    (state.block.len() as u64, 1000)
}
