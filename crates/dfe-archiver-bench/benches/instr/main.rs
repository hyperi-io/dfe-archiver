// Project:   dfe-archiver
// File:      crates/dfe-archiver-bench/benches/instr/main.rs
// Purpose:   Instruction counts for the archiver's intake path, one workload a stage
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! W1 is a poll of Kafka messages routed and buffered, and W2 a staged block compressed by each
//! codec, each taken one stage further an arm. Gungraun counts each arm's N iterations in perf direct mode, and
//! bench-harness keeps setup and teardown outside the count:
//!
//! ```text
//! cargo bench -p dfe-archiver-bench --bench instr -- --default-tool=perf --nocapture
//! ```

#![allow(
    clippy::missing_panics_doc,
    reason = "a bench panics to fail a run, and every panic names what failed"
)]

#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(target_os = "linux")]
mod sinks;
#[cfg(target_os = "linux")]
mod w1;
#[cfg(target_os = "linux")]
mod w2;

#[cfg(target_os = "linux")]
mod linux {
    use std::hint::black_box;
    use std::path::Path;

    use bench_harness::{Allocator, Case, Done, case, gungraun, run, teardown};
    use gungraun::{LibraryBenchmarkConfig, library_benchmark, library_benchmark_group};

    use crate::{w1, w2};

    /// The allocator this bench links, as the release build links it.
    const ALLOCATOR: Allocator = Allocator::Named("jemalloc");

    /// The bench target and its group as Gungraun prints them, the front of every bench key.
    const MODULE: &str = "instr::instr";

    /// The fixtures a `cargo bench` in this checkout reads.
    const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/benches/instr/fixtures");

    /// The harness's config, with each workload's label, bench function and arms.
    pub fn config() -> LibraryBenchmarkConfig {
        let workloads = [
            ("W1", "w1_intake", w1::arms()),
            ("W2", "w2_compress", w2::arms()),
        ];
        let mut config = bench_harness::config(ALLOCATOR, MODULE, &workloads, Path::new(CHECKOUT));
        // The harness fails a run with a thread no arm started, such as jemalloc's own.
        config.env("_RJEM_MALLOC_CONF", "background_thread:false");
        config
    }

    fn setup_w1(name: &str) -> Case {
        case("W1", &w1::arms(), name)
    }

    fn setup_w2(name: &str) -> Case {
        case("W2", &w2::arms(), name)
    }

    #[library_benchmark(setup = setup_w1, teardown = teardown)]
    #[bench::control_copy_batch_b100("control_copy_batch_b100")]
    #[bench::route_batch_b100("route_batch_b100")]
    #[bench::buffer_batch_b100("buffer_batch_b100")]
    fn w1_intake(arm: Case) -> Done {
        black_box(run(arm))
    }

    #[library_benchmark(setup = setup_w2, teardown = teardown)]
    #[bench::control_copy_block_b1000("control_copy_block_b1000")]
    #[bench::zstd3_block_b1000("zstd3_block_b1000")]
    #[bench::lz4_block_b1000("lz4_block_b1000")]
    #[bench::snappy_block_b1000("snappy_block_b1000")]
    #[bench::gzip6_block_b1000("gzip6_block_b1000")]
    fn w2_compress(arm: Case) -> Done {
        black_box(run(arm))
    }

    library_benchmark_group!(name = instr, benchmarks = [w1_intake, w2_compress]);
}

#[cfg(target_os = "linux")]
use bench_harness::gungraun::main;
#[cfg(target_os = "linux")]
use linux::instr;

#[cfg(target_os = "linux")]
main!(config = linux::config(), library_benchmark_groups = instr);

#[cfg(not(target_os = "linux"))]
fn main() {}
