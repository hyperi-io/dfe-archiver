// Project:   dfe-archiver
// File:      crates/archiver/tests/integration/allocator.rs
// Purpose:   The binary runs jemalloc with the options the build sets
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! The binary runs jemalloc with the options the build sets.

#![cfg(feature = "jemalloc")]
#![allow(clippy::unwrap_used)]

use std::process::Command;

/// jemalloc prints the options in force as the process exits.
#[test]
fn the_binary_runs_jemalloc_with_the_options_the_build_sets() {
    let out = Command::new(env!("CARGO_BIN_EXE_dfe-archiver"))
        .env("_RJEM_MALLOC_CONF", "stats_print:true")
        .arg("--version")
        .output()
        .unwrap();
    let stats = String::from_utf8_lossy(&out.stderr);
    for option in [
        "opt.background_thread: true",
        "opt.dirty_decay_ms: 1000",
        "opt.muzzy_decay_ms: 0",
    ] {
        assert!(stats.contains(option), "no {option:?} in {stats}");
    }
}
