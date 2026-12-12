// Project:   dfe-archiver
// File:      crates/archiver/tests/integration/fuzz_seeds.rs
// Purpose:   Run every fuzz target body over its committed seeds on stable
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The libFuzzer targets need nightly. This runs the same bodies over every
//! file in `fuzz/corpus/<target>/`, so CI catches a seed or a crash regression
//! that panics again.

#![allow(clippy::expect_used)]

#[path = "../../../../fuzz/fuzz_targets/bodies.rs"]
mod bodies;

use std::path::Path;

type Body = fn(&[u8]);

const TARGETS: &[(&str, Body)] = &[
    ("path_segment", bodies::path_segment),
    ("routing", bodies::routing),
    ("manifest", bodies::manifest),
    ("block_decode", bodies::block_decode),
];

#[test]
fn every_target_survives_its_seeds() {
    let corpus = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/corpus");
    for (name, body) in TARGETS {
        let dir = corpus.join(name);
        let mut seeds = 0;
        for entry in std::fs::read_dir(&dir).expect("seed directory") {
            let path = entry.expect("seed entry").path();
            let data = std::fs::read(&path).expect("seed file");
            body(&data);
            seeds += 1;
        }
        assert!(seeds > 0, "{name} has no seeds in {}", dir.display());
    }
}
