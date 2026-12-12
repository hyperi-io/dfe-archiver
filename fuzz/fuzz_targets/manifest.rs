// Project:   dfe-archiver
// File:      fuzz/fuzz_targets/manifest.rs
// Purpose:   Fuzz target for the staged manifest decoder and its block sum
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::manifest(data));
