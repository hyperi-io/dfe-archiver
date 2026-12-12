// Project:   dfe-archiver
// File:      fuzz/fuzz_targets/path_segment.rs
// Purpose:   Fuzz target for the path_segment encoder
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![no_main]

#[allow(dead_code)]
#[path = "bodies.rs"]
mod bodies;

libfuzzer_sys::fuzz_target!(|data: &[u8]| bodies::path_segment(data));
