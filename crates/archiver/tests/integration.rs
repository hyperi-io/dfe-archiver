// Project:   dfe-archiver
// File:      crates/archiver/tests/integration.rs
// Purpose:   Single-binary integration test harness
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! The integration tests as one binary, because each `tests/*.rs` file links
//! separately.
//!
//! Run with: `cargo nextest run --test integration`

// A panic is how a test reports failure, which is why `expect_used` is allowed
// here too.
#![allow(clippy::expect_used, clippy::panic)]

#[path = "common/mod.rs"]
mod common;

#[path = "integration/allocator.rs"]
mod allocator;
#[path = "integration/archive.rs"]
mod archive;
#[path = "integration/archive_objects.rs"]
mod archive_objects;
#[path = "integration/config.rs"]
mod config;
#[path = "integration/fuzz_seeds.rs"]
mod fuzz_seeds;
#[path = "integration/org_path.rs"]
mod org_path;
#[path = "integration/test_runner_config.rs"]
mod test_runner_config;
#[path = "integration/traversal.rs"]
mod traversal;
#[path = "integration/workspace_manifests.rs"]
mod workspace_manifests;
