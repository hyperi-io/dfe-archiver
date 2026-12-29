// Project:   dfe-archiver
// File:      crates/io/src/volume.rs
// Purpose:   Size, free space and block size of the volume under a path
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! The volume under a path: its size, its free space and its block size.

use rustix::fs::statvfs;
use std::path::Path;

/// The bytes a process without root may still write.
///
/// # Errors
///
/// Returns an error when the volume cannot be read.
pub(crate) fn free_bytes(path: &Path) -> std::io::Result<u64> {
    let volume = statvfs(path)?;
    Ok(volume.f_bavail.saturating_mul(volume.f_frsize))
}

/// The bytes of disk the volume gives a file at a time. A size it reports
/// outside 4 KiB to 64 KiB is a transfer size, or finer than any file takes.
pub(crate) fn block_bytes(path: &Path) -> u64 {
    const SMALLEST: u64 = 4 * 1024;
    const LARGEST: u64 = 64 * 1024;
    statvfs(path).map_or(SMALLEST, |volume| volume.f_frsize.clamp(SMALLEST, LARGEST))
}

/// The volume's whole size in bytes.
///
/// # Errors
///
/// Returns an error when the volume cannot be read.
pub(crate) fn total_bytes(path: &Path) -> std::io::Result<u64> {
    let volume = statvfs(path)?;
    Ok(volume.f_blocks.saturating_mul(volume.f_frsize))
}
