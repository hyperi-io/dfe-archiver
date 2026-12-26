// Project:   dfe-archiver
// File:      crates/core/src/archive/mod.rs
// Purpose:   Archive file management and rolling
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

mod writer;

pub use writer::{
    ArchiveWriter, CloseStats, FlushStats, PATH_TEMPLATE_PLACEHOLDERS, PendingFile, RecordEnds,
    RollingPolicy, Settled, longest_key_tail, unknown_placeholders,
};
