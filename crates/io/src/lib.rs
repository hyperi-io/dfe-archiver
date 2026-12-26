// Project:   dfe-archiver
// File:      crates/io/src/lib.rs
// Purpose:   I/O layer - Kafka transport and storage backend implementations
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

pub mod grpc;
pub mod kafka;
pub mod spool;
pub mod storage;
pub mod transport;

pub use grpc::{PushSpool, PushTransportAdapter};
pub use kafka::TransportAdapter;
pub use spool::{MAX_SPOOLED_RECORD_BYTES, SpoolSettings, SpoolStats};
pub use storage::{
    BackendFactory, FileBackend, ObjectStoreBackend, Quarantined, Recovery, Staging,
    StoreTransport, create_backend,
};
pub use transport::{ReceivedBatch, SourceTransport};
