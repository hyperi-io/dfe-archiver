// Project:   dfe-archiver
// File:      crates/archiver/src/archiver.rs
// Purpose:   Main archiver pipeline orchestrator
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! # Archiver Pipeline
//!
//! Orchestrates the complete Kafka -> Buffer -> Archive -> Storage pipeline.
//!
//! ```text
//! Kafka Consumer -> Router -> Buffer Manager -> Archive Writer -> Storage
//!       |             |           |                |              |
//!   Batch recv    Dest key    Per-dest        Compressed      S3/MinIO/
//!   (10K msgs)    routing     buffering       rolling         File/etc
//! ```
//!
//! A record's offset is released only when the archive file holding it is
//! durable. An object-store file is written to local staging and uploaded
//! whole once it closes, in a background task that retries a failed upload
//! with backoff and jitter until the store takes it, so an outage costs disk
//! and consumer lag, never records. On Kafka the armed consumer commits each
//! partition up to its lowest offset not yet released, so one destination's
//! roll never commits past a record another destination still holds. The
//! direct transport's spool drops a block of records on the same rule.

use crate::config::{Config, SharedConfig};
use crate::metrics::{ArchiverMetrics, DropReason, QuarantineReason, RemovalReason};
use crate::spool_limits::SpoolLimits;
use crate::spool_paths::report_left_behind;
use dfe_archiver_core::archive::{
    ArchiveWriter, CloseStats, FlushStats, PendingFile, RecordEnds, RollingPolicy, Settled,
};
use dfe_archiver_core::buffer::{StagedBatch, TieredBufferManager, split_records};
use dfe_archiver_core::compression::{Compression, decompress_block};
use dfe_archiver_core::config::{ArchiveConfig, Destination, HELD_OFFSET_BYTES, Store};
use dfe_archiver_core::routing::Router;
use dfe_archiver_core::storage::{PendingUpload, RecoveredFile, probe_sink};
use dfe_archiver_core::types::{KafkaMessage, OffsetSet};
use dfe_archiver_core::{Error, Result};
use dfe_archiver_io::spool::{Replay, staged_files_settled};
use dfe_archiver_io::{
    BackendFactory, PushSpool, Quarantined, ReceivedBatch, Recovery, Redelivers, SourceTransport,
    SpoolSettings, Staging,
};
use futures::StreamExt as _;
use lru::LruCache;
use rayon::prelude::*;
use scalo::backoff::Backoff;
use scalo::dlq::{Dlq, DlqEntry, DlqSource, Placement, PlacementEnd};
use scalo::logger::helpers::{log_debounced, log_sampled, log_state_change};
use scalo::memory::MemoryGuard;
use scalo::parse_guard::MAX_PARSE_DEPTH;
use scalo::scaling::ScalingPressure;
use scalo::transport::{DeliveryStatus, KafkaToken, SinkConfirmation};
use scalo::{AckHeldSource, SelfRegulationGovernor, UnifiedPressure};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, OwnedMutexGuard, Semaphore};
use tokio::task::{JoinError, JoinSet};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, instrument, trace, warn};

/// How long the shutdown drain waits on a closed source that returns nothing
/// and never reports it is empty.
const DRAIN_IDLE_LIMIT: Duration = Duration::from_secs(5);

/// How long the shutdown drain waits for staged files to upload. What is still
/// uploading then is read again after the restart.
const DRAIN_UPLOAD_LIMIT: Duration = Duration::from_secs(20);

/// How long the shutdown drain waits for the intake spool to drop what was
/// released and close. What it still holds is archived again after the restart.
const DRAIN_SPOOL_LIMIT: Duration = Duration::from_secs(5);

/// How long the shutdown waits on offset commits, all of them together. The
/// records of a commit given up are read again after the restart.
const DRAIN_COMMIT_LIMIT: Duration = Duration::from_secs(5);

/// The directory under `buffer.spool_dir` where object-store files are staged.
const STAGING_DIR: &str = "uploads";

/// The first retry of a failed upload, doubling to `UPLOAD_RETRY_MAX`.
const UPLOAD_RETRY_FIRST: Duration = Duration::from_millis(500);

/// The longest wait between two attempts at one upload.
const UPLOAD_RETRY_MAX: Duration = Duration::from_secs(60);

/// The first retry of a local write that failed in a way that can clear,
/// doubling to `WRITE_RETRY_MAX`.
const WRITE_RETRY_FIRST: Duration = Duration::from_millis(100);

/// The longest wait between two attempts at one local write.
const WRITE_RETRY_MAX: Duration = Duration::from_secs(5);

/// How long the shutdown retries failing local writes, all of them together,
/// from the first failure. A batch still failing then is withheld: read again
/// after the restart.
const DRAIN_WRITE_RETRY_LIMIT: Duration = Duration::from_secs(10);

/// How long a DLQ write that fails in a way that can clear is retried. Records
/// it still can't take are withheld, which ends the loop.
const DLQ_RETRY_LIMIT: Duration = Duration::from_secs(10);

/// The least a DLQ write is given, whatever `dlq.kafka.send_timeout_ms` says.
const DLQ_SHORTEST_WAIT: Duration = Duration::from_secs(1);

/// The share of the memory limit held offsets may take before intake pauses.
const HELD_RECORDS_MEMORY_SHARE: u64 = 4;

/// The share of the memory limit every destination's hot buffer may take
/// together before the largest flush.
const HOT_BUFFER_MEMORY_SHARE: u64 = 4;

/// The share of the memory limit waiting uploads may take before intake pauses.
const WAITING_UPLOADS_MEMORY_SHARE: u64 = 4;

/// The memory one waiting upload is budgeted: its task, its paths, its block
/// lengths and the allocator's rounding.
const WAITING_UPLOAD_BYTES: u64 = 8 * 1024;

/// The fewest waiting uploads that pause intake, memory permitting.
const MIN_WAITING_UPLOAD_CAP: u64 = 2048;

/// How often the held-record count is taken for the inbound brake.
const HELD_REFRESH: Duration = Duration::from_millis(250);

/// How often the gauges are refreshed when no batch refreshes them.
const GAUGE_REFRESH: Duration = Duration::from_secs(1);

/// Held records past which intake pauses: a quarter of `memory_limit_bytes`
/// at [`HELD_OFFSET_BYTES`] a record.
fn held_record_cap(memory_limit_bytes: u64) -> u64 {
    (memory_limit_bytes / HELD_RECORDS_MEMORY_SHARE / HELD_OFFSET_BYTES).max(1)
}

/// Waiting uploads past which intake pauses: two for each of `max_writers`, so
/// every file rolling at once never reaches it, within a quarter of
/// `memory_limit_bytes` at [`WAITING_UPLOAD_BYTES`] each.
fn waiting_upload_cap(max_writers: usize, memory_limit_bytes: u64) -> u64 {
    let rolls = u64::try_from(max_writers)
        .unwrap_or(u64::MAX)
        .saturating_mul(2);
    let memory = memory_limit_bytes / WAITING_UPLOADS_MEMORY_SHARE / WAITING_UPLOAD_BYTES;
    rolls.max(MIN_WAITING_UPLOAD_CAP).min(memory).max(1)
}

/// The counts that pause intake, each at its cap.
#[derive(Debug, Clone, Copy)]
struct IntakeCaps {
    held_records: u64,
    staged_bytes: u64,
    waiting_uploads: u64,
}

/// The wait before retry `attempt` of an upload (0-based): its doubled step
/// spread by 20% either side, so uploads that failed together spread out.
fn upload_retry_delay(attempt: u32) -> Duration {
    Backoff::new(UPLOAD_RETRY_FIRST, UPLOAD_RETRY_MAX).delay(attempt.saturating_add(1))
}

/// Open staging under `buffer.spool_dir` with the spool limits that config and
/// the volume's size limit give.
fn open_staging(config: &Config) -> Result<(Staging, SpoolLimits)> {
    let spool_dir = Path::new(&config.buffer.spool_dir);
    let limits = SpoolLimits::from_env(config);
    info!(
        staged_bytes_cap = limits.staged_bytes_cap,
        min_free_spool_bytes = limits.min_free_spool_bytes,
        quarantine_bytes_cap = limits.quarantine_bytes_cap,
        "Spool limits"
    );
    let staging = Staging::open(spool_dir.join(STAGING_DIR), limits.quarantine_bytes_cap)?
        .sourced(staged_source(config));
    Ok((staging, limits))
}

/// Which records of the files staged under `config` its source delivers again.
fn staged_source(config: &Config) -> Redelivers {
    if config.spools_intake() {
        Redelivers::Spooled
    } else if config.holds_offsets() {
        Redelivers::All
    } else {
        Redelivers::Nothing
    }
}

/// The intake spool `config` asks for, or `None` with `grpc.spool` off.
fn push_spool(
    config: &Config,
    limits: SpoolLimits,
    memory_guard: &Arc<MemoryGuard>,
) -> Option<PushSpool> {
    if !config.spools_intake() {
        return None;
    }
    let settings = SpoolSettings {
        path: config.intake_spool_dir(),
        max_bytes: limits.intake_bytes_cap,
        min_free_bytes: limits.intake_min_free_bytes,
        block_bytes: config.buffer.flush_bytes,
    };
    info!(
        path = %settings.path.display(),
        max_bytes = settings.max_bytes,
        "Each pushed record is kept on disk until its archive file completes"
    );
    Some(PushSpool {
        settings,
        memory_guard: Arc::clone(memory_guard),
    })
}

/// Log and publish the delivery guarantee `transport` gives with this archive.
fn report_guarantee(
    transport: &SourceTransport,
    archive: &ArchiveConfig,
    metrics: &ArchiverMetrics,
) {
    let (guarantee, reason) = transport.guarantee(sink_confirmation(archive));
    metrics.set_delivery_guarantee(guarantee.as_str(), reason.as_str());
    info!(
        guarantee = guarantee.as_str(),
        reason = reason.as_str(),
        "pipeline delivery guarantee"
    );
}

/// Pause intake as held records, staged bytes or waiting uploads near `caps`.
/// The staged cap has to stay under the spool volume's size limit, because
/// kubelet evicts a pod whose `emptyDir` passes it.
///
/// Each is a HARD source on the latch that pauses the Kafka partitions, so a
/// store outage turns into consumer lag, not memory or disk.
/// None gives way to `max_hold_secs`: each is work waiting on the store, and more
/// intake only adds to it.
fn attach_intake_caps(
    governor: Option<&SelfRegulationGovernor>,
    caps: IntakeCaps,
    held_records: &Arc<AtomicU64>,
    waiting_uploads: &Arc<AtomicU64>,
    staging: &Staging,
) {
    let Some(governor) = governor else {
        warn!(
            "Self-regulation is off, so nothing pauses intake while uploads fail and held records and staged files grow"
        );
        return;
    };
    let pressure = governor.pressure();
    for (count, cap) in [
        (Arc::clone(held_records), caps.held_records),
        (staging.bytes(), caps.staged_bytes),
        (Arc::clone(waiting_uploads), caps.waiting_uploads),
    ] {
        pressure.attach_source(Arc::new(AckHeldSource::new(count, cap).without_expiry()));
    }
    info!(
        held_record_cap = caps.held_records,
        staged_byte_cap = caps.staged_bytes,
        waiting_upload_cap = caps.waiting_uploads,
        staging = %staging.dir().display(),
        "Intake pauses when held records, staged bytes or waiting uploads near their caps"
    );
}

/// The object-store sink's health latch, shared with the upload tasks.
struct SinkCircuit {
    open: AtomicBool,
    scaling: Arc<ScalingPressure>,
    metrics: Arc<ArchiverMetrics>,
}

impl SinkCircuit {
    /// Latch the circuit and publish it everywhere it is read. The engine
    /// zeroes the scaling composite while it is open, because more pods
    /// cannot relieve a dead sink.
    fn set(&self, open: bool) {
        self.open.store(open, Ordering::Relaxed);
        self.scaling.set_circuit_open(open);
        self.metrics.set_scaling_circuit_open(open);
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::Relaxed)
    }
}

/// What every upload task shares.
struct Uploader {
    /// One permit per upload attempt running at once.
    slots: Arc<Semaphore>,
    sink: Arc<SinkCircuit>,
    metrics: Arc<ArchiverMetrics>,
    backend: &'static str,
    /// Where the records of a file the store refuses for good go.
    dlq: Arc<Dlq>,
    /// Reads a refused file's blocks back into records.
    compression: Compression,
    /// The most a refused file's block may decompress to: `Config::max_block_bytes`.
    block_limit: usize,
    /// `dlq.kafka.send_timeout_ms`, the wait for a broker's answer, which every
    /// placement allows on top of its retries so a slow answer is heard.
    dlq_answer_wait: Duration,
    /// The last placement gave up, so the next retries only while it waits for an answer.
    dlq_gave_up: AtomicBool,
}

impl Uploader {
    fn new(config: &Config, sink: &Arc<SinkCircuit>, dlq: &Arc<Dlq>) -> Self {
        Self {
            slots: upload_slots(config),
            sink: Arc::clone(sink),
            metrics: Arc::clone(&sink.metrics),
            backend: config.archive.backend_name(),
            dlq: Arc::clone(dlq),
            compression: config.compression,
            block_limit: config.max_block_bytes(),
            dlq_answer_wait: Duration::from_millis(config.dlq.kafka.send_timeout_ms),
            dlq_gave_up: AtomicBool::new(false),
        }
    }

    /// Place `entries` in the DLQ, retrying for [`DLQ_RETRY_LIMIT`] a write
    /// that fails in a way that can clear. `None` when it is still failing
    /// then, and the DLQ may hold some of the entries.
    async fn place<T>(
        &self,
        entries: impl IntoIterator<Item = (DlqEntry, T)>,
    ) -> Option<Placement<T>> {
        let retry_for = if self.dlq_gave_up.load(Ordering::Relaxed) {
            Duration::ZERO
        } else {
            DLQ_RETRY_LIMIT
        };
        // With no wait at all, a DLQ that came back would never get another write.
        let wait = self
            .dlq_answer_wait
            .saturating_add(retry_for)
            .max(DLQ_SHORTEST_WAIT);
        // Past what an `Instant` holds, a configured wait is no deadline.
        let give_up = tokio::time::Instant::now().checked_add(wait);
        let placement = self
            .dlq
            .place_confirmed(entries, give_up, std::future::pending())
            .await;
        let settled = placement.end == PlacementEnd::Settled;
        self.dlq_gave_up.store(!settled, Ordering::Relaxed);
        settled.then_some(placement)
    }
}

/// One upload task in `uploads_pending` and in the count that pauses intake,
/// from its dispatch until it ends or is stopped. Its end publishes
/// `staged_bytes`, which the upload has just moved.
struct UploadInFlight {
    metrics: Arc<ArchiverMetrics>,
    waiting_uploads: Arc<AtomicU64>,
    staged_bytes: Arc<AtomicU64>,
}

impl UploadInFlight {
    fn new(
        metrics: &Arc<ArchiverMetrics>,
        waiting_uploads: &Arc<AtomicU64>,
        staged_bytes: Arc<AtomicU64>,
    ) -> Self {
        metrics.upload_started();
        waiting_uploads.fetch_add(1, Ordering::Relaxed);
        Self {
            metrics: Arc::clone(metrics),
            waiting_uploads: Arc::clone(waiting_uploads),
            staged_bytes,
        }
    }
}

impl Drop for UploadInFlight {
    fn drop(&mut self) {
        self.waiting_uploads.fetch_sub(1, Ordering::Relaxed);
        self.metrics.upload_ended();
        self.metrics
            .set_staged_bytes(self.staged_bytes.load(Ordering::Relaxed));
    }
}

/// Upload one staged file until the store takes it or refuses it for good,
/// and settle its records accordingly. A transient failure keeps the file and
/// its held offsets, and the next attempt starts a fresh upload. A refused
/// file's records go to the DLQ when one is enabled. With none it is kept and
/// retried too, because nothing else would hold them.
/// A local copy that cannot be read back is quarantined and its records
/// withheld, because no retry of the upload can read it.
async fn upload_until_settled(file: PendingFile, uploader: Arc<Uploader>) -> Settled {
    let PendingFile {
        upload,
        offsets,
        records,
        destination,
        record_ends,
    } = file;
    let mut attempt: u32 = 0;
    loop {
        let result = {
            let _slot = uploader.slots.acquire().await.ok();
            upload.attempt().await
        };
        if result.is_err() {
            uploader.metrics.record_error();
        }
        match result {
            Ok(()) => {
                uploader.sink.set(false);
                return Settled::delivered(offsets, records);
            }
            Err(e) if e.is_refused() && uploader.dlq.is_enabled() => {
                warn!(
                    path = %upload.path(),
                    records,
                    error = %e,
                    "The store refused an archive file for good; its records go to the DLQ"
                );
                let refused = RefusedFile {
                    upload: upload.as_ref(),
                    records,
                    destination: &destination,
                    record_ends: &record_ends,
                    refusal: &e,
                };
                return dead_letter_refused_file(&refused, offsets, &uploader).await;
            }
            Err(e) if e.is_unreadable() => {
                let moved = quarantine_unreadable(upload.as_ref(), &uploader.metrics).await;
                error!(
                    path = %upload.path(),
                    records,
                    moved,
                    error = %e,
                    "A staged file cannot be read back, so no retry can upload it; its records are withheld"
                );
                return Settled::errored(offsets, records);
            }
            Err(e) => {
                uploader.metrics.record_sink_error(uploader.backend);
                uploader.sink.set(true);
                let delay = upload_retry_delay(attempt);
                attempt = attempt.saturating_add(1);
                if attempt == 1 || attempt.is_multiple_of(10) {
                    warn!(
                        path = %upload.path(),
                        attempt,
                        retry_in_ms = delay.as_millis(),
                        error = %e,
                        "Archive upload failed; the file and its records are kept and the upload retried"
                    );
                } else {
                    debug!(path = %upload.path(), attempt, error = %e, "Archive upload failed again");
                }
                tokio::time::sleep(delay).await;
            }
        }
    }
}

/// The lines in `plain`, each ending in a newline but perhaps the last.
fn lines(plain: &[u8]) -> impl Iterator<Item = &[u8]> {
    plain.split_inclusive(|byte| *byte == b'\n')
}

/// A staged file the store refused for good, and what it holds.
struct RefusedFile<'a> {
    upload: &'a dyn PendingUpload,
    /// 0 for a file recovered from a previous process, which doesn't know.
    records: u64,
    /// The routed destination its records were written for.
    destination: &'a str,
    record_ends: &'a RecordEnds,
    refusal: &'a Error,
}

impl RefusedFile<'_> {
    /// The decompressed `index`th block, `None` past the last.
    async fn block(&self, index: usize, uploader: &Uploader) -> Result<Option<Vec<u8>>> {
        match self.upload.block(index).await? {
            Some(block) => {
                decompress_block(uploader.compression, &block, uploader.block_limit).map(Some)
            }
            None => Ok(None),
        }
    }

    /// The lines across every block of the file.
    async fn line_count(&self, uploader: &Uploader) -> Result<u64> {
        let mut count: u64 = 0;
        for index in 0.. {
            let Some(plain) = self.block(index, uploader).await? else {
                break;
            };
            count += lines(&plain).count() as u64;
        }
        Ok(count)
    }

    /// Each record of the `index`th block, `plain`, or `None` when they can't
    /// be told apart.
    fn records_in(&self, index: usize, plain: &[u8]) -> Option<Vec<Vec<u8>>> {
        if self.records == 0 {
            return None;
        }
        let Some(ends) = self.record_ends.get(&index) else {
            let record = |line: &[u8]| line.strip_suffix(b"\n").unwrap_or(line).to_vec();
            return Some(lines(plain).map(record).collect());
        };
        // An empty list, or one that isn't this block's.
        if ends.last() != Some(&plain.len()) {
            return None;
        }
        Some(split_records(plain, ends).map(<[u8]>::to_vec).collect())
    }
}

/// Dead-letter the records of a staged file the store refused for good, read
/// back block by block, each block one flush decompressed on its own.
///
/// Each record goes to the DLQ as its own entry. A block whose records can't
/// be told apart goes whole as one entry instead, so no record is ever split
/// across entries.
///
/// The file's offsets are released `Rejected` once the DLQ confirms every
/// entry it can hold. An entry no DLQ backend can hold is counted dropped, by
/// its lines, and the offsets are released `Dropped` only when nothing reached
/// the DLQ. A file that cannot be read back, or a DLQ write that fails, is
/// `Errored`, so a restart writes the records again.
async fn dead_letter_refused_file(
    file: &RefusedFile<'_>,
    offsets: OffsetSet,
    uploader: &Uploader,
) -> Settled {
    let path = file.upload.path();
    // Read through first, so a copy that can't be read back sends nothing to the DLQ.
    let line_count = match file.line_count(uploader).await {
        Ok(count) if count > 0 || file.records == 0 => count,
        Ok(_) => {
            let empty = Error::storage("no record could be read back");
            return settle_unreadable(offsets, file, uploader, &empty).await;
        }
        Err(e) => return settle_unreadable(offsets, file, uploader, &e).await,
    };
    let reason = format!("storage_write_failed: {}", file.refusal);
    let entry = |reason: &str, payload: Vec<u8>| {
        DlqEntry::new("dfe-archiver", reason, payload).with_destination(file.destination)
    };

    let mut whole_blocks: u64 = 0;
    let mut written: u64 = 0;
    let mut too_large: u64 = 0;
    for index in 0.. {
        let plain = match file.block(index, uploader).await {
            Ok(Some(plain)) => plain,
            Ok(None) => break,
            Err(e) => return settle_unreadable(offsets, file, uploader, &e).await,
        };
        let entries: Vec<(DlqEntry, u64)> = if let Some(records) = file.records_in(index, &plain) {
            records
                .into_iter()
                .map(|record| (entry(&reason, record), 1))
                .collect()
        } else {
            whole_blocks += 1;
            let reason = format!(
                "{reason}; its records could not be told apart, so this is a whole block of newline-joined records"
            );
            let count = lines(&plain).count() as u64;
            vec![(entry(&reason, plain), count)]
        };
        let Some(placement) = uploader.place(entries).await else {
            error!(
                path,
                records = file.records,
                "The DLQ could not take the records of a file the store refused; a restart writes them again"
            );
            return Settled::errored(offsets, file.records);
        };
        written += placement.placed.iter().map(|(_, lines)| lines).sum::<u64>();
        too_large += placement
            .dropped
            .iter()
            .map(|dropped| dropped.tag)
            .sum::<u64>();
    }

    if whole_blocks > 0 {
        warn!(
            path,
            whole_blocks,
            "The records of some blocks of a refused file could not be told apart, so each went to the DLQ whole"
        );
    }

    file.upload.discard().await;
    // A recovered file's lines stand in for the records it doesn't know.
    let records = if file.records > 0 {
        file.records
    } else {
        line_count
    };
    // Lines stand in for records, and a whole block of them holds more lines than records.
    let dropped = too_large.min(records);
    let mut settled = Settled::default();
    if too_large > 0 {
        settled.too_large_records = dropped;
        settled.dropped_reason = Some(format!(
            "{}, and no DLQ backend can hold them",
            file.refusal
        ));
    }
    if written > 0 {
        settled.rejected = offsets;
        settled.rejected_records = records.saturating_sub(dropped);
    } else {
        settled.dropped = offsets;
    }
    settled
}

/// Move an upload's unreadable copy to quarantine, and return whether it moved.
async fn quarantine_unreadable(upload: &dyn PendingUpload, metrics: &ArchiverMetrics) -> bool {
    let moved = upload.quarantine().await;
    metrics.record_staged_quarantined(u64::from(moved), QuarantineReason::Unreadable);
    moved
}

/// Settle a refused file that cannot be read back for the DLQ `Errored`, so a
/// restart writes its records again.
///
/// A block that does not decompress, or expands past the block limit, reads the
/// same on every restart, so the file is quarantined as an unreadable copy is,
/// not left in the spool to be refused and failed again each start.
async fn settle_unreadable(
    offsets: OffsetSet,
    file: &RefusedFile<'_>,
    uploader: &Uploader,
    error: &Error,
) -> Settled {
    let path = file.upload.path();
    let moved = if matches!(error, Error::Compression(_)) || error.is_unreadable() {
        Some(quarantine_unreadable(file.upload, &uploader.metrics).await)
    } else {
        None
    };
    error!(
        path,
        moved,
        error = %error,
        "A file the store refused could not be read back for the DLQ; a restart writes its records again"
    );
    Settled::errored(offsets, file.records)
}

/// Per-instance log-spam guards. Live on `Archiver` (not as module statics)
/// so state does not leak across nextest test runs that share a process.
#[derive(Default)]
struct LogSpamGuards {
    recv_error_last: AtomicU64,
    route_error_count: AtomicU64,
    topic_dropped_last: AtomicU64,
    /// Set while a local write keeps failing and its batch is held.
    write_failing: AtomicBool,
    /// Input-validation security events, one a refused record.
    validation_failures: AtomicU64,
    /// DLQ-routing security events, one a dead-lettered batch.
    dlq_events: AtomicU64,
}

/// Security events per record logged: the first and every thousandth.
const VALIDATION_EVENT_SAMPLE: u64 = 1000;

/// Security events per dead-lettered batch logged: the first and every hundredth.
const DLQ_EVENT_SAMPLE: u64 = 100;

/// `reason` with the running count, when this occurrence is one `counter`
/// samples at one in `rate`, so a sustained condition logs a bounded stream
/// that still says how large it is.
fn sampled_reason(counter: &AtomicU64, rate: u64, reason: &str) -> Option<String> {
    if !log_sampled(counter, rate) {
        return None;
    }
    let total = counter.load(Ordering::Relaxed);
    Some(format!("{reason} ({total} so far, 1 in {rate} logged)"))
}

/// What routing one received block produced.
struct RoutedBatch {
    /// Batches the buffer closed, for the writers.
    staged: Vec<StagedBatch>,
    /// Records nested past the parse depth, which never reach a buffer.
    too_deep: Vec<KafkaMessage>,
}

/// How one staged batch's write ended.
enum Written {
    /// In its destination's open file, which holds the offsets until it is
    /// durable.
    Held { records: usize },
    /// Refused for good, so the batch comes back for the dead-letter path.
    Refused(StagedBatch, Error),
    /// A failure that can clear, still failing when shutdown stopped retrying
    /// it, so the batch is withheld and never dead-lettered.
    Withheld(StagedBatch, Error),
}

/// What closing aged files does with a writer a write holds.
#[derive(Clone, Copy)]
enum Busy {
    /// Wait for the write to finish with it.
    Wait,
    /// Pass it by, as a write waiting for disk must: it may hold it itself.
    Skip,
}

/// Why a failing write stopped retrying.
enum WriteStop {
    /// Refused for good: retrying the same records gets the same answer.
    Refused(Error),
    /// Still failing at the shutdown's `write_deadline`.
    GaveUp(Error),
}

/// One destination's writer, locked for each write.
type SharedWriter = Arc<Mutex<ArchiveWriter>>;

/// Main archiver pipeline
pub struct Archiver {
    /// Startup config snapshot, which every section but `kafka.batch_size` is read from.
    startup_config: Config,
    /// The reloaded config, read for `kafka.batch_size` on each receive.
    shared_config: SharedConfig<Config>,
    /// The inbound transport, bus or direct. Its methods take `&self` and the
    /// scalo transports are `Send+Sync` with internal locking on the recv hot
    /// path, so no outer `Mutex` is required. This lets recv and release run
    /// concurrently from different async tasks.
    transport: SourceTransport,
    router: Router,
    buffer: TieredBufferManager,
    metrics: Arc<ArchiverMetrics>,
    /// Archive writers by destination, at most `archive.max_writers`. Each
    /// writer has its own `tokio::Mutex`, so destinations never contend.
    writers: parking_lot::Mutex<LruCache<String, SharedWriter>>,
    /// Local disk where object-store files wait for their upload.
    staging: Staging,
    /// The destination's backends, every writer's on the one store client.
    backends: BackendFactory,
    /// Uploads of staged files, each returning what its file settled.
    /// Collected every cycle and waited on, with a limit, at drain.
    uploads: SettledTasks,
    /// What every upload task shares, its slots bounding the uploads running
    /// at once and with them upload memory.
    uploader: Arc<Uploader>,
    /// Records handed out and not yet released, read by the inbound brake.
    held_records: Arc<AtomicU64>,
    /// When `held_records` was last counted.
    held_refreshed: parking_lot::Mutex<Instant>,
    /// Upload tasks not yet ended, read by the inbound brake.
    waiting_uploads: Arc<AtomicU64>,
    /// What each count pauses intake at.
    intake_caps: IntakeCaps,
    /// The latch the counts pause intake through, or `None` with
    /// self-regulation off.
    pressure: Option<Arc<UnifiedPressure>>,
    /// When the gauges were last refreshed.
    gauges_refreshed: parking_lot::Mutex<Instant>,
    /// Records released `Errored`: written nowhere, and read again only after
    /// a restart or rebalance, so the loop ends once any are counted.
    withheld: AtomicU64,
    /// Cancellation token for graceful shutdown
    cancel: CancellationToken,
    /// When every local write still failing gives up, set by the first to fail
    /// after shutdown began, so batches that fail one after another share it.
    write_deadline: OnceLock<tokio::time::Instant>,
    /// What is left of [`DRAIN_COMMIT_LIMIT`].
    commit_wait_left: parking_lot::Mutex<Duration>,
    /// The empty topic a routed record's token takes on the direct transport,
    /// where a release reads only its offset.
    no_topic: Arc<str>,
    /// The unified KEDA `ScalingPressure` engine. The metrics listener serves it
    /// at `/scaling/pressure` and the scalo runtime copies it into the
    /// `scaling_pressure` gauge once a second. The components are registered via
    /// `ServiceApp::scaling_components` and the archiver's loops drive their
    /// values directly (`kafka_lag` from the consumer's position lag,
    /// `buffer_depth` from [`intake_depth`](Self::intake_depth), `memory` from
    /// the cgroup guard) plus the circuit gate. The runtime's engine, or a
    /// standalone one for a caller with no runtime.
    scaling: Arc<ScalingPressure>,
    /// Sink circuit latch driving `ScalingPressure::set_circuit_open`: opened
    /// by a failed upload, or for a local destination by a write cycle that
    /// failed with no success, and closed by the next success.
    sink: Arc<SinkCircuit>,
    /// Cgroup-aware memory guard. This is the SAME guard the self-regulation
    /// governor reads, so the bytes accounted here (`add_bytes` on recv,
    /// `release` after write) drive the inbound pause-partitions brake.
    memory_guard: Arc<MemoryGuard>,
    /// Dead letter queue for failed messages
    dlq: Arc<Dlq>,
    /// Log-spam guards (per-instance -- see `LogSpamGuards` doc)
    log_guards: LogSpamGuards,
    /// One debounce cell per configured expression field, indexed as
    /// `routing.expression_fields`. A field no source carries falls through on
    /// every record, so the warn is debounced per field rather than per record.
    routing_fallback_guards: Vec<AtomicU64>,
}

/// The config sections a reload cannot reach, listed for the operator.
///
/// `Archiver::new` snapshots the config into `startup_config` and builds the
/// transport, router, buffer, DLQ and writers from it, so only
/// `kafka.batch_size` is re-read while the process runs. Everything else keeps
/// its startup value until a restart, and the reloader must say so rather than
/// report a reload that was applied to nothing.
#[must_use]
pub fn restart_required_changes(old: &Config, new: &Config) -> Vec<&'static str> {
    let mut changed = Vec::new();

    if old.transport != new.transport {
        changed.push("transport");
    }

    // The recv loop re-reads kafka.batch_size, so hold it equal and compare the
    // rest of the section.
    let mut kafka = new.kafka.clone();
    kafka.batch_size = old.kafka.batch_size;
    if old.kafka != kafka {
        changed.push("kafka");
    }

    if old.grpc != new.grpc {
        changed.push("grpc");
    }
    if old.archive != new.archive {
        changed.push("archive");
    }
    if old.buffer != new.buffer {
        changed.push("buffer");
    }

    if old.routing != new.routing {
        changed.push("routing");
    }
    if old.compression != new.compression {
        changed.push("compression");
    }

    if old.dlq != new.dlq {
        changed.push("dlq");
    }

    changed
}

/// Drain the files a writer has opened into `files_created_total`.
///
/// Every production write path goes through here, so the success counter has
/// the same coverage as `files_closed_total` -- it is the denominator the
/// sink-failure alert divides the error rate by.
fn record_files_opened(metrics: &ArchiverMetrics, writer: &mut ArchiveWriter) {
    let opened = writer.take_files_opened();
    if opened > 0 {
        metrics.record_files_created(opened);
    }
}

/// Drain the rolls a writer completed into `archive_roll_total` and
/// `files_closed_total`.
///
/// Drained rather than returned because one `write_record` rolls on either
/// half, so a single returned `CloseStats` would report one of two closes.
fn record_rolls(metrics: &ArchiverMetrics, writer: &mut ArchiveWriter, destination: &str) {
    for stats in writer.take_rolls() {
        if let Some(trigger) = stats.trigger {
            debug!(
                destination,
                trigger,
                compressed_bytes = stats.compressed_bytes,
                "Archive file rolled"
            );
            metrics.record_archive_roll(trigger);
        }
        metrics.record_file_closed(stats.compressed_bytes);
    }
}

/// Count and log what closing `destination`'s writer came to, `why` it was
/// closed, and return what the writer settled.
fn settle_close(
    metrics: &ArchiverMetrics,
    destination: &str,
    writer: &mut ArchiveWriter,
    why: &'static str,
    closed: Result<Option<CloseStats>>,
) -> Settled {
    // A write that errored after rolling left its stats undrained.
    record_rolls(metrics, writer, destination);
    match closed {
        Ok(Some(stats)) => {
            debug!(
                destination,
                why,
                trigger = stats.trigger,
                compressed_bytes = stats.compressed_bytes,
                "Closed an archive file"
            );
            if let Some(trigger) = stats.trigger {
                metrics.record_archive_roll(trigger);
            }
            metrics.record_file_closed(stats.compressed_bytes);
        }
        Ok(None) => {}
        Err(e) => {
            error!(error = %e, destination, why, "Failed to close an archive file");
            metrics.record_error();
        }
    }
    writer.take_settled()
}

/// Count the expression-routing fields a record did not carry, and warn once
/// per field per minute.
///
/// `crates/core` owns no metrics, so the router reports the fallback and this
/// records it: read against `messages_received_total`, a sustained ratio of 1
/// is a field name no source in the deployment sets, which otherwise looks
/// exactly like a tenant called `default`.
fn record_routing_fallbacks(
    metrics: &ArchiverMetrics,
    fields: &[String],
    guards: &[AtomicU64],
    fallbacks: &[usize],
) {
    for &index in fallbacks {
        let Some(field) = fields.get(index) else {
            continue;
        };
        metrics.record_routing_fallback(field);
        if guards
            .get(index)
            .is_some_and(|guard| log_debounced(guard, 60_000))
        {
            warn!(
                field = %field,
                "Expression-routing field missing from the record -- archiving under the default segment (debounced, max 1/60s)"
            );
        }
    }
}

/// Buffer `message` for `destination`, and count the buffer an LRU eviction
/// flushed to make room for it in `hot_buffer_evictions_total`.
fn buffer_message(
    buffer: &TieredBufferManager,
    metrics: &ArchiverMetrics,
    destination: &str,
    message: KafkaMessage,
) -> Vec<StagedBatch> {
    let evictions = buffer.evictions();
    let staged = buffer.push(destination, message);
    if buffer.evictions() > evictions {
        metrics.record_eviction();
    }
    staged
}

/// The bytes received records lease on the memory guard: their payloads.
fn received_bytes(messages: &[KafkaMessage]) -> u64 {
    messages.iter().map(|m| m.payload.len() as u64).sum()
}

/// The bytes a staged batch's records leased on the memory guard when they
/// were received, so its release returns exactly that lease.
fn leased_bytes(batch: &StagedBatch) -> u64 {
    // The buffer appended one newline to each record after its lease was taken.
    batch.data.len().saturating_sub(batch.record_count) as u64
}

/// Publish `lag`, the records past this pod's read position, to the
/// `dfe_archiver_kafka_lag` gauge and the composite's `kafka_lag` term.
/// `None`, from the direct transport, leaves both as they were.
fn publish_kafka_lag(lag: Option<i64>, metrics: &ArchiverMetrics, scaling: &ScalingPressure) {
    let Some(lag) = lag else {
        return;
    };
    let lag = u64::try_from(lag).unwrap_or(0);
    metrics.set_kafka_lag(lag);
    scaling.set_component("kafka_lag", lag as f64);
}

/// One DLQ entry per record of `batch`, in the order of its offsets.
fn record_dead_letters(batch: &StagedBatch, reason: &str) -> Vec<DlqEntry> {
    batch
        .records()
        .map(|payload| {
            DlqEntry::new("dfe-archiver", reason, payload.to_vec())
                .with_destination(batch.destination.as_str())
        })
        .collect()
}

/// What a completed archive file proves: a completion the object store
/// answered, or a file written on this node.
fn sink_confirmation(archive: &ArchiveConfig) -> SinkConfirmation {
    match Destination::parse(&archive.destination) {
        Ok(destination) if destination.store == Store::File => SinkConfirmation::Local,
        _ => SinkConfirmation::Remote,
    }
}

/// Start the DLQ. The Kafka backend rides the same config conversion as the
/// consumer transport, so dead letters land on the broker the data came from.
fn spawn_dlq(config: &Config) -> Result<Dlq> {
    let mut dlq_config = config.dlq.clone();
    let dlq_kafka = if config.is_direct() {
        // No broker to dead-letter to, and the file backend is an EROFS
        // no-op on a read-only rootfs, so there is no backend to offer.
        if dlq_config.enabled {
            warn!("no broker on the direct transport -- the DLQ is disabled");
            dlq_config.enabled = false;
        }
        None
    } else {
        Some(dfe_archiver_io::kafka::convert_config(&config.kafka))
    };
    // Not tied to the loop's cancel token: the shutdown drain still
    // dead-letters after the loop stops, and `drain` shuts the DLQ down last.
    let dlq = Dlq::spawn(
        &dlq_config,
        "dfe-archiver",
        dlq_kafka.as_ref(),
        CancellationToken::new(),
    )
    .map_err(|e| Error::Config(format!("DLQ init failed: {e}")))?;
    if dlq_config.enabled {
        info!(mode = ?dlq_config.mode, "DLQ enabled");
    }
    Ok(dlq)
}

/// Background tasks that each return what a file settled.
#[derive(Default)]
struct SettledTasks(parking_lot::Mutex<JoinSet<Settled>>);

impl SettledTasks {
    fn spawn(&self, task: impl Future<Output = Settled> + Send + 'static) {
        self.0.lock().spawn(task);
    }

    /// What the tasks that ended settled, without waiting on the others.
    fn collect(&self) -> Settled {
        let mut settled = Settled::default();
        let mut tasks = self.0.lock();
        while let Some(joined) = tasks.try_join_next() {
            settled.absorb(settled_by(joined));
        }
        settled
    }

    /// Wait for the next task to end, and return what it settled. With none
    /// running this waits for ever, and the loop spawns between waits.
    async fn next(&self) -> Settled {
        std::future::poll_fn(|cx| match self.0.lock().poll_join_next(cx) {
            Poll::Ready(Some(joined)) => Poll::Ready(settled_by(joined)),
            Poll::Ready(None) | Poll::Pending => Poll::Pending,
        })
        .await
    }

    /// Wait up to `limit` for every task, and return what they settled and how
    /// many were still running and are stopped.
    async fn wait(&self, limit: Duration) -> (Settled, usize) {
        let mut running = std::mem::take(&mut *self.0.lock());
        let mut settled = Settled::default();
        let ended = async {
            while let Some(joined) = running.join_next().await {
                settled.absorb(settled_by(joined));
            }
        };
        let _ = tokio::time::timeout(limit, ended).await;
        // Dropping the set stops what it still runs.
        (settled, running.len())
    }
}

/// What an ended task settled.
fn settled_by(joined: std::result::Result<Settled, JoinError>) -> Settled {
    joined.unwrap_or_else(|e| {
        error!(error = %e, "A task uploading a file did not finish; its records are read again after a restart");
        Settled::default()
    })
}

/// The tiered buffer on `config`, capped by `memory_limit_bytes`.
fn hot_buffers(config: &Config, memory_limit_bytes: u64) -> TieredBufferManager {
    let buffer_config = buffer_config(config, memory_limit_bytes);
    info!(
        flush_bytes = buffer_config.hot_buffer_size,
        hot_bytes_cap = buffer_config.max_hot_bytes,
        "Hot buffers flush per destination at flush_bytes, and the largest first once all of them together reach the cap"
    );
    TieredBufferManager::new(buffer_config)
}

/// Settle and report what a previous process left in staging: removed when
/// the source delivers those records again, kept while the intake spool is to
/// replay them, quarantined when never completed or unreadable, and returned
/// to upload when complete.
fn recover_staging(
    staging: &Staging,
    transport: &SourceTransport,
    config: &Config,
    metrics: &ArchiverMetrics,
) -> Result<Vec<RecoveredFile>> {
    let recovery = staging.recover(transport.redelivers_staged())?;
    if recovery.kept > 0 {
        info!(
            files = recovery.kept,
            dir = %staging.dir().display(),
            "Keeping staged files a previous process never completed until the intake spool has replayed"
        );
    }
    report_recovery(staging, &recovery, metrics);
    // With no backlog the replay is over already.
    let intake = config.intake_spool_dir();
    settle_kept_files(staging, transport.replay(), false, &intake, metrics);
    Ok(recovery.complete)
}

/// Settle the files kept for the intake spool's replay once it is over. While
/// intake is `paused` with nothing else staged, only that replay would free
/// them and the pause holds it back, so they stop counting towards the cap.
fn settle_kept_files(
    staging: &Staging,
    replay: Option<Replay>,
    paused: bool,
    intake: &Path,
    metrics: &ArchiverMetrics,
) {
    let Some(kept) = staging.kept_bytes() else {
        return;
    };
    if replay == Some(Replay::Running) {
        if paused && kept > 0 && staging.bytes().load(Ordering::Relaxed) <= kept {
            warn!(
                bytes = kept,
                "Staged files kept for the intake spool's replay no longer count towards the staging cap, so the replay goes on"
            );
            staging.uncount_kept();
        }
        return;
    }
    let recovery = staging.settle_kept(replay == Some(Replay::Whole));
    report_recovery(staging, &recovery, metrics);
    // With the note of a damaged backlog still there, no later replay counts as whole.
    if recovery.misnamed > 0 {
        return;
    }
    if let Err(e) = staged_files_settled(intake) {
        warn!(dir = %intake.display(), error = %e, "Could not clear the note of a damaged backlog; the next start quarantines the staged files left open");
    }
}

/// Log and count what became of the staged files in `recovery`.
fn report_recovery(staging: &Staging, recovery: &Recovery, metrics: &ArchiverMetrics) {
    let dir = staging.dir().display();
    if recovery.replayed > 0 {
        metrics.record_staged_removed(recovery.replayed, RemovalReason::Replayed);
        info!(
            files = recovery.replayed,
            dir = %dir,
            "Removed staged files a previous process left; the source delivers their records again"
        );
    }
    if recovery.incomplete > 0 {
        metrics.record_staged_quarantined(recovery.incomplete, QuarantineReason::Incomplete);
        warn!(
            files = recovery.incomplete,
            dir = %dir,
            "Quarantined staged files a previous process never completed; the source cannot deliver their records again"
        );
    }
    if recovery.corrupt > 0 {
        metrics.record_staged_quarantined(recovery.corrupt, QuarantineReason::Corrupt);
        warn!(
            files = recovery.corrupt,
            dir = %dir,
            "Quarantined staged files whose manifest could not be read"
        );
    }
    if !recovery.complete.is_empty() {
        metrics.record_staged_recovered(recovery.complete.len() as u64);
        info!(
            files = recovery.complete.len(),
            dir = %dir,
            "Uploading complete staged files a previous process left"
        );
    }
}

/// Complete staged files a previous process left, as uploads through a
/// backend of this destination. A file no backend of it can take is
/// quarantined.
fn adopt_recovered(
    backends: &BackendFactory,
    staging: &Staging,
    files: Vec<RecoveredFile>,
    metrics: &ArchiverMetrics,
) -> Vec<PendingFile> {
    if files.is_empty() {
        return Vec::new();
    }
    let backend = backends.backend();
    let mut uploads = Vec::with_capacity(files.len());
    for file in files {
        match backend.adopt(file) {
            Ok(upload) => {
                // The routed destination is not recorded, so the path stands in for a dead letter.
                let destination = upload.path().to_string();
                uploads.push(PendingFile {
                    upload,
                    offsets: OffsetSet::default(),
                    records: 0,
                    destination,
                    record_ends: RecordEnds::new(),
                });
            }
            Err(file) => {
                staging.bytes().fetch_sub(file.disk, Ordering::Relaxed);
                let placed = staging.quarantine(&file.local);
                if placed == Quarantined::Moved {
                    metrics.record_staged_quarantined(1, QuarantineReason::NoStore);
                }
                warn!(
                    local = %file.local.display(),
                    path = %file.path,
                    ?placed,
                    "No backend of this destination can take a staged file a previous process left"
                );
            }
        }
    }
    uploads
}

/// One permit per upload attempt running at once: `buffer.writer_parallelism`.
/// Zero would never upload, so it counts as one.
fn upload_slots(config: &Config) -> Arc<Semaphore> {
    Arc::new(Semaphore::new(config.buffer.writer_parallelism.max(1)))
}

/// Map the operator's `buffer` section onto the tiered buffer's own config.
///
/// `memory_limit_bytes` is the memory guard's limit. Every destination's
/// buffer together may take a quarter of it, so `buffer.flush_bytes` is a
/// ceiling per destination, never multiplied by the destination count.
fn buffer_config(
    config: &Config,
    memory_limit_bytes: u64,
) -> dfe_archiver_core::buffer::TieredBufferConfig {
    let hot_bytes_cap = (memory_limit_bytes / HOT_BUFFER_MEMORY_SHARE).max(1);
    dfe_archiver_core::buffer::TieredBufferConfig {
        max_hot_buffers: 64,
        hot_buffer_size: config.buffer.flush_bytes,
        hot_buffer_records: config.buffer.flush_records,
        max_hot_bytes: usize::try_from(hot_bytes_cap).unwrap_or(usize::MAX),
        hot_buffer_age_secs: config.buffer.flush_age_secs,
    }
}

impl Archiver {
    /// Create new archiver from shared configuration.
    ///
    /// Takes a snapshot of the config, which every section is read from but
    /// `kafka.batch_size`, read from `shared_config` on each receive.
    ///
    /// `metrics` must be the pre-initialised `ArchiverMetrics` from `init_metrics()`,
    /// which shares the same `MetricsManager` as the HTTP server.
    ///
    /// `memory_guard` is the runtime's cgroup-aware guard (the one feeding the
    /// self-regulation governor). The archiver accounts in-flight bytes on it so
    /// the inbound brake reflects real archiver pressure. `governor`, when
    /// `Some`, attaches the inbound brake to the receiver -- the Kafka
    /// pause-partitions gate, or the Push listener's `Unavailable` shed
    /// (default-on self-regulation). `None` means self-regulation is disabled.
    ///
    /// `scaling` is the runtime's unified `ScalingPressure` engine, shared so
    /// the archiver's loops drive the value the runtime writes into the
    /// `scaling_pressure` gauge KEDA scales on. `None` from a caller with no
    /// runtime, such as a test, builds a standalone engine with the same
    /// components.
    ///
    /// # Errors
    ///
    /// Returns an error when the transport, the hot buffers, the dead-letter queue, the staging directory or the destination's store client cannot be set up, or the spool volume has less than `buffer.min_free_spool_bytes` free with nothing on it to upload or archive.
    pub async fn new(
        shared_config: SharedConfig<Config>,
        metrics: Arc<ArchiverMetrics>,
        memory_guard: Arc<MemoryGuard>,
        governor: Option<&SelfRegulationGovernor>,
        scaling: Option<Arc<ScalingPressure>>,
    ) -> Result<Self> {
        let config = shared_config.get();
        let (staging, spool_limits) = open_staging(&config)?;
        report_left_behind(&config).await;
        let spool = push_spool(&config, spool_limits, &memory_guard);
        let transport = SourceTransport::from_config(&config, governor, spool).await?;

        report_guarantee(&transport, &config.archive, &metrics);

        let router = Router::new(config.effective_routing())
            .with_max_destination(config.max_destination_bytes());

        let buffer = hot_buffers(&config, memory_guard.limit_bytes());

        // Thresholds come from the `scaling` cascade section (`DFE_ARCHIVER_SCALING__*`).
        let scaling = scaling.unwrap_or_else(|| {
            Arc::new(ScalingPressure::new(
                scalo::scaling::ScalingPressureConfig::from_cascade().unwrap_or_default(),
                crate::scaling_components(),
            ))
        });

        let cancel = CancellationToken::new();

        let dlq = Arc::new(spawn_dlq(&config)?);

        info!(
            transport = %config.transport,
            brokers = %config.kafka.brokers.join(","),
            topics = %config.kafka.topics.join(","),
            destination = %config.archive.destination,
            "Archiver initialized"
        );

        let routing_fallback_guards = router
            .expression_fields()
            .iter()
            .map(|_| AtomicU64::new(0))
            .collect();

        // Unbounded first, because `new` allocates the whole cap.
        let mut writers = LruCache::unbounded();
        writers.resize(NonZeroUsize::new(config.archive.max_writers).unwrap_or(NonZeroUsize::MIN));
        let backends = BackendFactory::new(&config.archive, &staging)?;
        let recovered = recover_staging(&staging, &transport, &config, &metrics)?;
        staging.ensure_room(spool_limits.min_free_spool_bytes, transport.has_backlog())?;
        let held_records = Arc::new(AtomicU64::new(0));
        let waiting_uploads = Arc::new(AtomicU64::new(0));
        let intake_caps = IntakeCaps {
            held_records: held_record_cap(memory_guard.limit_bytes()),
            staged_bytes: spool_limits.staged_bytes_cap,
            waiting_uploads: waiting_upload_cap(
                config.archive.max_writers,
                memory_guard.limit_bytes(),
            ),
        };
        attach_intake_caps(
            governor,
            intake_caps,
            &held_records,
            &waiting_uploads,
            &staging,
        );

        let sink = Arc::new(SinkCircuit {
            open: AtomicBool::new(false),
            scaling: Arc::clone(&scaling),
            metrics: Arc::clone(&metrics),
        });
        let uploader = Arc::new(Uploader::new(&config, &sink, &dlq));

        let archiver = Self {
            startup_config: config,
            shared_config,
            transport,
            router,
            buffer,
            metrics,
            writers: parking_lot::Mutex::new(writers),
            staging,
            backends,
            uploads: SettledTasks::default(),
            uploader,
            held_records,
            held_refreshed: parking_lot::Mutex::new(Instant::now()),
            waiting_uploads,
            intake_caps,
            pressure: governor.map(SelfRegulationGovernor::pressure),
            gauges_refreshed: parking_lot::Mutex::new(Instant::now()),
            withheld: AtomicU64::new(0),
            cancel,
            write_deadline: OnceLock::new(),
            commit_wait_left: parking_lot::Mutex::new(DRAIN_COMMIT_LIMIT),
            no_topic: Arc::from(""),
            scaling,
            sink,
            memory_guard,
            dlq,
            log_guards: LogSpamGuards::default(),
            routing_fallback_guards,
        };
        let uploads = adopt_recovered(
            &archiver.backends,
            &archiver.staging,
            recovered,
            &archiver.metrics,
        );
        archiver.dispatch_uploads(Settled {
            uploads,
            ..Settled::default()
        });
        Ok(archiver)
    }

    /// Check the inbound transport (it connects or binds on creation) and prove
    /// the archive sink answers.
    ///
    /// # Errors
    /// Returns an error when the inbound transport is not serving.
    pub async fn check_connection(&self) -> Result<()> {
        if !self.transport.is_healthy() {
            return Err(Error::transport("inbound transport is not healthy"));
        }
        info!(transport = %self.startup_config.transport, "Inbound transport verified");
        self.verify_sink().await;
        Ok(())
    }

    /// List one object under the configured prefix and latch what came back.
    ///
    /// A sink that is out never blocks startup -- refusing to start brings no
    /// object store back, and the archiver keeps consuming, buffering and
    /// dead-lettering while it recovers.
    async fn verify_sink(&self) {
        let destination = &self.startup_config.archive.destination;
        let backend = self.startup_config.archive.backend_name();
        match probe_sink(self.backends.backend().as_ref()).await {
            Ok(()) => {
                info!(backend, destination = %destination, "Archive sink verified");
                self.sink.set(false);
            }
            Err(e) => {
                warn!(
                    error = %e,
                    backend,
                    destination = %destination,
                    "Archive sink did not answer -- degraded until a write succeeds"
                );
                self.sink.set(true);
            }
        }
    }

    /// Run the main archiver loop
    ///
    /// This runs until shutdown is signaled via the cancellation token. A
    /// failed upload never ends it: the upload retries while intake pauses.
    ///
    /// # Errors
    /// [`Error::Withheld`] once a record could be written neither to local
    /// disk nor to the DLQ: its offset holds the commit below it and nothing
    /// short of a restart reads it again, so consuming on would only grow the
    /// replay. [`Error::IntakeStopped`] once nothing answers pushes any more.
    #[instrument(skip(self))]
    pub async fn run(&self) -> Result<()> {
        info!("Starting archiver main loop");
        // A gauge reads 0 until it is set, which would say the spool is empty.
        self.refresh_gauges();

        // Aged batches flush on this timer, because process_messages runs only when data arrives.
        let flush_age_secs = self.shared_config.with(|c| c.buffer.flush_age_secs);
        let mut flush_interval = tokio::time::interval(Duration::from_secs(flush_age_secs.max(1)));
        // Consume the immediate first tick so we don't flush at startup
        flush_interval.tick().await;
        flush_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // An idle gRPC receive can wait longer than the gauges may go stale.
        let mut gauge_interval = tokio::time::interval(GAUGE_REFRESH);
        gauge_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

        // An upload that ends can free the spool's disk, and on a full one the next block waits for it.
        let spooled = self.transport.spool_stats().is_some();

        // The governor's gate inside `recv` pauses intake under memory pressure.
        // The archive drain is never gated, because gating the sink would deadlock the pipeline.
        loop {
            let withheld = self.withheld.load(Ordering::Relaxed);
            if withheld > 0 {
                error!(
                    records = withheld,
                    "Records were written neither to local disk nor to the DLQ; stopping so a restart reads them again"
                );
                return Err(Error::Withheld { records: withheld });
            }
            self.refresh_held_records();
            settle_kept_files(
                &self.staging,
                self.transport.replay(),
                self.pressure
                    .as_ref()
                    .is_some_and(|pressure| pressure.snapshot().paused),
                &self.startup_config.intake_spool_dir(),
                &self.metrics,
            );
            // No batch arrives while intake is paused or idle, and the uploads and buffers still move.
            self.refresh_stale_gauges();
            if self.open_files_pause_intake() {
                let settled = self.complete_files().await;
                self.release_settled(settled).await;
            }
            // The listener queued records before the pause, which wait there for an upload to end.
            let full = self.uploads_fill_the_cap();
            tokio::select! {
                biased; // Prioritise shutdown over data processing

                () = self.cancel.cancelled() => {
                    info!("Shutdown requested, exiting main loop");
                    return Ok(());
                }

                _ = flush_interval.tick() => {
                    // Refresh the per-pod Kafka inbound scaling signal even when no
                    // data is flowing -- an idle-but-lagging pod (e.g. paused under
                    // memory pressure) must still surface its backlog so KEDA can
                    // scale the group out. Cheaper + fresher than the engine's own
                    // 15s tick.
                    self.push_kafka_lag_signal();
                    let aged = self.buffer.flush_aged();
                    if !aged.is_empty() {
                        debug!(count = aged.len(), "Flushing aged batches (timer)");
                    }
                    self.write_staged(aged).await;
                    // Runs after the aged batches so an active destination rolls
                    // through the write path, leaving only idle files here.
                    let mut settled = self.close_aged_writers(Busy::Wait).await;
                    settled.absorb(self.uploads.collect());
                    self.release_settled(settled).await;
                    self.staging.retry_removals().await;
                }

                // The top of the loop refreshes them.
                _ = gauge_interval.tick() => {}

                mut settled = self.uploads.next(), if spooled || full => {
                    settled.absorb(self.uploads.collect());
                    self.release_settled(settled).await;
                }

                result = async {
                    let batch_size = self.shared_config.with(|c| c.kafka.batch_size);
                    let recv_start = Instant::now();
                    let result = self.transport.recv(batch_size).await;
                    self.metrics.record_recv_duration(recv_start.elapsed().as_secs_f64());
                    result
                }, if !full => {
                    // Push the per-pod Kafka inbound scaling signal each poll
                    // (mirrors dfe-loader). position_lag() sums records past THIS
                    // pod's read position -- scale-invariant.
                    self.push_kafka_lag_signal();
                    match result {
                        Ok(batch) if !batch.is_empty() => self.handle_batch(batch).await,
                        // Nothing to read, or partitions paused until these offsets are released.
                        Ok(_) => self.release_uploaded().await,
                        Err(Error::Shutdown) => {
                            info!("The inbound transport closed, exiting main loop");
                            return Ok(());
                        }
                        Err(e @ Error::IntakeStopped) => return Err(e),
                        Err(e) => {
                            if log_debounced(&self.log_guards.recv_error_last, 5000) {
                                error!(error = %e, "Failed to receive from the inbound transport (debounced, max 1/5s)");
                            }
                            // No record was read, so scalo's transport_recv_errors_total counts this, not archive_errors_total.
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                }
            }
        }
    }

    /// Whether held records or staged bytes, which open files count towards,
    /// hold intake paused. With no more records coming, only the roll interval
    /// would close those files.
    fn open_files_pause_intake(&self) -> bool {
        let Some(pressure) = &self.pressure else {
            return false;
        };
        let latch = pressure.snapshot();
        let caps = self.intake_caps;
        let in_files = [
            (&self.held_records, caps.held_records),
            (&self.staging.bytes(), caps.staged_bytes),
        ]
        .into_iter()
        .map(|(count, cap)| count.load(Ordering::Relaxed) as f64 / cap.max(1) as f64)
        .fold(0.0, f64::max);
        latch.paused && in_files >= latch.level
    }

    /// Whether as many uploads wait as may, on the direct transport. A paused
    /// Kafka consumer hands out nothing, and has to be polled to stay in its
    /// group.
    fn uploads_fill_the_cap(&self) -> bool {
        self.startup_config.is_direct()
            && self.waiting_uploads.load(Ordering::Relaxed) >= self.intake_caps.waiting_uploads
    }

    /// Route, write and release one received block.
    async fn handle_batch(&self, batch: ReceivedBatch) {
        let ReceivedBatch {
            messages,
            complete_files,
        } = batch;
        // A commit retries for longer than the pod's grace period, and one given up only re-reads the batch.
        tokio::select! {
            biased;
            () = self.transport.commit_receipt(&messages) => {}
            () = self.cancel.cancelled() => {
                info!(records = messages.len(), "Shutdown requested; giving up the commit at receipt");
            }
        }
        if !messages.is_empty() {
            self.process_messages(messages).await;
        }
        if complete_files {
            let settled = self.complete_files().await;
            self.release_settled(settled).await;
        }
    }

    /// Write every buffer, complete every file, and return what the closes settled.
    async fn complete_files(&self) -> Settled {
        let batches = self.buffer.flush_all();
        debug!(
            batches = batches.len(),
            total_bytes = batches.iter().map(|b| b.data.len()).sum::<usize>(),
            "Completing every open file"
        );
        self.write_staged(batches).await;
        self.close_all_writers().await
    }

    /// Process a batch of messages: route -> write -> release -> update metrics.
    /// Each phase lives in its own helper for testability and clarity.
    async fn process_messages(&self, messages: Vec<dfe_archiver_core::KafkaMessage>) {
        let batch_len = messages.len();
        if tracing::enabled!(tracing::Level::DEBUG) {
            let mut topics: Vec<&str> = messages.iter().map(|m| &*m.token().topic).collect();
            topics.sort_unstable();
            topics.dedup();
            debug!(count = batch_len, topics = ?topics, "Received batch from Kafka");
        }
        self.metrics.record_received(batch_len as u64);

        // Track incoming bytes in the memory guard (the inbound brake watches
        // this). The `kafka_lag` scaling component is driven by the pod's
        // position lag in `push_kafka_lag_signal` (scale-invariant), NOT by
        // per-batch throughput, so nothing is set here.
        let keys = self.lease(&messages);

        // Phase 1: route + buffer accumulate (returns staged batches and the
        // records routing refused).
        let RoutedBatch { staged, too_deep } = self.route_batch(messages);
        self.dead_letter_too_deep(too_deep).await;
        self.memory_guard.release(keys);

        // Phase 2: write into each destination's open file. A roll completes
        // the previous file, which settles its offsets or hands them to its
        // upload.
        self.write_staged(staged).await;

        // Phase 3: release the offsets of durable files -- the at-least-once
        // release point.
        self.release_uploaded().await;

        self.metrics.set_last_batch_timestamp();
        self.refresh_gauges();
    }

    /// Lease `messages` on the memory guard, and return the part their keys
    /// take, held until every record is routed.
    ///
    /// Kafka records share one topic, so only a pushed record has a key of its own.
    fn lease(&self, messages: &[KafkaMessage]) -> u64 {
        let keys = if self.startup_config.is_direct() {
            messages.iter().map(|m| m.token().topic.len() as u64).sum()
        } else {
            0
        };
        self.memory_guard.add_bytes(received_bytes(messages) + keys);
        keys
    }

    /// Where one record goes, or `None` for a record refused before the
    /// routing parse for its nesting depth. Any other routing failure falls
    /// back to the record's topic.
    ///
    /// So does a refusal the DLQ cannot take while the intake spool is on: the
    /// sender was told the record is safe, so it is archived rather than dropped.
    fn route_one(
        &self,
        msg: &dfe_archiver_core::KafkaMessage,
    ) -> Option<dfe_archiver_core::routing::Routed> {
        let refuses = self.dlq.is_enabled() || !self.startup_config.spools_intake();
        match self.router.route(msg) {
            Ok(routed) => Some(routed),
            Err(e @ Error::TooDeep { .. }) if refuses => {
                self.security_validation_event(&e);
                None
            }
            Err(e) => {
                self.metrics.record_routing_error();
                if log_sampled(&self.log_guards.route_error_count, 1000) {
                    warn!(
                        error = %e,
                        total = self
                            .log_guards
                            .route_error_count
                            .load(std::sync::atomic::Ordering::Relaxed),
                        "Routing failed, using topic (sampled 1/1000)"
                    );
                }
                self.security_validation_event(&e);
                Some(self.router.topic_destination(msg))
            }
        }
    }

    /// Count a record archived without a folder for its topic of `bytes`, and
    /// log it once a roll interval.
    fn record_topic_dropped(&self, bytes: usize) {
        self.metrics.record_topic_fallback();
        let quiet_ms = self
            .startup_config
            .roll_interval_secs()
            .saturating_mul(1000);
        if log_debounced(&self.log_guards.topic_dropped_last, quiet_ms) {
            warn!(
                bytes,
                "A record's topic is too long to name a folder, so its path leaves the topic out (logged once a roll interval)"
            );
        }
    }

    /// Log a record routing refused as an input-validation security event,
    /// sampled, because one arrives per record.
    fn security_validation_event(&self, error: &Error) {
        if let Some(reason) = sampled_reason(
            &self.log_guards.validation_failures,
            VALIDATION_EVENT_SAMPLE,
            &error.to_string(),
        ) {
            scalo::logger::security::input_validation_failure("routing", &reason, None);
        }
    }

    /// Log a dead-lettered batch as a DLQ-routing security event, sampled, so
    /// a sustained refusal does not flood the log.
    fn security_dlq_event(&self, action: &str, reason: &str, detail: Option<&str>) {
        if let Some(reason) = sampled_reason(&self.log_guards.dlq_events, DLQ_EVENT_SAMPLE, reason)
        {
            scalo::logger::security::record_dlq(action, &reason, detail);
        }
    }

    /// Phase 1: parallel route + sequential buffer push.
    ///
    /// Returns the staged batches, including any aged buffers picked up while
    /// here, and the records nested too deep to route.
    fn route_batch(&self, messages: Vec<dfe_archiver_core::KafkaMessage>) -> RoutedBatch {
        // Phase 1a: Parallel route computation. `Router::route` is pure
        // (`&self, &KafkaMessage`) so par_iter is sound. Expression-routed
        // configs read their fields from each message's raw bytes here.
        let route_results: Vec<Option<dfe_archiver_core::routing::Routed>> =
            messages.par_iter().map(|msg| self.route_one(msg)).collect();

        // Phase 1b: Sequential buffer push (mutable buffer state).
        let mut all_staged: Vec<StagedBatch> = Vec::new();
        let mut too_deep = Vec::new();
        for (message, routed) in messages.into_iter().zip(route_results) {
            let Some(routed) = routed else {
                too_deep.push(message);
                continue;
            };
            let dfe_archiver_core::routing::Routed {
                destination,
                fallback_fields,
                topic_dropped,
            } = routed;
            if topic_dropped {
                self.record_topic_dropped(message.token().topic.len());
            }
            record_routing_fallbacks(
                &self.metrics,
                self.router.expression_fields(),
                &self.routing_fallback_guards,
                &fallback_fields,
            );
            trace!(
                topic = %message.token().topic,
                partition = message.token().partition,
                offset = message.token().offset,
                destination = %destination,
                payload_bytes = message.payload.len(),
                "Routed message"
            );
            let message = if self.startup_config.is_direct() {
                let (payload, mut token) = message.into_parts();
                token.topic = Arc::clone(&self.no_topic);
                KafkaMessage::new(payload, token)
            } else {
                message
            };

            let staged_batches = buffer_message(&self.buffer, &self.metrics, &destination, message);
            for batch in &staged_batches {
                debug!(
                    destination = %batch.destination,
                    records = batch.record_count,
                    bytes = batch.data.len(),
                    trigger = batch.trigger.as_label(),
                    "Buffer staged batch"
                );
            }
            all_staged.extend(staged_batches);
        }

        // Picking up aged batches here keeps them moving even when no fresh
        // batch is closing.
        let aged = self.buffer.flush_aged();
        if !aged.is_empty() {
            debug!(
                count = aged.len(),
                total_bytes = aged.iter().map(|b| b.data.len()).sum::<usize>(),
                "Flushing aged batches in process_messages"
            );
        }
        all_staged.extend(aged);

        RoutedBatch {
            staged: all_staged,
            too_deep,
        }
    }

    /// Phase 2: write staged batches concurrently, one task per destination
    /// (each writer has its own Mutex so destinations never contend), holding
    /// and retrying a write that fails in a way that can clear. A batch refused
    /// for good is dead-lettered, and one still failing at shutdown withheld.
    async fn write_staged(&self, staged: Vec<StagedBatch>) {
        // Writes overlap on this task, without spawning new ones.
        let written: Vec<_> = futures::stream::iter(staged)
            .map(|batch| async move {
                let (outcome, rolled) = self.write_batch(batch).await;
                // Not left for the round to end: a write held on a full disk waits for these uploads.
                self.release_settled(rolled).await;
                outcome
            })
            .buffer_unordered(self.startup_config.archive.max_concurrent_writes)
            .collect()
            .await;

        let (mut cycle_ok, mut cycle_err) = (0usize, 0usize);
        for outcome in written {
            match outcome {
                Written::Held { records } => {
                    cycle_ok += 1;
                    self.metrics.record_written(records as u64);
                }
                Written::Refused(batch, e) => {
                    cycle_err += 1;
                    error!(
                        error = %e,
                        destination = %batch.destination,
                        "A batch was refused for good; it goes to the dead-letter path"
                    );
                    self.dead_letter(batch, &e).await;
                }
                Written::Withheld(batch, e) => {
                    cycle_err += 1;
                    error!(
                        error = %e,
                        destination = %batch.destination,
                        records = batch.record_count,
                        "A local write was still failing when shutdown stopped retrying it; its batch is withheld"
                    );
                    let records = batch.record_count as u64;
                    self.withhold(
                        batch.offsets,
                        records,
                        "its local write was still failing at shutdown",
                    )
                    .await;
                }
            }
        }
        // A write reaches the sink only on a local destination. An object-store
        // write is local staging, and its uploads drive the circuit instead.
        if matches!(
            sink_confirmation(&self.startup_config.archive),
            SinkConfirmation::Local
        ) {
            self.update_sink_circuit(cycle_ok, cycle_err);
        }
    }

    /// Await `commit`, or `None` once the waits on commits since the shutdown
    /// began come to [`DRAIN_COMMIT_LIMIT`] together.
    async fn within_commit_limit<T>(&self, commit: impl Future<Output = T>) -> Option<T> {
        let mut commit = std::pin::pin!(commit);
        tokio::select! {
            biased;
            done = &mut commit => return Some(done),
            () = self.cancel.cancelled() => {}
        }
        let left = *self.commit_wait_left.lock();
        let waiting = tokio::time::Instant::now();
        let done = tokio::time::timeout(left, commit).await.ok();
        let mut left = self.commit_wait_left.lock();
        *left = left.saturating_sub(waiting.elapsed());
        done
    }

    /// Release `tokens` with `status`. A failed commit is counted and logged
    /// and not retried here: the records are settled, and the next commit on
    /// the partition covers them. One still unanswered past the shutdown's
    /// limit is counted the same way and given up. An `Errored` release is
    /// counted in `withheld`, which ends [`run`](Self::run).
    async fn release(&self, tokens: Vec<KafkaToken>, status: DeliveryStatus) {
        if tokens.is_empty() || !self.transport.holds_offsets() {
            return;
        }
        let count = tokens.len() as u64;
        if status == DeliveryStatus::Errored {
            self.withheld.fetch_add(count, Ordering::Relaxed);
        }
        let released = self
            .within_commit_limit(self.transport.release(&tokens, status))
            .await;
        match released {
            None => {
                self.metrics.record_commit_error();
                warn!(
                    count,
                    ?status,
                    "Shutdown gave up a commit the broker had not answered; its records are read again after the restart"
                );
            }
            Some(Ok(())) => {
                if status.should_commit() {
                    self.metrics.record_commit(count);
                }
            }
            Some(Err(e)) => {
                self.metrics.record_commit_error();
                error!(error = %e, count, ?status, "Failed to release offsets");
            }
        }
    }

    /// Withhold records written nowhere. A source that holds offsets releases
    /// them `Errored`, which keeps them below every later commit and ends the
    /// loop so the restart reads them again. A source that cannot deliver them
    /// again -- the direct transport with no spool, or Kafka with
    /// acknowledgements off -- has already let them go, so they are counted
    /// dropped with the reason.
    async fn withhold(&self, tokens: Vec<KafkaToken>, records: u64, why: &str) {
        if self.transport.holds_offsets() {
            self.release(tokens, DeliveryStatus::Errored).await;
            return;
        }
        if records == 0 {
            return;
        }
        self.metrics
            .record_dropped(records, DropReason::Unreplayable);
        error!(
            records,
            why, "Dropped records written nowhere, on a source that cannot deliver them again"
        );
    }

    /// Start the uploads of staged files, then release the rest of what the
    /// writers settled: the offsets of durable files `Delivered`, of refused
    /// files the DLQ holds `Rejected`, of refused files nothing holds
    /// `Dropped`, and withhold those of files that failed on local disk.
    async fn release_settled(&self, settled: Settled) {
        let settled = self.dispatch_uploads(settled);
        if settled.delivered_records > 0 {
            self.metrics.record_archived(settled.delivered_records);
        }
        self.release(settled.delivered.tokens(), DeliveryStatus::Delivered)
            .await;
        if settled.rejected_records > 0 {
            self.metrics.record_dlq(settled.rejected_records);
        }
        self.release(settled.rejected.tokens(), DeliveryStatus::Rejected)
            .await;
        if settled.too_large_records > 0 {
            self.metrics
                .record_dropped(settled.too_large_records, DropReason::DlqTooLarge);
            error!(
                records = settled.too_large_records,
                reason = settled.dropped_reason,
                "Dropped records of a refused file that no DLQ backend can hold"
            );
        }
        self.release(settled.dropped.tokens(), DeliveryStatus::Dropped)
            .await;
        self.withhold(
            settled.errored.tokens(),
            settled.errored_records,
            "their file failed on local disk",
        )
        .await;
    }

    /// Refresh the held-record count the inbound brake reads on every recv, at
    /// most every [`HELD_REFRESH`], because counting walks every held run.
    fn refresh_held_records(&self) {
        {
            let mut refreshed = self.held_refreshed.lock();
            if refreshed.elapsed() < HELD_REFRESH {
                return;
            }
            *refreshed = Instant::now();
        }
        self.held_records
            .store(self.transport.held_records(), Ordering::Relaxed);
    }

    /// Hand every staged file to an upload task, and return the rest.
    fn dispatch_uploads(&self, mut settled: Settled) -> Settled {
        let files = std::mem::take(&mut settled.uploads);
        if files.is_empty() {
            return settled;
        }
        for file in files {
            let in_flight =
                UploadInFlight::new(&self.metrics, &self.waiting_uploads, self.staging.bytes());
            let uploader = Arc::clone(&self.uploader);
            self.uploads.spawn(async move {
                let _in_flight = in_flight;
                upload_until_settled(file, uploader).await
            });
        }
        settled
    }

    /// Push this pod's Kafka position lag into the unified `ScalingPressure`
    /// `kafka_lag` component AND the `dfe_archiver_kafka_lag` gauge.
    ///
    /// The component is the Kafka inbound term of the composite KEDA scales on,
    /// weighted + saturated per `scaling_components()`. Position lag counts the
    /// records past THIS pod's read position, so it is scale-invariant -- as
    /// the consumer group grows each pod's lag falls -- and the commit an open
    /// file holds does not inflate it. The committed-offset lag would, by up to
    /// a roll interval of intake, and scale the archiver out on the hold rather
    /// than on backlog. The direct transport keeps no backlog this pod can
    /// read, so it leaves the component at whatever the engine last held
    /// rather than writing a false zero.
    fn push_kafka_lag_signal(&self) {
        publish_kafka_lag(self.transport.position_lag(), &self.metrics, &self.scaling);
    }

    /// Drive the sink circuit-open scaling gate from a local write cycle's
    /// outcome (mirrors dfe-loader's `ClickHouse` sink latch). The sink is
    /// "dead" when a whole cycle wrote nothing but saw errors, and recovers the
    /// moment any write succeeds.
    fn update_sink_circuit(&self, cycle_ok: usize, cycle_err: usize) {
        let open = if cycle_ok > 0 {
            false
        } else if cycle_err > 0 {
            true
        } else {
            self.sink.is_open()
        };
        self.sink.set(open);
    }

    /// What the inbound brake counts over its caps, as the `buffer_depth`
    /// scaling term reads it: the largest of held records, staged bytes and
    /// waiting uploads, because any one pauses intake. A pod holding no offsets
    /// counts no held records.
    fn intake_depth(&self) -> f64 {
        let caps = self.intake_caps;
        [
            (&self.held_records, caps.held_records),
            (&self.staging.bytes(), caps.staged_bytes),
            (&self.waiting_uploads, caps.waiting_uploads),
        ]
        .into_iter()
        .map(|(count, cap)| count.load(Ordering::Relaxed) as f64 / cap.max(1) as f64)
        .fold(0.0, f64::max)
    }

    /// Refresh the gauges when no batch has for [`GAUGE_REFRESH`].
    fn refresh_stale_gauges(&self) {
        if self.gauges_refreshed.lock().elapsed() >= GAUGE_REFRESH {
            self.refresh_gauges();
        }
    }

    /// Refresh the buffer, upload, rate and scaling gauges.
    fn refresh_gauges(&self) {
        *self.gauges_refreshed.lock() = Instant::now();
        self.metrics.update_eps();
        let stats = self.buffer.stats();
        self.metrics.set_hot_buffer_stats(
            stats.current_hot_buffers,
            stats.current_hot_bytes,
            self.buffer.held_records(),
        );
        self.metrics
            .set_staged_bytes(self.staging.bytes().load(Ordering::Relaxed));
        if let Some(spool) = self.transport.spool_stats() {
            self.metrics.set_intake_spool(spool);
        }

        self.metrics
            .set_unique_destinations(self.writers.lock().len());

        self.scaling
            .set_component("buffer_depth", self.intake_depth());
        self.scaling
            .set_component("memory", self.memory_guard.pressure_ratio());
        // The memory gate reads these, not the component above.
        self.scaling.set_memory(
            self.memory_guard.current_bytes(),
            self.memory_guard.limit_bytes(),
        );
        self.metrics
            .set_scaling_memory_pressure(self.memory_guard.pressure_ratio());
        self.metrics
            .set_scaling_circuit_open(self.scaling.snapshot().circuit_open);
        self.metrics.set_memory_usage(
            self.memory_guard.current_bytes(),
            self.memory_guard.limit_bytes(),
        );
    }

    /// Lock the destination's writer, created on first use.
    ///
    /// Past `archive.max_writers` the least recently used writer closes, into
    /// `settled`, and the new one stays locked until it has, so no batch opens
    /// a file past the cap. A writer waits only on one older than itself, so
    /// two never wait on each other.
    async fn lock_writer(
        &self,
        destination: &str,
        settled: &mut Settled,
    ) -> OwnedMutexGuard<ArchiveWriter> {
        let open = self.writers.lock().get(destination).map(Arc::clone);
        if let Some(writer) = open {
            return writer.lock_owned().await;
        }
        debug!(destination, "Creating new archive writer");
        let writer = Arc::new(Mutex::new(self.create_writer(destination)));
        // A new lock is free, and an await here would let a second batch open the same destination.
        let Ok(created) = Arc::clone(&writer).try_lock_owned() else {
            return writer.lock_owned().await;
        };
        let evicted = self.writers.lock().push(destination.to_string(), writer);
        if let Some((evicted, writer)) = evicted {
            debug!(destination = %evicted, "Evicting LRU archive writer");
            self.metrics.record_writer_eviction();
            let mut writer = writer.lock().await;
            let closed = writer.close().await;
            settled.absorb(settle_close(
                &self.metrics,
                &evicted,
                &mut writer,
                "evicted",
                closed,
            ));
        }
        created
    }

    /// Release what the uploads that ended settled.
    async fn release_uploaded(&self) {
        let settled = self.uploads.collect();
        self.release_settled(settled).await;
    }

    /// Upload and release what is finished while a write is held: what that
    /// write `closed`, the aged files of the writers no write holds, and the
    /// uploads that ended.
    ///
    /// The loop is inside the write and does none of it, and a full disk frees
    /// only as the store takes files and the intake spool lets their records go.
    async fn release_finished(&self, closed: Settled) {
        let mut settled = closed;
        settled.absorb(self.close_aged_writers(Busy::Skip).await);
        settled.absorb(self.uploads.collect());
        self.release_settled(settled).await;
        self.refresh_stale_gauges();
    }

    /// Decide what a failed write of `destination`'s batch does next: `None` to
    /// write it again after a backoff, or why it stops. A failure no retry
    /// changes stops at once when the DLQ can take the batch. Any other is
    /// retried until the `write_deadline` of a shutdown, and `failures` counts
    /// them.
    async fn after_write_failure(
        &self,
        failures: &mut u32,
        destination: &str,
        error: Error,
    ) -> Option<WriteStop> {
        self.metrics.record_error();
        // Per backend, so the per-backend sink error counter moves.
        self.metrics
            .record_sink_error(self.startup_config.archive.backend_name());
        let permanent = error.is_permanent();
        if permanent && self.dlq.is_enabled() {
            return Some(WriteStop::Refused(error));
        }
        *failures = failures.saturating_add(1);
        let deadline = self.cancel.is_cancelled().then(|| {
            *self
                .write_deadline
                .get_or_init(|| tokio::time::Instant::now() + DRAIN_WRITE_RETRY_LIMIT)
        });
        if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
            return Some(WriteStop::GaveUp(error));
        }
        // Staging that fails says nothing about an object store, and a refusal does.
        if permanent || sink_confirmation(&self.startup_config.archive) == SinkConfirmation::Local {
            self.sink.set(true);
        }
        let delay = Backoff::new(WRITE_RETRY_FIRST, WRITE_RETRY_MAX).delay(*failures);
        if log_state_change(&self.log_guards.write_failing, true) {
            warn!(
                destination,
                error = %error,
                "A local archive write failed; its batch and offsets are held and the write retried with backoff until it lands"
            );
        } else {
            debug!(
                destination,
                attempt = *failures,
                retry_in_ms = delay.as_millis(),
                error = %error,
                "A local archive write failed again"
            );
        }
        let retry_at = tokio::time::Instant::now() + delay;
        tokio::select! {
            () = tokio::time::sleep_until(deadline.map_or(retry_at, |last| last.min(retry_at))) => {}
            () = self.cancel.cancelled(), if deadline.is_none() => {}
        }
        None
    }

    /// Write one staged batch into its destination's open file.
    ///
    /// Once written, the batch's offsets are held against that file and
    /// released when it completes. A roll inside the write completes the
    /// previous file, whose offsets come back settled either way.
    ///
    /// A write that fails in a way that can clear -- a full or failing disk,
    /// staging that cannot be created -- is retried with backoff and jitter
    /// while the batch and its offsets are held. The loop receives nothing
    /// until this returns, so nothing later is read or committed past it.
    #[instrument(skip(self, batch), fields(destination = %batch.destination, records = batch.record_count))]
    async fn write_batch(&self, mut batch: StagedBatch) -> (Written, Settled) {
        let start = Instant::now();
        trace!(
            destination = %batch.destination,
            records = batch.record_count,
            bytes = batch.data.len(),
            offsets = batch.offsets.len(),
            "Starting batch write"
        );

        let mut failures: u32 = 0;
        let mut settled = Settled::default();
        let outcome = {
            // Held across retries, so a later batch for this destination waits behind this one.
            let mut writer = self
                .lock_writer(batch.destination.as_str(), &mut settled)
                .await;
            loop {
                // Compress the batch into the file, rolling first if it is due.
                let written = writer.append_block(batch.data.clone()).await;
                record_files_opened(&self.metrics, &mut writer);
                record_rolls(&self.metrics, &mut writer, batch.destination.as_str());
                match written {
                    Ok(flush_stats) => {
                        let offsets = if self.transport.holds_offsets() {
                            std::mem::take(&mut batch.offsets)
                        } else {
                            Vec::new()
                        };
                        writer.hold(offsets, batch.record_count as u64);
                        if (flush_stats.as_ref())
                            .is_some_and(|stats| stats.lines != batch.record_count)
                        {
                            // The held-offset cap bounds these too, and with no offsets held nothing would.
                            let ends = if self.transport.holds_offsets() {
                                std::mem::take(&mut batch.record_ends)
                            } else {
                                Vec::new()
                            };
                            writer.keep_record_ends(ends);
                        }
                        settled.absorb(writer.take_settled());
                        break Ok(flush_stats);
                    }
                    Err(e) => {
                        settled.absorb(writer.take_settled());
                        self.release_finished(std::mem::take(&mut settled)).await;
                        if let Some(stop) = self
                            .after_write_failure(&mut failures, batch.destination.as_str(), e)
                            .await
                        {
                            break Err(stop);
                        }
                    }
                }
            }
        };
        // The batch leaves memory whether a file took it, the DLQ does, or it is withheld.
        self.memory_guard.release(leased_bytes(&batch));

        let flush_stats = match outcome {
            Ok(flush_stats) => flush_stats,
            Err(WriteStop::Refused(e)) => return (Written::Refused(batch, e), settled),
            Err(WriteStop::GaveUp(e)) => return (Written::Withheld(batch, e), settled),
        };
        if failures > 0 && log_state_change(&self.log_guards.write_failing, false) {
            info!(
                destination = %batch.destination,
                attempts = failures + 1,
                "Local archive writes recovered; the held batch is written"
            );
        }
        self.record_batch_written(&batch, flush_stats.as_ref(), start.elapsed());
        (
            Written::Held {
                records: batch.record_count,
            },
            settled,
        )
    }

    /// Record a batch that landed in its file, `duration` after its write
    /// began, retries included.
    fn record_batch_written(
        &self,
        batch: &StagedBatch,
        flush_stats: Option<&FlushStats>,
        duration: Duration,
    ) {
        let destination = batch.destination.as_str();
        if let Some(flush_stats) = flush_stats {
            let ratio = if flush_stats.uncompressed_bytes > 0 {
                flush_stats.compressed_bytes as f64 / flush_stats.uncompressed_bytes as f64
            } else {
                1.0
            };
            debug!(
                destination,
                uncompressed_bytes = flush_stats.uncompressed_bytes,
                compressed_bytes = flush_stats.compressed_bytes,
                compression_ratio = format!("{ratio:.3}"),
                duration_ms = format!("{:.1}", flush_stats.compression_duration_secs * 1000.0),
                "Compression complete"
            );
            self.metrics
                .record_compression_duration(flush_stats.compression_duration_secs);
            self.metrics.record_bytes_compressed(
                flush_stats.compressed_bytes,
                flush_stats.uncompressed_bytes,
            );
        }

        let backend = self.startup_config.archive.backend_name();
        let bytes = batch.data.len() as u64;
        self.metrics
            .record_flush(duration.as_secs_f64(), batch.trigger);
        self.metrics.record_bytes_written(bytes);
        self.metrics.record_batch_size(bytes);
        self.metrics
            .record_sink_duration(backend, duration.as_secs_f64());

        debug!(
            destination,
            records = batch.record_count,
            bytes,
            duration_ms = duration.as_millis(),
            backend,
            "Wrote batch to archive"
        );
    }

    /// Close every writer whose open file has outlived the rolling policy,
    /// and return what the closed files settled.
    ///
    /// `write` is the only other thing that consults the policy, so without
    /// this a destination that stops receiving data holds its file open until
    /// shutdown, and an active one overruns the interval by however long it
    /// waits for the next batch.
    async fn close_aged_writers(&self, busy: Busy) -> Settled {
        // A copy, because no writer's mutex can be awaited under the map's lock.
        let writers: Vec<(String, SharedWriter)> = {
            let open = self.writers.lock();
            open.iter()
                .map(|(destination, writer)| (destination.clone(), Arc::clone(writer)))
                .collect()
        };

        let mut settled = Settled::default();
        for (dest, writer_arc) in writers {
            let mut writer = match busy {
                Busy::Wait => writer_arc.lock().await,
                Busy::Skip => match writer_arc.try_lock() {
                    Ok(writer) => writer,
                    Err(_) => continue,
                },
            };
            let closed = writer.close_if_aged().await;
            settled.absorb(settle_close(
                &self.metrics,
                &dest,
                &mut writer,
                "aged",
                closed,
            ));
        }
        settled
    }

    /// Create a new archive writer for a destination.
    ///
    /// Uses `startup_config` for archive/compression settings (restart-required).
    fn create_writer(&self, destination: &str) -> ArchiveWriter {
        let policy = RollingPolicy {
            max_size_bytes: self.startup_config.archive.roll_size_bytes,
            max_age_secs: self.startup_config.roll_interval_secs(),
        };

        let mut archive_config = self.startup_config.archive.clone();
        archive_config.path_template = format!(
            "{}/{}",
            destination, self.startup_config.archive.path_template
        );

        ArchiveWriter::new(
            archive_config,
            policy,
            self.startup_config.compression,
            self.backends.backend(),
        )
        .with_destination(destination)
    }

    /// Request graceful shutdown
    pub fn shutdown(&self) {
        info!("Shutdown requested");
        self.cancel.cancel();
    }

    /// Drain the pipeline for shutdown: stop the source, write everything it
    /// already accepted, complete every file, upload what it can, then release.
    ///
    /// Call once [`run`](Self::run) has returned. The source closes first, so
    /// the Push listener stops answering new pushes while every push it already
    /// answered is received and written. On Kafka the consumer stops fetching
    /// and its commit still lands. Uploads get `DRAIN_UPLOAD_LIMIT`: a file
    /// still uploading then keeps its records unreleased, to be read again.
    ///
    /// The drain cancels the loop's token itself, so after a loop that ended
    /// on its own the writes that keep failing still give up after
    /// `DRAIN_WRITE_RETRY_LIMIT` and the process can exit.
    #[instrument(skip(self))]
    pub async fn drain(&self) {
        self.cancel.cancel();
        if let Err(e) = self.transport.close().await {
            warn!(error = %e, "Closing the inbound transport failed; draining what it holds");
        }
        let batch_size = self.shared_config.with(|c| c.kafka.batch_size);
        let received = self.drain_source(|| self.transport.recv(batch_size)).await;

        info!(received, "Draining buffers");
        let settled = self.complete_files().await;
        self.release_settled(settled).await;
        let (uploaded, stopped) = self.uploads.wait(DRAIN_UPLOAD_LIMIT).await;
        if stopped > 0 {
            warn!(
                uploads = stopped,
                "Uploads still running at shutdown are stopped; their records are read again after the restart"
            );
        }
        self.release_settled(uploaded).await;
        self.transport.finish(DRAIN_SPOOL_LIMIT).await;

        if let Err(e) = self.dlq.shutdown().await {
            warn!(error = %e, "DLQ shutdown failed");
        }
        info!("Drain complete");
    }

    /// Call `recv` on the closed source until it reports it is empty, pushing
    /// each block through the normal path. Returns the records received.
    async fn drain_source<F>(&self, recv: impl Fn() -> F) -> usize
    where
        F: Future<Output = Result<ReceivedBatch>>,
    {
        let mut received = 0usize;
        let mut idle_since = tokio::time::Instant::now();
        loop {
            let left = DRAIN_IDLE_LIMIT.saturating_sub(idle_since.elapsed());
            // `grpc.recv_timeout_ms` can be longer than the pod's grace period.
            let result = tokio::time::timeout(left, recv())
                .await
                .unwrap_or_else(|_elapsed| Ok(ReceivedBatch::default()));
            match result {
                Ok(batch) if !batch.is_empty() => {
                    received += batch.messages.len();
                    self.handle_batch(batch).await;
                    idle_since = tokio::time::Instant::now();
                }
                Ok(_) if idle_since.elapsed() < DRAIN_IDLE_LIMIT => {}
                Ok(_) => {
                    warn!(
                        received,
                        "Shutdown drain gave up: the source returned nothing and never reported it was empty"
                    );
                    return received;
                }
                Err(Error::Shutdown) => return received,
                Err(e) => {
                    warn!(error = %e, received, "Shutdown drain stopped on a receive error");
                    return received;
                }
            }
        }
    }

    /// Complete every open file, concurrently, and return what they settled.
    async fn close_all_writers(&self) -> Settled {
        let writers: Vec<(String, SharedWriter)> = {
            let mut open = self.writers.lock();
            std::iter::from_fn(|| open.pop_lru()).collect()
        };
        debug!(writer_count = writers.len(), "Closing archive writers");

        let closed: Vec<_> =
            futures::stream::iter(writers.into_iter().map(|(dest, writer_arc)| {
                let metrics = &self.metrics;
                async move {
                    let mut writer = writer_arc.lock().await;
                    let closed = writer.close().await;
                    settle_close(metrics, &dest, &mut writer, "every file", closed)
                }
            }))
            .buffer_unordered(self.startup_config.archive.max_concurrent_writes)
            .collect()
            .await;

        let mut settled = Settled::default();
        for one in closed {
            settled.absorb(one);
        }
        settled
    }

    /// Dead-letter a batch refused for good, one entry per record, and release
    /// each record's offset as [`settle_dead_letters`](Self::settle_dead_letters)
    /// does.
    ///
    /// Only a refusal reaches here, with the DLQ on: any other failed write is
    /// held and retried in [`write_batch`](Self::write_batch).
    async fn dead_letter(&self, batch: StagedBatch, error: &Error) {
        let records = batch.record_count as u64;
        let destination = batch.destination.clone();
        let reason = error.to_string();
        let entries = record_dead_letters(&batch, &format!("storage_write_failed: {reason}"));
        // The entries hold their own copy, so the batch's leaves memory before the DLQ write.
        drop(batch.data);
        let tokens = batch.offsets;
        if entries.len() != tokens.len() {
            // An offset with no record could never be released, and would hold the commit silently.
            error!(
                records,
                offsets = tokens.len(),
                destination = %destination,
                "A batch's records and offsets disagree; a restart writes it again"
            );
            self.withhold(tokens, records, "its records and offsets disagree")
                .await;
            return;
        }
        self.settle_dead_letters(
            "storage_write_failed",
            &reason,
            Some(destination.as_str()),
            entries,
            tokens,
        )
        .await;
    }

    /// Dead-letter the records routing refused for nesting past
    /// [`MAX_PARSE_DEPTH`], one entry each under its topic.
    ///
    /// The same bytes are refused on every attempt, so with the DLQ off they are
    /// released `Dropped`, counted.
    async fn dead_letter_too_deep(&self, records: Vec<KafkaMessage>) {
        if records.is_empty() {
            return;
        }
        let reason = Error::TooDeep {
            max: MAX_PARSE_DEPTH,
        }
        .to_string();
        // The records leave memory whether the DLQ takes them or not.
        self.memory_guard.release(received_bytes(&records));
        let tokens: Vec<KafkaToken> = records.iter().map(|m| m.token().clone()).collect();

        if !self.dlq.is_enabled() {
            let records = tokens.len() as u64;
            self.metrics.record_dropped(records, DropReason::TooDeep);
            error!(
                records,
                reason, "Dropped records nested too deep, with no DLQ to take them"
            );
            self.release(tokens, DeliveryStatus::Dropped).await;
            return;
        }

        let entries = records
            .into_iter()
            .map(|message| {
                let (payload, token) = message.into_parts();
                let source = DlqSource::kafka(&*token.topic, token.partition, token.offset);
                DlqEntry::new("dfe-archiver", reason.as_str(), Vec::from(payload))
                    .with_destination(&*token.topic)
                    .with_source(source)
            })
            .collect();
        self.settle_dead_letters("routing", &reason, None, entries, tokens)
            .await;
    }

    /// Place `entries` in the DLQ and release the tokens paired with them:
    /// `Rejected` once the DLQ confirms it holds the entry, and `Dropped`,
    /// counted, when no backend ever can. A DLQ that is still failing when
    /// [`Uploader::place`] gives up withholds every one, which ends the loop so
    /// a restart reads them again.
    async fn settle_dead_letters(
        &self,
        action: &str,
        reason: &str,
        destination: Option<&str>,
        entries: Vec<DlqEntry>,
        tokens: Vec<KafkaToken>,
    ) {
        // A placement that gives up returns no tag, so the tokens to withhold stay here.
        let tagged = entries.into_iter().zip(tokens.iter().cloned());
        let Some(placement) = self.uploader.place(tagged).await else {
            let records = tokens.len() as u64;
            error!(
                records,
                destination,
                reason,
                "The DLQ could not take records refused for good; a restart reads them again"
            );
            self.withhold(tokens, records, "the DLQ could not take them")
                .await;
            return;
        };
        if !placement.placed.is_empty() {
            self.metrics.record_dlq(placement.placed.len() as u64);
            self.security_dlq_event(action, reason, destination);
            let placed = placement.placed.into_iter().map(|(_, token)| token);
            self.release(placed.collect(), DeliveryStatus::Rejected)
                .await;
        }
        if !placement.dropped.is_empty() {
            self.metrics
                .record_dropped(placement.dropped.len() as u64, DropReason::DlqTooLarge);
            error!(
                records = placement.dropped.len(),
                destination, reason, "Dropped records refused for good that the DLQ can never hold"
            );
            let dropped = placement.dropped.into_iter().map(|dropped| dropped.tag);
            self.release(dropped.collect(), DeliveryStatus::Dropped)
                .await;
        }
    }

    /// Get metrics handle
    pub fn metrics(&self) -> Arc<ArchiverMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Sync transport health check (for `HealthRegistry` callback).
    pub fn is_transport_healthy(&self) -> bool {
        self.transport.is_healthy()
    }

    /// Archive-sink status for the `HealthRegistry` callback, seeded by the
    /// startup probe and driven thereafter by upload and write outcomes.
    ///
    /// Degraded rather than Unhealthy: taking this pod out of readiness brings
    /// no object store back, and the archiver keeps staging and retrying while
    /// the sink is out.
    pub fn sink_health(&self) -> scalo::health::HealthStatus {
        if self.sink.is_open() {
            scalo::health::HealthStatus::Degraded
        } else {
            scalo::health::HealthStatus::Healthy
        }
    }

    /// Intake-spool status for the `HealthRegistry` callback, or `None` with
    /// the spool off.
    ///
    /// Degraded while it refuses pushes or cannot read its backlog. Never
    /// Unhealthy, because senders retry a refused push here and only this
    /// process can free the space.
    pub fn intake_spool_health(&self) -> Option<scalo::health::HealthStatus> {
        self.transport.spool_stats().map(|spool| {
            if spool.degraded {
                scalo::health::HealthStatus::Degraded
            } else {
                scalo::health::HealthStatus::Healthy
            }
        })
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::Archiver;
    use super::{
        Backoff, DRAIN_COMMIT_LIMIT, DRAIN_IDLE_LIMIT, DRAIN_WRITE_RETRY_LIMIT, ReceivedBatch,
        RefusedFile, SharedWriter, SinkCircuit, UPLOAD_RETRY_FIRST, UPLOAD_RETRY_MAX, Uploader,
        WRITE_RETRY_FIRST, WRITE_RETRY_MAX, buffer_config, buffer_message,
        dead_letter_refused_file, held_record_cap, leased_bytes, publish_kafka_lag, received_bytes,
        record_files_opened, record_rolls, record_routing_fallbacks, restart_required_changes,
        sampled_reason, settle_kept_files, sink_confirmation, spawn_dlq, staged_source,
        upload_retry_delay, upload_until_settled, waiting_upload_cap,
    };
    use crate::config::{SharedConfig, validate_config};
    use crate::metrics::ArchiverMetrics;
    use async_trait::async_trait;
    use bytes::Bytes;
    use dfe_archiver_core::archive::{
        ArchiveWriter, PendingFile, RecordEnds, RollingPolicy, Settled,
    };
    use dfe_archiver_core::buffer::{DEFAULT_SPOOL_DIR, StagedBatch};
    use dfe_archiver_core::compression::{Codec, Compression, compress_block};
    use dfe_archiver_core::config::{
        ArchiveConfig, Config, RoutingConfig, TRANSPORT_GRPC, TRANSPORT_KAFKA,
    };
    use dfe_archiver_core::routing::Router;
    use dfe_archiver_core::storage::PendingUpload;
    use dfe_archiver_core::types::KafkaMessage;
    use dfe_archiver_core::{Error, OffsetSet, Result};
    use dfe_archiver_io::spool::Replay;
    use dfe_archiver_io::storage::create_backend;
    use dfe_archiver_io::{Redelivers, Staging};
    use scalo::dlq::{Dlq, DlqConfig, DlqEntry, DlqMode, FileDlqConfig};
    use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
    use scalo::scaling::{ScalingPressure, ScalingPressureConfig};
    use scalo::transport::{DeadLetterReason, SinkConfirmation};
    use std::num::NonZeroUsize;
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    /// Held offsets may take a quarter of the memory limit, at 32 bytes each.
    #[test]
    fn the_held_record_cap_is_a_quarter_of_memory_at_32_bytes_a_record() {
        assert_eq!(held_record_cap(1024 * 1024 * 1024), 8 * 1024 * 1024);
        assert_eq!(held_record_cap(0), 1, "a zero limit still caps");
    }

    /// Waiting uploads are capped at two for each writer, at least 2,048, and
    /// never at more than a quarter of the memory limit holds at 8 KiB each.
    #[test]
    fn the_waiting_upload_cap_follows_the_writers_within_memory() {
        const GIB: u64 = 1024 * 1024 * 1024;
        for (max_writers, memory, cap) in [
            (1024, GIB, 2048),
            (1, GIB, 2048),
            (5000, GIB, 10_000),
            (1_000_000, GIB, 32_768),
            (1024, 32 * 1024 * 1024, 1024),
            (1024, 0, 1),
        ] {
            assert_eq!(
                waiting_upload_cap(max_writers, memory),
                cap,
                "{max_writers} writers, {memory} bytes"
            );
        }
    }

    /// Retries back off to a ceiling, each within 20% either side of its
    /// doubled step, so uploads that failed together spread out.
    #[test]
    fn upload_retries_back_off_to_a_ceiling_with_jitter() {
        for attempt in 0..40 {
            let step = UPLOAD_RETRY_FIRST
                .saturating_mul(2u32.saturating_pow(attempt.min(16)))
                .min(UPLOAD_RETRY_MAX);
            let delay = upload_retry_delay(attempt);
            assert!(
                delay >= step * 4 / 5 && delay <= (step * 6 / 5).min(UPLOAD_RETRY_MAX),
                "attempt {attempt}: {delay:?} outside 20% of {step:?}"
            );
        }
        assert!(upload_retry_delay(39) <= UPLOAD_RETRY_MAX);
        assert!(upload_retry_delay(39) >= UPLOAD_RETRY_MAX * 4 / 5);
    }

    /// A held local write retries soon after a failure and never waits longer
    /// than its ceiling, so it lands within seconds of the disk recovering.
    #[test]
    fn local_write_retries_back_off_to_a_short_ceiling() {
        let schedule = Backoff::new(WRITE_RETRY_FIRST, WRITE_RETRY_MAX);
        let first = schedule.delay(1);
        assert!(first >= WRITE_RETRY_FIRST * 4 / 5 && first <= WRITE_RETRY_FIRST * 6 / 5);
        for failures in 1..=40 {
            assert!(schedule.delay(failures) <= WRITE_RETRY_MAX);
        }
        assert!(schedule.delay(40) >= WRITE_RETRY_MAX * 4 / 5);
    }

    /// A per-record security event is logged the first time and every
    /// thousandth after, each saying how many there have been.
    #[test]
    fn security_events_are_sampled_with_a_running_count() {
        let counter = AtomicU64::new(0);
        let logged: Vec<(u64, String)> = (1..=2500)
            .filter_map(|n| sampled_reason(&counter, 1000, "too deep").map(|reason| (n, reason)))
            .collect();
        assert_eq!(
            logged.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
            vec![1, 1000, 2000]
        );
        assert_eq!(logged[2].1, "too deep (2000 so far, 1 in 1000 logged)");
    }

    /// A completed object-store upload is the store's own answer, while a
    /// local file is written on this node only.
    #[test]
    fn the_destination_scheme_decides_what_a_completed_file_proves() {
        let archive = |destination: &str| ArchiveConfig {
            destination: destination.to_string(),
            ..ArchiveConfig::default()
        };
        for remote in [
            "s3://bucket/archive",
            "minio://bucket/archive",
            "gs://bucket/archive",
            "az://container/archive",
        ] {
            assert_eq!(
                sink_confirmation(&archive(remote)),
                SinkConfirmation::Remote,
                "{remote}"
            );
        }
        for local in ["file:///srv/archive", "/srv/archive"] {
            assert_eq!(
                sink_confirmation(&archive(local)),
                SinkConfirmation::Local,
                "{local}"
            );
        }
    }

    #[test]
    fn test_cleared_brokers_fails_validation() {
        let mut config = Config::default();
        config.kafka.brokers.clear();
        assert!(
            validate_config(&config).is_err(),
            "empty brokers should fail"
        );
    }

    const GIB: u64 = 1024 * 1024 * 1024;

    /// Every destination's buffer together takes a quarter of the memory
    /// limit, whatever flush size each is allowed, so a 128 MiB flush on a
    /// 1 GiB pod cannot multiply past it.
    #[test]
    fn hot_buffers_together_take_a_quarter_of_the_memory_limit() {
        let mut config = Config::default();
        config.buffer.flush_bytes = 128 * 1024 * 1024;
        let buffer = buffer_config(&config, GIB);
        assert_eq!(buffer.hot_buffer_size, 128 * 1024 * 1024);
        assert_eq!(buffer.max_hot_bytes, 256 * 1024 * 1024);
        assert!(
            buffer.max_hot_bytes < buffer.max_hot_buffers * buffer.hot_buffer_size,
            "the cap binds where the per-destination flush alone would not"
        );
        assert_eq!(
            buffer_config(&config, 0).max_hot_bytes,
            1,
            "a zero limit still caps"
        );
    }

    /// `buffer.flush_bytes` is the size a destination's buffer flushes at: 1 MiB
    /// by default, and a configured value moves it.
    #[test]
    fn flush_bytes_sets_the_size_a_buffer_flushes_at() {
        let default = first_flush(|_| {});
        assert_eq!(Config::default().buffer.flush_bytes, 1024 * 1024);
        assert_eq!(
            default.data.len(),
            (1024 * 1024usize).div_ceil(RECORD) * RECORD,
            "the default flushes at the first record past 1 MiB"
        );
        assert_eq!(
            first_flush(|config| config.buffer.flush_bytes = 4096)
                .data
                .len(),
            4096usize.div_ceil(RECORD) * RECORD,
            "a configured flush_bytes moves the flush"
        );
    }

    /// `buffer.flush_records` flushes a buffer at a record count, whatever its
    /// size. The default is past what a 1 MiB buffer of these records holds.
    #[test]
    fn flush_records_sets_the_record_count_a_buffer_flushes_at() {
        assert_eq!(Config::default().buffer.flush_records, 100_000);
        let batch = first_flush(|config| config.buffer.flush_records = 3);
        assert_eq!(
            batch.record_count, 3,
            "a configured flush_records moves the flush"
        );
        assert_eq!(batch.trigger, scalo::metrics::FlushTrigger::Records);
        assert_eq!(
            first_flush(|config| config.buffer.flush_records = 50).record_count,
            50
        );
    }

    /// What records lease on the memory guard when received is exactly what
    /// their staged batches release, whatever the payload sizes, the empty
    /// payload and one holding a newline of its own included.
    #[test]
    fn a_batch_releases_exactly_what_its_records_leased() {
        let mut config = Config::default();
        config.buffer.flush_bytes = 64;
        let buffer =
            dfe_archiver_core::buffer::TieredBufferManager::new(buffer_config(&config, GIB));
        let guard = scalo::memory::MemoryGuard::new(scalo::memory::MemoryGuardConfig::default());

        let payloads: Vec<Vec<u8>> = (0..200)
            .map(|n| match n % 4 {
                0 => Vec::new(),
                1 => b"two\nlines".to_vec(),
                _ => vec![b'x'; n],
            })
            .collect();
        let messages: Vec<KafkaMessage> = payloads
            .into_iter()
            .zip(0..)
            .map(|(payload, offset)| KafkaMessage::for_test(payload, "events", 0, offset))
            .collect();
        guard.add_bytes(received_bytes(&messages));

        let mut batches = Vec::new();
        for (n, message) in messages.into_iter().enumerate() {
            batches.extend(buffer.push(&format!("dest-{}", n % 3), message));
        }
        batches.extend(buffer.flush_all());
        assert!(batches.len() > 3, "several batches flushed");
        let leased: u64 = batches.iter().map(leased_bytes).sum();
        let held = guard.reserved_bytes();
        assert_eq!(
            leased, held,
            "the batches release {leased} of {held} leased bytes"
        );
        for batch in &batches {
            guard.release(leased_bytes(batch));
        }
        assert_eq!(guard.reserved_bytes(), 0);
    }

    /// Records push this many bytes each: 1000 of payload and a newline.
    const RECORD: usize = 1001;

    /// The first batch a buffer on `configure`d settings flushes, pushing
    /// records of [`RECORD`] bytes to one destination.
    fn first_flush(configure: impl FnOnce(&mut Config)) -> dfe_archiver_core::buffer::StagedBatch {
        let mut config = Config::default();
        configure(&mut config);
        let buffer =
            dfe_archiver_core::buffer::TieredBufferManager::new(buffer_config(&config, GIB));
        for offset in 0.. {
            let message = KafkaMessage::for_test(vec![b'x'; RECORD - 1], "events", 0, offset);
            if let Some(batch) = buffer.push("dest", message).pop() {
                return batch;
            }
        }
        unreachable!("the offsets never run out")
    }

    /// What an upload task shares on `config`, over `dlq`.
    fn uploader(config: &Config, metrics: &Arc<ArchiverMetrics>, dlq: &Arc<Dlq>) -> Uploader {
        let sink = Arc::new(SinkCircuit {
            open: AtomicBool::new(false),
            scaling: Arc::new(ScalingPressure::new(
                ScalingPressureConfig::default(),
                crate::scaling_components(),
            )),
            metrics: Arc::clone(metrics),
        });
        Uploader::new(config, &sink, dlq)
    }

    /// An upload that takes a while and records the most running at once.
    struct CountedUpload {
        running: Arc<AtomicUsize>,
        most: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl PendingUpload for CountedUpload {
        fn path(&self) -> &'static str {
            "counted"
        }

        fn size(&self) -> u64 {
            0
        }

        async fn attempt(&self) -> Result<()> {
            let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
            self.most.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
            self.running.fetch_sub(1, Ordering::SeqCst);
            Ok(())
        }

        async fn block(&self, _index: usize) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }

        async fn discard(&self) {}
    }

    /// `buffer.writer_parallelism` bounds the upload attempts running at once:
    /// two by default, as many as configured otherwise.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn writer_parallelism_bounds_the_uploads_running_at_once() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let most_at_once = async |config: Config| {
            let uploader = Arc::new(uploader(&config, &metrics, &Arc::new(Dlq::disabled())));
            let running = Arc::new(AtomicUsize::new(0));
            let most = Arc::new(AtomicUsize::new(0));
            let mut uploads = tokio::task::JoinSet::new();
            for _ in 0..8 {
                let file = PendingFile {
                    upload: Box::new(CountedUpload {
                        running: Arc::clone(&running),
                        most: Arc::clone(&most),
                    }),
                    offsets: OffsetSet::default(),
                    records: 1,
                    destination: "events".to_string(),
                    record_ends: RecordEnds::new(),
                };
                uploads.spawn(upload_until_settled(file, Arc::clone(&uploader)));
            }
            while uploads.join_next().await.is_some() {}
            most.load(Ordering::SeqCst)
        };

        assert_eq!(Config::default().buffer.writer_parallelism, 2);
        assert_eq!(
            most_at_once(Config::default()).await,
            2,
            "the default runs two uploads at once"
        );
        let mut config = Config::default();
        config.buffer.writer_parallelism = 3;
        assert_eq!(
            most_at_once(config).await,
            3,
            "a configured writer_parallelism moves the bound"
        );
    }

    /// A staged file is named for whether its source delivers its records again.
    #[test]
    fn a_staged_file_is_named_for_its_source() {
        for (transport, spool, acknowledgements, expected) in [
            (TRANSPORT_GRPC, true, true, Redelivers::Spooled),
            (TRANSPORT_GRPC, false, true, Redelivers::Nothing),
            (TRANSPORT_KAFKA, true, true, Redelivers::All),
            (TRANSPORT_KAFKA, false, false, Redelivers::Nothing),
        ] {
            let mut config = Config {
                transport: transport.to_string(),
                ..Config::default()
            };
            config.grpc.spool.enabled = spool;
            config.kafka.acknowledgements.enabled = acknowledgements;
            let case = format!("{transport}, spool: {spool}, acks: {acknowledgements}");
            assert_eq!(staged_source(&config), expected, "{case}");
        }
    }

    /// Kept files stop counting only while they alone hold intake paused. After
    /// a damaged replay the note of the damage goes once each is out of a later
    /// replay's reach, and stays while one is not.
    #[test]
    fn kept_files_are_settled_with_the_note_of_a_damaged_backlog() {
        for renames in [true, false] {
            let dir = tempfile::TempDir::new().expect("create temp dir");
            let intake = dir.path().join("intake");
            std::fs::create_dir(&intake).expect("intake");
            let note = intake.join("backlog-damaged");
            std::fs::write(&note, b"").expect("note the damage");
            let staging = Staging::open(dir.path().join("uploads"), 0).expect("staging");
            let kept = staging.dir().join("a.spooled.part");
            std::fs::write(&kept, b"half").expect("stage a file");
            if !renames {
                // A directory in the way fails the rename for every user, root included.
                std::fs::create_dir(staging.dir().join("a.only.part")).expect("block it");
            }
            let metrics = ArchiverMetrics::default();
            staging.recover(Redelivers::Spooled).expect("recover");
            let settle = |replay, paused| {
                settle_kept_files(&staging, Some(replay), paused, &intake, &metrics);
                staging.bytes().load(Ordering::Relaxed)
            };
            assert!(settle(Replay::Running, false) > 0, "it counts");
            staging.bytes().fetch_add(1, Ordering::Relaxed);
            assert!(settle(Replay::Running, true) > 1, "not alone in staging");
            staging.bytes().fetch_sub(1, Ordering::Relaxed);
            assert_eq!(settle(Replay::Running, true), 0);
            assert_eq!(settle(Replay::Damaged, false), 0);
            assert_eq!(kept.exists(), !renames);
            assert_eq!(note.exists(), !renames);
        }
    }

    /// An upload whose first `fails` attempts end in `error`.
    #[derive(Clone)]
    struct FailingUpload {
        error: fn() -> Error,
        fails: usize,
        attempts: Arc<AtomicUsize>,
        discarded: Arc<AtomicBool>,
        quarantined: Arc<AtomicBool>,
    }

    impl FailingUpload {
        fn new(error: fn() -> Error, fails: usize) -> Self {
            Self {
                error,
                fails,
                attempts: Arc::default(),
                discarded: Arc::default(),
                quarantined: Arc::default(),
            }
        }

        /// Upload this as a file of seven records with the DLQ off. Returns what
        /// it settled and what the metrics page says.
        async fn settle(&self) -> (Settled, String) {
            let manager = scalo::metrics::MetricsManager::with_config(
                scalo::metrics::MetricsConfig::offline("archiver"),
            );
            let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
            let dlq = Arc::new(Dlq::disabled());
            let uploader = Arc::new(uploader(&Config::default(), &metrics, &dlq));
            let file = PendingFile {
                upload: Box::new(self.clone()),
                offsets: OffsetSet::default(),
                records: 7,
                destination: "events".to_string(),
                record_ends: RecordEnds::new(),
            };
            let settled = tokio::time::timeout(
                Duration::from_secs(60),
                upload_until_settled(file, uploader),
            )
            .await
            .expect("the upload settles");
            (settled, manager.render())
        }
    }

    #[async_trait]
    impl PendingUpload for FailingUpload {
        fn path(&self) -> &'static str {
            "events/failing.jsonl"
        }

        fn size(&self) -> u64 {
            10
        }

        async fn attempt(&self) -> Result<()> {
            if self.attempts.fetch_add(1, Ordering::SeqCst) < self.fails {
                return Err((self.error)());
            }
            Ok(())
        }

        async fn block(&self, _index: usize) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }

        async fn discard(&self) {
            self.discarded.store(true, Ordering::SeqCst);
        }

        async fn quarantine(&self) -> bool {
            self.quarantined.store(true, Ordering::SeqCst);
            true
        }
    }

    /// A staged copy that cannot be read back is quarantined after one
    /// attempt, counted, and its records withheld -- never retried for ever.
    #[tokio::test]
    async fn an_unreadable_staged_copy_is_quarantined_not_retried() {
        let gone = || {
            Error::unreadable_with(
                "opening the staged copy failed",
                std::io::Error::from(std::io::ErrorKind::NotFound),
            )
        };
        let upload = FailingUpload::new(gone, usize::MAX);
        let (settled, rendered) = upload.settle().await;

        assert_eq!(upload.attempts.load(Ordering::SeqCst), 1, "no retry");
        assert!(
            upload.quarantined.load(Ordering::SeqCst),
            "the copy is moved aside"
        );
        assert_eq!(settled.errored_records, 7, "the records are withheld");
        assert_eq!(settled.delivered_records, 0);
        for expected in [
            r#"archiver_staged_files_quarantined_total{reason="unreadable"} 1"#,
            "archiver_archive_errors_total 1",
        ] {
            assert!(
                rendered.lines().any(|line| line == expected),
                "no {expected}:\n{rendered}"
            );
        }
    }

    /// With the DLQ off nothing else would hold a refused file's records, so
    /// the file is kept and uploaded once the store takes it.
    #[tokio::test(start_paused = true)]
    async fn a_refused_file_is_kept_and_retried_with_the_dlq_off() {
        let upload = FailingUpload::new(|| Error::refused("EntityTooLarge"), 3);
        let (settled, _) = upload.settle().await;

        assert_eq!(upload.attempts.load(Ordering::SeqCst), 4);
        assert!(!upload.discarded.load(Ordering::SeqCst), "the copy is kept");
        assert_eq!(settled.delivered_records, 7);
        assert!(settled.dropped.is_empty() && settled.errored.is_empty());
    }

    /// The default spool directory is absolute, because the container working
    /// directory is root-owned.
    #[test]
    fn test_default_spool_dir_is_absolute() {
        let config = Config::default();

        assert_eq!(config.buffer.spool_dir, DEFAULT_SPOOL_DIR);
        assert_eq!(
            Path::new(&config.buffer.spool_dir),
            Path::new("/var/spool/dfe/archiver"),
        );
    }

    /// The success counter is the denominator the sink-failure alert divides
    /// the error rate by, so it has to move when the pipeline opens a file.
    #[tokio::test]
    async fn test_opening_a_file_moves_files_created_total() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = ArchiverMetrics::register(&manager, "test");

        let dir = tempfile::TempDir::new().expect("temp dir");
        let archive = ArchiveConfig {
            destination: format!("file://{}", dir.path().display()),
            path_template: "{year}/{month}/{day}/{hour}/archive".to_string(),
            ..ArchiveConfig::default()
        };
        let compression = Config::default().compression;
        let staging = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        let storage = create_backend(&archive, &staging).expect("backend");
        let mut writer =
            ArchiveWriter::new(archive, RollingPolicy::default(), compression, storage);

        writer
            .append_block(Bytes::from_static(b"one\n"))
            .await
            .expect("append");
        record_files_opened(&metrics, &mut writer);

        let rendered = manager.render();
        assert!(
            rendered
                .lines()
                .any(|line| line == "archiver_files_created_total 1"),
            "files_created_total did not move after a write:\n{rendered}"
        );
    }

    /// A staged file read back from compressed blocks, as its local copy is.
    struct BlockUpload {
        blocks: Vec<Vec<u8>>,
        discarded: AtomicBool,
        quarantined: AtomicBool,
    }

    #[async_trait]
    impl PendingUpload for BlockUpload {
        fn path(&self) -> &'static str {
            "events/2026/archive-0001-token.jsonl.zst"
        }

        fn size(&self) -> u64 {
            0
        }

        async fn attempt(&self) -> Result<()> {
            Ok(())
        }

        async fn block(&self, index: usize) -> Result<Option<Vec<u8>>> {
            Ok(self.blocks.get(index).cloned())
        }

        async fn discard(&self) {
            self.discarded.store(true, Ordering::SeqCst);
        }

        async fn quarantine(&self) -> bool {
            self.quarantined.store(true, Ordering::SeqCst);
            true
        }
    }

    /// How a refused file left the spool.
    #[derive(Debug, PartialEq, Eq)]
    enum Left {
        Deleted,
        Quarantined,
    }

    /// Dead-letter a refused file of `records` records in plain `blocks`, each
    /// allowed `block_limit` bytes, through a file DLQ. Returns what it settled,
    /// the entries the DLQ holds and how the file left the spool.
    async fn dead_letter_blocks(
        blocks: &[&[u8]],
        records: u64,
        record_ends: &RecordEnds,
        block_limit: usize,
    ) -> (Settled, Vec<DlqEntry>, Left) {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let dir = tempfile::TempDir::new().expect("dlq dir");
        let config = DlqConfig {
            mode: DlqMode::FileOnly,
            file: FileDlqConfig {
                enabled: true,
                path: dir.path().to_path_buf(),
                compress_rotated: scalo::compression::Compression::new(
                    scalo::compression::Codec::None,
                ),
                ..FileDlqConfig::default()
            },
            flush_interval_ms: 20,
            ..DlqConfig::default()
        };
        let dlq = Arc::new(
            Dlq::spawn(&config, "dfe-archiver", None, CancellationToken::new()).expect("dlq"),
        );
        let compression = Config::default().compression;
        let upload = BlockUpload {
            blocks: blocks
                .iter()
                .map(|block| compress_block(compression, block).expect("compress"))
                .collect(),
            discarded: AtomicBool::new(false),
            quarantined: AtomicBool::new(false),
        };
        let uploader = Uploader {
            block_limit,
            ..uploader(&Config::default(), &metrics, &dlq)
        };
        let refusal = Error::refused("the store refused the object");
        let file = RefusedFile {
            upload: &upload,
            records,
            destination: "events",
            record_ends,
            refusal: &refusal,
        };
        let settled = dead_letter_refused_file(&file, OffsetSet::default(), &uploader).await;
        dlq.shutdown().await.expect("dlq shutdown");

        let mut entries = Vec::new();
        for file in walkdir::WalkDir::new(dir.path()) {
            let file = file.expect("dlq file");
            if !file.file_type().is_file() {
                continue;
            }
            let text = std::fs::read_to_string(file.path()).expect("read dlq file");
            for line in text.lines() {
                entries.push(serde_json::from_str::<DlqEntry>(line).expect("a DLQ entry"));
            }
        }
        let deleted = upload.discarded.load(Ordering::SeqCst);
        let quarantined = upload.quarantined.load(Ordering::SeqCst);
        assert_ne!(deleted, quarantined, "the file leaves the spool one way");
        let left = if deleted {
            Left::Deleted
        } else {
            Left::Quarantined
        };
        (settled, entries, left)
    }

    /// A refused file goes to the DLQ a record at a time, carrying the
    /// destination a batch carries, not the file path. A payload with a newline
    /// of its own, text or binary, never goes in pieces: a block whose records
    /// can't be told apart goes whole, and only that block.
    #[tokio::test]
    async fn a_refused_file_goes_to_the_dlq_a_record_at_a_time() {
        let (zero, one): (&[u8], &[u8]) = (b"{\"id\":0}", b"{\"id\":1}");
        let pretty: &[u8] = b"{\"id\":2,\n  \"note\":\"two lines\"}";
        let binary: &[u8] = &[0x81, 0xa2, b'i', b'd', 0x0a];
        let first = [zero, b"\n", one, b"\n"].concat();
        let second = [pretty, b"\n", binary, b"\n"].concat();
        let ends = vec![pretty.len() + 1, second.len()];
        // The DLQ writes a JSON object on one line, its line breaks as spaces.
        let one_line: &[u8] = b"{\"id\":2,   \"note\":\"two lines\"}";
        let cases: [(&str, u64, RecordEnds, Vec<&[u8]>); 3] = [
            (
                "ends kept",
                4,
                RecordEnds::from([(1, ends)]),
                vec![zero, one, one_line, binary],
            ),
            (
                "ends not kept",
                4,
                RecordEnds::from([(1, Vec::new())]),
                vec![zero, one, &second],
            ),
            (
                "a recovered file, which knows no records",
                0,
                RecordEnds::new(),
                vec![&first, &second],
            ),
        ];
        for (case, records, record_ends, expected) in cases {
            let (settled, entries, left) = dead_letter_blocks(
                &[&first, &second],
                records,
                &record_ends,
                Config::default().max_block_bytes(),
            )
            .await;

            let payloads: Vec<&[u8]> = entries
                .iter()
                .map(|entry| entry.payload.as_slice())
                .collect();
            assert_eq!(payloads, expected, "{case}");
            for entry in &entries {
                assert_eq!(entry.destination.as_deref(), Some("events"), "{case}");
                assert_eq!(
                    entry.reason.contains("whole block"),
                    entry.payload == first || entry.payload == second,
                    "{case}: {}",
                    entry.reason
                );
            }
            // Two lines of `first`, and two each of `pretty` and `binary`.
            let settles = if records == 0 { 6 } else { records };
            assert_eq!(settled.rejected_records, settles, "{case}");
            assert_eq!(settled.too_large_records, 0, "{case}");
            assert_eq!(
                left,
                Left::Deleted,
                "{case}: the DLQ holds it, so the copy goes"
            );
        }
    }

    /// A refused file holds blocks of at most the block limit, so one that
    /// expands past it is no flush this archiver wrote. A block at the limit is
    /// read, one byte over ends the read-back, and nothing reaches the DLQ.
    /// The file is moved aside rather than left in the spool to fail again at
    /// every start, and its records are released `Errored`.
    #[tokio::test]
    async fn a_refused_block_past_the_limit_quarantines_the_file() {
        let block: &[u8] = b"{\"id\":0}\n{\"id\":1}\n";
        let cases: [(usize, bool); 3] = [
            (block.len(), true),
            (block.len() - 1, false),
            (block.len() + 1, true),
        ];
        for (limit, read_back) in cases {
            let (settled, entries, left) =
                dead_letter_blocks(&[block], 2, &RecordEnds::new(), limit).await;
            assert_eq!(
                entries.len(),
                if read_back { 2 } else { 0 },
                "limit {limit}"
            );
            assert_eq!(settled.rejected_records, if read_back { 2 } else { 0 });
            assert_eq!(settled.errored_records, if read_back { 0 } else { 2 });
            let expected = if read_back {
                Left::Deleted
            } else {
                Left::Quarantined
            };
            assert_eq!(left, expected, "limit {limit}");
        }
    }

    /// A second write to the same open file must not count another creation.
    #[tokio::test]
    async fn test_writing_to_an_open_file_creates_nothing() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let archive = ArchiveConfig {
            destination: format!("file://{}", dir.path().display()),
            path_template: "{year}/{month}/{day}/{hour}/archive".to_string(),
            ..ArchiveConfig::default()
        };
        let compression = Config::default().compression;
        let staging = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        let storage = create_backend(&archive, &staging).expect("backend");
        let mut writer =
            ArchiveWriter::new(archive, RollingPolicy::default(), compression, storage);

        writer
            .append_block(Bytes::from_static(b"one\n"))
            .await
            .expect("append");
        assert_eq!(writer.take_files_opened(), 1);

        writer
            .append_block(Bytes::from_static(b"two\n"))
            .await
            .expect("append");
        assert_eq!(writer.take_files_opened(), 0);
    }

    /// A field no source carries is otherwise indistinguishable from a tenant
    /// named `default`, so the counter has to move on the router's own output
    /// rather than on a hand-built index list.
    #[test]
    fn test_a_missing_routing_field_moves_routing_fallback_total() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = ArchiverMetrics::register(&manager, "test");

        let fields = vec!["_org_id".to_string()];
        let router = Router::new(RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(fields.clone()),
            default_segment: "default".to_string(),
        });
        let guards: Vec<AtomicU64> = fields.iter().map(|_| AtomicU64::new(0)).collect();

        let carried =
            KafkaMessage::for_test(br#"{"_org_id":"acme"}"#.to_vec(), "default_land", 0, 0);
        let missing =
            KafkaMessage::for_test(br#"{"customer":"acme"}"#.to_vec(), "default_land", 0, 1);

        for message in [&carried, &missing] {
            let outcome = router.route(message).expect("route");
            record_routing_fallbacks(&metrics, &fields, &guards, &outcome.fallback_fields);
        }

        let rendered = manager.render();
        assert!(
            rendered
                .lines()
                .any(|line| line == r#"archiver_routing_fallback_total{field="_org_id"} 1"#),
            "the record carrying _org_id must not count as a fallback:\n{rendered}"
        );
    }

    /// A record for a destination past the 64 that buffer at once flushes the
    /// least recently used buffer, and that eviction is counted once.
    #[test]
    fn an_lru_eviction_moves_hot_buffer_evictions_total() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = ArchiverMetrics::register(&manager, "test");
        let config = Config::default();
        let buffer =
            dfe_archiver_core::buffer::TieredBufferManager::new(buffer_config(&config, GIB));

        let mut evicted = Vec::new();
        for offset in 0..65 {
            let message = KafkaMessage::for_test(b"x".to_vec(), "events", 0, offset);
            evicted.extend(buffer_message(
                &buffer,
                &metrics,
                &format!("dest-{offset}"),
                message,
            ));
        }
        let again = KafkaMessage::for_test(b"x".to_vec(), "events", 0, 65);
        evicted.extend(buffer_message(&buffer, &metrics, "dest-64", again));

        assert_eq!(evicted.len(), 1, "the 65th destination evicts one buffer");
        assert_eq!(evicted[0].destination.as_str(), "dest-0");
        let rendered = manager.render();
        assert!(
            rendered
                .lines()
                .any(|line| line == "archiver_hot_buffer_evictions_total 1"),
            "one eviction, and none for a destination already buffering:\n{rendered}"
        );
    }

    /// Blocks appended between drains can each roll, so the close counter is
    /// drained rather than returned -- returning one dropped the others.
    #[tokio::test]
    async fn test_every_roll_reaches_files_closed_total() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = ArchiverMetrics::register(&manager, "test");

        let dir = tempfile::TempDir::new().expect("temp dir");
        let archive = ArchiveConfig {
            destination: format!("file://{}", dir.path().display()),
            path_template: "{year}/{month}/{day}/{hour}/archive".to_string(),
            ..ArchiveConfig::default()
        };
        let compression = Config::default().compression;
        let staging = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        let storage = create_backend(&archive, &staging).expect("backend");
        // A zero-second interval rolls on every block after the first.
        let policy = RollingPolicy {
            max_size_bytes: 1024 * 1024,
            max_age_secs: 0,
        };
        let mut writer = ArchiveWriter::new(archive, policy, compression, storage);

        for data in [&b"first\n"[..], b"second\n", b"third\n"] {
            writer
                .append_block(Bytes::copy_from_slice(data))
                .await
                .expect("append");
        }
        record_rolls(&metrics, &mut writer, "default_land");

        let rendered = manager.render();
        assert!(
            rendered
                .lines()
                .any(|line| line == "archiver_files_closed_total 2"),
            "files_closed_total dropped a roll:\n{rendered}"
        );
        assert!(
            rendered
                .lines()
                .any(|line| line == r#"archiver_archive_roll_total{trigger="age"} 2"#),
            "archive_roll_total dropped a roll:\n{rendered}"
        );
    }

    /// A new destination is bound at construction, so the reloader reports it
    /// rather than claiming the running archiver picked it up.
    #[test]
    fn test_changed_destination_is_restart_required() {
        let old = Config::default();
        let mut new = old.clone();
        new.archive.destination = "file:///srv/dfe/archive".to_string();

        assert_eq!(restart_required_changes(&old, &new), vec!["archive"]);
    }

    /// The one field the running pipeline re-reads is reported as applied.
    #[test]
    fn test_hot_reloaded_fields_are_not_restart_required() {
        let old = Config::default();
        let mut new = old.clone();
        new.kafka.batch_size = old.kafka.batch_size + 1;

        assert_eq!(
            restart_required_changes(&old, &new),
            Vec::<&'static str>::new()
        );
    }

    /// The consumer is armed at construction, so turning acknowledgements off
    /// on a running archiver changes nothing until it restarts.
    #[test]
    fn test_acknowledgements_are_restart_required() {
        let old = Config::default();
        let mut new = old.clone();
        new.kafka.acknowledgements = scalo::transport::AcknowledgementsConfig::new(false);

        assert_eq!(restart_required_changes(&old, &new), vec!["kafka"]);
    }

    /// Every section the archiver snapshots has to be named.
    #[test]
    fn test_every_startup_bound_section_is_reported() {
        let old = Config::default();
        let mut new = old.clone();
        new.transport = "grpc".to_string();
        new.kafka.topics = vec!["other".to_string()];
        new.grpc.listen = Some("0.0.0.0:7000".to_string());
        new.archive.destination = "file:///srv/dfe/archive".to_string();
        new.buffer.flush_bytes += 1;
        new.routing.mode = "topic".to_string();
        new.compression = Compression::new(Codec::Gzip);
        new.dlq.enabled = !old.dlq.enabled;

        assert_eq!(
            restart_required_changes(&old, &new),
            vec![
                "transport",
                "kafka",
                "grpc",
                "archive",
                "buffer",
                "routing",
                "compression",
                "dlq"
            ]
        );
    }

    /// `kafka.librdkafka_overrides` in the config file reaches the DLQ
    /// producer, the archiver's only producer, so a deployment on a managed
    /// broker can lower its record ceiling to the topic's: an entry the topic
    /// would refuse is screened out before the write.
    #[tokio::test]
    async fn a_librdkafka_override_sets_the_dlq_producers_record_ceiling() {
        // The max.message.bytes Confluent Basic and Standard cap a topic at.
        const BASIC_TOPIC_CEILING: usize = 8_388_608;
        let mut config: Config = scalo::yaml::from_str(
            "kafka:\n  brokers: [\"127.0.0.1:1\"]\n  librdkafka_overrides:\n    \
             message.max.bytes: \"8388608\"\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("config parses");
        config.dlq.mode = DlqMode::KafkaOnly;
        config.dlq.file.enabled = false;
        config.dlq.kafka.enabled = true;
        let dlq = spawn_dlq(&config).expect("dlq");

        // Under the stack's 16 MiB ceiling, over the topic's once base64-encoded.
        let entry = DlqEntry::new(
            "dfe-archiver",
            "storage_write_failed",
            vec![b'x'; BASIC_TOPIC_CEILING],
        );
        let refused = dlq.refusal(&entry);
        assert!(
            matches!(refused, Some(DeadLetterReason::TooLarge { limit, .. }) if limit < BASIC_TOPIC_CEILING),
            "an entry over the topic ceiling reaches the write: {refused:?}"
        );
        dlq.shutdown().await.expect("dlq shutdown");
    }

    /// A dead letter past scalo's 512 KiB payload cap keeps every byte under
    /// the default config, because its offset is committed once the DLQ
    /// confirms it and no copy of the tail is left anywhere else.
    #[tokio::test]
    async fn a_dead_letter_keeps_its_whole_payload_under_the_default_config() {
        let dir = tempfile::TempDir::new().expect("dlq dir");
        let mut config = Config::default();
        config.dlq.file.path = dir.path().to_path_buf();
        let dlq = spawn_dlq(&config).expect("dlq");
        let payload = vec![b'x'; 600 * 1024];

        let screened = dlq.screen([(
            DlqEntry::new("dfe-archiver", "storage_write_failed", payload.clone()),
            (),
        )]);

        assert!(screened.refused.is_empty(), "{:?}", screened.refused);
        assert_eq!(screened.writable.len(), 1, "one entry to write");
        let (entry, ()) = &screened.writable[0];
        assert!(
            !entry.truncated && entry.payload == payload,
            "the DLQ copy is {} of {} bytes, truncated: {}",
            entry.payload.len(),
            payload.len(),
            entry.truncated
        );
        dlq.shutdown().await.expect("dlq shutdown");
    }

    /// Position lag reaches the `kafka_lag` term the composite registers, the
    /// one KEDA scales on, and the direct transport's `None` leaves it alone.
    #[test]
    fn position_lag_drives_the_kafka_lag_scaling_term() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = ArchiverMetrics::register(&manager, "test");
        let scaling = ScalingPressure::new(
            ScalingPressureConfig::default(),
            crate::scaling_components(),
        );
        let kafka_lag = |scaling: &ScalingPressure| {
            scaling
                .snapshot()
                .components
                .into_iter()
                .find(|component| component.name == "kafka_lag")
                .map(|component| component.raw_value)
        };
        assert_eq!(kafka_lag(&scaling), Some(0.0), "the term is registered");

        publish_kafka_lag(Some(50_000), &metrics, &scaling);
        assert_eq!(kafka_lag(&scaling), Some(50_000.0));
        assert!(
            scaling.calculate() > 0.0,
            "the lag moves the composite KEDA reads"
        );
        assert!(
            manager
                .render()
                .lines()
                .any(|line| line == "archiver_kafka_lag 50000"),
            "the gauge reads the same lag:\n{}",
            manager.render()
        );

        publish_kafka_lag(None, &metrics, &scaling);
        assert_eq!(
            kafka_lag(&scaling),
            Some(50_000.0),
            "the direct transport leaves the term alone"
        );
    }

    /// An archiver on `transport` with no broker or sender behind it, archiving
    /// to `dir/archive` with `at_once` writes at a time.
    async fn unconnected(
        dir: &Path,
        transport: &str,
        at_once: usize,
        metrics: &Arc<ArchiverMetrics>,
    ) -> Archiver {
        let mut config = Config {
            transport: transport.to_string(),
            ..Config::default()
        };
        config.kafka.brokers = vec!["127.0.0.1:1".to_string()];
        config.kafka.topics = vec!["events".to_string()];
        config.grpc.listen = Some("127.0.0.1:0".to_string());
        config.archive.destination = format!("file://{}", dir.join("archive").display());
        config.archive.max_concurrent_writes = at_once;
        config.buffer.spool_dir = dir.join("spool").display().to_string();
        // A temporary directory can hold less than the default asks for.
        config.buffer.min_free_spool_bytes = Some(0);
        config.dlq.enabled = false;
        // Reservations only, so the host's memory use adds nothing to the composite.
        let guard = Arc::new(MemoryGuard::with_usage_source(
            MemoryGuardConfig::default(),
            UsageSource::Reservations,
        ));
        Archiver::new(
            SharedConfig::new(config),
            Arc::clone(metrics),
            guard,
            None,
            None,
        )
        .await
        .expect("archiver")
    }

    /// The unlabelled counter `name`, 0 before its first increment.
    fn total(manager: &scalo::metrics::MetricsManager, name: &str) -> u64 {
        let prefix = format!("archiver_{name} ");
        manager
            .render()
            .lines()
            .find_map(|line| line.strip_prefix(&prefix)?.parse().ok())
            .unwrap_or(0)
    }

    /// One record for each of `count` destinations, as a batch each.
    fn a_batch_each(archiver: &Archiver, count: i64) -> Vec<StagedBatch> {
        for offset in 0..count {
            let record = KafkaMessage::for_test(b"{}".to_vec(), "events", 0, offset);
            let flushed = archiver.buffer.push(&format!("dest-{offset}"), record);
            assert!(flushed.is_empty(), "one record flushed its buffer");
        }
        archiver.buffer.flush_all()
    }

    /// Writes that fail one after another at shutdown share one deadline, and
    /// every record they held is released uncommitted.
    #[tokio::test]
    async fn writes_still_failing_at_shutdown_give_up_at_one_deadline() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let dir = tempfile::TempDir::new().expect("temp dir");
        let archiver = unconnected(dir.path(), TRANSPORT_KAFKA, 2, &metrics).await;
        std::fs::write(dir.path().join("archive"), b"").expect("block the archive directory");
        let batches = a_batch_each(&archiver, 7);

        tokio::time::pause();
        let started = tokio::time::Instant::now();
        archiver.shutdown();
        archiver.write_staged(batches).await;
        let took = started.elapsed();
        assert!(
            took >= DRAIN_WRITE_RETRY_LIMIT
                && took < DRAIN_WRITE_RETRY_LIMIT + Duration::from_secs(1),
            "seven batches, two at a time, gave up after {took:?}"
        );
        assert_eq!(archiver.withheld.load(Ordering::Relaxed), 7);
        assert!(
            !manager
                .render()
                .contains("archiver_messages_archived_total 7"),
            "a withheld record was released as archived"
        );
    }

    /// Commits have no limit until a stop, and share one after it.
    #[tokio::test]
    async fn commits_after_a_stop_share_one_limit() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let dir = tempfile::TempDir::new().expect("temp dir");
        let archiver = unconnected(dir.path(), TRANSPORT_KAFKA, 1, &metrics).await;

        tokio::time::pause();
        let slow = tokio::time::sleep(DRAIN_COMMIT_LIMIT * 4);
        assert_eq!(archiver.within_commit_limit(slow).await, Some(()));

        archiver.shutdown();
        let stopped = tokio::time::Instant::now();
        let answered = tokio::time::sleep(DRAIN_COMMIT_LIMIT / 2);
        assert_eq!(
            archiver.within_commit_limit(answered).await,
            Some(()),
            "a commit the broker answers after the stop was given up"
        );
        for _ in 0..3 {
            let unanswered = std::future::pending::<()>();
            let waited = tokio::time::timeout(
                DRAIN_COMMIT_LIMIT * 12,
                archiver.within_commit_limit(unanswered),
            );
            assert_eq!(waited.await, Ok(None), "a commit held the stop");
        }
        let took = stopped.elapsed();
        assert!(
            took >= DRAIN_COMMIT_LIMIT && took < DRAIN_COMMIT_LIMIT + Duration::from_secs(1),
            "the commits held the stop for {took:?}"
        );
    }

    /// The memory cap counts a pushed record's key until the record is routed,
    /// and nothing keeps the key past there. A Kafka topic is shared by its
    /// records, so it is neither counted nor taken off them.
    #[tokio::test]
    async fn the_cap_counts_each_records_key() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let key = "k".repeat(100);
        for (transport, key_bytes, kept) in [
            (TRANSPORT_GRPC, 300, ""),
            (TRANSPORT_KAFKA, 0, key.as_str()),
        ] {
            let dir = tempfile::TempDir::new().expect("temp dir");
            let archiver = unconnected(dir.path(), transport, 1, &metrics).await;
            let messages: Vec<KafkaMessage> = (0..3)
                .map(|offset| KafkaMessage::for_test(b"{}".to_vec(), &key, 0, offset))
                .collect();
            let payloads = received_bytes(&messages);
            let guard = &archiver.memory_guard;

            assert_eq!(archiver.lease(&messages), key_bytes, "{transport}");
            assert_eq!(guard.reserved_bytes(), payloads + key_bytes, "{transport}");
            guard.release(payloads + key_bytes);

            archiver.process_messages(messages).await;
            assert_eq!(guard.reserved_bytes(), payloads, "{transport}: once routed");
            let held = archiver.buffer.flush_all();
            assert_eq!(held.len(), 1, "{transport}");
            assert_eq!(held[0].offsets.len(), 3, "{transport}");
            assert!(
                held[0].offsets.iter().all(|token| &*token.topic == kept),
                "{transport}: {:?}",
                held[0].offsets
            );
        }
    }

    /// A topic too long to name a folder is counted for each record, one that
    /// routing can't read included, and a record with no topic isn't.
    #[tokio::test]
    async fn a_topic_left_out_of_the_path_moves_routing_topic_fallback_total() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let dir = tempfile::TempDir::new().expect("temp dir");
        let archiver = unconnected(dir.path(), TRANSPORT_GRPC, 1, &metrics).await;
        let long = "t".repeat(1000);
        let long = long.as_str();
        let messages: Vec<KafkaMessage> =
            [("events", "{}"), ("", "{}"), (long, "{}"), (long, "text")]
                .into_iter()
                .zip(0..)
                .map(|((topic, payload), offset)| {
                    KafkaMessage::for_test(payload.as_bytes().to_vec(), topic, 0, offset)
                })
                .collect();

        archiver.route_batch(messages);
        assert_eq!(total(&manager, "routing_errors_total"), 1);
        assert_eq!(total(&manager, "routing_topic_fallback_total"), 2);
    }

    /// A receive that never returns, as from a spool whose disk has stalled,
    /// holds the drain for its idle limit and no longer.
    #[tokio::test]
    async fn a_receive_that_stalls_holds_the_drain_for_its_idle_limit() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let dir = tempfile::TempDir::new().expect("temp dir");
        let archiver = unconnected(dir.path(), TRANSPORT_GRPC, 1, &metrics).await;

        tokio::time::pause();
        let started = tokio::time::Instant::now();
        let drained = tokio::time::timeout(
            DRAIN_IDLE_LIMIT * 12,
            archiver.drain_source(std::future::pending::<Result<ReceivedBatch>>),
        )
        .await;
        assert_eq!(drained, Ok(0), "the drain never gave up");
        let took = started.elapsed();
        assert!(
            took < DRAIN_IDLE_LIMIT + Duration::from_secs(1),
            "the drain gave up after {took:?}"
        );
    }

    /// With the DLQ off nothing else would hold a refused batch, so its write
    /// is retried until shutdown and its record released uncommitted.
    #[tokio::test]
    async fn a_refused_write_is_held_with_the_dlq_off() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let dir = tempfile::TempDir::new().expect("temp dir");
        let mut archiver = unconnected(dir.path(), TRANSPORT_KAFKA, 2, &metrics).await;
        // On an object store only a refusal says the sink is down.
        archiver.startup_config.archive.destination = "s3://bucket/archive".to_string();
        // Past the 255 bytes a file name may take.
        let record = KafkaMessage::for_test(b"{}".to_vec(), "events", 0, 0);
        assert!(archiver.buffer.push(&"d".repeat(300), record).is_empty());

        tokio::time::pause();
        let mut writing = std::pin::pin!(archiver.write_staged(archiver.buffer.flush_all()));
        let held = tokio::time::timeout(Duration::from_secs(600), &mut writing).await;
        assert!(held.is_err(), "the write is still held");
        assert!(total(&manager, "archive_errors_total") > 1, "it is retried");
        assert!(archiver.sink.is_open(), "the sink reads down meanwhile");
        archiver.shutdown();
        writing.await;
        assert_eq!(archiver.withheld.load(Ordering::Relaxed), 1);
        assert!(
            !manager.render().lines().any(|line| {
                line.starts_with("archiver_messages_dropped_total") && !line.ends_with(" 0")
            }),
            "a held record was counted dropped"
        );
    }

    /// A write held on a full disk waits for the room that finished uploads
    /// make, so their records are released while it retries.
    #[tokio::test]
    async fn a_finished_upload_is_released_while_a_write_retries() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let dir = tempfile::TempDir::new().expect("temp dir");
        let archiver = unconnected(dir.path(), TRANSPORT_KAFKA, 2, &metrics).await;
        std::fs::write(dir.path().join("archive"), b"").expect("block the archive directory");
        archiver.uploads.spawn(async {
            super::Settled {
                delivered_records: 3,
                ..super::Settled::default()
            }
        });

        let failing = archiver.write_staged(a_batch_each(&archiver, 1));
        assert!(
            tokio::time::timeout(Duration::from_secs(1), failing)
                .await
                .is_err(),
            "the write is still held"
        );
        let rendered = manager.render();
        assert!(
            rendered
                .lines()
                .any(|line| line == "archiver_messages_archived_total 3"),
            "the finished upload was not released:\n{rendered}"
        );
    }

    /// A consumer that receives nothing, paused or idle, still releases an
    /// upload as it ends, not at the next flush tick a minute away.
    #[tokio::test]
    async fn a_finished_upload_is_released_while_nothing_arrives() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let dir = tempfile::TempDir::new().expect("temp dir");
        let archiver = unconnected(dir.path(), TRANSPORT_KAFKA, 2, &metrics).await;
        archiver.uploads.spawn(async {
            super::Settled {
                delivered_records: 3,
                ..super::Settled::default()
            }
        });

        let running = tokio::time::timeout(Duration::from_secs(5), archiver.run()).await;
        assert!(running.is_err(), "the loop ended: {running:?}");
        let rendered = manager.render();
        assert!(
            rendered
                .lines()
                .any(|line| line == "archiver_messages_archived_total 3"),
            "the finished upload was not released:\n{rendered}"
        );
    }

    /// `archive.max_concurrent_writes` bounds the writes of one round and the
    /// closes of one round.
    #[tokio::test]
    async fn max_concurrent_writes_bounds_writes_and_closes() {
        const LONG_ENOUGH: Duration = Duration::from_millis(500);
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let closed = || total(&manager, "files_closed_total");
        let dir = tempfile::TempDir::new().expect("temp dir");
        let archiver = unconnected(dir.path(), TRANSPORT_KAFKA, 2, &metrics).await;

        // A write opens its destination's writer, and a failing one keeps its
        // place in the round.
        let archive = dir.path().join("archive");
        std::fs::write(&archive, b"").expect("block the archive directory");
        let failing = archiver.write_staged(a_batch_each(&archiver, 5));
        assert!(tokio::time::timeout(LONG_ENOUGH, failing).await.is_err());
        assert_eq!(archiver.writers.lock().len(), 2, "writes at once");

        std::fs::remove_file(&archive).expect("unblock the archive directory");
        archiver.write_staged(a_batch_each(&archiver, 5)).await;
        assert_eq!(archiver.writers.lock().len(), 5);

        // The two least recently used close first, and locked they keep their places.
        let oldest: Vec<SharedWriter> = {
            let writers = archiver.writers.lock();
            writers
                .iter()
                .rev()
                .take(2)
                .map(|(_, writer)| Arc::clone(writer))
                .collect()
        };
        let mut locked = Vec::new();
        for writer in &oldest {
            locked.push(writer.lock().await);
        }
        let closing = archiver.close_all_writers();
        tokio::pin!(closing);
        assert!(
            tokio::time::timeout(LONG_ENOUGH, &mut closing)
                .await
                .is_err()
        );
        assert_eq!(closed(), 0, "a third close began beside two in progress");
        drop(locked);
        closing.await;
        assert_eq!(closed(), 5);
    }

    /// With `archive.max_writers` open, a write for another destination opens
    /// no file until the least recently used one has closed, and a second
    /// batch for that destination shares its file.
    #[tokio::test]
    async fn a_new_destination_opens_no_file_until_the_evicted_one_closes() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let dir = tempfile::TempDir::new().expect("temp dir");
        let archiver = unconnected(dir.path(), TRANSPORT_GRPC, 4, &metrics).await;
        let cap = NonZeroUsize::new(2).expect("above zero");
        archiver.writers.lock().resize(cap);
        archiver.write_staged(a_batch_each(&archiver, 2)).await;
        let oldest = {
            let writers = archiver.writers.lock();
            let (_, writer) = writers.peek_lru().expect("two writers are open");
            Arc::clone(writer)
        };

        let mut batches = Vec::new();
        for offset in 2..4 {
            let record = KafkaMessage::for_test(b"{}".to_vec(), "events", 0, offset);
            assert!(archiver.buffer.push("dest-new", record).is_empty());
            batches.extend(archiver.buffer.flush_all());
        }
        let held = oldest.lock().await;
        let writing = archiver.write_staged(batches);
        tokio::pin!(writing);
        assert!(
            tokio::time::timeout(Duration::from_millis(500), &mut writing)
                .await
                .is_err()
        );
        assert_eq!(total(&manager, "files_created_total"), 2);
        drop(held);
        writing.await;

        assert_eq!(total(&manager, "files_created_total"), 3);
        assert_eq!(total(&manager, "files_closed_total"), 1);
        assert_eq!(total(&manager, "writer_evictions_total"), 1);
        assert_eq!(archiver.writers.lock().len(), 2);
    }

    /// A file that fails to close as every file closes is counted, and its
    /// records are settled to be read again.
    #[tokio::test]
    async fn a_close_that_fails_at_shutdown_is_counted() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let dir = tempfile::TempDir::new().expect("temp dir");
        let archiver = unconnected(dir.path(), TRANSPORT_KAFKA, 2, &metrics).await;
        archiver.write_staged(a_batch_each(&archiver, 1)).await;
        std::fs::remove_dir_all(dir.path().join("archive")).expect("lose the open file");

        let settled = archiver.close_all_writers().await;

        assert_eq!(settled.errored_records, 1);
        let rendered = manager.render();
        assert!(
            rendered
                .lines()
                .any(|line| line == "archiver_archive_errors_total 1"),
            "the failed close was not counted:\n{rendered}"
        );
    }

    #[tokio::test]
    async fn a_guard_near_its_limit_serves_full_scaling_pressure() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
        let dir = tempfile::TempDir::new().expect("temp dir");
        let archiver = unconnected(dir.path(), TRANSPORT_KAFKA, 64, &metrics).await;
        let guard = &archiver.memory_guard;

        guard.add_bytes(guard.limit_bytes() / 10 * 9);
        archiver.refresh_gauges();

        let served = archiver.scaling.calculate();
        assert!((served - 100.0).abs() < f64::EPSILON, "served {served}");
    }

    /// The `buffer_depth` term is the largest of held records, staged bytes and
    /// waiting uploads over their caps, full where the inbound brake pauses
    /// intake.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_buffer_depth_term_reads_what_the_inbound_brake_counts() {
        let manager = scalo::metrics::MetricsManager::with_config(
            scalo::metrics::MetricsConfig::offline("archiver"),
        );
        let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));

        for transport in [TRANSPORT_KAFKA, TRANSPORT_GRPC] {
            let dir = tempfile::TempDir::new().expect("temp dir");
            let archiver = unconnected(dir.path(), transport, 64, &metrics).await;
            let pause_above = scalo::SelfRegulationConfig::default().pause_above;
            #[expect(
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss,
                reason = "a fraction of a cap is a count between zero and the cap"
            )]
            let paused_at = |cap: u64| (cap as f64 * pause_above) as u64;
            let records = paused_at(archiver.intake_caps.held_records);
            let bytes = paused_at(archiver.intake_caps.staged_bytes);
            let uploads = paused_at(archiver.intake_caps.waiting_uploads);
            // A direct listener holds no offsets, so it never counts held records.
            let rows = if transport == TRANSPORT_KAFKA {
                vec![
                    (0, bytes, 0, 30.0),
                    (records / 2, 0, 0, 15.0),
                    (records, 0, 0, 30.0),
                    (records / 2, bytes, 0, 30.0),
                    (records / 2, 0, uploads, 30.0),
                ]
            } else {
                vec![
                    (0, bytes / 2, 0, 15.0),
                    (0, bytes, 0, 30.0),
                    (0, bytes / 2, uploads, 30.0),
                ]
            };

            let staged = archiver.staging.bytes();
            for (held, staged_bytes, waiting, points) in rows {
                archiver.held_records.store(held, Ordering::Relaxed);
                staged.store(staged_bytes, Ordering::Relaxed);
                archiver.waiting_uploads.store(waiting, Ordering::Relaxed);
                archiver.refresh_gauges();
                let composite = archiver.scaling.calculate();
                assert!(
                    (composite - points).abs() < 0.5,
                    "{transport} holding {held} records, {staged_bytes} bytes and {waiting} uploads: \
                     the composite reads {composite}"
                );
            }
        }
    }
}
