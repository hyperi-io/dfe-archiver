// Project:   dfe-archiver
// File:      crates/archiver/src/metrics.rs
// Purpose:   Prometheus metrics using scalo metric groups
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

use dfe_archiver_io::SpoolStats;
use scalo::metrics::groups::{AppMetrics, BufferMetrics, ConsumerMetrics, SinkMetrics};
use scalo::metrics::{
    self, FlushTrigger, MetricsManager, ServiceMetrics, TransportKind, counter, gauge, histogram,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

/// Why records were dropped: the `reason` label of `messages_dropped_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    /// No DLQ backend can hold their dead letter.
    DlqTooLarge,
    /// Nested past the parse depth, with no DLQ to take them.
    TooDeep,
    /// Written nowhere, on a source that cannot deliver them again.
    Unreplayable,
}

impl DropReason {
    /// Every reason, each pre-registered at zero so a dashboard sees the set.
    pub const ALL: [Self; 3] = [Self::DlqTooLarge, Self::TooDeep, Self::Unreplayable];

    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DlqTooLarge => "dlq_too_large",
            Self::TooDeep => "too_deep",
            Self::Unreplayable => "unreplayable",
        }
    }
}

/// Why a staged file was moved aside: the `reason` label of
/// `staged_files_quarantined_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineReason {
    /// Its local copy could not be read back for its upload.
    Unreadable,
    /// Left open by a process that stopped before completing it.
    Incomplete,
    /// Its manifest could not be read, so where it belongs is unknown.
    Corrupt,
    /// No backend of this destination can take it.
    NoStore,
}

impl QuarantineReason {
    /// Every reason, each pre-registered at zero.
    pub const ALL: [Self; 4] = [
        Self::Unreadable,
        Self::Incomplete,
        Self::Corrupt,
        Self::NoStore,
    ];

    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unreadable => "unreadable",
            Self::Incomplete => "incomplete",
            Self::Corrupt => "corrupt",
            Self::NoStore => "no_store",
        }
    }
}

/// Why a staged file found at startup was removed: the `reason` label of
/// `staged_files_removed_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemovalReason {
    /// The source delivers its records again, because their offsets were never
    /// committed.
    Replayed,
}

impl RemovalReason {
    /// Every reason, each pre-registered at zero.
    pub const ALL: [Self; 1] = [Self::Replayed];

    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Replayed => "replayed",
        }
    }
}

/// Archiver metrics -- combines scalo metric groups with
/// archiver-specific counters/gauges/histograms.
///
/// Layer 1: `ServiceMetrics` (platform `dfe_*` metrics)
/// Layer 2: Group structs (`AppMetrics`, `BufferMetrics`, `ConsumerMetrics`,
///          `SinkMetrics`)
/// Layer 3: Archiver-specific metrics (compression, archive roll, etc.)
pub struct ArchiverMetrics {
    /// Standard platform metrics (None in tests without a metrics exporter)
    dfe: Option<ServiceMetrics>,
    /// Pipeline readiness flag (shared with `MetricsManager` readiness check)
    ready: Arc<AtomicBool>,

    // Layer 2: Metric groups from scalo
    pub app: Option<AppMetrics>,
    pub buffer: Option<BufferMetrics>,
    pub consumer: Option<ConsumerMetrics>,
    pub sink: Option<SinkMetrics>,

    // Events-per-second tracking, under a parking_lot::Mutex, which never poisons.
    eps_counter: AtomicU64,
    eps_last_update: parking_lot::Mutex<Instant>,
}

impl Default for ArchiverMetrics {
    fn default() -> Self {
        Self {
            dfe: None,
            ready: Arc::new(AtomicBool::new(false)),
            app: None,
            buffer: None,
            consumer: None,
            sink: None,
            eps_counter: AtomicU64::new(0),
            eps_last_update: parking_lot::Mutex::new(Instant::now()),
        }
    }
}

impl ArchiverMetrics {
    /// Register all archiver metrics on the given manager.
    ///
    /// Uses a single `MetricsManager` for both metric registration and the
    /// HTTP server. Combines scalo metric groups with archiver-specific metrics.
    pub fn register(manager: &MetricsManager, commit: &str) -> Self {
        // Layer 2: Metric groups (namespace-prefixed by the MetricsManager)
        let app = AppMetrics::new(manager, env!("CARGO_PKG_VERSION"), commit);
        let buffer = BufferMetrics::new(manager);
        let consumer = ConsumerMetrics::new(manager);
        let sink = SinkMetrics::new(manager);

        // Layer 3: Archiver-specific metrics
        let _ = manager.counter(
            "messages_received_total",
            "Total messages received from Kafka",
        );
        Self::register_delivery(manager);
        Self::register_intake_spool(manager);
        let _ = manager.counter("messages_dlq_total", "Total messages sent to DLQ");
        let _ = manager.counter("files_created_total", "Total archive files created");
        let _ = manager.counter("files_closed_total", "Total archive files closed (rolled)");
        let _ = manager.counter("flush_operations_total", "Total flush operations");
        let _ = manager.counter("archive_errors_total", "Total archive errors");

        let _ = manager.gauge(
            "kafka_lag",
            "Kafka records past this pod's read position (sum across assigned partitions)",
        );
        let _ = manager.gauge("hot_buffers_active", "Number of active hot buffers");
        let _ = manager.gauge("hot_buffers_bytes", "Total bytes in hot buffers");

        let _ = manager.histogram("batch_size_bytes", "Archive batch size in bytes");
        let _ = manager.histogram("flush_duration_seconds", "Time to flush buffer to storage");

        let _ = manager.counter(
            "bytes_compressed_total",
            "Total bytes written (post-compression)",
        );
        let _ = manager.counter(
            "routing_errors_total",
            "Routing failures (fell back to topic)",
        );
        let _ = manager.counter(
            "hot_buffer_evictions_total",
            "Hot buffers flushed early because a record for another destination needed their slot",
        );
        let _ = manager.gauge(
            "compression_ratio",
            "Running compression ratio (compressed/uncompressed)",
        );
        let _ = manager.gauge("unique_destinations", "Current distinct destination count");
        let _ = manager.gauge(
            "pipeline_last_batch_timestamp_seconds",
            "Unix timestamp of last completed batch",
        );
        let _ = manager.histogram(
            "compression_duration_seconds",
            "Time to compress a buffer flush",
        );
        let _ = manager.histogram(
            "archive_file_size_bytes",
            "Final compressed archive file sizes at roll time",
        );

        let _ = manager.gauge(
            "events_per_second",
            "Pipeline throughput: events processed per second",
        );

        let _ = manager.counter_with_labels(
            "archive_roll_total",
            "Archive file roll events by trigger",
            &["trigger"],
            "custom",
        );
        let _ = manager.counter("kafka_commit_errors_total", "Failed Kafka offset commits");
        let _ = manager.counter_with_labels(
            "routing_fallback_total",
            "Expression-routing fields absent from a record, by field path",
            &["field"],
            "custom",
        );
        let _ = manager.counter(
            "routing_topic_fallback_total",
            "Records whose topic is too long to name a folder, archived under a path without it",
        );
        let _ = manager.counter(
            "writer_evictions_total",
            "Archive writers evicted from the max_writers LRU and closed",
        );
        // In the manifest through ServiceMetrics, which names its labels.
        metrics::describe_gauge!(
            "pipeline_delivery_guarantee",
            "1 for the delivery guarantee in force, by guarantee and reason"
        );

        let dfe = ServiceMetrics::register(manager);

        Self {
            dfe: Some(dfe),
            ready: Arc::new(AtomicBool::new(false)),
            app: Some(app),
            buffer: Some(buffer),
            consumer: Some(consumer),
            sink: Some(sink),
            eps_counter: AtomicU64::new(0),
            eps_last_update: parking_lot::Mutex::new(Instant::now()),
        }
    }

    /// Register what the direct transport's intake spool holds and has done.
    fn register_intake_spool(manager: &MetricsManager) {
        for (name, description) in [
            ("intake_spool_bytes", "Bytes the intake spool holds on disk"),
            (
                "intake_spool_backlog_bytes",
                "The part of intake_spool_bytes a previous process left and this one has not yet replayed",
            ),
            (
                "intake_spool_records",
                "Records the intake spool holds until their archive files complete, those not yet replayed left out",
            ),
            (
                "intake_spool_oldest_seconds",
                "Age of the oldest block in the intake spool with a record not archived, the backlog's included",
            ),
            (
                "intake_spool_set_aside",
                "Damaged parts of the intake spool set aside and still on its volume, which can hold answered records. A damaged entry length sets aside the rest of its segment, up to about 4 MiB",
            ),
            (
                "intake_spool_cut_tails",
                "Last blocks that were not whole at a start, kept on the spool's volume. A write a kill or a power loss cut short looks like this, and so does disk damage to an answered last block",
            ),
        ] {
            let _ = manager.gauge(name, description);
        }
        for (name, description) in [
            (
                "intake_spool_replayed_total",
                "Records a previous process left in the intake spool, archived by this one",
            ),
            (
                "intake_spool_refused_total",
                "Pushed records refused because the intake spool could not keep them, for the sender to retry",
            ),
            (
                "intake_spool_missing_total",
                "Records known missing from the intake spool, from a gap between two replayed blocks, so a lower bound",
            ),
        ] {
            let _ = manager.counter(name, description);
        }
    }

    /// Register how records end: written, confirmed or dropped, and the uploads
    /// still between written and confirmed.
    fn register_delivery(manager: &MetricsManager) {
        let _ = manager.counter(
            "messages_archived_total",
            "Records in archive files the store confirmed",
        );
        let _ = manager.counter(
            "messages_written_total",
            "Records written into an open archive file, before the store confirms it",
        );
        let _ = manager.counter_with_labels(
            "messages_dropped_total",
            "Records dropped for good, by reason: too large for every DLQ backend, nested too deep, or written nowhere on a source that cannot deliver them again",
            &["reason"],
            "custom",
        );
        for reason in DropReason::ALL {
            counter!("messages_dropped_total", "reason" => reason.as_str()).increment(0);
        }
        let _ = manager.gauge(
            "uploads_pending",
            "Archive files staged locally and not yet confirmed by the store",
        );
        let _ = manager.gauge(
            "staged_bytes",
            "Disk taken by archive files staged locally and not yet uploaded, and their manifests",
        );
        let _ = manager.counter(
            "staged_files_recovered_total",
            "Complete staged files a previous process left, uploaded by this one",
        );
        let _ = manager.counter_with_labels(
            "staged_files_quarantined_total",
            "Staged files moved to the quarantine directory instead of uploaded, by reason",
            &["reason"],
            "custom",
        );
        for reason in QuarantineReason::ALL {
            counter!("staged_files_quarantined_total", "reason" => reason.as_str()).increment(0);
        }
        let _ = manager.counter(
            "staged_files_quarantine_full_total",
            "Staged files the quarantine directory could not take, left in staging and tried again at each start",
        );
        let _ = manager.counter_with_labels(
            "staged_files_removed_total",
            "Staged files a previous process left, removed at startup, by reason",
            &["reason"],
            "custom",
        );
        for reason in RemovalReason::ALL {
            counter!("staged_files_removed_total", "reason" => reason.as_str()).increment(0);
        }
    }

    // -- Layer 1: ServiceMetrics pass-throughs ------------------------

    /// Record messages received (dual-emit: archiver + `ServiceMetrics`)
    ///
    /// Also feeds the EPS rate calculator. `records_received_total` is counted
    /// through `ServiceMetrics` alone: the app group's handle names the same
    /// series.
    pub fn record_received(&self, count: u64) {
        counter!("messages_received_total").increment(count);
        self.eps_counter.fetch_add(count, Ordering::Relaxed);
        if let Some(ref dfe) = self.dfe {
            dfe.records_received(count);
        }
    }

    /// Set the events-per-second gauge from the records received since it was
    /// last set, at most once a second. A call that receives nothing for a
    /// second or more reads 0.
    pub fn update_eps(&self) {
        let mut last = self.eps_last_update.lock();
        let elapsed = last.elapsed().as_secs_f64();
        if elapsed < 1.0 {
            return;
        }
        let count = self.eps_counter.swap(0, Ordering::Relaxed);
        gauge!("events_per_second").set(count as f64 / elapsed);
        *last = Instant::now();
    }

    /// Record records whose archive file the store confirmed (dual-emit:
    /// archiver + `ServiceMetrics`). Counted at confirmation, not when the
    /// record is written into an open file that may never land.
    pub fn record_archived(&self, count: u64) {
        counter!("messages_archived_total").increment(count);
        if let Some(ref app) = self.app {
            app.record_processed(count);
        }
        if let Some(ref dfe) = self.dfe {
            dfe.records_delivered(count);
        }
    }

    /// Record records written into an open archive file.
    pub fn record_written(&self, count: u64) {
        counter!("messages_written_total").increment(count);
    }

    /// Record messages sent to DLQ
    pub fn record_dlq(&self, count: u64) {
        counter!("messages_dlq_total").increment(count);
        if let Some(ref dfe) = self.dfe {
            dfe.records_dlq(count);
        }
    }

    /// Record records dropped for good, and why.
    pub fn record_dropped(&self, count: u64, reason: DropReason) {
        counter!("messages_dropped_total", "reason" => reason.as_str()).increment(count);
    }

    /// Record staged files a previous process left, queued for upload.
    pub fn record_staged_recovered(&self, count: u64) {
        counter!("staged_files_recovered_total").increment(count);
    }

    /// Record staged files moved to quarantine, and why.
    pub fn record_staged_quarantined(&self, count: u64, reason: QuarantineReason) {
        counter!("staged_files_quarantined_total", "reason" => reason.as_str()).increment(count);
    }

    /// Record staged files removed at startup, and why.
    pub fn record_staged_removed(&self, count: u64, reason: RemovalReason) {
        counter!("staged_files_removed_total", "reason" => reason.as_str()).increment(count);
    }

    /// Count one staged file waiting for its upload.
    pub fn upload_started(&self) {
        gauge!("uploads_pending").increment(1.0);
    }

    /// Count one upload as ended.
    pub fn upload_ended(&self) {
        gauge!("uploads_pending").decrement(1.0);
    }

    /// Publish the bytes of staged files not yet uploaded.
    pub fn set_staged_bytes(&self, staged_bytes: u64) {
        gauge!("staged_bytes").set(staged_bytes as f64);
    }

    /// Publish what the intake spool holds and has done.
    pub fn set_intake_spool(&self, spool: SpoolStats) {
        gauge!("intake_spool_bytes").set(spool.bytes as f64);
        gauge!("intake_spool_backlog_bytes").set(spool.backlog_bytes as f64);
        gauge!("intake_spool_records").set(spool.records as f64);
        gauge!("intake_spool_oldest_seconds").set(spool.oldest_secs as f64);
        gauge!("intake_spool_set_aside").set(spool.set_aside as f64);
        gauge!("intake_spool_cut_tails").set(spool.cut_tails as f64);
        counter!("intake_spool_replayed_total").absolute(spool.replayed);
        counter!("intake_spool_refused_total").absolute(spool.refused);
        counter!("intake_spool_missing_total").absolute(spool.missing);
    }

    // -- Layer 3: Archiver-specific -----------------------------------

    /// Record archive files created.
    ///
    /// Takes a count because the writer reports the files it opened since the
    /// last drain, which spans the roll inside a single write.
    pub fn record_files_created(&self, count: u64) {
        counter!("files_created_total").increment(count);
    }

    /// Record file closed (rolled) with final compressed size
    pub fn record_file_closed(&self, compressed_bytes: u64) {
        counter!("files_closed_total").increment(1);
        histogram!("archive_file_size_bytes").record(compressed_bytes as f64);
    }

    /// Record archive roll with trigger reason
    pub fn record_archive_roll(&self, trigger: &str) {
        counter!("archive_roll_total", "trigger" => trigger.to_string()).increment(1);
    }

    /// Record an LRU eviction of a per-destination archive writer.
    /// Increments a counter so operators can correlate sudden bumps with
    /// `unique_destinations` saturating the configured `max_writers` cap.
    pub fn record_writer_eviction(&self) {
        counter!("writer_evictions_total").increment(1);
    }

    /// Record bytes written (uncompressed input to writer), in the app group's
    /// `bytes_written_total`.
    pub fn record_bytes_written(&self, bytes: u64) {
        if let Some(ref app) = self.app {
            app.record_bytes_written(bytes);
        }
    }

    /// Record bytes after compression
    pub fn record_bytes_compressed(&self, compressed: u64, uncompressed: u64) {
        counter!("bytes_compressed_total").increment(compressed);
        if uncompressed > 0 {
            gauge!("compression_ratio").set(compressed as f64 / uncompressed as f64);
        }
    }

    /// Record compression duration
    pub fn record_compression_duration(&self, duration_secs: f64) {
        histogram!("compression_duration_seconds").record(duration_secs);
    }

    /// Update Kafka lag: records past this pod's read position.
    pub fn set_kafka_lag(&self, lag: u64) {
        gauge!("kafka_lag").set(lag as f64);
    }

    /// Record the delivery guarantee in force, under the metric name and
    /// labels scalo's pipeline builder uses for the pipelines it runs.
    pub fn set_delivery_guarantee(&self, guarantee: &'static str, reason: &'static str) {
        gauge!("pipeline_delivery_guarantee", "guarantee" => guarantee, "reason" => reason)
            .set(1.0);
    }

    /// Record flush operation with duration and trigger
    pub fn record_flush(&self, duration_secs: f64, trigger: FlushTrigger) {
        counter!("flush_operations_total").increment(1);
        histogram!("flush_duration_seconds").record(duration_secs);
        if let Some(ref buffer) = self.buffer {
            buffer.record_flush(duration_secs, trigger);
        }
        if let Some(ref dfe) = self.dfe {
            dfe.transport_send_duration("storage", duration_secs);
        }
    }

    /// Record archive error
    pub fn record_error(&self) {
        counter!("archive_errors_total").increment(1);
        if let Some(ref app) = self.app {
            app.record_error(1);
        }
    }

    /// Record a storage-write error attributed to a backend (s3/gcs/azure/minio/file).
    ///
    /// Emits the per-backend sink error counter + the platform transport-error
    /// counter. Does NOT touch `archive_errors_total` -- the write
    /// path pairs this with `record_error()`, which owns that total, so the two
    /// never double-count.
    pub fn record_sink_error(&self, backend: &str) {
        if let Some(ref sink) = self.sink {
            sink.record_error(backend);
        }
        if let Some(ref dfe) = self.dfe {
            dfe.transport_send_errors(TransportKind::Http, 1);
        }
    }

    /// Record storage write duration with backend label
    pub fn record_sink_duration(&self, backend: &str, duration_secs: f64) {
        if let Some(ref sink) = self.sink {
            sink.record_duration(backend, duration_secs);
        }
    }

    /// Publish the hot buffers: how many, and the bytes and records they hold.
    pub fn set_hot_buffer_stats(&self, buffers: usize, bytes: usize, records: usize) {
        gauge!("hot_buffers_active").set(buffers as f64);
        gauge!("hot_buffers_bytes").set(bytes as f64);
        if let Some(ref buffer) = self.buffer {
            buffer.set_buffer(bytes, records);
        }
    }

    /// Record batch size for histogram
    pub fn record_batch_size(&self, bytes: u64) {
        histogram!("batch_size_bytes").record(bytes as f64);
    }

    /// Record Kafka recv duration
    pub fn record_recv_duration(&self, duration_secs: f64) {
        if let Some(ref consumer) = self.consumer {
            consumer.record_poll_duration(duration_secs);
        }
    }

    /// Record Kafka offset commit
    pub fn record_commit(&self, count: u64) {
        if let Some(ref consumer) = self.consumer {
            consumer.record_offsets_committed(count);
        }
    }

    /// Record Kafka commit error
    pub fn record_commit_error(&self) {
        counter!("kafka_commit_errors_total").increment(1);
    }

    /// Record routing error
    pub fn record_routing_error(&self) {
        counter!("routing_errors_total").increment(1);
    }

    /// Record an expression-routing field a record did not carry.
    ///
    /// Read as a ratio against `messages_received_total`: a sustained 1 is a
    /// field name no source sets, not a tenant named after `default_segment`.
    pub fn record_routing_fallback(&self, field: &str) {
        counter!("routing_fallback_total", "field" => field.to_string()).increment(1);
    }

    /// Record a record whose topic was too long to name a folder.
    pub fn record_topic_fallback(&self) {
        counter!("routing_topic_fallback_total").increment(1);
    }

    /// Record hot buffer eviction
    pub fn record_eviction(&self) {
        counter!("hot_buffer_evictions_total").increment(1);
    }

    /// Update unique destination count
    pub fn set_unique_destinations(&self, count: usize) {
        gauge!("unique_destinations").set(count as f64);
    }

    /// Update last batch timestamp (staleness detection)
    pub fn set_last_batch_timestamp(&self) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0.0, |d| d.as_secs_f64());
        gauge!("pipeline_last_batch_timestamp_seconds").set(now);
    }

    /// Update pipeline readiness
    pub fn set_pipeline_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
        if let Some(ref dfe) = self.dfe {
            dfe.pipeline_ready(ready);
        }
    }

    /// Update scaling circuit breaker state
    pub fn set_scaling_circuit_open(&self, open: bool) {
        if let Some(ref dfe) = self.dfe {
            dfe.scaling_circuit_open(open);
        }
    }

    /// Update scaling memory pressure ratio
    pub fn set_scaling_memory_pressure(&self, ratio: f64) {
        if let Some(ref dfe) = self.dfe {
            dfe.scaling_memory_pressure(ratio);
        }
    }

    /// Update memory usage from `MemoryGuard` (cgroup-aware)
    pub fn set_memory_usage(&self, current_bytes: u64, limit_bytes: u64) {
        if let Some(ref app) = self.app {
            app.set_memory(current_bytes, limit_bytes);
        }
    }
}

/// Register archiver-specific metrics on the runtime's existing manager.
///
/// The `ServiceRuntime` already installs the global Prometheus recorder and
/// starts the metrics HTTP server. This function only registers app-specific
/// counters/gauges/histograms on that manager -- no duplicate recorder.
pub fn init_metrics(manager: &mut MetricsManager, commit: &str) -> Arc<ArchiverMetrics> {
    let metrics = ArchiverMetrics::register(manager, commit);

    // Wire /readyz to the pipeline readiness flag
    let ready_flag = Arc::clone(&metrics.ready);
    manager.set_readiness_check(move || ready_flag.load(Ordering::Acquire));

    Arc::new(metrics)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    /// Counts one named counter across every label set, as a `sum()` over the
    /// name reads it.
    struct CountingRecorder {
        name: &'static str,
        hits: Arc<AtomicU64>,
    }

    struct CountingHandle(Arc<AtomicU64>);

    impl metrics::CounterFn for CountingHandle {
        fn increment(&self, value: u64) {
            self.0.fetch_add(value, Ordering::Relaxed);
        }

        fn absolute(&self, value: u64) {
            self.0.store(value, Ordering::Relaxed);
        }
    }

    impl metrics::Recorder for CountingRecorder {
        fn describe_counter(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn describe_gauge(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn describe_histogram(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn register_counter(
            &self,
            key: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            if key.name() == self.name {
                metrics::Counter::from_arc(Arc::new(CountingHandle(Arc::clone(&self.hits))))
            } else {
                metrics::Counter::noop()
            }
        }

        fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            metrics::Gauge::noop()
        }

        fn register_histogram(
            &self,
            _: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }

    /// Run `f` with a thread-local recorder counting `name`.
    fn counted(name: &'static str, f: impl FnOnce()) -> u64 {
        let hits = Arc::new(AtomicU64::new(0));
        let recorder = CountingRecorder {
            name,
            hits: Arc::clone(&hits),
        };
        metrics::with_local_recorder(&recorder, f);
        hits.load(Ordering::Relaxed)
    }

    /// Registered metrics against a manager that installs no global recorder.
    fn registered() -> ArchiverMetrics {
        let manager = MetricsManager::with_config(scalo::metrics::MetricsConfig::offline(""));
        ArchiverMetrics::register(&manager, "abc")
    }

    #[test]
    fn received_messages_count_once_in_records_received_total() {
        let hits = counted("records_received_total", || {
            let m = registered();
            m.record_received(3);
            m.record_received(4);
        });
        assert_eq!(hits, 7, "seven messages received read as seven");
    }

    #[test]
    fn bytes_written_count_once_in_bytes_written_total() {
        let hits = counted("bytes_written_total", || {
            registered().record_bytes_written(4096);
        });
        assert_eq!(hits, 4096, "4096 bytes written read as 4096");
    }

    /// A drop is counted under its reason, every reason is on the page from the
    /// start, and the manifest names the label.
    #[test]
    fn a_drop_is_counted_under_its_reason() {
        let manager =
            MetricsManager::with_config(scalo::metrics::MetricsConfig::offline("archiver"));
        let metrics = ArchiverMetrics::register(&manager, "abc");

        metrics.record_dropped(3, DropReason::Unreplayable);
        metrics.record_staged_quarantined(1, QuarantineReason::Incomplete);

        let rendered = manager.render();
        let has = |line: &str| rendered.lines().any(|l| l == line);
        assert!(
            has(r#"archiver_messages_dropped_total{reason="unreplayable"} 3"#),
            "{rendered}"
        );
        for reason in DropReason::ALL {
            if reason != DropReason::Unreplayable {
                let line = format!(
                    r#"archiver_messages_dropped_total{{reason="{}"}} 0"#,
                    reason.as_str()
                );
                assert!(has(&line), "{line} missing:\n{rendered}");
            }
        }
        assert!(
            has(r#"archiver_staged_files_quarantined_total{reason="incomplete"} 1"#),
            "{rendered}"
        );

        let manifest = manager.registry().manifest();
        for name in [
            "archiver_messages_dropped_total",
            "archiver_staged_files_quarantined_total",
            "archiver_staged_files_removed_total",
        ] {
            let Some(descriptor) = manifest.metrics.iter().find(|m| m.name == name) else {
                panic!("{name} is not in the manifest");
            };
            assert_eq!(descriptor.labels, vec!["reason".to_string()], "{name}");
        }
    }

    /// The name of every metric a `counter!`, `gauge!` or `histogram!` in
    /// `source` records.
    fn emitted_names(source: &str) -> std::collections::BTreeSet<&str> {
        let mut names = std::collections::BTreeSet::new();
        for open in ["counter!(\"", "gauge!(\"", "histogram!(\""] {
            let mut rest = source;
            while let Some(at) = rest.find(open) {
                rest = &rest[at + open.len()..];
                if let Some(end) = rest.find('"') {
                    names.insert(&rest[..end]);
                }
            }
        }
        names
    }

    /// Every metric the archiver records is in the manifest `metrics-manifest`
    /// prints, so no series reaches Prometheus undescribed.
    #[test]
    fn every_metric_the_archiver_records_is_in_the_manifest() {
        let manager =
            MetricsManager::with_config(scalo::metrics::MetricsConfig::offline("archiver"));
        let _metrics = ArchiverMetrics::register(&manager, "abc");
        let manifest: std::collections::BTreeSet<String> = manager
            .registry()
            .manifest()
            .metrics
            .into_iter()
            .map(|descriptor| descriptor.name)
            .collect();

        let mut emitted = emitted_names(include_str!("metrics.rs"));
        emitted.extend(emitted_names(include_str!("archiver.rs")));
        // The io crate records it, under a constant.
        emitted.insert("staged_files_quarantine_full_total");
        assert!(emitted.len() > 30, "the scan found {emitted:?}");
        let missing: Vec<&str> = emitted
            .into_iter()
            .filter(|name| !manifest.contains(&format!("archiver_{name}")))
            .collect();
        assert!(
            missing.is_empty(),
            "recorded but not in the manifest: {missing:?}"
        );
    }

    /// A labelled metric's manifest entry names its labels.
    #[test]
    fn labelled_metrics_carry_their_labels_in_the_manifest() {
        let manager =
            MetricsManager::with_config(scalo::metrics::MetricsConfig::offline("archiver"));
        let _metrics = ArchiverMetrics::register(&manager, "abc");
        let manifest = manager.registry().manifest();
        for (name, labels) in [
            ("archiver_archive_roll_total", vec!["trigger"]),
            ("archiver_routing_fallback_total", vec!["field"]),
            (
                "archiver_pipeline_delivery_guarantee",
                vec!["guarantee", "reason", "listener", "source"],
            ),
        ] {
            let Some(descriptor) = manifest.metrics.iter().find(|m| m.name == name) else {
                panic!("{name} is not in the manifest");
            };
            assert_eq!(descriptor.labels, labels, "{name}");
        }
    }

    /// Verify `ArchiverMetrics::default()` doesn't panic (test-mode with no exporter)
    #[test]
    fn test_default_metrics_no_panic() {
        let m = ArchiverMetrics::default();
        assert!(m.dfe.is_none());
        assert!(m.app.is_none());
    }

    /// Verify all recording methods work without a metrics exporter (no-op path)
    #[test]
    fn test_recording_methods_no_panic_without_exporter() {
        let m = ArchiverMetrics::default();
        m.record_received(100);
        m.record_archived(50);
        m.record_dlq(1);
        m.record_files_created(1);
        m.record_file_closed(1024);
        m.record_archive_roll("size");
        m.record_bytes_written(4096);
        m.record_bytes_compressed(2048, 4096);
        m.record_compression_duration(0.042);
        m.set_kafka_lag(500);
        m.set_delivery_guarantee("at_least_once", "confirmed");
        m.record_flush(0.01, FlushTrigger::Size);
        m.record_error();
        m.record_sink_error("file");
        m.record_sink_duration("file", 0.005);
        m.set_hot_buffer_stats(10, 8192, 100);
        m.record_batch_size(1024);
        m.record_recv_duration(0.05);
        m.record_commit(1);
        m.record_commit_error();
        m.record_routing_error();
        m.record_routing_fallback("_org_id");
        m.record_topic_fallback();
        m.record_eviction();
        m.set_unique_destinations(5);
        m.set_last_batch_timestamp();
        m.set_pipeline_ready(true);
        m.set_scaling_circuit_open(false);
        m.set_scaling_memory_pressure(0.3);
        m.set_memory_usage(100_000, 1_000_000);
    }

    /// Verify zero-value edge cases don't panic
    #[test]
    fn test_recording_zero_values() {
        let m = ArchiverMetrics::default();
        m.record_received(0);
        m.record_bytes_compressed(0, 0);
        m.set_hot_buffer_stats(0, 0, 0);
        m.set_memory_usage(0, 0);
    }

    /// The gauge reads the records received since it was last set over the time
    /// since then, and a call inside a second changes neither.
    #[test]
    fn test_eps_calculation() {
        let manager =
            MetricsManager::with_config(scalo::metrics::MetricsConfig::offline("archiver"));
        let m = ArchiverMetrics::register(&manager, "abc");
        let rate = || -> f64 {
            let page = manager.render();
            page.lines()
                .find_map(|line| line.strip_prefix("archiver_events_per_second "))
                .unwrap_or_else(|| panic!("no rate on the page:\n{page}"))
                .parse()
                .expect("a number")
        };
        let ten_seconds_ago = || {
            let from = std::time::Instant::now()
                .checked_sub(std::time::Duration::from_secs(10))
                .expect("the host has been up for ten seconds");
            *m.eps_last_update.lock() = from;
            from
        };

        // A last update still to come is no time ago, however slow the host.
        *m.eps_last_update.lock() =
            std::time::Instant::now() + std::time::Duration::from_secs(3600);
        m.record_received(1000);
        m.update_eps();
        assert!(rate().abs() < f64::EPSILON, "set within a second");

        m.record_received(500);
        let from = ten_seconds_ago();
        m.update_eps();
        // The rate is over at least ten seconds, and at most the time since `from`.
        let slowest = 1500.0 / from.elapsed().as_secs_f64();
        let busy = rate();
        assert!(
            (slowest..=150.0).contains(&busy),
            "1500 over ten seconds: {busy}"
        );

        ten_seconds_ago();
        m.update_eps();
        assert!(rate().abs() < f64::EPSILON, "nothing received since");
    }
}
