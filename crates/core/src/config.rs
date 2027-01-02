// Project:   dfe-archiver
// File:      crates/core/src/config.rs
// Purpose:   Configuration type definitions
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use crate::Error;
use crate::archive::longest_key_tail;
use crate::buffer::DEFAULT_SPOOL_DIR;
use crate::routing::encoded_len;
use scalo::compression::{Codec, Compression};
use scalo::config::flat_env::{self, ApplyFlatEnv, Normalize};
use scalo::config::sensitive::SensitiveString;
use scalo::transport::AcknowledgementsConfig;
use serde::{Deserialize, Serialize};

pub use scalo::config::sensitive;
pub use scalo::dlq::DlqConfig;

/// Root configuration for dfe-archiver.
///
/// Covers the archiver's own sections only. The memory guard, the metrics
/// listener and the scaling-pressure engine are scalo's, built by
/// `ServiceRuntime` before the archiver exists, and are configured through the
/// cascade (`DFE_ARCHIVER_MEMORY_*` for the guard, `--metrics-addr` /
/// `METRICS_ADDR` / `DFE_ARCHIVER_METRICS__ADDRESS` for the listener,
/// `DFE_ARCHIVER_SCALING__*` for the engine).
///
/// ## Hot-reload behavior
///
/// **Hot-reloaded**, because the pipeline re-reads it from the shared config:
/// - `kafka.batch_size` -- once per receive
///
/// **Requires pod restart** -- everything else. `Archiver` snapshots the config
/// at construction into `startup_config`, so a reload of `transport`,
/// `kafka.*`, `grpc.*`, `archive.*`, `buffer.*`, `routing.*`, `compression.*`
/// or `dlq.*` is accepted and validated but does not reach the running
/// pipeline. `restart_required_changes` names those sections, and
/// the reloader warns instead of reporting a reload.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct Config {
    /// Which transport carries records IN: `kafka` (a broker holds them between
    /// stages) or `grpc` (the scalo Push listener, point to point). Same two
    /// spellings as dfe-loader's `transport`, because a deployment sets both
    /// from the one `kafka.mode` dial.
    pub transport: String,

    /// Kafka consumer configuration
    pub kafka: KafkaConfig,

    /// Push listener configuration, read when `transport` is `grpc`.
    pub grpc: GrpcConfig,

    /// Archive output configuration
    pub archive: ArchiveConfig,

    /// Buffer management configuration
    pub buffer: BufferConfig,

    /// Routing configuration
    pub routing: RoutingConfig,

    /// Rolled-file compression. `codec` is `none`, `zstd` (`.zst`), `lz4` (LZ4
    /// frame format, `.lz4`), `snappy` (snappy framing format, `.sz`) or `gzip`
    /// (`.gz`). `level` is unset for the codec's default, zstd 3 and gzip 6, or a
    /// level in the codec's range, and `none`, `lz4` and `snappy` take none.
    /// Each flush appends one frame or gzip member.
    pub compression: Compression,

    /// Dead letter queue configuration. A field a `dlq:` block leaves out
    /// keeps the archiver's default.
    #[serde(deserialize_with = "dlq_over_archiver_defaults")]
    pub dlq: DlqConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            transport: default_transport(),
            kafka: KafkaConfig::default(),
            grpc: GrpcConfig::default(),
            archive: ArchiveConfig::default(),
            buffer: BufferConfig::default(),
            routing: RoutingConfig::default(),
            compression: Compression::new(Codec::Zstd),
            dlq: archiver_dlq_defaults(),
        }
    }
}

/// The fleet DLQ standard: a fixed per-app topic, the fleet's spool path, and
/// whole payloads. Archiver destinations are archive paths with slashes, so
/// scalo's per-table routing would build invalid topic names.
fn archiver_dlq_defaults() -> DlqConfig {
    let mut dlq = DlqConfig::default();
    dlq.file.path = std::path::PathBuf::from(DEFAULT_DLQ_DIR);
    dlq.kafka.routing = scalo::dlq::DlqRouting::Common;
    dlq.kafka.common_topic = Some("dfe_archiver_dlq".to_string());
    // A committed dead letter's cut tail is lost, so keep it whole. Unset cuts
    // what Kafka is given, and `usize::MAX` is past what JSON tools hold exactly.
    dlq.max_payload_bytes = Some(WHOLE_PAYLOAD);
    dlq
}

/// Read a `dlq:` block over [`archiver_dlq_defaults`], so a field it leaves
/// out keeps the archiver's value rather than scalo's.
fn dlq_over_archiver_defaults<'de, D>(deserializer: D) -> Result<DlqConfig, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error as _;
    let set = serde_json::Value::deserialize(deserializer)?;
    if set.is_null() {
        return Ok(archiver_dlq_defaults());
    }
    let mut merged = serde_json::to_value(archiver_dlq_defaults()).map_err(D::Error::custom)?;
    overlay(&mut merged, set);
    serde_json::from_value(merged).map_err(D::Error::custom)
}

/// Write `set` over `base`, merging objects key by key.
fn overlay(base: &mut serde_json::Value, set: serde_json::Value) {
    use serde_json::Value;
    match (base, set) {
        (Value::Object(base), Value::Object(set)) => {
            for (key, value) in set {
                match base.get_mut(&key) {
                    Some(slot) => overlay(slot, value),
                    None => {
                        base.insert(key, value);
                    }
                }
            }
        }
        (base, set) => *base = set,
    }
}

/// A dead letter's payload limit that no record reaches: 1 GiB, over librdkafka's
/// largest `message.max.bytes`.
pub const WHOLE_PAYLOAD: usize = 1 << 30;

/// Where the DLQ file backend writes when the config file has no `dlq:` key.
pub const DEFAULT_DLQ_DIR: &str = "/var/spool/dfe/dlq";

/// `transport` value selecting the bus: a broker holds records between stages.
pub const TRANSPORT_KAFKA: &str = "kafka";

/// `transport` value selecting the direct form: the scalo Push listener.
pub const TRANSPORT_GRPC: &str = "grpc";

fn default_transport() -> String {
    TRANSPORT_KAFKA.to_string()
}

/// Roll interval when none is configured and offsets are held, or records
/// arrive direct: at 10k records/s that keeps about 96 MB of held offsets per
/// pod, and on the direct transport it bounds what a kill loses from open files.
pub const SHORT_ROLL_INTERVAL_SECS: u64 = 300;

/// Roll interval when none is configured and the bus has committed every
/// record at receipt, which is `kafka.acknowledgements.enabled: false`.
pub const DEFAULT_ROLL_INTERVAL_SECS: u64 = 3600;

/// Where the intake spool lives under `buffer.spool_dir` when `grpc.spool.path`
/// is unset.
pub const INTAKE_SPOOL_DIR: &str = "intake";

/// A roll interval above this, with offsets held, is warned about at startup.
pub const HELD_OFFSETS_ROLL_WARN_SECS: u64 = 900;

/// Approximate memory each held record costs: scalo's offset tracking plus the
/// archive writer's own copy.
pub const HELD_OFFSET_BYTES: u64 = 32;

/// The longest object key S3, GCS and Azure accept, in bytes.
pub const MAX_OBJECT_KEY_BYTES: usize = 1024;

/// The longest path Linux opens, in bytes: `PATH_MAX` less its closing NUL.
const MAX_FILE_PATH_BYTES: usize = 4095;

impl Config {
    /// Whether records arrive on the Push listener rather than a broker.
    #[must_use]
    pub fn is_direct(&self) -> bool {
        self.transport == TRANSPORT_GRPC
    }

    /// The most bytes one archive-file block can decompress to.
    ///
    /// A block is one hot-buffer batch, flushed once it holds `buffer.flush_bytes`
    /// and at most one record more, so it never passes `flush_bytes` plus the
    /// largest record. A direct record is bounded by `grpc.max_message_size`, a
    /// bus record by the pipeline's record ceiling.
    #[must_use]
    pub fn max_block_bytes(&self) -> usize {
        let record = if self.is_direct() {
            self.grpc.max_message_size
        } else {
            usize::try_from(scalo::transport::kafka::MESSAGE_MAX_BYTES).unwrap_or(usize::MAX)
        };
        self.buffer.flush_bytes.saturating_add(record)
    }

    /// Whether pushes are kept in the intake spool: only the direct transport
    /// has one.
    #[must_use]
    pub fn spools_intake(&self) -> bool {
        self.is_direct() && self.grpc.spool.enabled
    }

    /// Whether each record is held at its source until the archive file
    /// holding it completes: the Kafka consumer keeps its offset, and the
    /// direct transport's spool keeps the record.
    #[must_use]
    pub fn holds_offsets(&self) -> bool {
        self.spools_intake() || (!self.is_direct() && self.kafka.acknowledgements.enabled)
    }

    /// The intake spool's directory: `grpc.spool.path` when set, otherwise one
    /// beside the staged files, on the volume the deployment already mounts.
    #[must_use]
    pub fn intake_spool_dir(&self) -> PathBuf {
        self.grpc.spool.path.as_ref().map_or_else(
            || Path::new(&self.buffer.spool_dir).join(INTAKE_SPOOL_DIR),
            PathBuf::from,
        )
    }

    /// The roll interval in force: `archive.roll_interval_secs` when set,
    /// otherwise a default short enough to bound held-offset memory and, on
    /// the direct transport with its spool off, the records a kill loses from
    /// open files.
    #[must_use]
    pub fn roll_interval_secs(&self) -> u64 {
        self.archive
            .roll_interval_secs
            .unwrap_or(if self.holds_offsets() || self.is_direct() {
                SHORT_ROLL_INTERVAL_SECS
            } else {
                DEFAULT_ROLL_INTERVAL_SECS
            })
    }

    /// The routing in force: `routing` with `expression_fields` resolved to
    /// the transport's default when unset.
    #[must_use]
    pub fn effective_routing(&self) -> RoutingConfig {
        let mut routing = self.routing.clone();
        routing.expression_fields.get_or_insert_with(|| {
            let fields: &[&str] = if self.is_direct() {
                &GRPC_EXPRESSION_FIELDS
            } else {
                &KAFKA_EXPRESSION_FIELDS
            };
            fields.iter().map(|field| (*field).to_string()).collect()
        });
        routing
    }

    /// The most bytes a routed destination may take for the longest key under
    /// it to stay within what the store, or the local filesystem, accepts.
    #[must_use]
    pub fn max_destination_bytes(&self) -> usize {
        let (limit, base) = match Destination::parse(&self.archive.destination) {
            Ok(Destination {
                store: Store::File,
                path,
                ..
            }) => (MAX_FILE_PATH_BYTES, path),
            Ok(Destination { path, .. }) => (MAX_OBJECT_KEY_BYTES, path),
            Err(_) => (MAX_OBJECT_KEY_BYTES, ""),
        };
        let base = encoded_len(base) + "/".len();
        limit
            .saturating_sub(base)
            .saturating_sub(longest_key_tail(&self.archive, self.compression))
    }

    /// The roll interval when offsets are held for longer than
    /// [`HELD_OFFSETS_ROLL_WARN_SECS`], or `None` when it needs no warning.
    #[must_use]
    pub fn long_held_roll_interval(&self) -> Option<u64> {
        let secs = self.roll_interval_secs();
        (self.holds_offsets() && secs > HELD_OFFSETS_ROLL_WARN_SECS).then_some(secs)
    }

    /// Why this configuration gives the archiver nothing to do, or `None` when
    /// it has work.
    ///
    /// THE emptiness predicate -- the one place that decides idle, read by
    /// `ServiceApp::work_state` and by the tests. Structural faults are
    /// `validate_config`'s; this answers only "valid, but nothing to archive".
    ///
    /// Only a missing destination idles. A bound listener can be dialled at any moment, and a consumer with no `kafka.topics` discovers every topic `topic_exclude` keeps.
    #[must_use]
    pub fn idle_reason(&self) -> Option<&'static str> {
        if self.archive.destination.trim().is_empty() {
            return Some("archive.destination is empty -- nowhere to write");
        }
        None
    }
}

/// Push listener configuration for the direct transport.
///
/// Mirrors dfe-loader's `grpc` block key for key, because both stages receive
/// the same scalo Push RPC and an operator reading one config should not have
/// to learn a second set of names.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct GrpcConfig {
    /// Listen address. Defaults to `0.0.0.0:6000`, the push port the deployment contract declares, so the Service and the listener agree.
    pub listen: Option<String>,

    /// TLS for `listen`: scalo's server `tls` section, with its profile,
    /// certificate, key, client CAs and `client_auth`. Unset, the listener
    /// serves plaintext, which production refuses off loopback unless
    /// `allow_insecure_transport` is set.
    pub listen_tls: Option<scalo::tls::ServerTlsConfig>,

    /// Let `listen` serve plaintext off loopback in production, for in-cluster
    /// traffic a mesh already encrypts. Default `false`.
    pub allow_insecure_transport: bool,

    /// Records buffered from incoming RPCs before the sender is held.
    pub recv_buffer_size: usize,

    /// Milliseconds a receive waits for a first record. Must be above 0,
    /// because an idle listener that never waits uses a whole core.
    pub recv_timeout_ms: u64,

    /// Maximum message size in bytes.
    pub max_message_size: usize,

    /// With `spool` on, each push is answered once its records are on disk,
    /// and this has to stay on. With it off, the listener answers once they
    /// are queued in memory, with this on or off: a record is released only
    /// when its archive file completes, at the roll interval, long after any
    /// sender's deadline. The archive copy is then at-most-once, and
    /// `enabled: false` only changes the reason `pipeline_delivery_guarantee`
    /// reports, from `sink_cannot_confirm` to `acks_disabled`.
    pub acknowledgements: AcknowledgementsConfig,

    /// Keep each pushed record on disk until its archive file is complete.
    pub spool: GrpcSpoolConfig,
}

/// The disk spool of the direct transport.
///
/// A push is answered once its records are written and synced here, and they
/// are removed once the archive files holding them are complete. A restart
/// archives what is left, so a kill can duplicate records and lose none that
/// were answered.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct GrpcSpoolConfig {
    /// Off by default: records wait in memory, and a kill loses them. On, the
    /// directory has to outlive the pod for a lost pod's records to be kept,
    /// and only one archiver may use it.
    pub enabled: bool,

    /// The spool's directory. Unset, it is `intake` under `buffer.spool_dir`.
    pub path: Option<String>,

    /// Bytes on disk, queued and set aside, past which pushes are refused as
    /// `Unavailable`, until uploads free some. Unset, it is five ninths of the
    /// spool budget, and `buffer.staged_bytes_cap` drops from eight ninths to
    /// three. With no volume limit declared it is 5 GiB. Set it below the
    /// volume's size, with room left for the staged and quarantined files
    /// beside it.
    pub max_bytes: Option<u64>,

    /// Free bytes the spool's volume keeps, and it must be above 0. Pushes are
    /// refused while less is free, and a volume smaller than this fails the
    /// start. Unset, it is `buffer.min_free_spool_bytes` beside the staged
    /// files, and with `path` set one ninth of that volume's own budget (1 GiB
    /// with no limit declared).
    pub min_free_bytes: Option<u64>,
}

impl Default for GrpcConfig {
    fn default() -> Self {
        Self {
            listen: Some("0.0.0.0:6000".to_string()),
            listen_tls: None,
            allow_insecure_transport: false,
            recv_buffer_size: 10_000,
            recv_timeout_ms: 100,
            max_message_size: 16 * 1024 * 1024,
            acknowledgements: AcknowledgementsConfig::default(),
            spool: GrpcSpoolConfig::default(),
        }
    }
}

/// Kafka consumer configuration
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct KafkaConfig {
    /// Broker addresses
    pub brokers: Vec<String>,

    /// Consumer group ID
    pub group_id: String,

    /// Topics to consume, by name: a `^` pattern or a DFE app's own state topic,
    /// `dfe_*_bookmarks`, fails the load. Empty turns on scalo's broker-side auto-discovery,
    /// filtered by `topic_include`/`topic_exclude` and refreshed every
    /// `topic_refresh_secs`, so a source added after this pod started is
    /// archived without a restart.
    pub topics: Vec<String>,

    /// Regex patterns a discovered topic must match (OR). Empty means every
    /// topic the broker holds that `topic_exclude` does not drop, bar
    /// `dfe_*_bookmarks`, where a DFE app keeps its own state.
    pub topic_include: Vec<String>,

    /// Regex patterns that drop a discovered topic (OR). Exclude wins over
    /// include. Defaults to scalo's list, which already drops the DLQ and
    /// Kafka's own internal topics.
    pub topic_exclude: Vec<String>,

    /// How often the discovered topic list is re-read from the broker.
    pub topic_refresh_secs: u64,

    /// SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)
    pub sasl_mechanism: Option<String>,

    /// Security protocol (PLAINTEXT, `SASL_PLAINTEXT`, SSL, `SASL_SSL`)
    pub security_protocol: String,

    /// SASL username
    pub sasl_username: Option<String>,

    /// SASL password (never serialised in plaintext)
    pub sasl_password: Option<SensitiveString>,

    /// scalo's client TLS section, read with an `SSL` protocol. A private CA
    /// is `trust: bundle` with `ca_paths`.
    pub tls: scalo::tls_config::ClientTlsConfig,

    /// Removed: `tls.ca_paths` with `tls.trust: bundle`. Any value fails the
    /// load, so a config written for the old key can't run with its CA dropped.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_ssl_ca_location")]
    #[schemars(skip)]
    pub ssl_ca_location: scalo::tls_config::Removed,

    /// Deliberately opt into an unencrypted transport (PLAINTEXT /
    /// `SASL_PLAINTEXT`) in production. Defaults to false: scalo's
    /// Kafka transport REJECTS plaintext in production unless this is set
    /// (e.g. mesh-encrypted in-cluster traffic). Outside production it has no
    /// effect.
    pub allow_insecure_transport: bool,

    /// Batch size for `recv()`
    pub batch_size: usize,

    /// Maximum poll interval (ms)
    pub max_poll_interval_ms: u32,

    /// Session timeout (ms)
    pub session_timeout_ms: u32,

    /// With `enabled: true` (the default) a record's offset is committed only
    /// once the archive file holding it is complete in the store, so a kill
    /// re-reads what an open file held: duplicates are possible, loss is not.
    /// With `enabled: false` offsets are committed as records are received,
    /// and a kill loses what the open files and buffers held.
    pub acknowledgements: AcknowledgementsConfig,

    /// Raw librdkafka properties for the consumer and the DLQ producer,
    /// winning over every setting scalo derives. `message.max.bytes` here is
    /// the DLQ producer's record ceiling alone, and a dead letter over it is
    /// screened out before the write. The consumer's always equals its
    /// `fetch.max.bytes`. `statistics.interval.ms` stays 5000 unless this map
    /// names it.
    pub librdkafka_overrides: HashMap<String, String>,
}

fn removed_ssl_ca_location<'de, D: serde::Deserializer<'de>>(
    _: D,
) -> std::result::Result<scalo::tls_config::Removed, D::Error> {
    Err(serde::de::Error::custom(
        "`ssl_ca_location` is removed: set tls.ca_paths with tls.trust: bundle",
    ))
}

impl Default for KafkaConfig {
    fn default() -> Self {
        Self {
            brokers: vec!["localhost:9092".to_string()],
            group_id: "dfe-archiver".to_string(),
            topics: vec![],
            topic_include: vec![],
            // Taken from scalo rather than restated, so a new internal-topic
            // pattern reaches this app with the transport it belongs to.
            topic_exclude: scalo::transport::KafkaConfig::default().topic_exclude,
            topic_refresh_secs: scalo::transport::KafkaConfig::default().topic_refresh_secs,
            sasl_mechanism: None,
            security_protocol: "PLAINTEXT".to_string(),
            sasl_username: None,
            sasl_password: None,
            tls: scalo::tls_config::ClientTlsConfig::default(),
            ssl_ca_location: scalo::tls_config::Removed,
            allow_insecure_transport: false,
            batch_size: 10_000,
            max_poll_interval_ms: 300_000,
            session_timeout_ms: 30_000,
            acknowledgements: AcknowledgementsConfig::default(),
            librdkafka_overrides: HashMap::new(),
        }
    }
}

/// Archive output configuration
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct ArchiveConfig {
    /// Destination URL (file://, s3://, gs://, az://, minio://). Empty until an
    /// operator names one, which is an idle archiver rather than a default
    /// path: a container-local directory nobody asked for looks like it is
    /// archiving and loses every file when the pod is replaced.
    pub destination: String,

    /// Path template under the routed destination. The supported placeholders
    /// are exactly {year}, {month}, {day}, {hour}, {minute}, {timestamp} and
    /// {seq}; any other is refused at config validation, because the writer
    /// would pass it through into the object key as literal braces.
    pub path_template: String,

    /// File extension (without compression suffix)
    pub file_extension: String,

    /// Rolling trigger: final compressed file size in bytes (not inbound data)
    pub roll_size_bytes: u64,

    /// Rolling trigger: interval in seconds. Unset, it is 300 while the Kafka
    /// consumer holds offsets (`transport: kafka` with
    /// `kafka.acknowledgements.enabled`, the default) or on `transport: grpc`,
    /// and 3600 otherwise. Every record in an open file keeps about 32 bytes
    /// of held offset in memory until the file completes, and on `grpc` with
    /// `grpc.spool` off a kill loses what the open files hold. A configured
    /// value always wins, and one above 900 with offsets held logs a warning
    /// at startup.
    pub roll_interval_secs: Option<u64>,

    /// Multipart upload chunk size in bytes (min 5MB for S3 compatibility)
    pub multipart_chunk_size: usize,

    /// Maximum number of archive writers open at once, one per routing
    /// destination. At the cap a write for a new destination first closes
    /// the least recently used writer. Caps file handles and bounds
    /// `dfe_archiver_unique_destinations` on high-cardinality keys such as
    /// per-org routing.
    pub max_writers: usize,

    /// Batches written at once across destinations, and files closed at once
    /// when every file closes: at shutdown, or as the intake spool replays on
    /// a full disk. Each write compresses one flush in memory, so a small
    /// memory limit or a high `compression.level` wants fewer. Must be above 0.
    pub max_concurrent_writes: usize,

    /// S3-specific configuration
    pub s3: Option<S3Config>,

    /// GCS-specific configuration
    pub gcs: Option<GcsConfig>,

    /// Azure-specific configuration
    pub azure: Option<AzureConfig>,

    /// MinIO-specific configuration
    pub minio: Option<MinioConfig>,

    /// The object store client's TLS: scalo's profile, trust and CA files.
    pub tls: scalo::tls_config::ClientTlsConfig,

    /// Let a plain `http://` store endpoint off loopback run in production.
    /// Default `false`: production refuses it at startup.
    pub allow_insecure_transport: bool,
}

impl ArchiveConfig {
    /// Derive the storage backend name from the destination URL scheme.
    ///
    /// Used as the `backend` label on sink metrics.
    #[must_use]
    pub fn backend_name(&self) -> &'static str {
        match Destination::parse(&self.destination).map(|destination| destination.store) {
            Ok(Store::S3) => "s3",
            Ok(Store::Minio) => "minio",
            Ok(Store::Gcs) => "gcs",
            Ok(Store::Azure) => "azure",
            Ok(Store::File) | Err(_) => "file",
        }
    }
}

/// Where an `archive.destination` writes, by its scheme.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Store {
    /// A local directory: `file://`, or no scheme.
    File,
    /// `s3://`
    S3,
    /// `minio://`
    Minio,
    /// `gs://` or `gcs://`
    Gcs,
    /// `az://` or `azure://`
    Azure,
}

/// An `archive.destination` taken apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Destination<'a> {
    pub store: Store,
    /// The bucket or container, empty for a local directory.
    pub bucket: &'a str,
    /// The local directory, or the prefix inside the bucket.
    pub path: &'a str,
}

impl<'a> Destination<'a> {
    /// Read `destination`.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for a URL whose scheme names no store. Read as a local
    /// path it would archive into a directory of that name on the pod's own disk.
    pub fn parse(destination: &'a str) -> crate::Result<Self> {
        let (store, rest) = match destination.split_once("://") {
            None => (Store::File, destination),
            Some(("file", path)) => (Store::File, path),
            Some(("s3", rest)) => (Store::S3, rest),
            Some(("minio", rest)) => (Store::Minio, rest),
            Some(("gs" | "gcs", rest)) => (Store::Gcs, rest),
            Some(("az" | "azure", rest)) => (Store::Azure, rest),
            Some(_) => {
                return Err(Error::Config(format!(
                    "unsupported archive.destination scheme in '{destination}' \
                     (supported: file://, s3://, minio://, gs://, gcs://, az://, azure://, \
                     or a bare local path)"
                )));
            }
        };
        let (bucket, path) = if store == Store::File {
            ("", rest)
        } else {
            rest.split_once('/').unwrap_or((rest, ""))
        };
        Ok(Self {
            store,
            bucket,
            path,
        })
    }
}

impl Default for ArchiveConfig {
    fn default() -> Self {
        Self {
            destination: String::new(),
            // The router's destination is already prepended as a directory, so
            // the topic needs no placeholder of its own here.
            path_template: "{year}/{month}/{day}/{hour}".to_string(),
            file_extension: "jsonl".to_string(),
            roll_size_bytes: 1024 * 1024 * 1024, // 1GB final compressed file size
            roll_interval_secs: None,
            multipart_chunk_size: 8 * 1024 * 1024, // 8MB
            max_writers: 1024,
            max_concurrent_writes: 64,
            s3: None,
            gcs: None,
            azure: None,
            minio: None,
            tls: scalo::tls_config::ClientTlsConfig::default(),
            allow_insecure_transport: false,
        }
    }
}

/// S3 configuration. A section with no `bucket` takes the destination URL's.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default, schemars::JsonSchema)]
#[serde(default)]
pub struct S3Config {
    pub region: Option<String>,
    pub endpoint: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<SensitiveString>,
    pub bucket: String,
    /// Allow plaintext HTTP (for local/dev endpoints only). Defaults to false (HTTPS required).
    pub allow_http: bool,
}

/// GCS configuration. A section with no `bucket` takes the destination URL's.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default, schemars::JsonSchema)]
#[serde(default)]
pub struct GcsConfig {
    pub service_account_key: Option<SensitiveString>,
    pub credentials_path: Option<String>,
    pub bucket: String,
}

/// Azure Blob configuration. A section with no `container` takes the
/// destination URL's.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default, schemars::JsonSchema)]
#[serde(default)]
pub struct AzureConfig {
    pub account_name: String,
    pub account_key: Option<SensitiveString>,
    pub sas_token: Option<SensitiveString>,
    pub container: String,
    pub use_emulator: bool,
    pub endpoint: Option<String>,
}

/// `MinIO` configuration (S3-compatible)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default, schemars::JsonSchema)]
pub struct MinioConfig {
    pub endpoint: String,
    pub access_key: String,
    pub secret_key: SensitiveString,
    pub bucket: String,
    pub use_ssl: bool,
}

/// Buffer management configuration
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct BufferConfig {
    /// Flush a destination's in-memory buffer into its archive file once it
    /// holds this many bytes, plus one record. A ceiling per destination: up
    /// to 64 destinations buffer at once, and all of them together hold no
    /// more than a quarter of the memory limit, past which the largest
    /// buffers flush first.
    pub flush_bytes: usize,

    /// Flush when buffer exceeds this age (seconds)
    pub flush_age_secs: u64,

    /// Flush a destination's in-memory buffer into its archive file once it
    /// holds this many records, whatever its size.
    pub flush_records: usize,

    /// Object-store uploads of closed archive files running at once. Each
    /// holds four parts of `archive.multipart_chunk_size` in memory. A local
    /// destination has no uploads, so this does not apply to it.
    pub writer_parallelism: usize,

    /// Directory holding `uploads/`, where object-store files are staged until
    /// the store takes them, created at startup. Absolute because a relative
    /// path resolves under the container WORKDIR, which appuser cannot write.
    pub spool_dir: String,

    /// Staged bytes past which intake pauses, and it must be above 0. Unset,
    /// it is eight ninths of the spool budget, which is 90% of the size limit
    /// the deployment declares for the volume under `spool_dir` (8 GiB on the
    /// 10Gi default). With no limit declared it is 8 GiB. With `grpc.spool`
    /// on it is three ninths, or 3 GiB. Past the volume's limit kubelet evicts
    /// the pod.
    pub staged_bytes_cap: Option<u64>,

    /// Free bytes the volume under `spool_dir` needs at startup when staging
    /// holds nothing to upload and the intake spool nothing to archive. Unset,
    /// it is one ninth of the spool budget (1 GiB on the 10Gi default), or
    /// 1 GiB with no declared limit. With `grpc.spool` on it must be above 0,
    /// and it is what `grpc.spool.min_free_bytes` takes when the spool shares
    /// this volume.
    pub min_free_spool_bytes: Option<u64>,

    /// Bytes the quarantine directory under `uploads/` may hold before a file
    /// sent there is removed instead. Unset, it is one ninth of the spool
    /// budget (1 GiB on the 10Gi default), or 1 GiB with no declared limit.
    pub quarantine_bytes_cap: Option<u64>,
}

impl Default for BufferConfig {
    fn default() -> Self {
        Self {
            flush_bytes: 1024 * 1024, // 1 MiB
            flush_age_secs: 60,
            flush_records: 100_000,
            writer_parallelism: 2,
            spool_dir: DEFAULT_SPOOL_DIR.to_string(),
            staged_bytes_cap: None,
            min_free_spool_bytes: None,
            quarantine_bytes_cap: None,
        }
    }
}

/// Routing configuration
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default)]
pub struct RoutingConfig {
    /// Routing mode: "expression" (default) or "topic"
    pub mode: String,

    /// Field paths for expression-based routing (dot notation)
    /// e.g., [`_org_id`, `tags.category`]. Unset, they are `[_org_id]` on
    /// `transport: kafka` and `[_source, _org_id]` on `transport: grpc`. Each
    /// combination of values gets a file of its own, so pick fields with few
    /// distinct values.
    pub expression_fields: Option<Vec<String>>,

    /// Path segment for a field the record does not carry, carries blank or
    /// carries too long to name a folder, and the destination of a record with
    /// no topic under `mode: topic`. `default` is the deployment default org
    /// that `_org_id` takes when no sender set one.
    pub default_segment: String,
}

impl Default for RoutingConfig {
    fn default() -> Self {
        Self {
            mode: "expression".to_string(),
            expression_fields: None,
            default_segment: "default".to_string(),
        }
    }
}

/// `routing.expression_fields` unset on `transport: kafka`: each source's topic
/// is already the first folder.
pub const KAFKA_EXPRESSION_FIELDS: [&str; 1] = ["_org_id"];

/// `routing.expression_fields` unset on `transport: grpc`: a pushed record has
/// no topic, so its `_source` is the first folder.
pub const GRPC_EXPRESSION_FIELDS: [&str; 2] = ["_source", "_org_id"];

/// The env prefix of every variable the archiver reads, and of the scalo
/// cascade. Must equal the deployment contract's `env_prefix`, which the
/// charts build their `<PREFIX>_SECTION__KEY` variables from.
pub const ENV_PREFIX: &str = "DFE_ARCHIVER";

/// Apply flat environment variable overrides.
///
/// Every name is `<prefix>_<KEY>` with a single underscore, because these are
/// the archiver's own sections: `DFE_ARCHIVER_KAFKA_BROKERS`,
/// `DFE_ARCHIVER_DLQ_ENABLED`, `DFE_ARCHIVER_S3_BUCKET`,
/// `DFE_ARCHIVER_DESTINATION`. The double-underscore names
/// (`DFE_ARCHIVER_VERSION_CHECK__ENABLED` and the rest) belong to the scalo
/// runtime sections and reach them through the cascade, never through here.
///
/// Only the `DFE_ARCHIVER_` names are read. `KAFKA_BROKERS` and
/// `ARCHIVER_DESTINATION` reach nothing.
///
/// `DFE_ARCHIVER_MEMORY_*` is absent by design: those names belong to scalo's
/// `MemoryGuard`, which reads them itself. Mapping them here would shadow the
/// guard with an unread second copy, and reject its `0` (auto-detect from the
/// cgroup) as invalid.
impl ApplyFlatEnv for Config {
    fn apply_flat_env(&mut self, prefix: &str) {
        self.apply_transport_env(prefix);
        self.apply_kafka_env(prefix);
        self.apply_dlq_env(prefix);
        self.apply_archive_env(prefix);
    }
}

impl Config {
    /// Which transport carries records in, and where its listener binds. The
    /// chart sets these from the deployment-wide `kafka.mode` dial, so a
    /// brokerless profile authors no config blob to switch the archiver over.
    fn apply_transport_env(&mut self, prefix: &str) {
        if let Some(v) = flat_env::flat_env_string(prefix, "TRANSPORT") {
            self.transport = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "GRPC_LISTEN") {
            self.grpc.listen = Some(v);
        }
        if let Some(v) = flat_env::flat_env_bool(prefix, "GRPC_ALLOW_INSECURE_TRANSPORT") {
            self.grpc.allow_insecure_transport = v;
        }
    }

    /// The broker, its credentials, and which topics to read.
    fn apply_kafka_env(&mut self, prefix: &str) {
        if let Some(v) = flat_env::flat_env_list(prefix, "KAFKA_BROKERS") {
            self.kafka.brokers = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_GROUP_ID") {
            self.kafka.group_id = v;
        }
        if let Some(v) = flat_env::flat_env_list(prefix, "KAFKA_TOPICS") {
            self.kafka.topics = v;
        }
        if let Some(v) = flat_env::flat_env_list(prefix, "KAFKA_TOPIC_INCLUDE") {
            self.kafka.topic_include = v;
        }
        if let Some(v) = flat_env::flat_env_list(prefix, "KAFKA_TOPIC_EXCLUDE") {
            self.kafka.topic_exclude = v;
        }
        if let Some(v) = flat_env::flat_env_parsed::<u64>(prefix, "KAFKA_TOPIC_REFRESH_SECS") {
            self.kafka.topic_refresh_secs = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_SASL_MECHANISM") {
            self.kafka.sasl_mechanism = Some(v);
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_SECURITY_PROTOCOL") {
            self.kafka.security_protocol = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "KAFKA_SASL_USER") {
            self.kafka.sasl_username = Some(v);
        }
        if let Some(v) = flat_env::flat_env_string_sensitive(prefix, "KAFKA_SASL_PASSWORD") {
            self.kafka.sasl_password = Some(SensitiveString::from(v));
        }
        // CA files from the environment are trusted alone, as `trust: bundle`.
        if let Some(v) = flat_env::flat_env_list(prefix, "KAFKA_TLS_CA_PATHS") {
            self.kafka.tls.trust = scalo::tls_config::TrustChoice::Bundle;
            self.kafka.tls.ca_paths = v.into_iter().map(std::path::PathBuf::from).collect();
        }
        if let Some(v) = flat_env::flat_env_bool(prefix, "KAFKA_ALLOW_INSECURE_TRANSPORT") {
            self.kafka.allow_insecure_transport = v;
        }
    }

    /// Fleet-uniform DLQ names. TOPIC routes every entry to one fixed topic
    /// (the per-app standard) rather than per-destination suffix topics.
    fn apply_dlq_env(&mut self, prefix: &str) {
        if let Some(v) = flat_env::flat_env_bool(prefix, "DLQ_ENABLED") {
            self.dlq.enabled = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "DLQ_TOPIC") {
            self.dlq.kafka.routing = scalo::dlq::DlqRouting::Common;
            self.dlq.kafka.common_topic = Some(v);
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "DLQ_MODE") {
            use scalo::dlq::DlqMode;
            use serde::de::{IntoDeserializer, value::Error as ValueError};
            let parsed: Result<DlqMode, ValueError> =
                DlqMode::deserialize(v.as_str().into_deserializer());
            self.dlq.mode = parsed.unwrap_or_else(|e| {
                // A typo'd mode must not silently pick a backend -- cascade
                // includes the file backend, an EROFS no-op deployed, and
                // the archiver aborts boot when that backend fails to init.
                scalo::config::warn_or_hold(format!(
                    "unknown {prefix}_DLQ_MODE {v:?}, using cascade: {e}"
                ));
                DlqMode::Cascade
            });
        }
    }

    /// Where archives are written, how they are flushed and compressed, where
    /// they are staged, and the S3 credentials the same operator supplies.
    fn apply_archive_env(&mut self, prefix: &str) {
        if let Some(v) = flat_env::flat_env_string(prefix, "DESTINATION") {
            self.archive.destination = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "PATH_TEMPLATE") {
            self.archive.path_template = v;
        }
        if let Some(v) = flat_env::flat_env_parsed::<Codec>(prefix, "COMPRESSION_CODEC") {
            self.compression.codec = v;
        }
        if let Some(v) = flat_env::flat_env_parsed::<usize>(prefix, "FLUSH_BYTES") {
            self.buffer.flush_bytes = v;
        }
        if let Some(v) = flat_env::flat_env_parsed::<u64>(prefix, "FLUSH_INTERVAL_SECS") {
            self.buffer.flush_age_secs = v;
        }
        if let Some(v) = flat_env::flat_env_parsed::<usize>(prefix, "MULTIPART_CHUNK_SIZE") {
            self.archive.multipart_chunk_size = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "SPOOL_DIR") {
            self.buffer.spool_dir = v;
        }

        // S3
        if let Some(v) = flat_env::flat_env_string(prefix, "S3_BUCKET") {
            let s3 = self.archive.s3.get_or_insert_with(S3Config::default);
            s3.bucket = v;
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "S3_REGION") {
            let s3 = self.archive.s3.get_or_insert_with(S3Config::default);
            s3.region = Some(v);
        }
        if let Some(v) = flat_env::flat_env_string_sensitive(prefix, "S3_ACCESS_KEY_ID") {
            let s3 = self.archive.s3.get_or_insert_with(S3Config::default);
            s3.access_key_id = Some(v);
        }
        if let Some(v) = flat_env::flat_env_string_sensitive(prefix, "S3_SECRET_ACCESS_KEY") {
            let s3 = self.archive.s3.get_or_insert_with(S3Config::default);
            s3.secret_access_key = Some(SensitiveString::from(v));
        }
        if let Some(v) = flat_env::flat_env_string(prefix, "S3_ENDPOINT") {
            let s3 = self.archive.s3.get_or_insert_with(S3Config::default);
            s3.endpoint = Some(v);
        }
        if let Some(v) = flat_env::flat_env_bool(prefix, "S3_ALLOW_HTTP") {
            let s3 = self.archive.s3.get_or_insert_with(S3Config::default);
            s3.allow_http = v;
        }
        if let Some(v) = flat_env::flat_env_bool(prefix, "ARCHIVE_ALLOW_INSECURE_TRANSPORT") {
            self.archive.allow_insecure_transport = v;
        }
    }
}

/// Normalisation: infer implied settings after all config sources merge.
impl Normalize for Config {
    fn normalize(&mut self) {
        // SASL credentials present -> ensure mechanism is set
        if self.kafka.sasl_username.is_some()
            && self.kafka.sasl_password.is_some()
            && self.kafka.sasl_mechanism.is_none()
        {
            self.kafka.sasl_mechanism = Some("PLAIN".to_string());
        }
        self.routing = self.effective_routing();
    }
}

impl Config {
    /// Register all config sections in the scalo config registry, which drives
    /// redaction of sensitive fields such as `sasl_password`.
    ///
    /// The registry also backs a `/config` dump, but that route belongs to
    /// `scalo::http_server` and the archiver serves only the metrics listener,
    /// so this binary exposes no such endpoint.
    pub fn register_in_registry(&self) {
        use scalo::config::registry;
        registry::register("kafka", &self.kafka);
        registry::register("grpc", &self.grpc);
        registry::register("archive", &self.archive);
        registry::register("buffer", &self.buffer);
        registry::register("routing", &self.routing);
        registry::register("compression", &self.compression);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The block limit follows the flush size plus the transport's record ceiling.
    #[test]
    fn the_block_limit_is_the_flush_size_plus_one_record() {
        let mut config = Config::default();
        config.buffer.flush_bytes = 4096;
        config.grpc.max_message_size = 1000;
        config.transport = TRANSPORT_GRPC.to_string();
        assert_eq!(config.max_block_bytes(), 5096);

        config.transport = TRANSPORT_KAFKA.to_string();
        assert_eq!(config.max_block_bytes(), 4096 + 16 * 1024 * 1024);

        config.buffer.flush_bytes = usize::MAX;
        assert_eq!(config.max_block_bytes(), usize::MAX);
    }

    /// A destination's scheme picks its store and its label, and a scheme no
    /// store has is refused rather than read as a local path.
    #[test]
    fn a_destination_is_read_by_its_scheme() {
        for (destination, label, bucket, path) in [
            ("s3://bucket/a/b", "s3", "bucket", "a/b"),
            ("s3://bucket", "s3", "bucket", ""),
            ("gs://bucket/prefix", "gcs", "bucket", "prefix"),
            ("gcs://bucket/prefix", "gcs", "bucket", "prefix"),
            ("az://container/prefix", "azure", "container", "prefix"),
            ("azure://container/prefix", "azure", "container", "prefix"),
            ("minio://bucket/prefix", "minio", "bucket", "prefix"),
            ("file:///var/data/archive", "file", "", "/var/data/archive"),
            ("/var/data/archive", "file", "", "/var/data/archive"),
        ] {
            let read = Destination::parse(destination).expect(destination);
            assert_eq!((read.bucket, read.path), (bucket, path), "{destination}");
            let config = ArchiveConfig {
                destination: destination.to_string(),
                ..ArchiveConfig::default()
            };
            assert_eq!(config.backend_name(), label, "{destination}");
        }
        for destination in ["ftp://host/path", "S3://bucket", "://bucket"] {
            assert!(
                matches!(Destination::parse(destination), Err(Error::Config(_))),
                "{destination}"
            );
        }
    }
}
