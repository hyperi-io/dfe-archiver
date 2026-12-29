// Project:   dfe-archiver
// File:      crates/archiver/src/config/loader.rs
// Purpose:   Configuration loading with cascade priority
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

use dfe_archiver_core::archive::{PATH_TEMPLATE_PLACEHOLDERS, unknown_placeholders};
use dfe_archiver_core::config::{
    BufferConfig, Config, Destination, ENV_PREFIX, GrpcConfig, KafkaConfig, TRANSPORT_GRPC,
    TRANSPORT_KAFKA,
};
use dfe_archiver_core::routing::encoded_len;
use dfe_archiver_core::{Error, Result};
use dfe_archiver_io::MAX_SPOOLED_RECORD_BYTES;
use dfe_archiver_io::kafka::is_state_topic;
use scalo::compression::{Accepts, Codec};
use tracing::info;

/// The codecs `compression` takes, each at a level in its own range.
const COMPRESSION: Accepts = Accepts::new("compression", &Codec::ALL);

/// Load configuration with cascade: ENV -> .env -> file -> defaults
///
/// Priority (highest to lowest):
/// 1. Environment variables, the flat names and `<PREFIX>_SECTION__KEY`
/// 2. `.env` in the working directory (never a parent's), which scalo's cascade
///    loads only when no config file is named
/// 3. Config file (YAML), which `config_path` names: `--config`, else
///    `DFE_ARCHIVER_CONFIG`
/// 4. Hard-coded defaults
///
/// The file is read once, as the settings layer of scalo's cascade, so the
/// sections scalo owns (`version_check`, `metrics`, `logger`, `self_regulation`,
/// `scaling`) read the same file. With no file named the cascade looks for
/// `settings.yaml` in the working directory, `config/` and `/config/`.
///
/// # Errors
///
/// Returns an error when the config file cannot be read or parsed, or the result fails [`validate_config`].
pub fn load_config(config_path: Option<&str>) -> Result<Config> {
    refuse_removed_env(ENV_PREFIX)?;
    refuse_unknown_codec_env(ENV_PREFIX)?;

    let config: Config = scalo::config::load_typed(config_path, ENV_PREFIX)
        .map_err(|e| Error::Config(format!("failed to load config: {e}")))?;
    if let Some(path) = config_path {
        info!(path = %path, "Loaded configuration");
    }

    validate_config(&config)?;

    // The registry redacts the sensitive fields wherever a section is dumped.
    config.register_in_registry();

    Ok(config)
}

/// Flat env names the `tls` section replaced, each with its replacement.
const REMOVED_ENV: [(&str, &str); 1] = [("KAFKA_SSL_CA_LOCATION", "KAFKA_TLS_CA_PATHS")];

/// Refuse a removed flat env name, which `apply_flat_env` would otherwise skip,
/// so a deployment written for the old name can't run with its CA dropped.
fn refuse_removed_env(prefix: &str) -> Result<()> {
    for (old, new) in REMOVED_ENV {
        if std::env::var_os(format!("{prefix}_{old}")).is_some() {
            return Err(Error::Config(format!(
                "{prefix}_{old} is removed: set {prefix}_{new}"
            )));
        }
    }
    Ok(())
}

/// Refuse a `COMPRESSION_CODEC` no codec answers to, which `apply_flat_env`
/// would otherwise skip with a warning, so a typo can't archive in zstd.
fn refuse_unknown_codec_env(prefix: &str) -> Result<()> {
    let name = format!("{prefix}_COMPRESSION_CODEC");
    match std::env::var(&name) {
        Ok(value) if !value.is_empty() => value
            .parse::<Codec>()
            .map(drop)
            .map_err(|e| Error::Config(format!("{name}: {e}"))),
        _ => Ok(()),
    }
}

/// Refuse a consumer that can't connect, or that would read a topic no exclude list filters.
fn validate_kafka(kafka: &KafkaConfig) -> Result<()> {
    if kafka.brokers.is_empty() {
        return Err(Error::Config("kafka.brokers cannot be empty".to_string()));
    }

    if kafka.group_id.is_empty() {
        return Err(Error::Config("kafka.group_id cannot be empty".to_string()));
    }

    // librdkafka reads a name starting `^` as a pattern, which no exclude list filters.
    if let Some(topic) = kafka
        .topics
        .iter()
        .find(|topic| topic.trim().starts_with('^'))
    {
        return Err(Error::Config(format!(
            "kafka.topics takes names, and '{topic}' is a pattern: name each topic, or empty \
             kafka.topics and list all of them as patterns in kafka.topic_include"
        )));
    }

    if let Some(topic) = kafka
        .topics
        .iter()
        .find(|topic| is_state_topic(topic.trim()))
    {
        return Err(Error::Config(format!(
            "kafka.topics names '{topic}', where a DFE app keeps its own state: it holds no \
             events to archive"
        )));
    }

    if kafka.sasl_mechanism.is_some()
        && (kafka.sasl_username.is_none() || kafka.sasl_password.is_none())
    {
        return Err(Error::Config(
            "kafka.sasl_username and kafka.sasl_password required when sasl_mechanism is set"
                .to_string(),
        ));
    }
    Ok(())
}

/// Validate configuration
///
/// STRUCTURAL faults only -- a contradictory or unusable setting, which the
/// service refuses loudly. A config that is valid and merely EMPTY of work
/// (no destination) is `Config::idle_reason`'s to answer, and the
/// scalo idle gate keeps the service Ready while it waits for one that names
/// work.
///
/// Called by `load_config` and by the `ConfigReloader` on hot-reload.
///
/// # Errors
///
/// Returns [`Error::Config`] naming the first contradictory or unusable setting.
pub fn validate_config(config: &Config) -> Result<()> {
    let known_transports = [TRANSPORT_KAFKA, TRANSPORT_GRPC];
    if !known_transports.contains(&config.transport.as_str()) {
        return Err(Error::Config(format!(
            "transport must be one of: {} (got '{}')",
            known_transports.join(", "),
            config.transport
        )));
    }

    if config.is_direct() {
        if config
            .grpc
            .listen
            .as_ref()
            .is_none_or(|l| l.trim().is_empty())
        {
            return Err(Error::Config(
                "grpc.listen is required when transport is 'grpc'".to_string(),
            ));
        }
        if config.grpc.recv_timeout_ms == 0 {
            return Err(Error::Config(
                "grpc.recv_timeout_ms must be at least 1: at 0 a receive returns at once, \
                 and an idle listener uses a whole core"
                    .to_string(),
            ));
        }
        if config.grpc.recv_buffer_size == 0 {
            return Err(Error::Config(
                "grpc.recv_buffer_size must be at least 1: at 0 the listener has no room for a record"
                    .to_string(),
            ));
        }
        require_spool(&config.grpc, &config.buffer)?;
    } else {
        validate_kafka(&config.kafka)?;
    }

    require_counts(config)?;

    // A zero cap would pause intake before the first staged byte, for good.
    if config.buffer.staged_bytes_cap == Some(0) {
        return Err(Error::Config(
            "buffer.staged_bytes_cap must be greater than 0: intake pauses once staged bytes reach it"
                .to_string(),
        ));
    }

    // Staging creates `uploads/` under this directory, so an empty value
    // resolves under the container's working directory, which the app user
    // cannot write, and the boot fails with an errno the operator cannot place.
    if config.buffer.spool_dir.trim().is_empty() {
        return Err(Error::Config(
            "buffer.spool_dir cannot be empty".to_string(),
        ));
    }

    Destination::parse(&config.archive.destination)?;

    // An unsupported placeholder is not substituted and not dropped: it reaches
    // the object store as literal braces in the key, baked into every object
    // already written, so it is refused at startup instead.
    let unknown = unknown_placeholders(&config.archive.path_template);
    if !unknown.is_empty() {
        return Err(Error::Config(format!(
            "archive.path_template has unsupported placeholders: {} (supported: {})",
            unknown.join(", "),
            PATH_TEMPLATE_PLACEHOLDERS.join(", ")
        )));
    }

    if config.archive.multipart_chunk_size > 0
        && config.archive.multipart_chunk_size < 5 * 1024 * 1024
    {
        return Err(Error::Config(
            "archive.multipart_chunk_size must be at least 5MB (5242880 bytes)".to_string(),
        ));
    }

    require_gcs_key_json(config)?;

    COMPRESSION
        .check(config.compression)
        .map_err(|e| Error::Config(e.to_string()))?;

    // `Router::route` honours "expression" and treats every other value as
    // "topic", so without this check a misspelt mode is indistinguishable from
    // the default at runtime and the configured path layout never appears.
    let valid_routing_modes = ["topic", "expression"];
    if !valid_routing_modes.contains(&config.routing.mode.as_str()) {
        return Err(Error::Config(format!(
            "routing.mode must be one of: {} (got '{}')",
            valid_routing_modes.join(", "),
            config.routing.mode
        )));
    }

    // Expression mode with no fields yields the same path as topic mode, and
    // additionally rejects non-JSON payloads. Never what was intended.
    if config.routing.mode == "expression"
        && config
            .effective_routing()
            .expression_fields
            .is_none_or(|fields| fields.is_empty())
    {
        return Err(Error::Config(
            "routing.expression_fields cannot be empty when routing.mode is 'expression'"
                .to_string(),
        ));
    }

    require_key_room(config)?;
    require_dlq_topic_names(config)?;

    // The direct transport has no DLQ, so its settings reach nothing there.
    if !config.is_direct() {
        config
            .dlq
            .validate()
            .map_err(|e| Error::Config(format!("dlq: {e}")))?;
    }

    Ok(())
}

/// Refuse a layout whose key is too long before a record adds to it: with
/// every folder at `routing.default_segment` no file could be opened.
fn require_key_room(config: &Config) -> Result<()> {
    let routing = config.effective_routing();
    let folders = if routing.mode == "expression" {
        routing.expression_fields.as_ref().map_or(1, Vec::len)
    } else {
        1
    };
    let shortest = folders * (encoded_len(&routing.default_segment) + 1) - 1;
    let room = config.max_destination_bytes();
    if shortest > room {
        return Err(Error::Config(format!(
            "archive.destination and archive.path_template leave {room} bytes for the routed folders, and routing.default_segment in each takes {shortest}: shorten one of them"
        )));
    }
    Ok(())
}

/// Refuse an intake spool that could take no push, or would answer a push it
/// had not kept.
fn require_spool(grpc: &GrpcConfig, buffer: &BufferConfig) -> Result<()> {
    let spool = &grpc.spool;
    if !spool.enabled {
        return Ok(());
    }
    let fault = if !grpc.acknowledgements.enabled {
        "grpc.spool.enabled needs grpc.acknowledgements.enabled: a push is answered once the spool holds it"
            .to_string()
    } else if spool
        .path
        .as_ref()
        .is_some_and(|path| path.trim().is_empty())
    {
        "grpc.spool.path cannot be empty: leave it unset for the default".to_string()
    } else if spool.max_bytes == Some(0) {
        "grpc.spool.max_bytes must be greater than 0: pushes are refused once the spool reaches it"
            .to_string()
    } else if let Some(key) = [
        ("grpc.spool.min_free_bytes", spool.min_free_bytes),
        ("buffer.min_free_spool_bytes", buffer.min_free_spool_bytes),
    ]
    .into_iter()
    .find_map(|(key, set)| (set == Some(0)).then_some(key))
    {
        format!(
            "{key} must be greater than 0 with grpc.spool.enabled: a spool that fills its volume leaves no room for the archive files that empty it"
        )
    } else if grpc.max_message_size > MAX_SPOOLED_RECORD_BYTES {
        format!(
            "grpc.max_message_size cannot pass {MAX_SPOOLED_RECORD_BYTES} with grpc.spool.enabled: a larger record does not fit one spool entry"
        )
    } else {
        return Ok(());
    };
    Err(Error::Config(fault))
}

/// Refuse a zero for a count the pipeline cannot run at zero.
/// `kafka.batch_size` is read by the receive loop on both transports.
fn require_counts(config: &Config) -> Result<()> {
    for (value, key, what) in [
        (
            config.kafka.batch_size,
            "kafka.batch_size",
            "how many records one receive takes, on either transport",
        ),
        (
            config.buffer.flush_bytes,
            "buffer.flush_bytes",
            "the size at which a destination's buffer flushes into its archive file",
        ),
        (
            config.buffer.flush_records,
            "buffer.flush_records",
            "the record count at which a destination's buffer flushes into its archive file",
        ),
        (
            config.buffer.writer_parallelism,
            "buffer.writer_parallelism",
            "how many object-store uploads run at once",
        ),
        (
            config.archive.max_concurrent_writes,
            "archive.max_concurrent_writes",
            "how many batches are written at once, and files closed at once when every file closes",
        ),
    ] {
        if value == 0 {
            return Err(Error::Config(format!(
                "{key} must be greater than 0: it is {what}"
            )));
        }
    }
    Ok(())
}

/// Refuse a `gcs.service_account_key` that is not JSON: the GCS client parses
/// it as the key itself, so a path there fails every client build and leaves
/// the writes retrying.
fn require_gcs_key_json(config: &Config) -> Result<()> {
    let key = config
        .archive
        .gcs
        .as_ref()
        .and_then(|gcs| gcs.service_account_key.as_ref());
    if key.is_some_and(|key| !key.expose().trim_start().starts_with('{')) {
        return Err(Error::Config(
            "archive.gcs.service_account_key holds the service account key's JSON itself, \
             and a path to the key file goes in archive.gcs.credentials_path"
                .to_string(),
        ));
    }
    Ok(())
}

/// Refuse per-table DLQ routing under expression routing: it names each DLQ
/// topic after the record's destination, whose segments are joined with `/`,
/// which no Kafka topic name can hold, so every dead letter fails delivery.
fn require_dlq_topic_names(config: &Config) -> Result<()> {
    let dlq = &config.dlq;
    if !config.is_direct()
        && config.routing.mode == "expression"
        && dlq.enabled
        && dlq.kafka.enabled
        && dlq.mode != scalo::dlq::DlqMode::FileOnly
        && dlq.kafka.routing == scalo::dlq::DlqRouting::PerTable
    {
        return Err(Error::Config(
            "dlq.kafka.routing: per_table names a topic after each archive destination, \
             and expression routing puts a '/' in every one, which no Kafka topic can hold \
             (use dlq.kafka.routing: common)"
                .to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use scalo::compression::Compression;
    use scalo::config::flat_env::Normalize;

    #[test]
    fn test_default_config_is_valid() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];

        validate_config(&config).expect("default config should be valid");
    }

    /// Every key and flat env name the `tls` section replaced fails the load,
    /// naming the one to set, so an old config never runs with its CA dropped.
    #[test]
    fn a_removed_tls_key_fails_the_load_naming_its_replacement() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("config.yaml");
        for (yaml, replacement) in [
            (
                "kafka:\n  ssl_ca_location: /ca.pem\n",
                "tls.ca_paths with tls.trust: bundle",
            ),
            (
                "kafka:\n  ssl_ca_location: null\n",
                "tls.ca_paths with tls.trust: bundle",
            ),
            ("kafka:\n  tls:\n    ca_path: /ca.pem\n", "ca_paths"),
        ] {
            std::fs::write(&path, yaml).expect("write config");
            let error = load_config(Some(&path.display().to_string()))
                .expect_err(yaml)
                .to_string();
            assert!(error.contains(replacement), "{yaml}: {error}");
        }

        let name = format!("{ENV_PREFIX}_KAFKA_SSL_CA_LOCATION");
        let error = temp_env::with_var(&name, Some("/ca.pem"), || refuse_removed_env(ENV_PREFIX))
            .expect_err(&name)
            .to_string();
        assert!(
            error.contains(&format!("{ENV_PREFIX}_KAFKA_TLS_CA_PATHS")),
            "{error}"
        );
    }

    /// A nested env var reaches its field beside a config file, over what the
    /// file sets and where the file sets nothing.
    #[test]
    fn nested_env_reaches_a_field_under_a_config_file() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("config.yaml");
        std::fs::write(
            &path,
            "transport: grpc\ngrpc:\n  listen: \"0.0.0.0:6000\"\nbuffer:\n  flush_bytes: 4096\n",
        )
        .expect("write config");

        let config = temp_env::with_vars(
            [
                (format!("{ENV_PREFIX}_GRPC__LISTEN"), Some("127.0.0.1:7001")),
                (format!("{ENV_PREFIX}_BUFFER__FLUSH_RECORDS"), Some("17")),
            ],
            || load_config(Some(path.to_str().expect("utf-8 path"))),
        )
        .expect("config loads");
        assert_eq!(config.grpc.listen.as_deref(), Some("127.0.0.1:7001"));
        assert_eq!(config.buffer.flush_records, 17);
        assert_eq!(config.buffer.flush_bytes, 4096);
    }

    /// A key the archiver no longer reads is ignored, so a config file that
    /// still carries one loads with the rest of its section applied.
    #[test]
    fn a_key_the_archiver_does_not_read_still_loads() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("config.yaml");
        std::fs::write(
            &path,
            "buffer:\n  backpressure_pause_secs: 5\n  flush_bytes: 4096\n",
        )
        .expect("write config");

        let config = load_config(Some(path.to_str().expect("utf-8 path"))).expect("config loads");
        assert_eq!(config.buffer.flush_bytes, 4096);
    }

    #[test]
    fn test_default_dlq_routes_common_to_standard_topic() {
        let config = Config::default();
        assert_eq!(config.dlq.kafka.routing, scalo::dlq::DlqRouting::Common);
        assert_eq!(
            config.dlq.kafka.common_topic.as_deref(),
            Some("dfe_archiver_dlq")
        );
        assert_eq!(
            config.dlq.file.path,
            std::path::PathBuf::from("/var/spool/dfe/dlq")
        );
    }

    /// A config file takes the archiver's DLQ defaults for every `dlq` field it
    /// leaves out, not scalo's `/var/spool/scalo/dlq`, per-table routing and
    /// 512 KiB payload cap, whether it has no `dlq:` key or a partial one.
    #[test]
    fn a_config_file_gets_the_archiver_dlq_defaults_it_does_not_set() {
        use scalo::dlq::DlqMode;
        let cases = [
            ("", DlqMode::Cascade, 5000),
            ("dlq:\n  mode: kafka_only\n", DlqMode::KafkaOnly, 5000),
            (
                "dlq:\n  kafka:\n    send_timeout_ms: 1000\n",
                DlqMode::Cascade,
                1000,
            ),
        ];
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("config.yaml");
        for (dlq, mode, send_timeout_ms) in cases {
            std::fs::write(
                &path,
                format!("kafka:\n  brokers: [\"localhost:9092\"]\n{dlq}"),
            )
            .expect("write config");

            let config =
                load_config(Some(path.to_str().expect("utf-8 path"))).expect("config loads");
            let dlq_config = &config.dlq;
            assert_eq!(dlq_config.mode, mode, "{dlq:?}");
            assert_eq!(dlq_config.kafka.send_timeout_ms, send_timeout_ms, "{dlq:?}");
            assert_eq!(
                dlq_config.file.path,
                std::path::PathBuf::from("/var/spool/dfe/dlq"),
                "{dlq:?}"
            );
            assert_eq!(
                dlq_config.kafka.routing,
                scalo::dlq::DlqRouting::Common,
                "{dlq:?}"
            );
            assert_eq!(
                dlq_config.kafka.common_topic.as_deref(),
                Some("dfe_archiver_dlq"),
                "{dlq:?}"
            );
            assert_eq!(dlq_config.max_payload_bytes, Some(1 << 30), "{dlq:?}");
        }
    }

    /// Per-table DLQ routing names a Kafka topic after each destination, and
    /// expression routing puts a `/` in every one, which no topic name holds.
    #[test]
    fn per_table_dlq_routing_is_refused_where_destinations_hold_a_slash() {
        use scalo::dlq::{DlqMode as M, DlqRouting as R};
        let cases = [
            ("expression", R::PerTable, M::Cascade, true, false),
            ("expression", R::PerTable, M::KafkaOnly, true, false),
            ("expression", R::PerTable, M::FanOut, true, false),
            ("expression", R::PerTable, M::FileOnly, true, true),
            ("expression", R::PerTable, M::Cascade, false, true),
            ("expression", R::Common, M::Cascade, true, true),
            ("topic", R::PerTable, M::Cascade, true, true),
        ];
        for (routing_mode, routing, mode, enabled, valid) in cases {
            let mut config = Config::default();
            config.kafka.brokers = vec!["localhost:9092".to_string()];
            config.routing.mode = routing_mode.to_string();
            config.dlq.kafka.routing = routing;
            config.dlq.mode = mode;
            config.dlq.enabled = enabled;
            let case = format!("{routing_mode} {routing:?} {mode:?} enabled={enabled}");
            match validate_config(&config) {
                Ok(()) => assert!(valid, "{case}: accepted"),
                Err(e) => {
                    assert!(!valid, "{case}: {e}");
                    assert!(e.to_string().contains("dlq.kafka.routing"), "{case}: {e}");
                }
            }
        }
    }

    /// The direct transport turns the DLQ off, so its settings are checked on Kafka alone.
    #[test]
    fn a_dlq_with_nowhere_to_write_is_refused() {
        use scalo::dlq::DlqMode as M;
        // (transport, mode, file backend, kafka backend, dlq enabled, accepted)
        let cases = [
            ("kafka", M::Cascade, true, true, true, true),
            ("kafka", M::KafkaOnly, false, true, true, true),
            ("kafka", M::KafkaOnly, true, false, true, false),
            ("kafka", M::FileOnly, false, true, true, false),
            ("kafka", M::Cascade, false, false, true, false),
            ("kafka", M::Cascade, false, false, false, true),
            ("grpc", M::KafkaOnly, true, false, true, true),
        ];
        for (transport, mode, file, kafka, enabled, accepted) in cases {
            let mut config = Config {
                transport: transport.to_string(),
                ..Default::default()
            };
            config.kafka.brokers = vec!["localhost:9092".to_string()];
            config.dlq.mode = mode;
            config.dlq.file.enabled = file;
            config.dlq.kafka.enabled = kafka;
            config.dlq.enabled = enabled;
            let got = validate_config(&config).map_err(|e| e.to_string());
            let case = format!("{transport} {mode:?} file={file} kafka={kafka} enabled={enabled}");
            assert_eq!(got.is_ok(), accepted, "{case}: {got:?}");
            if let Err(e) = got {
                assert!(e.contains("dlq: "), "{case}: {e}");
            }
        }
    }

    #[test]
    fn a_state_topic_or_a_pattern_in_the_list_is_refused() {
        let cases = [
            (vec!["main_land"], None),
            (vec!["my_bookmarks_land", "browser_bookmarks"], None),
            (
                vec!["main_land", "dfe_receiver_wec_bookmarks"],
                Some("'dfe_receiver_wec_bookmarks'"),
            ),
            (vec!["main_land", "^dfe_.*"], Some("kafka.topic_include")),
        ];
        for (topics, refusal) in cases {
            let mut config = Config::default();
            config.kafka.brokers = vec!["localhost:9092".to_string()];
            config.kafka.topics = topics.iter().map(|t| (*t).to_string()).collect();
            match validate_config(&config) {
                Ok(()) => assert!(refusal.is_none(), "{topics:?}: accepted"),
                Err(e) => {
                    let named = refusal.unwrap_or("nothing, it was to be accepted");
                    assert!(e.to_string().contains(named), "{topics:?}: {e}");
                }
            }
        }
    }

    #[test]
    fn test_empty_brokers_fails() {
        let mut config = Config::default();
        config.kafka.brokers = vec![];

        let result = validate_config(&config);
        assert!(result.is_err());
    }

    /// A codec name no codec answers to, in the environment, stops the load
    /// naming the variable. A name in another case reads as that codec, and an
    /// empty value leaves the default.
    #[test]
    fn an_unknown_codec_in_the_environment_is_refused() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("config.yaml");
        std::fs::write(&path, "kafka:\n  brokers: [\"localhost:9092\"]\n").expect("write config");
        let path = path.display().to_string();
        let name = format!("{ENV_PREFIX}_COMPRESSION_CODEC");
        let default = Config::default().compression.codec;
        let cases = [
            ("gzip", Some(Codec::Gzip)),
            ("GZIP", Some(Codec::Gzip)),
            ("", Some(default)),
            ("gzp", None),
        ];
        for (value, codec) in cases {
            match temp_env::with_var(&name, Some(value), || load_config(Some(&path))) {
                Ok(config) => assert_eq!(Some(config.compression.codec), codec, "{value:?}"),
                Err(e) => {
                    assert!(codec.is_none(), "{value:?}: {e}");
                    assert!(e.to_string().contains(&name), "{e}");
                }
            }
        }
    }

    /// A level the codec doesn't take, or outside its range, fails validation.
    #[test]
    fn a_compression_level_the_codec_does_not_take_fails() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        let cases = [
            (Compression::new(Codec::Zstd), true),
            (Compression::new(Codec::Zstd).with_level(22), true),
            (Compression::new(Codec::Zstd).with_level(23), false),
            (Compression::new(Codec::Gzip).with_level(9), true),
            (Compression::new(Codec::Gzip).with_level(0), false),
            (Compression::new(Codec::Lz4), true),
            (Compression::new(Codec::Lz4).with_level(1), false),
            (Compression::new(Codec::Snappy).with_level(1), false),
            (Compression::NONE, true),
            (Compression::NONE.with_level(1), false),
        ];
        for (compression, valid) in cases {
            config.compression = compression;
            assert_eq!(
                validate_config(&config).is_ok(),
                valid,
                "{compression} should {}",
                if valid { "validate" } else { "fail" }
            );
        }
    }

    /// The compression block takes `codec`, in lower case, and `level`. Any
    /// other key or spelling stops the load at that name.
    #[test]
    fn a_compression_block_with_an_unknown_key_or_codec_fails_the_load() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("config.yaml");
        for (compression, named) in [
            ("enabled: false\n", "enabled"),
            ("codec: zstd\n  enabled: true\n", "enabled"),
            ("codec: Zstd\n", "expected one of none, zstd"),
            ("codec: bogus\n", "at line 4"),
            ("level: 5\n", "codec"),
        ] {
            std::fs::write(
                &path,
                format!("kafka:\n  brokers: [\"localhost:9092\"]\ncompression:\n  {compression}"),
            )
            .expect("write config");
            let error = load_config(Some(&path.display().to_string()))
                .expect_err(compression)
                .to_string();
            assert!(error.contains(named), "{compression}: {error}");
        }
    }

    /// An unset level takes the named codec's default, not zstd's.
    #[test]
    fn a_compression_block_naming_only_a_codec_takes_the_codecs_default_level() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let path = dir.path().join("config.yaml");
        std::fs::write(
            &path,
            "kafka:\n  brokers: [\"localhost:9092\"]\ncompression:\n  codec: gzip\n",
        )
        .expect("write config");
        let config = load_config(Some(&path.display().to_string())).expect("config loads");
        assert_eq!(config.compression, Compression::new(Codec::Gzip));
        assert_eq!(config.compression.effective_level(), Some(6));
        assert_eq!(
            Config::default().compression,
            Compression::new(Codec::Zstd),
            "no compression block is zstd at its default level"
        );
    }

    #[test]
    fn test_normalize_infers_sasl_mechanism() {
        let mut config = Config::default();
        config.kafka.sasl_username = Some("user".to_string());
        config.kafka.sasl_password = Some(
            dfe_archiver_core::config::sensitive::SensitiveString::from("pass"),
        );
        config.normalize();

        assert_eq!(config.kafka.sasl_mechanism, Some("PLAIN".to_string()));
    }

    #[test]
    fn test_empty_spool_dir_fails() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.buffer.spool_dir = String::new();

        let err = validate_config(&config).expect_err("empty spool_dir should fail");
        assert!(
            err.to_string().contains("buffer.spool_dir"),
            "error must name the setting: {err}"
        );
    }

    #[test]
    fn test_empty_group_id_fails() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.kafka.group_id = String::new();

        assert!(validate_config(&config).is_err());
    }

    /// An archiver with nowhere to write is valid and IDLE, never a refusal:
    /// the deployment stands it up before an operator names a destination, and
    /// a refusal there is a crash loop with no probe surface.
    #[test]
    fn test_empty_destination_is_idle_not_invalid() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.kafka.topics = vec!["default_land".to_string()];
        config.archive.destination = String::new();

        validate_config(&config).expect("an empty destination is not a structural fault");
        assert_eq!(
            config.idle_reason(),
            Some("archive.destination is empty -- nowhere to write")
        );
    }

    #[test]
    fn a_destination_no_store_answers_to_fails() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.archive.destination = "ftp://host/archive".to_string();

        let err = validate_config(&config).expect_err("ftp:// names no store");
        assert!(err.to_string().contains("archive.destination"), "{err}");
    }

    /// With no topics named the bus form discovers every topic `topic_exclude` keeps, so a destination is all it needs.
    #[test]
    fn test_the_bus_form_has_work_with_or_without_topics() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.archive.destination = "file:///tmp/archive".to_string();

        validate_config(&config).expect("an empty topic list is not a structural fault");
        assert_eq!(config.idle_reason(), None);

        config.kafka.topics = vec!["default_land".to_string()];
        assert_eq!(config.idle_reason(), None);

        config.kafka.topics = vec![];
        config.kafka.topic_include = vec!["_land$".to_string()];
        assert_eq!(config.idle_reason(), None);
    }

    /// A bound listener has work the moment a sender dials it, and nothing in
    /// the config says whether one will.
    #[test]
    fn test_a_bound_listener_is_never_idle_for_want_of_topics() {
        let mut config = Config {
            transport: TRANSPORT_GRPC.to_string(),
            ..Config::default()
        };
        config.archive.destination = "file:///tmp/archive".to_string();
        config.kafka.brokers = vec![];
        config.kafka.topics = vec![];

        validate_config(&config).expect("the direct form needs no broker");
        assert_eq!(config.idle_reason(), None);
    }

    #[test]
    fn test_direct_transport_without_a_listen_address_fails() {
        let mut config = Config {
            transport: TRANSPORT_GRPC.to_string(),
            ..Config::default()
        };
        config.grpc.listen = None;

        assert!(
            validate_config(&config).is_err(),
            "transport: grpc with no listen address can never receive anything"
        );
    }

    /// The default binds the push port the deployment contract declares, so a direct config needs no `grpc` block.
    #[test]
    fn test_direct_transport_listens_on_the_push_port_by_default() {
        let config: Config = scalo::yaml::from_str(
            "transport: grpc\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("parse");

        validate_config(&config).expect("a direct config with no grpc block is valid");
        assert_eq!(config.grpc.listen.as_deref(), Some("0.0.0.0:6000"));
        assert_eq!(config.grpc.listen_tls, None, "no section serves plaintext");
    }

    /// A spool that could take no push, or whose pushes are answered before it
    /// holds them, is refused with the key to change.
    #[test]
    fn an_intake_spool_that_cannot_keep_a_push_is_refused() {
        let cases = [
            ("spool: {enabled: true}", None),
            (
                "spool: {enabled: true, path: /data/intake, max_bytes: 1}",
                None,
            ),
            ("spool: {enabled: true}, max_message_size: 66060288", None),
            (
                "spool: {enabled: true}, max_message_size: 66060289",
                Some("grpc.max_message_size"),
            ),
            (
                "spool: {enabled: true}, acknowledgements: {enabled: false}",
                Some("grpc.acknowledgements.enabled"),
            ),
            ("spool: {enabled: true, path: ' '}", Some("grpc.spool.path")),
            (
                "spool: {enabled: true, max_bytes: 0}",
                Some("grpc.spool.max_bytes"),
            ),
            (
                "spool: {enabled: true, min_free_bytes: 0}",
                Some("grpc.spool.min_free_bytes"),
            ),
            // Off, none of it is read.
            (
                "spool: {max_bytes: 0, min_free_bytes: 0}, acknowledgements: {enabled: false}",
                None,
            ),
        ];
        for (grpc, refused) in cases {
            let config: Config = scalo::yaml::from_str(
                &format!("transport: grpc\ngrpc: {{{grpc}}}\n"),
                "config.yaml",
                scalo::yaml::Profile::Config,
            )
            .expect(grpc);
            match (validate_config(&config), refused) {
                (Ok(()), None) => {}
                (Err(e), Some(key)) => assert!(e.to_string().contains(key), "{grpc}: {e}"),
                (got, _) => panic!("{grpc}: {got:?}"),
            }
        }

        let mut config = Config {
            transport: TRANSPORT_GRPC.to_string(),
            ..Config::default()
        };
        config.buffer.min_free_spool_bytes = Some(0);
        validate_config(&config).expect("no spool to leave room for");
        config.grpc.spool.enabled = true;
        let refused = validate_config(&config).expect_err("no room to archive a full spool");
        assert!(
            refused.to_string().contains("buffer.min_free_spool_bytes"),
            "{refused}"
        );
    }

    /// The spool is `intake` beside the staged files unless a path is set.
    #[test]
    fn the_intake_spool_lives_beside_the_staged_files_by_default() {
        let mut config = Config::default();
        config.buffer.spool_dir = "/data".to_string();
        assert_eq!(
            config.intake_spool_dir(),
            std::path::Path::new("/data/intake")
        );
        config.grpc.spool.path = Some("/other".to_string());
        assert_eq!(config.intake_spool_dir(), std::path::Path::new("/other"));
    }

    /// A `grpc.listen_tls` section loads into scalo's server TLS config.
    #[test]
    fn test_direct_transport_listen_tls_loads() {
        use scalo::tls::{ClientAuth, CryptoProfile, ServerTlsConfig};

        let config: Config = scalo::yaml::from_str(
            "transport: grpc\ngrpc:\n  listen_tls:\n    profile: cnsa2\n    \
             cert_file: /etc/tls/tls.crt\n    key_file: /etc/tls/tls.key\n    \
             ca_files: /etc/tls/ca.crt\n    client_auth: required\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("a listen_tls section loads");

        validate_config(&config).expect("a TLS listener config is valid");
        assert_eq!(
            config.grpc.listen_tls,
            Some(ServerTlsConfig {
                profile: CryptoProfile::Cnsa2,
                ca_files: vec!["/etc/tls/ca.crt".into()],
                client_auth: ClientAuth::Required,
                ..ServerTlsConfig::from_files("/etc/tls/tls.crt", "/etc/tls/tls.key")
            })
        );
    }

    #[test]
    fn test_unknown_transport_fails() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.transport = "rabbit".to_string();

        assert!(validate_config(&config).is_err());
    }

    /// The archiver compiles in two of scalo's transports, so every other one
    /// has to be refused at boot rather than accepted into a binary that cannot
    /// build it.
    #[test]
    fn test_the_uncompiled_scalo_transports_are_refused() {
        for name in ["memory", "file", "pipe", "http"] {
            let mut config = Config::default();
            config.kafka.brokers = vec!["localhost:9092".to_string()];
            config.transport = name.to_string();

            let error = validate_config(&config)
                .expect_err(&format!("transport '{name}' is not compiled in"))
                .to_string();
            assert!(
                error.contains(TRANSPORT_KAFKA) && error.contains(TRANSPORT_GRPC),
                "the refusal must name the two that do work, got: {error}"
            );
        }
    }

    #[test]
    fn test_default_transport_is_the_bus() {
        let config = Config::default();
        assert_eq!(config.transport, TRANSPORT_KAFKA);
        assert!(!config.is_direct());
    }

    #[test]
    fn test_sasl_mechanism_without_credentials_fails() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.kafka.sasl_mechanism = Some("PLAIN".to_string());
        config.kafka.sasl_username = None;
        config.kafka.sasl_password = None;

        assert!(validate_config(&config).is_err());
    }

    /// A zero size or record threshold would flush every record on its own,
    /// zero upload slots would never upload, zero writes at once would never
    /// write, and a zero batch receives nothing while the listener keeps
    /// answering pushes, on either transport.
    #[test]
    fn a_zero_count_or_size_fails() {
        let keys = [
            "kafka.batch_size",
            "buffer.flush_bytes",
            "buffer.flush_records",
            "buffer.writer_parallelism",
            "archive.max_concurrent_writes",
        ];
        for transport in [TRANSPORT_KAFKA, TRANSPORT_GRPC] {
            for key in keys {
                let mut config = Config {
                    transport: transport.to_string(),
                    ..Config::default()
                };
                match key {
                    "kafka.batch_size" => config.kafka.batch_size = 0,
                    "buffer.flush_bytes" => config.buffer.flush_bytes = 0,
                    "buffer.flush_records" => config.buffer.flush_records = 0,
                    "buffer.writer_parallelism" => config.buffer.writer_parallelism = 0,
                    _ => config.archive.max_concurrent_writes = 0,
                }
                let err = validate_config(&config).expect_err(key);
                assert!(err.to_string().contains(key), "{transport}: {err}");
            }
        }
    }

    /// A zero wait makes every receive return at once, so an idle listener's
    /// loop never sleeps, and a zero buffer has no room for a record. `kafka`
    /// reads neither key.
    #[test]
    fn a_zero_receive_wait_or_buffer_fails_on_grpc() {
        for (transport, key, value, valid) in [
            (TRANSPORT_GRPC, "grpc.recv_timeout_ms", 0, false),
            (TRANSPORT_GRPC, "grpc.recv_timeout_ms", 1, true),
            (TRANSPORT_KAFKA, "grpc.recv_timeout_ms", 0, true),
            (TRANSPORT_GRPC, "grpc.recv_buffer_size", 0, false),
            (TRANSPORT_GRPC, "grpc.recv_buffer_size", 1, true),
            (TRANSPORT_KAFKA, "grpc.recv_buffer_size", 0, true),
        ] {
            let mut config = Config {
                transport: transport.to_string(),
                ..Config::default()
            };
            match key {
                "grpc.recv_timeout_ms" => config.grpc.recv_timeout_ms = value,
                _ => config.grpc.recv_buffer_size = usize::try_from(value).expect("a small size"),
            }
            let checked = validate_config(&config);
            assert_eq!(
                checked.is_ok(),
                valid,
                "{transport} {key} {value}: {checked:?}"
            );
            if let Err(e) = checked {
                let message = e.to_string();
                assert!(message.contains(key), "{message}");
                assert!(message.contains("at least 1"), "{message}");
            }
        }
    }

    #[test]
    fn a_zero_staged_bytes_cap_fails() {
        let config = Config {
            buffer: dfe_archiver_core::config::BufferConfig {
                staged_bytes_cap: Some(0),
                ..Default::default()
            },
            ..Config::default()
        };
        let err = validate_config(&config).expect_err("a zero staged cap pauses intake for good");
        assert!(err.to_string().contains("buffer.staged_bytes_cap"), "{err}");
    }

    #[test]
    fn test_multipart_chunk_size_too_small() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.archive.multipart_chunk_size = 1024; // 1KB < 5MB minimum

        assert!(validate_config(&config).is_err());
    }

    /// `Router::route` matches `routing.mode` on the exact string "expression"
    /// and treats everything else as topic routing. An unvalidated `mode:
    /// expresion` (or `Expression`) therefore archives by topic: the configured
    /// per-org path layout never appears, and no log, metric or startup check
    /// reports the mode as ignored.
    #[test]
    fn test_unknown_routing_mode_fails() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.routing.mode = "expresion".to_string();

        assert!(
            validate_config(&config).is_err(),
            "a misspelt routing.mode must be rejected, not silently treated as 'topic'"
        );
    }

    /// `mode: expression` with no `expression_fields` produces the same path as
    /// topic routing, so the routing it names cannot fire -- and it is strictly
    /// worse than topic mode, because expression routing parses every payload as
    /// JSON and errors on anything that is not.
    #[test]
    fn test_expression_routing_without_fields_fails() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.routing.mode = "expression".to_string();
        config.routing.expression_fields = Some(vec![]);

        assert!(
            validate_config(&config).is_err(),
            "expression routing with an empty field list can never route on anything"
        );
    }

    #[test]
    fn test_valid_routing_modes_pass() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];

        config.routing.mode = "topic".to_string();
        assert!(validate_config(&config).is_ok(), "topic mode is valid");

        config.routing.mode = "expression".to_string();
        config.routing.expression_fields = Some(vec!["_org_id".to_string()]);
        assert!(validate_config(&config).is_ok(), "expression mode is valid");

        config.routing.expression_fields = None;
        assert!(
            validate_config(&config).is_ok(),
            "unset fields take the transport's default"
        );
    }

    #[test]
    fn test_unset_expression_fields_take_the_transports_default() {
        let kafka = Config::default();
        assert_eq!(
            kafka.effective_routing().expression_fields,
            Some(vec!["_org_id".to_string()]),
            "a Kafka topic already names the source"
        );

        let grpc = Config {
            transport: TRANSPORT_GRPC.to_string(),
            ..Config::default()
        };
        assert_eq!(
            grpc.effective_routing().expression_fields,
            Some(vec!["_source".to_string(), "_org_id".to_string()]),
            "a pushed record has no topic, so _source names the first folder"
        );

        let mut configured = grpc;
        configured.routing.expression_fields = Some(vec!["_org_id".to_string()]);
        configured.normalize();
        assert_eq!(
            configured.routing.expression_fields,
            Some(vec!["_org_id".to_string()]),
            "a configured list wins over the default"
        );
    }

    #[test]
    fn test_normalize_resolves_unset_expression_fields_from_the_transport() {
        let mut config = Config {
            transport: TRANSPORT_GRPC.to_string(),
            ..Config::default()
        };
        config.normalize();
        assert_eq!(
            config.routing.expression_fields,
            Some(vec!["_source".to_string(), "_org_id".to_string()])
        );
    }

    /// An unsupported placeholder would reach every object key as literal braces.
    #[test]
    fn test_unsupported_path_template_placeholder_fails() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.archive.path_template = "{topic}/{year}/{month}/{day}/{hour}".to_string();

        let err = validate_config(&config).expect_err("{topic} is not substituted");
        assert!(
            err.to_string().contains("{topic}"),
            "error must name the placeholder: {err}"
        );

        config.archive.path_template = "{date}/{hour}".to_string();
        let err = validate_config(&config).expect_err("{date} is not substituted");
        assert!(
            err.to_string().contains("{date}"),
            "error must name the placeholder: {err}"
        );
    }

    #[test]
    fn test_supported_path_template_placeholders_pass() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.archive.path_template =
            "{year}/{month}/{day}/{hour}/{minute}/{timestamp}/{seq}".to_string();

        validate_config(&config).expect("every supported placeholder is valid");
    }

    /// A layout is refused once its shortest key is past the store's limit, and
    /// a local destination has a longer one.
    #[test]
    fn a_layout_with_no_room_for_a_key_is_refused() {
        let mut config = Config::default();
        config.kafka.brokers = vec!["localhost:9092".to_string()];
        config.archive.destination = "s3://archive/logs".to_string();
        let room = config.max_destination_bytes();
        let template = config.archive.path_template.clone();
        // The one default field takes `default`.
        let spare = room - "default".len();
        config.archive.path_template = "k".repeat(spare) + &template;
        validate_config(&config).expect("the shortest key fits exactly");

        config.archive.path_template = "k".repeat(spare + 1) + &template;
        let err = validate_config(&config).expect_err("one byte past it");
        assert!(err.to_string().contains("archive.path_template"), "{err}");

        config.archive.destination = "file:///archive/logs".to_string();
        validate_config(&config).expect("a local path may be longer");
    }

    /// Both ack-capable sections default on, and each turns off on its own.
    #[test]
    fn test_acknowledgements_default_on_and_turn_off_per_transport() {
        let config = Config::default();
        assert!(config.kafka.acknowledgements.enabled);
        assert!(config.grpc.acknowledgements.enabled);

        let parsed: Config = scalo::yaml::from_str(
            "kafka:\n  acknowledgements:\n    enabled: false\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("parse");
        assert!(!parsed.kafka.acknowledgements.enabled);
        assert!(parsed.grpc.acknowledgements.enabled);
        validate_config(&parsed).expect("acknowledgements off is a valid config");
    }

    /// Held offsets stay in memory for as long as a file is open, so an unset
    /// roll interval shortens to 300 s while offsets are held.
    #[test]
    fn test_unset_roll_interval_is_300_while_offsets_are_held() {
        let held = Config::default();
        assert!(held.holds_offsets());
        assert_eq!(held.archive.roll_interval_secs, None);
        assert_eq!(held.roll_interval_secs(), 300);
        assert_eq!(held.long_held_roll_interval(), None);

        let acks_off: Config = scalo::yaml::from_str(
            "kafka:\n  acknowledgements:\n    enabled: false\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("parse");
        assert!(!acks_off.holds_offsets());
        assert_eq!(acks_off.roll_interval_secs(), 3600);
    }

    /// The direct transport answers each push before its file completes, so
    /// a kill loses what the open files hold: an unset roll interval is 300 s
    /// there too, and an operator's value still wins.
    #[test]
    fn test_unset_roll_interval_is_300_on_the_direct_transport() {
        let direct = Config {
            transport: TRANSPORT_GRPC.to_string(),
            ..Config::default()
        };
        assert!(!direct.holds_offsets());
        assert_eq!(direct.archive.roll_interval_secs, None);
        assert_eq!(direct.roll_interval_secs(), 300);
        assert_eq!(direct.long_held_roll_interval(), None);

        let configured: Config = scalo::yaml::from_str("transport: grpc\ngrpc:\n  listen: \"0.0.0.0:6000\"\narchive:\n  roll_interval_secs: 3600\n", "config.yaml", scalo::yaml::Profile::Config)
        .expect("parse");
        assert!(configured.is_direct());
        validate_config(&configured).expect("a direct config with a roll interval is valid");
        assert_eq!(configured.roll_interval_secs(), 3600);
        assert_eq!(
            configured.long_held_roll_interval(),
            None,
            "no offset is held on the direct transport, so nothing to warn about"
        );

        // The spool holds each record until its file completes, as Kafka does.
        let mut spooled = configured;
        spooled.grpc.spool.enabled = true;
        assert!(spooled.holds_offsets());
        assert_eq!(spooled.long_held_roll_interval(), Some(3600));
    }

    /// An operator's roll interval is respected even with offsets held, and a
    /// long one is flagged for the startup warning.
    #[test]
    fn test_a_configured_roll_interval_wins_over_the_held_offsets_default() {
        let long: Config = scalo::yaml::from_str(
            "archive:\n  roll_interval_secs: 3600\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("parse");
        assert!(long.holds_offsets());
        assert_eq!(long.roll_interval_secs(), 3600);
        assert_eq!(long.long_held_roll_interval(), Some(3600));

        let short: Config = scalo::yaml::from_str(
            "archive:\n  roll_interval_secs: 60\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("parse");
        assert_eq!(short.roll_interval_secs(), 60);
        assert_eq!(short.long_held_roll_interval(), None);

        let at_the_line: Config = scalo::yaml::from_str(
            "archive:\n  roll_interval_secs: 900\n",
            "config.yaml",
            scalo::yaml::Profile::Config,
        )
        .expect("parse");
        assert_eq!(at_the_line.long_held_roll_interval(), None);
    }

    /// `service_account_key` reaches the GCS client as the key's JSON, so a
    /// path there fails every client build, and every write with it.
    #[test]
    fn a_gcs_service_account_key_is_json_and_a_path_is_refused() {
        use dfe_archiver_core::config::GcsConfig;
        use dfe_archiver_core::config::sensitive::SensitiveString;
        let cases = [
            (r#"{"type":"service_account"}"#, true),
            ("  {\n  \"type\": \"service_account\"\n}", true),
            ("/path/to/key.json", false),
            ("", false),
        ];
        for (key, valid) in cases {
            let mut config = Config::default();
            config.kafka.brokers = vec!["localhost:9092".to_string()];
            config.archive.gcs = Some(GcsConfig {
                service_account_key: Some(SensitiveString::from(key)),
                ..GcsConfig::default()
            });
            let result = validate_config(&config);
            if valid {
                result.unwrap_or_else(|e| panic!("{key:?}: {e}"));
            } else {
                let err = result.expect_err(key).to_string();
                assert!(err.contains("credentials_path"), "{key:?}: {err}");
            }
        }
    }

    /// Every YAML example under the README's storage backends loads and
    /// validates as written, so an operator who copies one gets a config the
    /// archiver accepts.
    #[test]
    fn the_readme_storage_examples_are_valid_configs() {
        let readme = include_str!("../../../../README.md");
        let section = readme
            .split_once("## Storage Backends")
            .and_then(|(_, rest)| rest.split("\n## ").next())
            .expect("a Storage Backends section");
        let examples: Vec<&str> = section
            .split("```yaml\n")
            .skip(1)
            .filter_map(|block| block.split_once("```").map(|(yaml, _)| yaml))
            .collect();
        assert!(examples.len() >= 4, "{examples:?}");
        for yaml in examples {
            let mut config: Config =
                scalo::yaml::from_str(yaml, "README.md", scalo::yaml::Profile::Config)
                    .unwrap_or_else(|e| panic!("{yaml}: {e}"));
            config.kafka.brokers = vec!["localhost:9092".to_string()];
            validate_config(&config).unwrap_or_else(|e| panic!("{yaml}: {e}"));
        }
    }

    #[test]
    fn test_s3_config_default_allow_http_is_false() {
        // Security invariant: S3 config must default to HTTPS-only.
        let cfg = dfe_archiver_core::config::S3Config::default();
        assert!(
            !cfg.allow_http,
            "S3Config::default().allow_http must be false (HTTPS required)"
        );
    }

    #[test]
    fn test_s3_config_serde_round_trip_with_allow_http() {
        use dfe_archiver_core::config::S3Config;
        // Round-trip via YAML to ensure allow_http persists.
        let mut cfg = S3Config {
            bucket: "test-bucket".into(),
            allow_http: true,
            ..Default::default()
        };
        let yaml = scalo::yaml::to_string(&cfg).expect("serialise");
        let parsed: S3Config =
            scalo::yaml::from_str(&yaml, "config.yaml", scalo::yaml::Profile::Config)
                .expect("deserialise");
        assert!(parsed.allow_http);
        assert_eq!(parsed.bucket, "test-bucket");

        // Absent field should deserialise to false (#[serde(default)]).
        cfg.allow_http = false;
        let yaml_no_flag = "bucket: test-bucket\n";
        let parsed: S3Config =
            scalo::yaml::from_str(yaml_no_flag, "config.yaml", scalo::yaml::Profile::Config)
                .expect("deserialise no flag");
        assert!(!parsed.allow_http);
    }
}
