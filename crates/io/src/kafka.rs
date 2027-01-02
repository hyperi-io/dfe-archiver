// Project:   dfe-archiver
// File:      crates/io/src/kafka.rs
// Purpose:   Kafka transport adapter wrapping scalo
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

use dfe_archiver_core::config::KafkaConfig;
use dfe_archiver_core::types::KafkaMessage;
use dfe_archiver_core::{Error, Result};
use scalo::SelfRegulationGovernor;
use scalo::transport::ack::{DeliveryGuarantee, EffectiveGuarantee, GuaranteeReason};
use scalo::transport::{
    DeliveryStatus, KafkaToken, KafkaTransport, SinkConfirmation, TransportBase, TransportError,
    TransportReceiver,
};
use tracing::{debug, info, trace, warn};

use crate::transport::ReceivedBatch;

/// Transport adapter wrapping the scalo Kafka transport
pub struct TransportAdapter {
    transport: KafkaTransport,
    /// `kafka.acknowledgements.enabled`: every offset handed out waits for its
    /// release, rather than being committed at receipt.
    held: bool,
}

impl TransportAdapter {
    /// Create a new transport adapter.
    ///
    /// When `governor` is `Some`, the self-regulation inbound brake is attached
    /// to the Kafka receiver: under memory pressure the consumer's ASSIGNED
    /// partitions are paused (the member stays in the group -- no rebalance) and
    /// resumed once pressure clears. This is the pause-partitions gate for a
    /// Kafka-source stage, and nothing on the outbound archive drain is gated.
    /// With `governor` `None` (self-regulation disabled) no gate is attached.
    ///
    /// With `acknowledgements.enabled` the transport is armed before its first
    /// receive: it then tracks every offset it hands out and commits each
    /// partition only up to its lowest offset not yet released.
    ///
    /// # Errors
    /// Returns error if connection fails
    pub async fn new(
        config: &KafkaConfig,
        governor: Option<&SelfRegulationGovernor>,
    ) -> Result<Self> {
        let held = config.acknowledgements.enabled;
        info!(
            brokers = %config.brokers.join(","),
            group_id = %config.group_id,
            topics = ?config.topics,
            governed = governor.is_some(),
            acknowledgements = held,
            "Creating Kafka transport via scalo"
        );

        let hs_config = consumer_config(config);
        let transport = KafkaTransport::receiver(&hs_config)
            .await
            .map_err(|e| Error::transport_with("transport creation failed", e))?
            .with_acknowledgements(config.acknowledgements);

        // Attach the self-regulation pause-partitions gate over the runtime's
        // shared pressure (the gate is evaluated automatically inside `recv`).
        let transport = match governor {
            Some(gov) => gov.attach_kafka_gate(transport),
            None => transport,
        };

        if held && let Some(control) = transport.ack_control() {
            control.arm();
        }

        Ok(Self { transport, held })
    }

    /// Receive a batch from Kafka, each record with its commit token.
    ///
    /// The transport's tokens pair 1:1 with its records, in order, because
    /// [`convert_config`] sets no inbound filter to remove any.
    ///
    /// Safe to drop at any point, since nothing is awaited once the batch is
    /// taken. With acknowledgements off, the caller then commits it with
    /// [`commit_receipt`](Self::commit_receipt).
    ///
    /// # Errors
    /// [`Error::Shutdown`] once the transport is closed, or a transport error
    /// when the receive fails otherwise.
    pub async fn recv(&self, max_messages: usize) -> Result<ReceivedBatch> {
        let batch = self
            .transport
            .recv(max_messages)
            .await
            .map_err(|e| match e {
                TransportError::Closed => Error::Shutdown,
                other => Error::transport_with("recv failed", other),
            })?;

        debug!(count = batch.records.len(), "Received batch from Kafka");

        let messages: Vec<KafkaMessage> = batch
            .records
            .into_iter()
            .zip(batch.commit_tokens)
            .map(|(record, token)| {
                trace!(
                    topic = %token.topic,
                    partition = token.partition,
                    offset = token.offset,
                    payload_bytes = record.payload.len(),
                    "Received Kafka message"
                );
                KafkaMessage::new(record.payload, token)
            })
            .collect();

        Ok(ReceivedBatch {
            messages,
            ..ReceivedBatch::default()
        })
    }

    /// With acknowledgements off, commit the batch the caller holds. Held, this
    /// does nothing, because each record commits once it is released.
    pub async fn commit_receipt(&self, messages: &[KafkaMessage]) {
        if self.held || messages.is_empty() {
            return;
        }
        let tokens: Vec<KafkaToken> = messages.iter().map(|m| m.token().clone()).collect();
        // A missed commit only re-reads the records after a restart.
        if let Err(e) = self
            .transport
            .release(&tokens, DeliveryStatus::Delivered)
            .await
        {
            warn!(error = %e, "Commit at receipt failed");
        }
    }

    /// Release the records `tokens` names with `status`.
    ///
    /// Held, a release commits each partition up to its lowest offset not yet
    /// released, and an `Errored` release keeps its offsets below every later
    /// commit until the process restarts. With acknowledgements off the batch
    /// was committed at receipt, so this does nothing.
    ///
    /// # Errors
    /// Returns error if the commit the release allows fails.
    pub async fn release(&self, tokens: &[KafkaToken], status: DeliveryStatus) -> Result<()> {
        if !self.held || tokens.is_empty() {
            return Ok(());
        }
        self.transport
            .release(tokens, status)
            .await
            .map_err(|e| Error::transport_with("release failed", e))?;
        debug!(count = tokens.len(), ?status, "Released Kafka offsets");
        Ok(())
    }

    /// Whether released offsets reach the commit, so the caller has to hold
    /// each record's offset until the record is written.
    #[must_use]
    pub fn holds_offsets(&self) -> bool {
        self.held
    }

    /// Records handed out and not yet released.
    #[must_use]
    pub fn held_records(&self) -> u64 {
        if !self.held {
            return 0;
        }
        self.transport
            .ack_control()
            .map_or(0, |control| control.held().count)
    }

    /// Records past this pod's read position, summed over its partitions.
    ///
    /// The committed-offset lag grows by up to a roll interval of intake while
    /// open files hold their commit, so the `kafka_lag` scaling term reads
    /// this instead: it counts unread backlog whatever the commit policy.
    /// Requires librdkafka statistics on the consumer, which `convert_config`
    /// forces on.
    #[must_use]
    pub fn position_lag(&self) -> i64 {
        self.transport.total_position_lag().max(0)
    }

    /// The delivery guarantee this source gives into a sink that confirms as
    /// `sink` does.
    #[must_use]
    pub fn guarantee(&self, sink: SinkConfirmation) -> (DeliveryGuarantee, GuaranteeReason) {
        let effective = EffectiveGuarantee::of(self.transport.ack_control(), sink);
        (effective.guarantee, effective.reason)
    }

    /// Check if transport is healthy
    #[must_use]
    pub fn is_healthy(&self) -> bool {
        self.transport.is_healthy()
    }

    /// Close transport connection
    ///
    /// # Errors
    ///
    /// Returns a transport error when the close fails.
    pub async fn close(&self) -> Result<()> {
        info!("Closing Kafka transport");
        self.transport
            .close()
            .await
            .map_err(|e| Error::transport_with("close failed", e))?;
        Ok(())
    }
}

const STATE_TOPIC_PREFIX: &str = "dfe_";
const STATE_TOPIC_SUFFIX: &str = "_bookmarks";

/// Whether a DFE app keeps its own state in this topic, `dfe_<app>_<what>_bookmarks`, and so
/// it holds no events to archive.
#[must_use]
pub fn is_state_topic(topic: &str) -> bool {
    topic
        .strip_prefix(STATE_TOPIC_PREFIX)
        .is_some_and(|rest| rest.ends_with(STATE_TOPIC_SUFFIX))
}

/// The most one fetch asks for. A larger record still arrives.
const FETCH_BYTES: i32 = 1_048_576;
const MESSAGE_MAX: &str = "message.max.bytes";

/// [`convert_config`], set to fetch from Kafka in small blocks.
fn consumer_config(config: &KafkaConfig) -> scalo::transport::KafkaConfig {
    let mut consumer = convert_config(config);
    consumer.sizing.consumer.fetch_max_bytes = Some(FETCH_BYTES);
    consumer.sizing.consumer_librdkafka.extend(
        [
            ("queued.max.messages.kbytes", "16384".to_string()),
            ("fetch.queue.backoff.ms", "50".to_string()),
        ]
        .map(|(key, value)| (key.to_string(), value)),
    );
    // librdkafka refuses a client whose `message.max.bytes` is over its `fetch.max.bytes`.
    let fetch = config.librdkafka_overrides.get("fetch.max.bytes");
    consumer.librdkafka_overrides.insert(
        MESSAGE_MAX.to_string(),
        fetch.cloned().unwrap_or_else(|| FETCH_BYTES.to_string()),
    );
    consumer
}

/// Convert local config to the scalo transport config.
///
/// Public because the DLQ producer rides the SAME conversion as the consumer
/// transport -- dead-letters must land on the broker the data came from.
pub fn convert_config(config: &KafkaConfig) -> scalo::transport::KafkaConfig {
    // `position_lag()`, and so the `kafka_lag` scaling term, and the `rdkafka_*`
    // gauges read 0 with librdkafka's statistics off, so the interval is set
    // here whatever scalo's default is. An operator's own entry replaces it.
    let mut librdkafka_overrides = config.librdkafka_overrides.clone();
    librdkafka_overrides
        .entry("statistics.interval.ms".to_string())
        .or_insert_with(|| "5000".to_string());

    // Added here so an operator's own `topic_exclude` can't drop it.
    let mut topic_exclude = config.topic_exclude.clone();
    let state_topics = format!("^{STATE_TOPIC_PREFIX}.*{STATE_TOPIC_SUFFIX}$");
    if !topic_exclude.contains(&state_topics) {
        topic_exclude.push(state_topics);
    }

    scalo::transport::KafkaConfig {
        // An empty topic list discovers instead, so a source added after this
        // pod started is archived without a restart; scalo's refresh loop
        // subscribes when the first matching topic appears.
        auto_discover: config.topics.is_empty(),
        topic_include: config.topic_include.clone(),
        topic_exclude,
        topic_refresh_secs: config.topic_refresh_secs,
        // The archiver keeps the record as it arrived, so a source with both
        // topics is archived from the landing one -- the reverse of the
        // loader's rule.
        topic_suppression_rules: vec![scalo::transport::kafka::SuppressionRule {
            preferred_suffix: "_land".to_string(),
            suppressed_suffix: "_load".to_string(),
        }],
        // A non-empty `group` and subscribed `topics` make this a consumer, and
        // nothing produces on it, so no idle producer is built.
        brokers: config.brokers.clone(),
        group: config.group_id.clone(),
        topics: config.topics.clone(),
        sasl_mechanism: config.sasl_mechanism.clone(),
        sasl_username: config.sasl_username.clone(),
        sasl_password: config.sasl_password.clone(),
        security_protocol: config.security_protocol.clone(),
        tls: config.tls.clone(),
        allow_insecure_transport: config.allow_insecure_transport,
        session_timeout_ms: config.session_timeout_ms,
        max_poll_interval_ms: config.max_poll_interval_ms,
        // Use manual commit for at-least-once delivery
        enable_auto_commit: false,
        librdkafka_overrides,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use dfe_archiver_core::config::KafkaConfig;
    use rdkafka::ClientContext;
    use rdkafka::statistics::{Partition, Statistics, Topic};
    use scalo::transport::kafka::{KafkaTransport, StatsContext, total_consumer_lag};

    use super::{MESSAGE_MAX, consumer_config, convert_config};

    fn overrides(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    /// Unset, the transport gets only the statistics interval the lag signal
    /// needs; an operator map is passed through with that interval added.
    #[test]
    fn librdkafka_overrides_reach_the_transport_with_statistics_kept_on() {
        let unset = convert_config(&KafkaConfig::default());
        assert_eq!(
            unset.librdkafka_overrides,
            overrides(&[("statistics.interval.ms", "5000")])
        );

        let config = KafkaConfig {
            librdkafka_overrides: overrides(&[("message.max.bytes", "8388608")]),
            ..KafkaConfig::default()
        };
        assert_eq!(
            convert_config(&config).librdkafka_overrides,
            overrides(&[
                ("message.max.bytes", "8388608"),
                ("statistics.interval.ms", "5000"),
            ])
        );
    }

    /// The fetch settings the consumer runs with, and a client librdkafka builds from them.
    #[tokio::test]
    async fn the_consumer_fetches_in_small_blocks_unless_an_override_says_otherwise() {
        const KEYS: [&str; 4] = [
            "fetch.max.bytes",
            MESSAGE_MAX,
            "queued.max.messages.kbytes",
            "fetch.queue.backoff.ms",
        ];
        // The operator's overrides, and the value of each key.
        type Case = (&'static [(&'static str, &'static str)], [&'static str; 4]);
        let cases: [Case; 9] = [
            (&[], ["1048576", "1048576", "16384", "50"]),
            (
                &[("fetch.max.bytes", "2097152")],
                ["2097152", "2097152", "16384", "50"],
            ),
            (
                &[("fetch.max.bytes", "262144")],
                ["262144", "262144", "16384", "50"],
            ),
            (
                &[("message.max.bytes", "8388608")],
                ["1048576", "1048576", "16384", "50"],
            ),
            (
                &[
                    ("fetch.max.bytes", "8388608"),
                    ("message.max.bytes", "4194304"),
                ],
                ["8388608", "8388608", "16384", "50"],
            ),
            (
                &[
                    ("fetch.max.bytes", "262144"),
                    ("message.max.bytes", "8388608"),
                ],
                ["262144", "262144", "16384", "50"],
            ),
            (
                &[("fetch.max.bytes", "0x40000")],
                ["0x40000", "0x40000", "16384", "50"],
            ),
            (
                &[("queued.max.messages.kbytes", "2048")],
                ["1048576", "1048576", "2048", "50"],
            ),
            (
                &[("fetch.queue.backoff.ms", "1000")],
                ["1048576", "1048576", "16384", "1000"],
            ),
        ];
        for (own, want) in cases {
            let consumer = consumer_config(&KafkaConfig {
                brokers: vec!["127.0.0.1:1".into()],
                topics: vec!["events_land".into()],
                librdkafka_overrides: overrides(own),
                ..KafkaConfig::default()
            });
            let mut runs = consumer.sizing.resolved_consumer_map();
            runs.extend(consumer.librdkafka_overrides.clone());
            let runs = KEYS.map(|key| runs.get(key).map_or("", String::as_str));
            assert_eq!(runs, want, "{own:?}");
            let built = KafkaTransport::receiver(&consumer).await;
            assert!(built.is_ok(), "{own:?}: {:?}", built.err());
        }
    }

    /// `kafka.tls` is scalo's client section, handed to the transport whole.
    #[test]
    fn the_tls_section_reaches_the_transport() {
        let config = KafkaConfig {
            security_protocol: "SSL".to_string(),
            tls: scalo::tls_config::ClientTlsConfig {
                trust: scalo::tls_config::TrustChoice::Bundle,
                ca_paths: vec!["/etc/kafka/ca.pem".into()],
                ..Default::default()
            },
            ..KafkaConfig::default()
        };
        assert_eq!(convert_config(&config).tls, config.tls);
    }

    /// An unset topic list and include list discover every topic the excludes keep.
    #[test]
    fn an_unset_topic_include_discovers_every_topic() {
        let unset = convert_config(&KafkaConfig::default());
        assert!(unset.auto_discover);
        assert_eq!(unset.topic_include, Vec::<String>::new());
    }

    /// The configured excludes are kept, and an app's state topics are always one of them.
    #[test]
    fn state_topics_are_excluded_whatever_the_operator_lists() {
        const STATE: &str = "^dfe_.*_bookmarks$";
        let list = |patterns: &[&str]| -> Vec<String> {
            patterns.iter().map(|p| (*p).to_string()).collect()
        };
        let scalo_list = scalo::transport::KafkaConfig::default().topic_exclude;
        let mut with_state = scalo_list.clone();
        with_state.push(STATE.to_string());
        let cases = [
            (scalo_list, with_state),
            (list(&["^audit_"]), list(&["^audit_", STATE])),
            (list(&[]), list(&[STATE])),
            (list(&[STATE, "_dlq$"]), list(&[STATE, "_dlq$"])),
        ];
        for (configured, want) in cases {
            let config = KafkaConfig {
                topic_exclude: configured,
                ..KafkaConfig::default()
            };
            assert_eq!(convert_config(&config).topic_exclude, want);
        }

        let discovery = convert_config(&KafkaConfig::default());
        let filters = scalo::transport::kafka::TopicFilters::new(
            &discovery.topic_include,
            &discovery.topic_exclude,
        )
        .expect("the default patterns compile");
        for (topic, state) in [
            ("dfe_receiver_wec_bookmarks", true),
            ("filebeat_land", false),
            ("browser_bookmarks", false),
            ("dfe_bookmarks_land", false),
        ] {
            assert_eq!(filters.passes(topic), !state, "{topic}: discovery");
            assert_eq!(super::is_state_topic(topic), state, "{topic}: by name");
        }
    }

    /// An interval the operator names is theirs, not replaced by the default.
    #[test]
    fn an_operator_statistics_interval_is_kept() {
        let config = KafkaConfig {
            librdkafka_overrides: overrides(&[("statistics.interval.ms", "10000")]),
            ..KafkaConfig::default()
        };
        assert_eq!(
            convert_config(&config)
                .librdkafka_overrides
                .get("statistics.interval.ms")
                .map(String::as_str),
            Some("10000")
        );
    }

    /// The lag behind `position_lag` counts records past the read position, so
    /// the records an open file holds uncommitted are never read as backlog.
    #[test]
    fn position_lag_counts_unread_records_never_held_ones() {
        // Committed at 10, read to 60, 100 on the broker: 50 held, 40 unread.
        let partition = Partition {
            partition: 0,
            committed_offset: 10,
            app_offset: 60,
            hi_offset: 100,
            ls_offset: 100,
            consumer_lag: 90,
            ..Partition::default()
        };
        let mut topic = Topic {
            topic: "events".to_string(),
            ..Topic::default()
        };
        topic.partitions.insert(0, partition);
        let mut stats = Statistics::default();
        stats.topics.insert("events".to_string(), topic);

        let context = StatsContext::new();
        context.stats(stats);

        assert_eq!(context.total_position_lag(), 40);
        assert_eq!(
            total_consumer_lag(&context.get_metrics()),
            90,
            "the committed lag counts the held records as backlog"
        );
    }
}
