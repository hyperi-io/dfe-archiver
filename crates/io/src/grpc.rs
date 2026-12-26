// Project:   dfe-archiver
// File:      crates/io/src/grpc.rs
// Purpose:   Push-listener transport adapter for the direct transport
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! The receive side of the direct transport.
//!
//! On a deployment with no broker dfe-receiver fans a matched record out to the
//! loader AND here, over the same scalo Push RPC.
//! The archiver is the server: it binds the listener and converts each pushed
//! record into the `KafkaMessage` the rest of the pipeline already speaks.
//!
//! With `grpc.spool` on, one thread owns the disk spool. It receives, writes
//! and syncs each batch, answers its senders, hands the records on, and pops
//! their blocks once the pipeline releases them. The run loop drops a receive
//! half way on every flush, and a spool call dropped half way could lose its
//! place. Compressing and syncing a block takes milliseconds, which on a
//! runtime worker would hold up every task queued behind it.

use bytes::Bytes;
use compact_str::CompactString;
use dfe_archiver_core::config::GrpcConfig;
use dfe_archiver_core::types::KafkaMessage;
use dfe_archiver_core::{Error, Result};
use scalo::SelfRegulationGovernor;
use scalo::governor::UnifiedPressure;
use scalo::memory::MemoryGuard;
use scalo::transport::ack::{DeliveryGuarantee, EffectiveGuarantee, GuaranteeReason};
use scalo::transport::{
    AcknowledgementsConfig, DeliveryStatus, GrpcConfig as TransportGrpcConfig, GrpcToken,
    GrpcTransport, KafkaToken, SinkConfirmation, TransportBase, TransportError, TransportReceiver,
    WorkBatch,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::spool::{BlockSpool, Replayed, SpoolSettings, SpoolShared, SpoolStats};
use crate::transport::ReceivedBatch;

/// Batches written to the spool and waiting for the run loop.
const HANDED_ON: usize = 1;

/// How long popping released blocks may hold up the next receive.
const SETTLE_SLICE: Duration = Duration::from_millis(50);

/// The longest an idle receive or a busy run loop keeps the spool from being
/// looked after, so neither sets how late health shows that it recovered.
const SPOOL_TICK_MS: u64 = 100;

/// The spool behind a listener that answers once its records are on disk.
pub struct PushSpool {
    pub settings: SpoolSettings,
    /// Leased the bytes of held pushes and of blocks being read back.
    pub memory_guard: Arc<MemoryGuard>,
}

/// Adapter wrapping the scalo `GrpcTransport` in receive mode.
pub struct PushTransportAdapter {
    transport: Arc<GrpcTransport>,
    /// The topic of a record pushed with no routing key: empty, which routing
    /// gives no topic folder. Held once so each such record costs a refcount.
    no_topic: Arc<str>,
    /// `grpc.acknowledgements`, reported through the delivery guarantee.
    acknowledgements: AcknowledgementsConfig,
    /// The run loop's end of the disk spool, with `grpc.spool` on.
    spooled: Option<Spooled>,
}

impl PushTransportAdapter {
    /// Bind the Push listener.
    ///
    /// `governor` sheds pushes with `Unavailable` while its pressure holds, as
    /// the Kafka consumer pauses its partitions.
    ///
    /// Without a `spool` the listener is never armed: a record is released only
    /// when its archive file completes, at the roll interval, so a held answer
    /// would outlive every sender's deadline and the sender would resend the
    /// same records each time. It answers each push once its records are
    /// queued. With one it answers once they are on disk.
    ///
    /// # Errors
    /// Returns an error when `config.listen` is unset, the bind fails, or the
    /// spool cannot be opened or given a thread.
    pub async fn new(
        config: &GrpcConfig,
        governor: Option<&SelfRegulationGovernor>,
        spool: Option<PushSpool>,
    ) -> Result<Self> {
        let transport_config = transport_config(config, spool.is_some())?;
        info!(
            listen = transport_config.listen.as_deref().unwrap_or_default(),
            tls = transport_config.listen_tls.is_some(),
            governed = governor.is_some(),
            spooled = spool.is_some(),
            "Binding the scalo Push listener"
        );

        let builder =
            GrpcTransport::builder(&transport_config).acknowledgements(config.acknowledgements);
        let builder = match governor {
            Some(governor) => builder.pressure(governor.pressure()),
            None => builder,
        };
        // Opened before the bind, so no push arrives with nowhere to keep it.
        let (builder, spool) = match spool {
            Some(PushSpool {
                settings,
                memory_guard,
            }) => {
                let spool = BlockSpool::open(settings, Arc::clone(&memory_guard)).await?;
                (builder.armed(true).memory_guard(memory_guard), Some(spool))
            }
            None => (builder, None),
        };
        let transport = builder
            .start()
            .await
            .map_err(|e| Error::transport_with("Push listener bind failed", e))?;

        let transport = Arc::new(transport);
        let no_topic: Arc<str> = Arc::from("");
        let spooled = spool
            .map(|spool| {
                let pressure = governor.map(SelfRegulationGovernor::pressure);
                Spooled::start(config, &transport, &no_topic, spool, pressure)
            })
            .transpose()?;
        Ok(Self {
            transport,
            no_topic,
            acknowledgements: config.acknowledgements,
            spooled,
        })
    }

    /// Receive a batch of pushed records.
    ///
    /// The sender names the destination through the record's routing key, and
    /// a record with none has an empty topic. The commit-token sequence stands
    /// in for the Kafka offset, so the buffer's per-message accounting is
    /// unchanged.
    ///
    /// After [`close`](Self::close) this returns the records already answered,
    /// then [`Error::Shutdown`]. With the spool on, the spool's thread has
    /// already sized the batch and `max_messages` is not used.
    ///
    /// # Errors
    /// [`Error::Shutdown`] once the listener is closed and drained,
    /// [`Error::IntakeStopped`] when the spool's thread ended with nobody asking
    /// it to, or a transport error when the receive fails otherwise.
    pub async fn recv(&self, max_messages: usize) -> Result<ReceivedBatch> {
        if let Some(spooled) = &self.spooled {
            return spooled.recv().await;
        }
        let batch = self
            .transport
            .recv(max_messages)
            .await
            .map_err(|e| match e {
                TransportError::Closed => Error::Shutdown,
                other => Error::transport_with("Push recv failed", other),
            })?;

        debug!(
            count = batch.records.len(),
            dlq = batch.dlq_entries.len(),
            "Received batch from the Push listener"
        );

        let messages = batch
            .records
            .into_iter()
            .zip(batch.commit_tokens)
            .map(|(record, token)| {
                message(
                    &self.no_topic,
                    record.key,
                    record.payload,
                    record.metadata.timestamp_ms,
                    token.seq,
                )
            })
            .collect();

        // The listener answered at enqueue, so no filtered token waits for a release.
        Ok(ReceivedBatch {
            messages,
            dlq_entries: batch.dlq_entries,
            ..ReceivedBatch::default()
        })
    }

    /// Release the records `tokens` names, whose archive files are durable or
    /// which were settled for good. An `Errored` release keeps them in the
    /// spool for the next start. Without the spool this does nothing.
    pub fn release(&self, tokens: &[KafkaToken], status: DeliveryStatus) {
        if let Some(spooled) = &self.spooled
            && status.should_commit()
        {
            let seqs = tokens.iter().map(|token| token.offset.cast_unsigned());
            spooled.shared.release(seqs);
        }
    }

    /// Whether the spool holds each record until it is released.
    #[must_use]
    pub fn holds_records(&self) -> bool {
        self.spooled.is_some()
    }

    /// Records handed out and not yet released.
    #[must_use]
    pub fn held_records(&self) -> u64 {
        self.spooled
            .as_ref()
            .map_or(0, |spooled| spooled.shared.held_records())
    }

    /// Whether an earlier process left records in the spool at start.
    #[must_use]
    pub fn has_backlog(&self) -> bool {
        self.spooled.as_ref().is_some_and(|spooled| spooled.backlog)
    }

    /// What the spool holds and has done, or `None` with it off.
    #[must_use]
    pub fn spool_stats(&self) -> Option<SpoolStats> {
        self.spooled.as_ref().map(|spooled| spooled.shared.stats())
    }

    /// The delivery guarantee of the archive copy on this transport.
    ///
    /// Best effort without the spool: the listener answers at enqueue because
    /// the archive sink cannot confirm a record within a sender's deadline.
    /// With it the answer proves a durable local write, whatever the sink.
    #[must_use]
    pub fn guarantee(&self) -> (DeliveryGuarantee, GuaranteeReason) {
        if self.spooled.is_none() {
            return direct_guarantee(self.acknowledgements);
        }
        let effective =
            EffectiveGuarantee::of(self.transport.ack_control(), SinkConfirmation::Local);
        (effective.guarantee, effective.reason)
    }

    /// Whether the listener is serving, and the spool's thread with it.
    #[must_use]
    pub fn is_healthy(&self) -> bool {
        self.transport.is_healthy() && !self.spooled.as_ref().is_some_and(Spooled::has_ended)
    }

    /// Stop accepting pushes. The records already answered stay queued for
    /// [`recv`](Self::recv), and nothing more of a backlog replays.
    ///
    /// # Errors
    /// Returns an error when the transport close fails.
    pub async fn close(&self) -> Result<()> {
        info!("Closing the Push listener");
        if let Some(spooled) = &self.spooled {
            spooled.closing.cancel();
        }
        self.transport
            .close()
            .await
            .map_err(|e| Error::transport_with("Push listener close failed", e))
    }

    /// Pop what was released and close the spool, once nothing more will be
    /// released. The next start replays what is left. Past `limit` the spool's
    /// thread is told to stop where it is.
    pub async fn finish(&self, limit: Duration) {
        let Some(spooled) = &self.spooled else {
            return;
        };
        spooled.finish.cancel();
        if tokio::time::timeout(limit, spooled.ended.cancelled())
            .await
            .is_err()
        {
            warn!(
                ?limit,
                "The intake spool did not close in time; the restart may archive released records again"
            );
            spooled.abandon.cancel();
        }
    }
}

/// What the run loop holds of the thread that owns the spool.
struct Spooled {
    shared: Arc<SpoolShared>,
    batches: tokio::sync::Mutex<mpsc::Receiver<Result<ReceivedBatch>>>,
    /// `grpc.recv_timeout_ms`.
    recv_timeout: Duration,
    /// An earlier process left blocks in the spool.
    backlog: bool,
    /// The listener is closing: replay no further, and stop once it is drained.
    closing: CancellationToken,
    /// The pipeline will release nothing more: pop what it did, and close.
    finish: CancellationToken,
    /// Stop now, whatever is left to pop.
    abandon: CancellationToken,
    /// Cancelled when the thread ends, however it does.
    ended: CancellationToken,
}

impl Spooled {
    /// Start the thread that owns `spool` and receives from `transport`.
    fn start(
        config: &GrpcConfig,
        transport: &Arc<GrpcTransport>,
        no_topic: &Arc<str>,
        spool: BlockSpool,
        pressure: Option<Arc<UnifiedPressure>>,
    ) -> Result<Self> {
        let (out, batches) = mpsc::channel(HANDED_ON);
        let shared = spool.shared();
        let backlog = spool.replaying();
        let closing = CancellationToken::new();
        let finish = CancellationToken::new();
        let intake = Intake {
            transport: Arc::clone(transport),
            no_topic: Arc::clone(no_topic),
            shared: Arc::clone(&shared),
            spool,
            pressure,
            out,
            batch: config.recv_buffer_size.max(1),
            closing: closing.clone(),
            finish: finish.clone(),
        };
        let abandon = CancellationToken::new();
        let ended = CancellationToken::new();
        let (abandoned, ends) = (abandon.clone(), ended.clone().drop_guard());
        let runtime = tokio::runtime::Handle::current();
        std::thread::Builder::new()
            .name("intake-spool".to_string())
            .spawn(move || {
                // Dropped after the spool is, so its lock is free once this says so.
                let _ends = ends;
                runtime.block_on(abandoned.run_until_cancelled_owned(intake.run()));
            })
            .map_err(|e| Error::storage_with("starting the intake spool's thread", e))?;
        Ok(Self {
            shared,
            batches: tokio::sync::Mutex::new(batches),
            recv_timeout: Duration::from_millis(config.recv_timeout_ms),
            backlog,
            closing,
            finish,
            abandon,
            ended,
        })
    }

    async fn recv(&self) -> Result<ReceivedBatch> {
        let mut batches = self.batches.lock().await;
        match tokio::time::timeout(self.recv_timeout, batches.recv()).await {
            Ok(Some(batch)) => batch,
            Ok(None) if self.closing.is_cancelled() => Err(Error::Shutdown),
            Ok(None) => Err(Error::IntakeStopped),
            Err(_elapsed) => Ok(ReceivedBatch::default()),
        }
    }

    /// Whether the thread ended with nobody asking it to.
    fn has_ended(&self) -> bool {
        self.ended.is_cancelled() && !self.closing.is_cancelled()
    }
}

impl Drop for Spooled {
    fn drop(&mut self) {
        // The thread would otherwise go on receiving with the spool locked.
        self.abandon.cancel();
    }
}

/// What the thread that owns the spool runs.
struct Intake {
    transport: Arc<GrpcTransport>,
    no_topic: Arc<str>,
    shared: Arc<SpoolShared>,
    spool: BlockSpool,
    /// The latch the listener sheds on, which holds replay back too.
    pressure: Option<Arc<UnifiedPressure>>,
    out: mpsc::Sender<Result<ReceivedBatch>>,
    /// The most records one receive takes.
    batch: usize,
    closing: CancellationToken,
    finish: CancellationToken,
}

impl Intake {
    /// Receive until the listener is closed and drained, then pop what the
    /// pipeline still releases until [`PushTransportAdapter::finish`].
    async fn run(mut self) {
        while self.turn().await {}

        let Self {
            mut spool,
            out,
            shared,
            finish,
            ..
        } = self;
        // The run loop's next receive reports the shutdown while its files go on completing.
        drop(out);
        loop {
            while spool.settle(SETTLE_SLICE).await {}
            tokio::select! {
                () = shared.released() => {}
                () = finish.cancelled() => break,
            }
        }
        while spool.settle(SETTLE_SLICE).await {}
        spool.close().await;
    }

    /// Pop what was released, hand on one block of the backlog, and take one
    /// receive. Returns `false` once there is nothing more to receive.
    async fn turn(&mut self) -> bool {
        let more = self.spool.settle(SETTLE_SLICE).await;
        let Some(replayed) = self.replay_one().await else {
            return false;
        };
        let received = if more || replayed {
            // There is other work to go on with, so take only what is queued.
            let queued = self.transport.recv(self.batch);
            tokio::time::timeout(Duration::ZERO, queued).await.ok()
        } else {
            tokio::select! {
                received = self.transport.recv(self.batch) => Some(received),
                () = self.shared.released() => None,
            }
        };
        match received {
            None => true,
            Some(Ok(batch)) => self.take(batch).await,
            Some(Err(TransportError::Closed)) => false,
            Some(Err(e)) => {
                let failed = Error::transport_with("Push recv failed", e);
                self.hand_on(Err(failed)).await
            }
        }
    }

    /// Hand on one block of the backlog. Returns whether one was, or `None`
    /// when the run loop takes nothing more.
    async fn replay_one(&mut self) -> Option<bool> {
        let waits = !self.spool.replaying()
            || self.closing.is_cancelled()
            || self.pressure.as_ref().is_some_and(|p| p.should_hold());
        if waits {
            return Some(false);
        }
        // The spool logs a failure once, when it starts, and backs off.
        let Ok(Some(Replayed {
            first,
            records,
            in_place,
        })) = self.spool.replay().await
        else {
            return Some(false);
        };
        let messages = (first..)
            .zip(records)
            .map(|(seq, record)| {
                message(
                    &self.no_topic,
                    record.key,
                    record.payload,
                    record.timestamp_ms,
                    seq,
                )
            })
            .collect();
        let batch = ReceivedBatch {
            messages,
            complete_files: in_place,
            ..ReceivedBatch::default()
        };
        self.hand_on(Ok(batch)).await.then_some(true)
    }

    /// Write a received batch to the spool, answer its senders, and hand on
    /// the records that are on disk. Returns `false` when the run loop takes
    /// nothing more.
    async fn take(&mut self, batch: WorkBatch<GrpcToken>) -> bool {
        let WorkBatch {
            records,
            commit_tokens,
            dlq_entries,
            ..
        } = batch;
        let (first, stored) = self.spool.append(&records).await;
        // Tokens past the records are of ones an inbound filter took out.
        let (tokens, filtered) = commit_tokens.split_at(records.len().min(commit_tokens.len()));
        let (kept, refused) = tokens.split_at(stored.min(tokens.len()));
        for (tokens, status) in [
            (kept, DeliveryStatus::Delivered),
            (refused, DeliveryStatus::Errored),
            (filtered, DeliveryStatus::Delivered),
        ] {
            if !tokens.is_empty()
                && let Err(e) = self.transport.release(tokens, status).await
            {
                warn!(error = %e, ?status, "Answering pushes failed; their senders retry");
            }
        }
        let messages = (first..)
            .zip(records)
            .take(stored)
            .map(|(seq, record)| {
                message(
                    &self.no_topic,
                    record.key,
                    record.payload,
                    record.metadata.timestamp_ms,
                    seq,
                )
            })
            .collect();
        let batch = ReceivedBatch {
            messages,
            dlq_entries,
            ..ReceivedBatch::default()
        };
        batch.is_empty() || self.hand_on(Ok(batch)).await
    }

    /// Pass `batch` to the run loop, popping released blocks while it is busy.
    /// Returns `false` when the run loop takes nothing more.
    async fn hand_on(&mut self, batch: Result<ReceivedBatch>) -> bool {
        loop {
            tokio::select! {
                slot = self.out.reserve() => {
                    let Ok(slot) = slot else {
                        return false;
                    };
                    slot.send(batch);
                    return true;
                }
                () = self.finish.cancelled() => return false,
                () = self.shared.released() => {}
                () = tokio::time::sleep(Duration::from_millis(SPOOL_TICK_MS)) => {}
            }
            self.spool.settle(SETTLE_SLICE).await;
        }
    }
}

/// A pushed record as the pipeline's message. A push stream has no partitions
/// and no broker offsets, so `seq` stands in for the offset.
fn message(
    no_topic: &Arc<str>,
    key: Option<Arc<str>>,
    payload: Bytes,
    timestamp_ms: Option<i64>,
    seq: u64,
) -> KafkaMessage {
    let topic = key.as_ref().unwrap_or(no_topic).clone();
    let offset = seq.cast_signed();
    KafkaMessage::new(
        key,
        payload,
        CompactString::from(topic.as_ref()),
        0,
        offset,
        timestamp_ms,
        KafkaToken::new(topic, 0, offset),
    )
}

/// scalo's receive-only transport config for the archiver's `grpc` section,
/// received from by the spool's thread when `spooled`.
///
/// # Errors
/// Returns an error when `config.listen` is unset.
fn transport_config(config: &GrpcConfig, spooled: bool) -> Result<TransportGrpcConfig> {
    let longest_recv_ms = if spooled { SPOOL_TICK_MS } else { u64::MAX };
    let listen = config
        .listen
        .as_ref()
        .ok_or_else(|| Error::Config("grpc.listen is required on transport: grpc".into()))?;
    Ok(TransportGrpcConfig {
        listen: Some(listen.clone()),
        listen_tls: config.listen_tls.clone(),
        allow_insecure_transport: config.allow_insecure_transport,
        // Receive only: the archiver is a terminal stage, it sends nothing on.
        endpoint: None,
        recv_buffer_size: config.recv_buffer_size,
        recv_timeout_ms: config.recv_timeout_ms.min(longest_recv_ms),
        max_message_size: config.max_message_size,
        ..Default::default()
    })
}

/// The guarantee of the unarmed Push listener: best effort, because the
/// archive sink cannot confirm in time, unless acknowledgements are off.
fn direct_guarantee(
    acknowledgements: AcknowledgementsConfig,
) -> (DeliveryGuarantee, GuaranteeReason) {
    let reason = if acknowledgements.enabled {
        GuaranteeReason::SinkCannotConfirm
    } else {
        GuaranteeReason::AcksDisabled
    };
    (DeliveryGuarantee::BestEffort, reason)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The direct path answers at enqueue whatever the key says, so it never
    /// reports at-least-once. The key only picks the reason.
    #[test]
    fn the_direct_path_reports_best_effort_with_the_reason_the_key_gives() {
        assert_eq!(
            direct_guarantee(AcknowledgementsConfig::default()),
            (
                DeliveryGuarantee::BestEffort,
                GuaranteeReason::SinkCannotConfirm
            )
        );
        assert_eq!(
            direct_guarantee(AcknowledgementsConfig::new(false)),
            (DeliveryGuarantee::BestEffort, GuaranteeReason::AcksDisabled)
        );
    }

    /// `grpc.listen_tls` reaches scalo's Push listener beside `listen`.
    #[test]
    fn listen_tls_reaches_the_transport_config() {
        let tls = scalo::tls::ServerTlsConfig {
            profile: scalo::tls::CryptoProfile::Cnsa2,
            ..scalo::tls::ServerTlsConfig::from_files("/etc/tls/tls.crt", "/etc/tls/tls.key")
        };
        let config = GrpcConfig {
            listen_tls: Some(tls.clone()),
            ..GrpcConfig::default()
        };
        let transport = transport_config(&config, false).expect("listen is set");
        assert_eq!(transport.listen.as_deref(), Some("0.0.0.0:6000"));
        assert_eq!(transport.listen_tls, Some(tls));
        assert_eq!(transport.endpoint, None);

        let plaintext = transport_config(&GrpcConfig::default(), false).expect("listen is set");
        assert_eq!(plaintext.listen_tls, None);
    }

    /// A long `grpc.recv_timeout_ms` never keeps the spool's thread from
    /// popping blocks and trying a failed write again.
    #[test]
    fn a_long_receive_timeout_is_cut_short_only_with_the_spool_on() {
        for (recv_timeout_ms, spooled, expected) in [
            (60_000, true, SPOOL_TICK_MS),
            (60_000, false, 60_000),
            (20, true, 20),
        ] {
            let config = GrpcConfig {
                recv_timeout_ms,
                ..GrpcConfig::default()
            };
            let transport = transport_config(&config, spooled).expect("listen is set");
            assert_eq!(transport.recv_timeout_ms, expected, "spooled: {spooled}");
        }
    }

    /// Production refuses a plaintext listener off loopback until
    /// `grpc.allow_insecure_transport` opts in.
    #[test]
    fn a_production_plaintext_listener_binds_only_with_the_opt_in() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a test runtime");
        for (allow_insecure_transport, refused) in [(false, true), (true, false)] {
            let config = GrpcConfig {
                listen: Some("0.0.0.0:0".to_string()),
                allow_insecure_transport,
                ..GrpcConfig::default()
            };
            let built = temp_env::with_vars(
                [
                    ("APP_ENV", Some("production")),
                    ("ENVIRONMENT", None),
                    ("ENV", None),
                ],
                || runtime.block_on(PushTransportAdapter::new(&config, None, None)),
            );
            match built {
                Ok(adapter) => {
                    assert!(!refused, "a plaintext listener bound in production");
                    runtime
                        .block_on(adapter.close())
                        .expect("close the listener");
                }
                Err(e) => {
                    assert!(refused, "allow_insecure_transport: {e}");
                    assert!(e.to_string().contains("allow_insecure_transport"), "{e}");
                }
            }
        }
    }

    fn spool_settings(dir: &std::path::Path) -> SpoolSettings {
        SpoolSettings {
            path: dir.join("intake"),
            max_bytes: 1 << 30,
            min_free_bytes: 0,
            block_bytes: 1 << 20,
        }
    }

    async fn spooled(dir: &std::path::Path) -> PushTransportAdapter {
        let config = GrpcConfig {
            listen: Some("127.0.0.1:0".to_string()),
            recv_timeout_ms: 50,
            ..GrpcConfig::default()
        };
        let spool = PushSpool {
            settings: spool_settings(dir),
            memory_guard: Arc::new(MemoryGuard::new(scalo::memory::MemoryGuardConfig::default())),
        };
        PushTransportAdapter::new(&config, None, Some(spool))
            .await
            .expect("bind a spooled listener")
    }

    /// A push is answered only by the spool's thread, so a listener left
    /// without it has to fail its health check and end the run loop.
    #[tokio::test]
    async fn an_intake_thread_that_ends_by_itself_is_unhealthy_and_ends_the_receive() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let adapter = spooled(dir.path()).await;
        assert!(adapter.is_healthy());
        assert!(adapter.recv(1).await.expect("an idle receive").is_empty());

        let spool = adapter.spooled.as_ref().expect("the spool is on");
        spool.abandon.cancel();
        let ended = loop {
            match adapter.recv(1).await {
                Ok(_) => {}
                Err(e) => break e,
            }
        };
        assert!(matches!(ended, Error::IntakeStopped), "{ended}");
        spool.ended.cancelled().await;
        assert!(!adapter.is_healthy());
    }

    /// A shutdown that runs out of time stops the spool's thread, so it does
    /// not go on popping blocks behind a process that has moved on.
    #[tokio::test]
    async fn a_finish_out_of_time_stops_the_spool() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let adapter = spooled(dir.path()).await;
        // Not closed, so the thread is still receiving and cannot finish.
        adapter.finish(Duration::ZERO).await;
        let spool = adapter.spooled.as_ref().expect("the spool is on");
        tokio::time::timeout(Duration::from_secs(5), spool.ended.cancelled())
            .await
            .expect("the thread went on after the limit");
    }

    /// Closed on request, the same receive reports a shutdown instead, and the
    /// spool is unlocked for the next process.
    #[tokio::test]
    async fn a_closed_listener_reports_a_shutdown_and_unlocks_the_spool() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let adapter = spooled(dir.path()).await;
        adapter.close().await.expect("close the listener");
        let ended = loop {
            match adapter.recv(1).await {
                Ok(_) => {}
                Err(e) => break e,
            }
        };
        assert!(matches!(ended, Error::Shutdown), "{ended}");
        adapter.finish(Duration::from_secs(5)).await;
        spooled(dir.path()).await;
    }
}
