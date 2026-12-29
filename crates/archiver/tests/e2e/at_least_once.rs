// Project:   dfe-archiver
// File:      crates/archiver/tests/e2e/at_least_once.rs
// Purpose:   At-least-once delivery against a real S3-compatible store and Kafka
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! At-least-once delivery, proved against a real S3-compatible store
//! (`LocalStack`, through the `minio://` destination) and a real Kafka.
//!
//! The run shares one container per service. Not `#[ignore]`d, as with the other
//! object-store e2e tests: the default run needs a Docker daemon.

use crate::common::{self, KafkaFixture, S3StoreFixture};
use dfe_archiver::Archiver;
use dfe_archiver::archive::{ArchiveWriter, RollingPolicy};
use dfe_archiver::compression::{Codec, Compression};
use dfe_archiver::config::{ArchiveConfig, Config, SharedConfig, TRANSPORT_GRPC};
use dfe_archiver::io::create_backend;
use dfe_archiver::metrics::ArchiverMetrics;
use scalo::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
use scalo::metrics::{MetricsConfig, MetricsManager};
use scalo::transport::{
    GrpcConfig, GrpcTransport, PayloadFormat, Record, RecordMeta, SendResult, TransportSender,
};
use scalo::{AckHeldSource, SelfRegulationConfig};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Consumer group every archiver in a test joins.
const GROUP: &str = "archivers";

/// The bucket every test archives into.
const BUCKET: &str = "archive";

/// A path segment the refusing proxy answers every upload under with the
/// store's refusal of the object.
const REFUSED_SEGMENT: &str = "refused-at-upload";

/// A record carrying `id`, padded with `pad` pseudo-random characters so a
/// producer's compression cannot shrink it back under a ceiling.
fn padded(id: u64, pad: usize) -> Vec<u8> {
    const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut state = id.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let pad: String = (0..pad)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(ALPHABET[usize::try_from(state % 36).unwrap_or(0)])
        })
        .collect();
    format!(r#"{{"id":{id},"pad":"{pad}"}}"#).into_bytes()
}

/// A record carrying `id`, past a 1 KiB topic ceiling on its own.
fn record(id: u64) -> Vec<u8> {
    padded(id, 3000)
}

fn records(ids: std::ops::Range<u64>) -> Vec<Vec<u8>> {
    ids.map(record).collect()
}

/// The ids of the archived records, sorted, with any duplicate kept.
fn ids(lines: &[String]) -> Vec<u64> {
    let mut ids: Vec<u64> = lines
        .iter()
        .map(|line| {
            serde_json::from_str::<serde_json::Value>(line)
                .ok()
                .and_then(|value| value.get("id").and_then(serde_json::Value::as_u64))
                .unwrap_or_else(|| panic!("an archived line carries no id: {line}"))
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// The archiver counter `name` as the offline manager renders it, summed over
/// every label set, or 0 before anything recorded it.
fn counter(manager: &MetricsManager, name: &str) -> u64 {
    let metric = format!("archiver_{name}");
    manager
        .render()
        .lines()
        .filter_map(|line| {
            let (series, value) = line.rsplit_once(' ')?;
            let series_name = series.split('{').next()?;
            if series_name == metric {
                value.trim().parse::<u64>().ok()
            } else {
                None
            }
        })
        .sum()
}

/// The unlabelled archiver gauge `name`. A registered gauge reads 0 until
/// something sets it, so a wait for 0 alone shows nothing was published.
fn gauge(manager: &MetricsManager, name: &str) -> Option<f64> {
    let prefix = format!("archiver_{name} ");
    manager
        .render()
        .lines()
        .find_map(|line| line.strip_prefix(&prefix)?.trim().parse().ok())
}

/// The records `messages_dropped_total` counts under `reason`.
fn dropped(manager: &MetricsManager, reason: &str) -> u64 {
    let prefix = format!(r#"archiver_messages_dropped_total{{reason="{reason}"}} "#);
    manager
        .render()
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

/// Whether the delivery-guarantee gauge reads 1 for `guarantee` and `reason`.
fn reports_guarantee(manager: &MetricsManager, guarantee: &str, reason: &str) -> bool {
    manager.render().lines().any(|line| {
        line.starts_with("archiver_pipeline_delivery_guarantee{")
            && line.contains(&format!(r#"guarantee="{guarantee}""#))
            && line.contains(&format!(r#"reason="{reason}""#))
            && line.ends_with(" 1")
    })
}

/// Poll `condition` every 100 ms until it holds, failing after 45 s.
pub(crate) async fn wait_until<F, Fut>(what: &str, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + Duration::from_secs(45);
    while !condition().await {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Log the pipeline at info, which nextest prints when a test fails or times out.
fn init_logs() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info,librdkafka=warn")
        .try_init();
}

/// One manager per test process: the first installs the global recorder, and a
/// second would render nothing.
fn metrics() -> (MetricsManager, Arc<ArchiverMetrics>) {
    let manager = MetricsManager::with_config(MetricsConfig::offline("archiver"));
    let metrics = Arc::new(ArchiverMetrics::register(&manager, "test"));
    (manager, metrics)
}

/// An archiver on `config`, not yet running.
async fn archiver(config: &Config, metrics: &Arc<ArchiverMetrics>) -> Arc<Archiver> {
    Arc::new(
        Archiver::new(
            SharedConfig::new(config.clone()),
            Arc::clone(metrics),
            Arc::new(MemoryGuard::new(MemoryGuardConfig::default())),
            None,
            None,
        )
        .await
        .expect("archiver"),
    )
}

/// Stop `archiver` the way SIGTERM does: end the loop, then drain.
async fn stop(archiver: &Archiver, running: tokio::task::JoinHandle<dfe_archiver::Result<()>>) {
    archiver.shutdown();
    running.await.expect("loop task").expect("loop");
    archiver.drain().await;
}

/// Uncompressed NDJSON under `minio://archive/archive`, flushed into the open
/// file every second and routed by topic.
fn archive_to(store: &S3StoreFixture, spool: &Path) -> Config {
    let mut config = Config::default();
    config.archive.destination = format!("minio://{}/archive", store.name(BUCKET));
    config.archive.minio = Some(store.config(BUCKET));
    config.compression = Compression::NONE;
    config.routing.mode = "topic".to_string();
    config.buffer.flush_age_secs = 1;
    config.buffer.spool_dir = spool.display().to_string();
    config.dlq.enabled = false;
    config
}

/// [`archive_to`], reading `topic` from `kafka` in [`GROUP`].
fn kafka_to(kafka: &KafkaFixture, store: &S3StoreFixture, spool: &Path, topic: &str) -> Config {
    let mut config = archive_to(store, spool);
    config.kafka.brokers = vec![kafka.bootstrap.clone()];
    config.kafka.group_id = kafka.name(GROUP);
    config.kafka.topics = vec![kafka.name(topic)];
    config.kafka.batch_size = 1000;
    config
}

/// Dead-letter to `topic` on the source broker, and nowhere else.
fn dead_letter_to(config: &mut Config, topic: &str) {
    config.dlq.enabled = true;
    config.dlq.mode = scalo::dlq::DlqMode::KafkaOnly;
    config.dlq.file.enabled = false;
    config.dlq.kafka.enabled = true;
    config.dlq.kafka.routing = scalo::dlq::DlqRouting::Common;
    config.dlq.kafka.common_topic = Some(topic.to_string());
}

/// Put a file where the archiver stages its object-store files, so every new
/// file fails to open locally with an error the store never gave.
fn block_staging(spool: &Path) {
    let staging = spool.join("uploads");
    std::fs::remove_dir_all(&staging).expect("remove staging");
    std::fs::write(&staging, b"").expect("block staging");
}

/// Undo [`block_staging`], as a disk that recovers does.
fn unblock_staging(spool: &Path) {
    let staging = spool.join("uploads");
    std::fs::remove_file(&staging).expect("unblock staging");
    std::fs::create_dir(&staging).expect("recreate staging");
}

/// Two replicas archiving the same destination in the same window each run a
/// multipart upload, and the later completion must not replace the earlier
/// object.
#[tokio::test]
async fn two_writers_on_one_destination_and_window_write_two_objects() {
    let Some(store) = common::acquire_s3_store("two_writers_on_one_destination").await else {
        return; // no Docker; acquire_s3_store said so and failed the run in CI
    };
    store.create_bucket(BUCKET).await;
    let (_staging_dir, staging) = common::staging();

    let archive = ArchiveConfig {
        destination: format!("minio://{}/events", store.name(BUCKET)),
        minio: Some(store.config(BUCKET)),
        ..ArchiveConfig::default()
    };
    let writer = || {
        ArchiveWriter::new(
            archive.clone(),
            RollingPolicy::default(),
            Compression::NONE,
            create_backend(&archive, &staging).expect("backend"),
        )
    };
    let mut first = writer();
    let mut second = writer();

    // Both files are open before either completes, as on two replicas.
    common::append_records(&mut first, [br#"{"replica":1}"#.as_slice()])
        .await
        .expect("first write");
    common::append_records(&mut second, [br#"{"replica":2}"#.as_slice()])
        .await
        .expect("second write");
    first.close().await.expect("first close");
    second.close().await.expect("second close");
    common::upload_closed(&mut first).await;
    common::upload_closed(&mut second).await;

    let keys = store.keys(BUCKET).await;
    assert_eq!(
        keys.len(),
        2,
        "one replica's object replaced the other's: {keys:?}"
    );
    let mut lines = store.lines(BUCKET).await;
    lines.sort();
    assert_eq!(lines, vec![r#"{"replica":1}"#, r#"{"replica":2}"#]);
}

/// An archiver killed before its file rolls never committed the records the
/// open file held, so the next one reads every one of them again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kill_before_roll_re_reads_the_records_the_open_file_held() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(kafka) = common::acquire_kafka("kill_before_roll").await else {
        return;
    };
    let Some(store) = common::acquire_s3_store("kill_before_roll").await else {
        return;
    };
    store.create_bucket(BUCKET).await;
    kafka.create_topic("events", &[]).await;
    kafka.produce("events", &records(0..50)).await;

    let spool = tempfile::TempDir::new().expect("spool");
    let config = kafka_to(&kafka, &store, spool.path(), "events");
    let (manager, metrics) = metrics();

    let first = archiver(&config, &metrics).await;
    assert!(
        reports_guarantee(&manager, "at_least_once", "confirmed"),
        "Kafka into an object store must report at_least_once:\n{}",
        manager.render()
    );
    let running = tokio::spawn({
        let first = Arc::clone(&first);
        async move { first.run().await }
    });
    wait_until(
        "the first archiver wrote all 50 records into its open file",
        || async { counter(&manager, "messages_written_total") >= 50 },
    )
    .await;
    assert_eq!(
        kafka.committed(GROUP, "events"),
        None,
        "an offset was committed while the file holding its record was still open"
    );
    assert!(store.keys(BUCKET).await.is_empty(), "no file has completed");

    // The kill: no drain, so the open upload is abandoned.
    running.abort();
    let _ = running.await;
    drop(first);

    let second = archiver(&config, &metrics).await;
    assert_eq!(
        counter(&manager, "staged_files_removed_total"),
        1,
        "the killed archiver's open file is removed, since Kafka delivers its records again"
    );
    let running = tokio::spawn({
        let second = Arc::clone(&second);
        async move { second.run().await }
    });
    wait_until("the second archiver wrote all 50 records again", || async {
        counter(&manager, "messages_written_total") >= 100
    })
    .await;
    stop(&second, running).await;

    let keys = store.keys(BUCKET).await;
    assert_eq!(
        keys.len(),
        1,
        "only the second archiver's file completed: {keys:?}"
    );
    assert_eq!(
        ids(&store.lines(BUCKET).await),
        (0..50).collect::<Vec<_>>(),
        "every record the killed archiver held is archived, once"
    );
    assert_eq!(
        kafka.committed(GROUP, "events"),
        Some(50),
        "the completed file releases its records, and the commit follows"
    );
}

/// With acknowledgements off, a broker that goes away while a batch is being
/// committed leaves the stop inside the pod's 45 s, with every record received
/// archived.
#[test]
fn a_commit_at_receipt_the_broker_never_answers_does_not_hold_the_stop() {
    run_to_shutdown(stop_while_a_commit_waits(scalo::test_name!(), false));
}

/// With acknowledgements on, the same holds for the commit that follows a
/// completed file, in the loop and in the drain.
#[test]
fn a_commit_after_a_roll_the_broker_never_answers_does_not_hold_the_stop() {
    run_to_shutdown(stop_while_a_commit_waits(scalo::test_name!(), true));
}

/// Run `test` and end its runtime as `main` does: the commit still blocks one
/// of the runtime's threads.
fn run_to_shutdown(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("a test runtime");
    runtime.block_on(test);
    runtime.shutdown_background();
}

async fn stop_while_a_commit_waits(test: &str, acknowledgements: bool) {
    const PRODUCERS: u64 = 8;
    const EACH: u64 = 1000;
    if common::in_own_process(module_path!(), test).await {
        return;
    }
    init_logs();
    let scope = if acknowledgements {
        "commit_after_a_roll"
    } else {
        "commit_at_receipt"
    };
    let Some(mut kafka) = common::acquire_kafka_alone(scope).await else {
        return;
    };
    kafka.create_topic("events", &[]).await;
    let payloads: Vec<Vec<u8>> = (0..PRODUCERS * EACH).map(|id| padded(id, 8)).collect();
    let each = usize::try_from(EACH).expect("a chunk length");
    futures::future::join_all(
        payloads
            .chunks(each)
            .map(|chunk| kafka.produce("events", chunk)),
    )
    .await;

    let dir = tempfile::TempDir::new().expect("archive dir");
    let mut config = direct_to_file(dir.path());
    config.transport = dfe_archiver::config::TRANSPORT_KAFKA.to_string();
    config.kafka.brokers = vec![kafka.bootstrap.clone()];
    config.kafka.group_id = kafka.name(GROUP);
    config.kafka.topics = vec![kafka.name("events")];
    config.kafka.acknowledgements.enabled = acknowledgements;
    if acknowledgements {
        // Long enough that the broker goes before the first file completes.
        config.archive.roll_interval_secs = Some(10);
    }
    // A commit a record, so records already fetched are still being committed when the broker goes.
    config.kafka.batch_size = 1;
    let (manager, metrics) = metrics();
    let archiver = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    let received = || counter(&manager, "messages_received_total");
    wait_until("records are received", || async { received() > 0 }).await;

    tokio::task::block_in_place(|| kafka.remove_broker());
    let filed = || counter(&manager, "messages_archived_total");
    if acknowledgements {
        assert_eq!(filed(), 0, "a file completed before the broker went");
        wait_until("a completed file waits on its commit", || async {
            filed() > 0
        })
        .await;
    } else {
        wait_until("a commit holds the loop", || async {
            let before = received();
            tokio::time::sleep(Duration::from_secs(1)).await;
            received() == before
        })
        .await;
        assert!(
            received() < PRODUCERS * EACH,
            "every record was committed before the broker went"
        );
    }

    let stopping = Instant::now();
    tokio::time::timeout(Duration::from_secs(40), stop(&archiver, running))
        .await
        .expect("the stop outlived the pod's grace period");
    println!("stopped in {:?}", stopping.elapsed());
    assert_eq!(
        archived_ids(dir.path()).len() as u64,
        received(),
        "a record received was not archived"
    );
    if acknowledgements {
        assert!(
            counter(&manager, "kafka_commit_errors_total") > 0,
            "a commit given up was not counted"
        );
    }
}

/// A graceful stop closes the listener first and writes every push it
/// already answered: the answer is the only acknowledgement the sender gets.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_graceful_stop_under_traffic_writes_every_record_it_answered() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(store) = common::acquire_s3_store("graceful_stop_under_traffic").await else {
        return;
    };
    store.create_bucket(BUCKET).await;

    let spool = tempfile::TempDir::new().expect("spool");
    let port = common::free_low_port(&[]);
    let mut config = archive_to(&store, spool.path());
    config.transport = TRANSPORT_GRPC.to_string();
    config.grpc.listen = Some(format!("127.0.0.1:{port}"));
    let (manager, metrics) = metrics();

    let archiver = archiver(&config, &metrics).await;
    assert!(
        reports_guarantee(&manager, "best_effort", "sink_cannot_confirm"),
        "the direct path answers at enqueue, so it must report best_effort:\n{}",
        manager.render()
    );
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });

    let sender = GrpcTransport::new(&GrpcConfig {
        endpoint: Some(format!("http://127.0.0.1:{port}")),
        ..GrpcConfig::default()
    })
    .await
    .expect("sender");
    let pushing = Arc::new(AtomicBool::new(true));
    let answered_count = Arc::new(AtomicU64::new(0));
    let traffic = tokio::spawn({
        let pushing = Arc::clone(&pushing);
        let answered_count = Arc::clone(&answered_count);
        async move {
            let mut answered = Vec::new();
            let mut id = 0u64;
            while pushing.load(Ordering::Acquire) {
                match sender.send("traffic", record(id).into()).await {
                    SendResult::Ok => {
                        answered.push(id);
                        answered_count.fetch_add(1, Ordering::Release);
                    }
                    // Refused once the listener closes; a refused push is not acknowledged.
                    _ => tokio::time::sleep(Duration::from_millis(10)).await,
                }
                id += 1;
            }
            answered
        }
    });

    wait_until("records are flowing into the archive files", || async {
        counter(&manager, "messages_written_total") >= 200
    })
    .await;

    // SIGTERM ends the loop first; the listener keeps answering until the
    // drain closes it, so pushes answered from here on wait in its queue.
    archiver.shutdown();
    running.await.expect("loop task").expect("loop");
    let at_stop = answered_count.load(Ordering::Acquire);
    wait_until("pushes are answered after the loop stopped", || async {
        answered_count.load(Ordering::Acquire) >= at_stop + 100
    })
    .await;
    archiver.drain().await;
    pushing.store(false, Ordering::Release);
    let answered = traffic.await.expect("sender task");

    let stored: BTreeSet<u64> = ids(&store.lines(BUCKET).await).into_iter().collect();
    let lost: Vec<u64> = answered
        .iter()
        .copied()
        .filter(|id| !stored.contains(id))
        .collect();
    assert!(
        lost.is_empty(),
        "{} of {} answered records were not archived, first {:?}",
        lost.len(),
        answered.len(),
        &lost[..lost.len().min(10)]
    );
}

/// A topic deleted under the loop fails receives, not records: nothing was
/// read from it, so the archive error total stays at zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_topic_is_not_counted_as_archive_errors() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(kafka) = common::acquire_kafka("topic_deleted").await else {
        return;
    };
    let Some(store) = common::acquire_s3_store("topic_deleted").await else {
        return;
    };
    kafka.create_topic("events", &[]).await;

    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = kafka_to(&kafka, &store, spool.path(), "events");
    // librdkafka finds a deleted topic only at its next metadata refresh, 5 min by default.
    config.kafka.librdkafka_overrides.insert(
        "topic.metadata.refresh.interval.ms".to_string(),
        "1000".to_string(),
    );
    let (manager, metrics) = metrics();
    kafka.produce("events", &records(0..1)).await;
    let archiver = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    wait_until("the record is received", || async {
        counter(&manager, "messages_received_total") >= 1
    })
    .await;

    kafka.delete_topic("events").await;
    wait_until("a receive fails on the deleted topic", || async {
        counter(&manager, "transport_recv_errors_total") >= 1
    })
    .await;
    assert_eq!(
        counter(&manager, "archive_errors_total"),
        0,
        "receive failures on a deleted topic were counted as archive errors"
    );
    stop(&archiver, running).await;
}

/// A store that fails every upload until it comes back costs time, never
/// records: the staged file and its offsets are kept, the loop keeps running,
/// and once the store answers every record lands once and the commit follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_that_fails_until_it_recovers_loses_nothing() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(kafka) = common::acquire_kafka("store_recovers").await else {
        return;
    };
    let Some(store) = common::acquire_s3_store("store_recovers").await else {
        return;
    };
    kafka.create_topic("events", &[]).await;

    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = kafka_to(&kafka, &store, spool.path(), "events");
    config.archive.roll_interval_secs = Some(2);
    let (manager, metrics) = metrics();

    // The bucket does not exist yet, so every upload fails until it does.
    kafka.produce("events", &records(0..20)).await;
    let archiver = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    wait_until("three uploads failed", || async {
        counter(&manager, "archive_errors_total") >= 3
    })
    .await;
    assert!(!running.is_finished(), "a failing store ended the loop");
    assert_eq!(
        kafka.committed(GROUP, "events"),
        None,
        "a record was committed before its file reached the store"
    );
    assert_eq!(
        counter(&manager, "messages_archived_total"),
        0,
        "a record was counted archived before its file reached the store"
    );
    let staged = || ["uploads_pending", "staged_bytes"].map(|name| gauge(&manager, name));
    wait_until("the gauges show the file waiting for the store", || async {
        staged()
            .into_iter()
            .all(|gauge| gauge.is_some_and(|value| value > 0.0))
    })
    .await;

    store.create_bucket(BUCKET).await;
    wait_until("every record landed once the store came back", || async {
        counter(&manager, "messages_archived_total") >= 20
    })
    .await;
    wait_until("the gauges show nothing waiting for the store", || async {
        staged() == [Some(0.0); 2]
    })
    .await;
    stop(&archiver, running).await;
    assert_eq!(
        ids(&store.lines(BUCKET).await),
        (0..20).collect::<Vec<_>>(),
        "every record lands, once"
    );
    assert_eq!(
        kafka.committed(GROUP, "events"),
        Some(20),
        "the confirmed upload releases the records, and the commit follows"
    );
    assert_eq!(
        counter(&manager, "messages_archived_total"),
        20,
        "each record is counted once, when the store confirms its file"
    );
    assert_eq!(counter(&manager, "messages_dropped_total"), 0);
}

/// A batch the store refused for good and the DLQ refused too, with a refusal
/// that can clear, ends the loop so the process exits, and nothing commits
/// past the batch. The restart reads it again, and once the DLQ confirms it
/// holds the batch the commit moves past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_the_dlq_refuses_ends_the_loop_and_the_restart_dead_letters_it() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(kafka) = common::acquire_kafka("dlq_refuses").await else {
        return;
    };
    let Some(store) = common::acquire_s3_store("dlq_refuses").await else {
        return;
    };
    store.create_bucket(BUCKET).await;
    kafka.create_topic("events", &[]).await;
    kafka.create_topic("dlq", &[]).await;
    // A compacted topic refuses a record with no key, until its cleanup policy changes.
    kafka
        .create_topic("refusing-dlq", &[("cleanup.policy", "compact")])
        .await;

    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = kafka_to(&kafka, &store, spool.path(), "events");
    // Past the 1024-byte object key limit, so every file's key is refused for good.
    config.archive.path_template = format!("{}/{{year}}", "k".repeat(1100));
    dead_letter_to(&mut config, &kafka.name("refusing-dlq"));
    let (manager, metrics) = metrics();

    kafka.produce("events", &records(0..20)).await;
    let first = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let first = Arc::clone(&first);
        async move { first.run().await }
    });
    let ended = tokio::time::timeout(Duration::from_secs(45), running)
        .await
        .expect("the loop ran on past a batch the DLQ refused")
        .expect("loop task");
    assert!(
        matches!(ended, Err(dfe_archiver::Error::Withheld { records }) if records > 0),
        "the loop must end with the withheld records, for main to exit non-zero: {ended:?}"
    );
    first.drain().await;
    drop(first);
    assert_eq!(
        kafka.records_in("refusing-dlq"),
        0,
        "the DLQ topic took the batch, so this run tests nothing"
    );
    assert_eq!(
        kafka.committed(GROUP, "events"),
        None,
        "the commit passed a batch the DLQ refused"
    );
    assert_eq!(
        counter(&manager, "messages_dropped_total"),
        0,
        "a refusal that can clear dropped records"
    );

    // The restart, with a DLQ that takes the batch and the key still refused.
    dead_letter_to(&mut config, &kafka.name("dlq"));
    let second = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let second = Arc::clone(&second);
        async move { second.run().await }
    });
    wait_until(
        "the commit moved past the dead-lettered records",
        || async { kafka.committed(GROUP, "events") == Some(20) },
    )
    .await;
    assert!(
        !running.is_finished(),
        "a batch the DLQ confirmed ended the loop"
    );
    stop(&second, running).await;
    assert_eq!(
        counter(&manager, "messages_dlq_total"),
        20,
        "the restart dead-letters every record the first run read"
    );
    assert!(kafka.records_in("dlq") > 0, "the DLQ topic holds the batch");
    assert_eq!(counter(&manager, "messages_dropped_total"), 0);
    assert!(
        store.keys(BUCKET).await.is_empty(),
        "nothing reached the store"
    );
}

/// A 13 MB record carrying `id`, under the 16 MiB record ceiling.
fn oversize_record(id: u64) -> Vec<u8> {
    padded(id, 13_000_000)
}

/// Under the 16 MiB record ceiling as a record, over every DLQ backend's
/// ceiling as a dead letter: bytes that are not UTF-8 go to the DLQ as base64,
/// a third larger.
fn undeliverable_dead_letter() -> Vec<u8> {
    vec![0xff; 13_000_000]
}

/// A batch the store refused for good, over every DLQ backend's ceiling as a
/// whole, is dead-lettered a record at a time: each record the DLQ can hold
/// reaches it intact, only the record too large on its own is dropped and
/// counted, the commit moves past all of them, and the loop runs on instead
/// of restarting into the same refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_batch_drops_only_the_record_no_dlq_can_hold() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(kafka) = common::acquire_kafka("dlq_never_holds").await else {
        return;
    };
    let Some(store) = common::acquire_s3_store("dlq_never_holds").await else {
        return;
    };
    store.create_bucket(BUCKET).await;
    kafka.create_topic("events", &[]).await;
    kafka.create_topic("dlq", &[]).await;

    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = kafka_to(&kafka, &store, spool.path(), "events");
    // Past the 1024-byte object key limit, so every file's key is refused, and
    // with no room for a topic folder every record routes to `default`.
    config.archive.path_template = format!("{}/{{year}}", "k".repeat(1100));
    // Long enough that the small records wait for the oversize one, which
    // flushes the buffer as one batch.
    config.buffer.flush_age_secs = 10;
    dead_letter_to(&mut config, &kafka.name("dlq"));
    // The largest payload cap, since any lower one would cut the oversize record down to one the DLQ holds.
    config.dlq.max_payload_bytes = Some(usize::MAX);
    let (manager, metrics) = metrics();

    kafka.produce("events", &records(0..20)).await;
    kafka
        .produce("events", &[undeliverable_dead_letter()])
        .await;
    let archiver = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    wait_until("the oversize record was dropped", || async {
        counter(&manager, "messages_dropped_total") >= 1
    })
    .await;
    wait_until("the commit moved past every record", || async {
        kafka.committed(GROUP, "events") == Some(21)
    })
    .await;
    assert!(
        !running.is_finished(),
        "a dead letter no DLQ can hold ended the loop"
    );
    stop(&archiver, running).await;

    assert_eq!(
        counter(&manager, "messages_dropped_total"),
        1,
        "only the record too large on its own is dropped"
    );
    assert_eq!(counter(&manager, "messages_dlq_total"), 20);
    assert_dead_letters_are(&kafka.read_all("dlq"), "default", &records(0..20));
    assert!(
        store.keys(BUCKET).await.is_empty(),
        "nothing reached the store"
    );
}

/// A dead letter only the DLQ topic's own size limit rules out is dropped and
/// counted as too large, and the records beside it reach the DLQ intact: the
/// broker refuses it on every retry, so holding it would restart the archiver
/// for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_letter_the_broker_refuses_for_its_size_is_dropped() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(kafka) = common::acquire_kafka("dlq_topic_limit").await else {
        return;
    };
    let Some(store) = common::acquire_s3_store("dlq_topic_limit").await else {
        return;
    };
    store.create_bucket(BUCKET).await;
    kafka.create_topic("events", &[]).await;
    // Under the DLQ producer's ceiling, so the broker is the one to refuse.
    kafka
        .create_topic("dlq", &[("max.message.bytes", "1048576")])
        .await;

    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = kafka_to(&kafka, &store, spool.path(), "events");
    // Past the 1024-byte object key limit, so every file's key is refused, and
    // with no room for a topic folder every record routes to `default`.
    config.archive.path_template = format!("{}/{{year}}", "k".repeat(1100));
    // Long enough that the small records wait for the large one, which flushes
    // the buffer as one batch.
    config.buffer.flush_age_secs = 10;
    dead_letter_to(&mut config, &kafka.name("dlq"));
    config.dlq.max_payload_bytes = Some(usize::MAX);
    let (manager, metrics) = metrics();

    kafka.produce("events", &records(0..20)).await;
    kafka.produce("events", &[padded(20, 3_000_000)]).await;
    let archiver = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    wait_until("the commit moved past every record", || async {
        assert!(
            !running.is_finished(),
            "a dead letter the broker will never take ended the loop"
        );
        kafka.committed(GROUP, "events") == Some(21)
    })
    .await;
    stop(&archiver, running).await;

    assert_eq!(dropped(&manager, "dlq_too_large"), 1);
    assert_eq!(counter(&manager, "messages_dropped_total"), 1);
    assert_eq!(counter(&manager, "messages_dlq_total"), 20);
    assert_dead_letters_are(&kafka.read_all("dlq"), "default", &records(0..20));
}

/// A local write that fails in a way that can clear holds its batch and
/// retries it: nothing is dead-lettered, dropped or committed, the loop keeps
/// running, and once the disk recovers every record lands once and the commit
/// follows -- a 13 MB record included. A shutdown with the disk still failing
/// gives its records up uncommitted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_local_write_failure_holds_the_batch_until_the_disk_recovers() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(kafka) = common::acquire_kafka("local_failure_holds").await else {
        return;
    };
    let Some(store) = common::acquire_s3_store("local_failure_holds").await else {
        return;
    };
    store.create_bucket(BUCKET).await;
    kafka.create_topic("events", &[]).await;
    kafka.create_topic("dlq", &[]).await;

    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = kafka_to(&kafka, &store, spool.path(), "events");
    config.archive.roll_interval_secs = Some(2);
    dead_letter_to(&mut config, &kafka.name("dlq"));
    let (manager, metrics) = metrics();

    kafka.produce("events", &records(0..20)).await;
    kafka.produce("events", &[oversize_record(20)]).await;
    let archiver = archiver(&config, &metrics).await;
    block_staging(spool.path());
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    wait_until("the held write failed three times", || async {
        counter(&manager, "archive_errors_total") >= 3
    })
    .await;
    assert!(
        !running.is_finished(),
        "a failing local write ended the loop"
    );
    assert_eq!(
        kafka.committed(GROUP, "events"),
        None,
        "the commit passed a batch held for its local write"
    );
    assert_eq!(
        counter(&manager, "messages_dlq_total"),
        0,
        "a failure that can clear was dead-lettered"
    );
    assert_eq!(kafka.records_in("dlq"), 0, "nothing reached the DLQ topic");
    assert_eq!(counter(&manager, "messages_dropped_total"), 0);

    unblock_staging(spool.path());
    wait_until("every record landed once the disk recovered", || async {
        counter(&manager, "messages_archived_total") >= 21
    })
    .await;
    stop(&archiver, running).await;
    assert_eq!(
        ids(&store.lines(BUCKET).await),
        (0..21).collect::<Vec<_>>(),
        "every held record lands, once"
    );
    assert_eq!(
        kafka.committed(GROUP, "events"),
        Some(21),
        "the commit follows once the held records are archived"
    );
    // Its consumer holds the partition until it drops.
    drop(archiver);

    let second = self::archiver(&config, &metrics).await;
    block_staging(spool.path());
    let failed = counter(&manager, "archive_errors_total");
    kafka.produce("events", &records(21..41)).await;
    let running = tokio::spawn({
        let second = Arc::clone(&second);
        async move { second.run().await }
    });
    wait_until("the second archiver's write failed", || async {
        counter(&manager, "archive_errors_total") > failed
    })
    .await;
    second.shutdown();
    let ended = running.await.expect("loop task");
    assert!(
        matches!(ended, Err(dfe_archiver::Error::Withheld { records }) if records > 0),
        "the loop must end with the withheld records, for main to exit non-zero: {ended:?}"
    );
    second.drain().await;
    assert_eq!(
        kafka.committed(GROUP, "events"),
        Some(21),
        "the commit passed records whose write never landed"
    );
    assert_eq!(counter(&manager, "messages_dropped_total"), 0);
    assert_eq!(counter(&manager, "messages_dlq_total"), 0);
}

/// A `file://` archive under `dir`, fed by the Push listener on a free port,
/// rolling each file after a second, with no DLQ, as on the direct transport.
fn direct_to_file(dir: &Path) -> Config {
    let mut config = Config {
        transport: TRANSPORT_GRPC.to_string(),
        ..Config::default()
    };
    config.grpc.listen = Some(format!("127.0.0.1:{}", common::free_low_port(&[])));
    config.archive.destination = format!("file://{}", dir.join("archive").display());
    config.archive.roll_interval_secs = Some(1);
    config.compression = Compression::NONE;
    config.routing.mode = "topic".to_string();
    config.buffer.flush_age_secs = 1;
    config.buffer.spool_dir = dir.join("spool").display().to_string();
    config.dlq.enabled = false;
    config
}

/// Push `ids` to the listener `config` binds, retrying each until it is answered.
async fn push_all(config: &Config, ids: std::ops::Range<u64>) {
    push_to(config, "traffic", ids).await;
}

/// [`push_all`], routed to `key`.
async fn push_to(config: &Config, key: &str, ids: std::ops::Range<u64>) {
    let listen = config.grpc.listen.clone().expect("listen address");
    let sender = GrpcTransport::new(&GrpcConfig {
        endpoint: Some(format!("http://{listen}")),
        ..GrpcConfig::default()
    })
    .await
    .expect("sender");
    for id in ids {
        let deadline = Instant::now() + Duration::from_secs(45);
        while !matches!(sender.send(key, record(id).into()).await, SendResult::Ok) {
            assert!(Instant::now() < deadline, "the listener never took a push");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// The ids of every record archived under `dir`'s `file://` archive.
fn archived_ids(dir: &Path) -> Vec<u64> {
    let mut lines = Vec::new();
    for path in common::files_under(&dir.join("archive")) {
        let text = std::fs::read_to_string(&path).expect("read archive file");
        lines.extend(text.lines().map(str::to_string));
    }
    ids(&lines)
}

/// Make the local archive's directory a file, so creating any archive file
/// under it fails with an error that clears once [`unblock_archive`] runs.
fn block_archive(dir: &Path) {
    std::fs::write(dir.join("archive"), b"").expect("block the archive directory");
}

fn unblock_archive(dir: &Path) {
    std::fs::remove_file(dir.join("archive")).expect("unblock the archive directory");
    std::fs::create_dir(dir.join("archive")).expect("recreate the archive directory");
}

/// On the direct transport a held write is the only copy of its records, so
/// a local failure that can clear is retried until it lands: nothing is
/// dropped, and every record is archived once the disk recovers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_local_write_failure_on_the_direct_transport_holds_until_the_disk_recovers() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let dir = tempfile::TempDir::new().expect("temp dir");
    let config = direct_to_file(dir.path());
    let (manager, metrics) = metrics();

    let archiver = archiver(&config, &metrics).await;
    block_archive(dir.path());
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    push_all(&config, 0..5).await;
    wait_until("the held write failed three times", || async {
        counter(&manager, "archive_errors_total") >= 3
    })
    .await;
    assert!(
        !running.is_finished(),
        "a failing local write ended the loop"
    );
    assert_eq!(counter(&manager, "messages_dropped_total"), 0);
    // The held batch has left the hot buffers, and the loop is inside its write.
    wait_until("the buffer gauges followed the held write", || async {
        ["hot_buffers_bytes", "buffer_bytes", "buffer_records"]
            .iter()
            .all(|name| gauge(&manager, name) == Some(0.0))
    })
    .await;

    unblock_archive(dir.path());
    wait_until("every record landed once the disk recovered", || async {
        counter(&manager, "messages_archived_total") >= 5
    })
    .await;
    stop(&archiver, running).await;
    assert_eq!(archived_ids(dir.path()), (0..5).collect::<Vec<_>>());
    assert_eq!(counter(&manager, "messages_dropped_total"), 0);
}

/// The gauges are set with no further batch and no age flush due: the buffer
/// gauges count the records waiting, and the rate falls back to zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_gauges_follow_between_batches() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let dir = tempfile::TempDir::new().expect("temp dir");
    let mut config = direct_to_file(dir.path());
    // Past the wait below, so no age flush empties the buffer or runs the timer.
    config.buffer.flush_age_secs = 600;
    // An idle receive outlasts the wait too, so the gauge timer alone wakes the loop.
    config.grpc.recv_timeout_ms = 600_000;
    let (manager, metrics) = metrics();

    let archiver = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    push_all(&config, 0..3).await;
    let rate = || gauge(&manager, "events_per_second");
    wait_until("the rate counted the records", || async {
        rate().is_some_and(|rate| rate > 0.0)
    })
    .await;
    wait_until("the gauges show three records waiting", || async {
        gauge(&manager, "buffer_records") == Some(3.0) && rate() == Some(0.0)
    })
    .await;
    stop(&archiver, running).await;
    assert_eq!(archived_ids(dir.path()), vec![0, 1, 2]);
}

/// On the direct transport a batch still failing when shutdown stops
/// retrying it cannot be delivered again, so it is counted dropped with the
/// reason rather than lost without a trace.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_still_failing_at_shutdown_on_the_direct_transport_is_counted_dropped() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let dir = tempfile::TempDir::new().expect("temp dir");
    let config = direct_to_file(dir.path());
    let (manager, metrics) = metrics();

    let archiver = archiver(&config, &metrics).await;
    block_archive(dir.path());
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    push_all(&config, 0..5).await;
    wait_until("the held write failed three times", || async {
        counter(&manager, "archive_errors_total") >= 3
    })
    .await;
    assert_eq!(counter(&manager, "messages_dropped_total"), 0);

    stop(&archiver, running).await;
    assert_eq!(
        dropped(&manager, "unreplayable"),
        5,
        "every record still failing at shutdown is counted:\n{}",
        manager.render()
    );
}

/// A loop that ends on its own leaves no shutdown signal, so the drain has to
/// give up on a write that keeps failing by itself, or the process never exits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drain_with_no_shutdown_signal_still_gives_up_on_a_failing_write() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let dir = tempfile::TempDir::new().expect("temp dir");
    let config = direct_to_file(dir.path());
    let (manager, metrics) = metrics();

    let archiver = archiver(&config, &metrics).await;
    block_archive(dir.path());
    push_all(&config, 0..5).await;

    tokio::time::timeout(Duration::from_secs(45), archiver.drain())
        .await
        .expect("the drain gave up on the failing write");
    assert_eq!(
        dropped(&manager, "unreplayable"),
        5,
        "every record still failing at the drain is counted:\n{}",
        manager.render()
    );
}

/// Push `ids` with no routing key, as dfe-receiver does, each carrying the
/// `_source` and `_org_id` the receiver writes into the record.
async fn push_keyless(config: &Config, ids: std::ops::Range<u64>) {
    let listen = config.grpc.listen.clone().expect("listen address");
    let sender = GrpcTransport::new(&GrpcConfig {
        endpoint: Some(format!("http://{listen}")),
        ..GrpcConfig::default()
    })
    .await
    .expect("sender");
    for id in ids {
        let record = Record {
            payload: format!(r#"{{"id":{id},"_source":"cisco_ios.log","_org_id":"acme"}}"#)
                .into_bytes()
                .into(),
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        };
        let deadline = Instant::now() + Duration::from_secs(45);
        while !matches!(
            sender.send_batch(std::slice::from_ref(&record)).await,
            SendResult::Ok
        ) {
            assert!(Instant::now() < deadline, "the listener never took a push");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// With no routing config, a record pushed with no routing key lands under its
/// `_source` and then its `_org_id`, with no topic folder above them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyless_pushed_record_lands_under_its_source_and_org_by_default() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let dir = tempfile::TempDir::new().expect("temp dir");
    let mut config = Config {
        transport: TRANSPORT_GRPC.to_string(),
        ..Config::default()
    };
    config.grpc.listen = Some(format!("127.0.0.1:{}", common::free_low_port(&[])));
    config.archive.destination = format!("file://{}", dir.path().join("archive").display());
    config.archive.roll_interval_secs = Some(1);
    config.compression = Compression::NONE;
    config.buffer.flush_age_secs = 1;
    config.buffer.spool_dir = dir.path().join("spool").display().to_string();
    config.dlq.enabled = false;
    let (manager, metrics) = metrics();

    let archiver = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    push_keyless(&config, 0..3).await;
    wait_until("the pushed records were archived", || async {
        counter(&manager, "messages_archived_total") >= 3
    })
    .await;
    wait_until("the hot buffers emptied with no further batch", || async {
        gauge(&manager, "hot_buffers_bytes") == Some(0.0)
    })
    .await;
    assert!(
        manager.render().lines().any(|line| line
            .strip_prefix(r#"archiver_buffer_flush_trigger_total{trigger="age"} "#)
            .is_some_and(|count| count != "0")),
        "the timer's flush counts as age:\n{}",
        manager.render()
    );
    stop(&archiver, running).await;

    let root = dir.path().join("archive");
    let files = common::files_under(&root);
    assert!(!files.is_empty(), "nothing was archived");
    for file in &files {
        let file = file.strip_prefix(&root).expect("below root");
        let parts: Vec<String> = file
            .components()
            .map(|part| part.as_os_str().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            parts.get(..2),
            Some(["cisco_ios.log".to_string(), "acme".to_string()].as_slice()),
            "{}",
            file.display()
        );
        assert_eq!(
            parts.len(),
            6,
            "<_source>/<_org_id>/YYYY/MM/DD/<HH-file>: {}",
            file.display()
        );
    }
    assert_eq!(archived_ids(dir.path()), vec![0, 1, 2]);
}

/// A file the store refuses for good at upload is read back and dead-lettered
/// a record at a time, one with a newline of its own included: every record
/// reaches the DLQ intact, none is dropped, and the commit moves past them
/// once the DLQ confirms them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_the_store_refuses_at_upload_dead_letters_every_record() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(kafka) = common::acquire_kafka("upload_refused").await else {
        return;
    };
    let Some(store) = common::acquire_s3_store("upload_refused").await else {
        return;
    };
    store.create_bucket(BUCKET).await;
    kafka.create_topic("events", &[]).await;
    kafka.create_topic("dlq", &[]).await;

    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = kafka_to(&kafka, &store, spool.path(), "events");
    config.archive.roll_interval_secs = Some(2);
    // The archiver's own key check passes the file, and the store refuses it
    // when it uploads.
    let refusing = store.refusing_uploads(REFUSED_SEGMENT).await;
    config.archive.minio = Some(refusing.config(BUCKET));
    config.archive.path_template = format!("{REFUSED_SEGMENT}/{{year}}");
    // The file is read back through the codec it was written with.
    config.compression = Compression::new(Codec::Zstd);
    dead_letter_to(&mut config, &kafka.name("dlq"));
    let (manager, metrics) = metrics();

    let mut sent = records(0..20);
    sent.push(b"{\"id\":20,\n  \"note\":\"two lines\"}".to_vec());
    kafka.produce("events", &sent).await;
    let archiver = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    wait_until("the commit moved past every record", || async {
        kafka.committed(GROUP, "events") == Some(21)
    })
    .await;
    assert!(
        !running.is_finished(),
        "a file the store refused ended the loop"
    );
    stop(&archiver, running).await;

    assert_eq!(
        counter(&manager, "messages_dropped_total"),
        0,
        "nothing is dropped"
    );
    assert!(
        counter(&manager, "archive_errors_total") > 0,
        "an upload the store refused is a failed attempt"
    );
    assert_eq!(counter(&manager, "messages_dlq_total"), 21);
    assert_eq!(counter(&manager, "messages_archived_total"), 0);
    // The DLQ writes a JSON object on one line, its line breaks as spaces.
    sent[20] = b"{\"id\":20,   \"note\":\"two lines\"}".to_vec();
    assert_dead_letters_are(&kafka.read_all("dlq"), &kafka.name("events"), &sent);
    assert!(
        store.keys(BUCKET).await.is_empty(),
        "nothing reached the store"
    );
}

/// Assert the DLQ `entries` are one per record of `expected`, whose ids run
/// from 0, each intact and carrying the routed destination a batch carries,
/// not the file path.
fn assert_dead_letters_are(entries: &[Vec<u8>], destination: &str, expected: &[Vec<u8>]) {
    let mut dead: Vec<(u64, Vec<u8>)> = entries
        .iter()
        .map(|bytes| {
            let entry: scalo::dlq::DlqEntry = serde_json::from_slice(bytes).expect("a DLQ entry");
            assert_eq!(
                entry.destination.as_deref(),
                Some(destination),
                "a dead letter names the routed destination"
            );
            let id = ids(&[String::from_utf8(entry.payload.clone()).expect("utf-8")])[0];
            (id, entry.payload)
        })
        .collect();
    dead.sort();
    assert_eq!(
        dead.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        (0..expected.len() as u64).collect::<Vec<_>>(),
        "one dead letter per record"
    );
    for ((id, payload), record) in dead.iter().zip(expected) {
        assert_eq!(payload, record, "record {id} reached the DLQ intact");
    }
}

/// A file the store refuses for good at upload, holding one record too large
/// for any DLQ backend beside records that fit, dead-letters every record
/// that fits, intact, and drops and counts only the one too large.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_refused_at_upload_drops_only_the_record_no_dlq_can_hold() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(kafka) = common::acquire_kafka("upload_refused_oversize").await else {
        return;
    };
    let Some(store) = common::acquire_s3_store("upload_refused_oversize").await else {
        return;
    };
    store.create_bucket(BUCKET).await;
    kafka.create_topic("events", &[]).await;
    kafka.create_topic("dlq", &[]).await;

    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = kafka_to(&kafka, &store, spool.path(), "events");
    config.archive.roll_interval_secs = Some(5);
    // The archiver's own key check passes the file, and the store refuses it
    // when it uploads.
    let refusing = store.refusing_uploads(REFUSED_SEGMENT).await;
    config.archive.minio = Some(refusing.config(BUCKET));
    config.archive.path_template = format!("{REFUSED_SEGMENT}/{{year}}");
    config.compression = Compression::new(Codec::Zstd);
    dead_letter_to(&mut config, &kafka.name("dlq"));
    // The largest payload cap, since any lower one would cut the oversize record down to one the DLQ holds.
    config.dlq.max_payload_bytes = Some(usize::MAX);
    let (manager, metrics) = metrics();

    kafka.produce("events", &records(0..20)).await;
    kafka
        .produce("events", &[undeliverable_dead_letter()])
        .await;
    let archiver = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    wait_until("the commit moved past every record", || async {
        kafka.committed(GROUP, "events") == Some(21)
    })
    .await;
    assert!(
        !running.is_finished(),
        "a file the store refused ended the loop"
    );
    stop(&archiver, running).await;

    assert_eq!(
        counter(&manager, "messages_dropped_total"),
        1,
        "only the record too large on its own is dropped"
    );
    assert_eq!(counter(&manager, "messages_dlq_total"), 20);
    assert_eq!(counter(&manager, "messages_archived_total"), 0);
    assert_dead_letters_are(
        &kafka.read_all("dlq"),
        &kafka.name("events"),
        &records(0..20),
    );
    assert!(
        store.keys(BUCKET).await.is_empty(),
        "nothing reached the store"
    );
}

/// While the governor holds intake the Push listener refuses every push as
/// backpressure, so the sender keeps the record, and it takes pushes again
/// once the pressure clears.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_push_listener_refuses_pushes_while_the_governor_holds_intake() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(store) = common::acquire_s3_store("push_under_pressure").await else {
        return;
    };
    store.create_bucket(BUCKET).await;

    let spool = tempfile::TempDir::new().expect("spool");
    let port = common::free_low_port(&[]);
    let mut config = archive_to(&store, spool.path());
    config.transport = TRANSPORT_GRPC.to_string();
    config.grpc.listen = Some(format!("127.0.0.1:{port}"));
    let (manager, metrics) = metrics();

    // Reservations only, so the host's memory use cannot hold the latch above
    // its resume threshold once the brake lifts.
    let governor = SelfRegulationConfig::default()
        .build(Arc::new(MemoryGuard::with_usage_source(
            MemoryGuardConfig::default(),
            UsageSource::Reservations,
        )))
        .expect("self-regulation is on by default");
    // A hard source that holds intake while it reads its cap.
    let brake = Arc::new(AtomicU64::new(0));
    governor
        .pressure()
        .attach_source(Arc::new(AckHeldSource::new(Arc::clone(&brake), 1)));
    let archiver = Arc::new(
        Archiver::new(
            SharedConfig::new(config),
            Arc::clone(&metrics),
            Arc::new(MemoryGuard::new(MemoryGuardConfig::default())),
            Some(&governor),
            None,
        )
        .await
        .expect("archiver"),
    );
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });

    let sender = GrpcTransport::new(&GrpcConfig {
        endpoint: Some(format!("http://127.0.0.1:{port}")),
        ..GrpcConfig::default()
    })
    .await
    .expect("sender");
    let accepted = |id: u64| {
        let sender = &sender;
        async move {
            matches!(
                sender.send("traffic", record(id).into()).await,
                SendResult::Ok
            )
        }
    };
    wait_until("the listener takes pushes", || accepted(0)).await;

    brake.store(1, Ordering::Release);
    let refused = sender.send("traffic", record(1).into()).await;
    assert!(
        refused.is_backpressured(),
        "a push under pressure was answered: {refused:?}"
    );

    brake.store(0, Ordering::Release);
    wait_until("the listener takes pushes again", || accepted(2)).await;
    wait_until("both accepted pushes were written", || async {
        counter(&manager, "messages_written_total") >= 2
    })
    .await;
    stop(&archiver, running).await;

    assert_eq!(
        ids(&store.lines(BUCKET).await),
        vec![0, 2],
        "only the pushes the listener answered are archived"
    );
}

/// Uncompressed NDJSON into `store`, staged under `spool`, with no DLQ.
fn held_to(store: &common::HeldStore, spool: &Path) -> Config {
    let mut config = Config::default();
    config.archive.destination = "minio://archive/archive".to_string();
    config.archive.minio = Some(store.config());
    config.compression = Compression::NONE;
    config.buffer.spool_dir = spool.display().to_string();
    config.dlq.enabled = false;
    config
}

/// How many records [`backlog_to`] leaves on its topic.
const BACKLOG: u64 = 1200;

/// [`held_to`], reading a topic that holds [`BACKLOG`] small records.
async fn backlog_to(kafka: &KafkaFixture, store: &common::HeldStore, spool: &Path) -> Config {
    kafka.create_topic("events", &[]).await;
    let payloads: Vec<Vec<u8>> = (0..BACKLOG).map(|id| padded(id, 8)).collect();
    kafka.produce("events", &payloads).await;
    let mut config = held_to(store, spool);
    config.kafka.brokers = vec![kafka.bootstrap.clone()];
    config.kafka.group_id = kafka.name(GROUP);
    config.kafka.topics = vec![kafka.name("events")];
    config.kafka.batch_size = 50;
    config
}

/// An archiver on `config` with its intake caps cut from `limit_bytes` of
/// memory, which nothing the process uses moves, and no hold ended by
/// `max_hold_secs` alone.
async fn capped_archiver(
    config: Config,
    metrics: &Arc<ArchiverMetrics>,
    limit_bytes: u64,
) -> Arc<Archiver> {
    let reserving = |limit_bytes| {
        Arc::new(MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes,
                ..MemoryGuardConfig::default()
            },
            UsageSource::Reservations,
        ))
    };
    let governor = SelfRegulationConfig {
        max_hold_secs: 1,
        ..SelfRegulationConfig::default()
    }
    .build(reserving(0))
    .expect("self-regulation is on by default");
    Arc::new(
        Archiver::new(
            SharedConfig::new(config),
            Arc::clone(metrics),
            reserving(limit_bytes),
            Some(&governor),
            None,
        )
        .await
        .expect("archiver"),
    )
}

/// On Kafka the cap on waiting uploads holds for as long as the store answers
/// nothing, and every record is archived once it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_uploads_pause_a_kafka_consumer_until_the_store_answers() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(kafka) = common::acquire_kafka("held_uploads").await else {
        return;
    };
    let store = common::HeldStore::start().await;
    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = backlog_to(&kafka, &store, spool.path()).await;
    config.archive.max_writers = 16;
    // A file for each record.
    config.routing.expression_fields = Some(vec!["id".to_string()]);
    config.buffer.flush_age_secs = 1;
    // A quarter of 8 MiB at 8 KiB an upload, then what one batch, the 64 hot
    // buffers and the open writers still turn into files.
    let most_waiting = 256 + 50 + 64 + 16;
    let (manager, metrics) = metrics();
    let archiver = capped_archiver(config, &metrics, 8 * 1024 * 1024).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });

    let waiting = || gauge(&manager, "uploads_pending").unwrap_or(0.0);
    wait_until("the uploads near their cap", || async {
        waiting() >= 0.8 * 256.0
    })
    .await;
    // Past several of the holds `max_hold_secs` would end.
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert!(
        waiting() <= f64::from(most_waiting),
        "{} uploads wait, and the cap allows {most_waiting}",
        waiting()
    );

    store.release();
    // The writers keep the last files open, and the stop closes them.
    wait_until("the rest of the backlog is archived", || async {
        store.lines().len() as u64 >= BACKLOG - 16
    })
    .await;
    stop(&archiver, running).await;
    assert_eq!(ids(&store.lines()), (0..BACKLOG).collect::<Vec<_>>());
}

/// The offsets one open file holds reach their cap long before it rolls, so a
/// paused consumer closes it, and the backlog is read without a roll interval
/// between each cap's worth.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consumer_paused_by_its_open_files_closes_them() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(kafka) = common::acquire_kafka("held_open_files").await else {
        return;
    };
    let store = common::HeldStore::start().await;
    store.release();
    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = backlog_to(&kafka, &store, spool.path()).await;
    config.routing.mode = "topic".to_string();
    let (_manager, metrics) = metrics();
    // Holds 256 records, a quarter of 32 KiB at 32 bytes each.
    let archiver = capped_archiver(config, &metrics, 32 * 1024).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });

    // All but the last cap's worth, which nothing pauses on.
    wait_until("the backlog is archived", || async {
        store.lines().len() >= 900
    })
    .await;
    stop(&archiver, running).await;
    // The stop can come before the last records are read, and those stay uncommitted.
    let committed = kafka.committed(GROUP, "events").expect("a commit");
    let committed = u64::try_from(committed).expect("an offset");
    assert_eq!(ids(&store.lines()), (0..committed).collect::<Vec<_>>());
}

/// Uploads that wait on a store that answers nothing pause intake at their cap,
/// whatever their size, and every record answered is archived once it recovers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_uploads_pause_intake_until_the_store_answers() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let store = common::HeldStore::start().await;
    let spool = tempfile::TempDir::new().expect("spool");
    let listen = format!("127.0.0.1:{}", common::free_low_port(&[]));
    let mut config = held_to(&store, spool.path());
    config.archive.max_writers = 16;
    // A file for each record.
    config.routing.expression_fields = Some(vec!["id".to_string()]);
    config.buffer.flush_age_secs = 1;
    config.transport = TRANSPORT_GRPC.to_string();
    config.grpc.listen = Some(listen.clone());
    config.kafka.batch_size = 10;
    // A quarter of 8 MiB at 8 KiB an upload, then what one batch, the 64 hot
    // buffers and the open writers still turn into files.
    let most_waiting = 256 + 10 + 64 + 16;
    let (manager, metrics) = metrics();
    let archiver = capped_archiver(config, &metrics, 8 * 1024 * 1024).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    let sender = GrpcTransport::new(&GrpcConfig {
        endpoint: Some(format!("http://{listen}")),
        ..GrpcConfig::default()
    })
    .await
    .expect("sender");

    // The id of each push the listener answered, `None` for one it refused.
    let push = |id: u64| {
        let sender = &sender;
        async move {
            let sent = sender.send("traffic", padded(id, 8).into()).await;
            matches!(sent, SendResult::Ok).then_some(id)
        }
    };
    wait_until("the listener takes pushes", || async {
        push(0).await.is_some()
    })
    .await;
    let mut answered = vec![0];
    // At once, so the listener queues more than the loop has written.
    let sent = futures::future::join_all((1..3000).map(push)).await;
    answered.extend(sent.into_iter().flatten());
    let waiting = || gauge(&manager, "uploads_pending").unwrap_or(0.0);
    let mut later = 3000..3400;
    while let Some(id) = push(later.next().expect("waiting uploads never paused intake")).await {
        answered.push(id);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        (0.8 * 256.0..=f64::from(most_waiting)).contains(&waiting()),
        "{} uploads wait, and the cap allows {most_waiting}",
        waiting()
    );

    store.release();
    wait_until("intake resumes once the uploads land", || async {
        push(3400).await.is_some()
    })
    .await;
    answered.push(3400);
    stop(&archiver, running).await;

    let mut stored = ids(&store.lines());
    stored.dedup();
    assert_eq!(
        stored, answered,
        "every record the listener answered, and no other"
    );
}

/// The signal a write past `RLIMIT_FSIZE` raises on Linux, which kills the
/// process unless it is caught.
const SIGXFSZ: i32 = 25;

/// The error a write past `RLIMIT_FSIZE` fails with once `SIGXFSZ` is caught.
const EFBIG: i32 = 27;

/// `prlimit` on this process with `args`, its output on success.
fn prlimit(args: &[&str]) -> String {
    let output = std::process::Command::new("prlimit")
        .arg(format!("--pid={}", std::process::id()))
        .args(args)
        .output()
        .expect("run prlimit, from util-linux");
    assert!(
        output.status.success(),
        "prlimit {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// A file-size cap on this process: an append past it fails, as an append to
/// a full disk does, and root is held to it like any other user. Dropping it
/// restores the cap it replaced.
struct FileSizeCap {
    restore: String,
    _caught: tokio::signal::unix::Signal,
}

impl FileSizeCap {
    /// Cap files at `bytes`, failing unless a write into `dir` past it is refused.
    fn set(bytes: usize, dir: &Path) -> Self {
        let caught =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::from_raw(SIGXFSZ))
                .expect("catch SIGXFSZ");
        let restore = prlimit(&["--fsize", "--noheadings", "--raw", "--output=SOFT"])
            .trim()
            .to_string();
        prlimit(&[&format!("--fsize={bytes}:")]);
        let cap = Self {
            restore,
            _caught: caught,
        };
        let probe = dir.join("cap-probe");
        let written = std::fs::write(&probe, vec![0u8; 2 * bytes]);
        let _ = std::fs::remove_file(&probe);
        assert_eq!(
            written.err().and_then(|e| e.raw_os_error()),
            Some(EFBIG),
            "a write past the {bytes}-byte cap was not refused"
        );
        cap
    }
}

impl Drop for FileSizeCap {
    fn drop(&mut self) {
        let _ = std::process::Command::new("prlimit")
            .arg(format!("--pid={}", std::process::id()))
            .arg(format!("--fsize={}:", self.restore))
            .status();
    }
}

/// Bytes in the staged files under `spool`.
fn staged_bytes(spool: &Path) -> u64 {
    std::fs::read_dir(spool.join("uploads")).map_or(0, |entries| {
        entries
            .filter_map(|entry| entry.ok()?.metadata().ok())
            .filter(std::fs::Metadata::is_file)
            .map(|meta| meta.len())
            .sum()
    })
}

/// The direct transport into the store, flushing each destination's buffer
/// every five records, with the age timer far past the test.
fn direct_to_store(store: &S3StoreFixture, spool: &Path) -> Config {
    let mut config = archive_to(store, spool);
    config.transport = TRANSPORT_GRPC.to_string();
    config.grpc.listen = Some(format!("127.0.0.1:{}", common::free_low_port(&[])));
    config.buffer.flush_records = 5;
    config.buffer.flush_age_secs = 60;
    config
}

/// A write held for a staging disk that frees only once the store takes a
/// file: the first five records leave a file open, a file-size cap then
/// refuses every append, `stall` starts the held write, and the cap lifts once
/// an object lands. Every record is archived once.
async fn a_held_write_frees_its_own_disk(
    test: &str,
    configure: impl FnOnce(&mut Config),
    stall: (&str, std::ops::Range<u64>),
) {
    init_logs();
    let Some(store) = common::acquire_s3_store(test).await else {
        return;
    };
    store.create_bucket(BUCKET).await;
    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = direct_to_store(&store, spool.path());
    configure(&mut config);
    let (manager, metrics) = metrics();

    let archiver = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    push_to(&config, "open", 0..5).await;
    wait_until("the first file holds its records", || async {
        staged_bytes(spool.path()) > 0
    })
    .await;
    // Above a staged manifest, below one flush of five records.
    let cap = FileSizeCap::set(4096, &spool.path().join("uploads"));
    let (key, stalled) = stall;
    push_to(&config, key, stalled.clone()).await;
    wait_until("the held write failed", || async {
        counter(&manager, "archive_errors_total") >= 1
    })
    .await;
    wait_until(
        "a file reached the store while the write waited",
        || async { !store.keys(BUCKET).await.is_empty() },
    )
    .await;
    wait_until("the upload gauges fell while the write waited", || async {
        ["uploads_pending", "staged_bytes"]
            .iter()
            .all(|name| gauge(&manager, name) == Some(0.0))
    })
    .await;
    drop(cap);
    stop(&archiver, running).await;

    assert_eq!(
        ids(&store.lines(BUCKET).await),
        (0..stalled.end).collect::<Vec<_>>(),
        "every record lands once"
    );
    for key in store.keys(BUCKET).await {
        assert!(
            !store.read(BUCKET, &key).await.is_empty(),
            "an object holding no record was uploaded: {key}"
        );
    }
}

/// A write that rolls a file and then cannot stage the next one uploads the
/// rolled file while it waits, because that upload is what frees the disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_waiting_for_disk_uploads_the_file_it_rolled() {
    // Held for the child, which caps its own file size.
    let _store = common::acquire_s3_store("held_write_rolled").await;
    if common::in_child_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    a_held_write_frees_its_own_disk(
        "held_write_rolled",
        |config| config.archive.roll_size_bytes = 1,
        ("open", 5..10),
    )
    .await;
}

/// While one destination's write waits for disk, another destination's file
/// still closes at its roll interval and uploads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_waiting_for_disk_lets_an_aged_file_close_and_upload() {
    // Held for the child, which caps its own file size.
    let _store = common::acquire_s3_store("held_write_aged").await;
    if common::in_child_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    a_held_write_frees_its_own_disk(
        "held_write_aged",
        |config| config.archive.roll_interval_secs = Some(2),
        ("stalled", 5..10),
    )
    .await;
}

/// On the direct transport nothing delivers a stopped process's records
/// again, so the next process uploads the complete file it left and
/// quarantines the one it never completed, rather than deleting either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_process_s_complete_file_is_uploaded_on_the_direct_transport() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(store) = common::acquire_s3_store("staged_recovery").await else {
        return;
    };
    store.create_bucket(BUCKET).await;

    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = archive_to(&store, spool.path());
    config.transport = TRANSPORT_GRPC.to_string();
    config.grpc.listen = Some(format!("127.0.0.1:{}", common::free_low_port(&[])));
    let (manager, metrics) = metrics();

    // A process that stops after closing one file and before uploading it,
    // with a second file still open.
    {
        let staging = dfe_archiver::io::Staging::open(spool.path().join("uploads"), u64::MAX)
            .expect("staging");
        let backend = create_backend(&config.archive, &staging).expect("backend");
        backend
            .create("events/2026/left-0001.jsonl")
            .await
            .expect("create");
        backend
            .append("events/2026/left-0001.jsonl", b"{\"id\":0}\n{\"id\":1}\n")
            .await
            .expect("append");
        let closed = backend
            .close("events/2026/left-0001.jsonl")
            .await
            .expect("close");
        drop(closed);
        backend
            .create("events/2026/open-0001.jsonl")
            .await
            .expect("create");
        backend
            .append("events/2026/open-0001.jsonl", b"{\"id\":2}\n")
            .await
            .expect("append");
    }

    let archiver = archiver(&config, &metrics).await;
    wait_until(
        "the complete file a stopped process left is uploaded",
        || async { !store.keys(BUCKET).await.is_empty() },
    )
    .await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    stop(&archiver, running).await;

    assert_eq!(
        store.keys(BUCKET).await,
        vec!["archive/events/2026/left-0001.jsonl".to_string()]
    );
    assert_eq!(ids(&store.lines(BUCKET).await), vec![0, 1]);
    assert_eq!(counter(&manager, "staged_files_recovered_total"), 1);
    assert!(
        manager
            .render()
            .lines()
            .any(|line| line
                == r#"archiver_staged_files_quarantined_total{reason="incomplete"} 1"#),
        "{}",
        manager.render()
    );
    let quarantined = std::fs::read_dir(spool.path().join("uploads").join("quarantine"))
        .expect("quarantine dir")
        .count();
    assert_eq!(
        quarantined, 1,
        "the file never completed is kept for an operator"
    );
}

/// The reason every depth refusal carries into the DLQ.
const TOO_DEEP: &str = "payload nesting exceeds the maximum parse depth of 64";

fn nested_array(depth: usize) -> Vec<u8> {
    format!("{}1{}", "[".repeat(depth), "]".repeat(depth)).into_bytes()
}

fn nested_object(depth: usize) -> Vec<u8> {
    format!("{}1{}", "{\"a\":".repeat(depth), "}".repeat(depth)).into_bytes()
}

/// Records nested far past the parse depth, each of which overflows a 2 MiB
/// worker stack if expression routing parses it.
fn too_deep_records() -> Vec<Vec<u8>> {
    vec![nested_object(20_000), nested_array(100_000)]
}

/// A record nested past the parse depth is dead-lettered as it arrived, under
/// its topic, while the records around it are archived: the commit moves past
/// all of them and the loop keeps running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deeply_nested_record_is_dead_lettered_and_the_rest_are_archived() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    init_logs();
    let Some(kafka) = common::acquire_kafka("too_deep").await else {
        return;
    };
    let Some(store) = common::acquire_s3_store("too_deep").await else {
        return;
    };
    store.create_bucket(BUCKET).await;
    kafka.create_topic("events", &[]).await;
    kafka.create_topic("dlq", &[]).await;

    let spool = tempfile::TempDir::new().expect("spool");
    let mut config = kafka_to(&kafka, &store, spool.path(), "events");
    // Expression routing is the mode that parses each record.
    config.routing.mode = "expression".to_string();
    config.archive.roll_interval_secs = Some(2);
    dead_letter_to(&mut config, &kafka.name("dlq"));
    let (manager, metrics) = metrics();

    let deep = too_deep_records();
    kafka.produce("events", &records(0..10)).await;
    kafka.produce("events", &deep).await;
    kafka.produce("events", &records(10..20)).await;
    let archiver = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    wait_until("the commit moved past every record", || async {
        kafka.committed(GROUP, "events") == Some(22)
    })
    .await;
    assert!(
        !running.is_finished(),
        "a deeply nested record ended the loop"
    );
    stop(&archiver, running).await;

    assert_eq!(counter(&manager, "messages_dlq_total"), 2);
    assert_eq!(counter(&manager, "messages_dropped_total"), 0);
    assert_eq!(
        ids(&store.lines(BUCKET).await),
        (0..20).collect::<Vec<_>>(),
        "every record around the deep ones is archived, once"
    );
    let events = kafka.name("events");
    let mut dead: Vec<Vec<u8>> = kafka
        .read_all("dlq")
        .iter()
        .map(|bytes| {
            let entry: scalo::dlq::DlqEntry = serde_json::from_slice(bytes).expect("a DLQ entry");
            assert_eq!(entry.reason, TOO_DEEP);
            assert_eq!(entry.destination.as_deref(), Some(events.as_str()));
            let source = entry
                .source
                .expect("a dead letter names where it came from");
            assert_eq!(source.topic.as_deref(), Some(events.as_str()));
            entry.payload
        })
        .collect();
    dead.sort();
    let mut want = deep;
    want.sort();
    assert!(
        dead == want,
        "each deep record reaches the DLQ as it arrived"
    );
}

/// With no DLQ, as on the direct transport, a record nested past the parse
/// depth is dropped and counted, and the records around it are archived.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deeply_nested_record_with_no_dlq_is_dropped_and_the_rest_are_archived() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    Box::pin(push_deep_records("too_deep_no_dlq", false)).await;
}

/// With the intake spool on its sender was told the record is safe, so it is
/// archived under its topic instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deeply_nested_record_the_spool_holds_is_archived_under_its_topic() {
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    Box::pin(push_deep_records("too_deep_spooled", true)).await;
}

/// Push records nested past the parse depth between two others over `grpc`,
/// with expression routing, and check where each went.
async fn push_deep_records(test: &str, spooled: bool) {
    init_logs();
    let Some(store) = common::acquire_s3_store(test).await else {
        return;
    };
    store.create_bucket(BUCKET).await;

    let spool = tempfile::TempDir::new().expect("spool");
    let port = common::free_low_port(&[]);
    let mut config = archive_to(&store, spool.path());
    config.transport = TRANSPORT_GRPC.to_string();
    config.grpc.listen = Some(format!("127.0.0.1:{port}"));
    config.grpc.spool.enabled = spooled;
    config.routing.mode = "expression".to_string();
    let (dropped, written) = if spooled { (0, 4) } else { (2, 2) };
    let (manager, metrics) = metrics();

    let archiver = archiver(&config, &metrics).await;
    let running = tokio::spawn({
        let archiver = Arc::clone(&archiver);
        async move { archiver.run().await }
    });
    let sender = GrpcTransport::new(&GrpcConfig {
        endpoint: Some(format!("http://127.0.0.1:{port}")),
        ..GrpcConfig::default()
    })
    .await
    .expect("sender");
    let push = |payload: Vec<u8>| {
        let sender = &sender;
        async move {
            let deadline = Instant::now() + Duration::from_secs(45);
            while !matches!(
                sender.send("traffic", payload.clone().into()).await,
                SendResult::Ok
            ) {
                assert!(Instant::now() < deadline, "the listener never took a push");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    };
    push(record(0)).await;
    for payload in too_deep_records() {
        push(payload).await;
    }
    push(record(1)).await;

    wait_until("every record was written or dropped", || async {
        counter(&manager, "messages_dropped_total") >= dropped
            && counter(&manager, "messages_written_total") >= written
    })
    .await;
    assert!(
        !running.is_finished(),
        "a deeply nested record ended the loop"
    );
    stop(&archiver, running).await;

    assert_eq!(counter(&manager, "messages_dropped_total"), dropped);
    assert_eq!(counter(&manager, "messages_dlq_total"), 0);
    let (shallow, deep): (Vec<String>, Vec<String>) = store
        .lines(BUCKET)
        .await
        .into_iter()
        .partition(|line| line.len() < 10_000);
    assert_eq!(
        ids(&shallow),
        vec![0, 1],
        "the records around the deep ones are archived"
    );
    let mut deep: Vec<Vec<u8>> = deep.into_iter().map(String::into_bytes).collect();
    deep.sort();
    let mut expected = if spooled {
        too_deep_records()
    } else {
        Vec::new()
    };
    expected.sort();
    assert!(deep == expected, "{} deep records landed", deep.len());
}
