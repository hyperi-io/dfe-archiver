// Project:   dfe-archiver
// File:      crates/archiver/tests/e2e/spool_kill.rs
// Purpose:   SIGKILL the archiver and account for every record it answered
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! The direct transport's spool against a real SIGKILL.
//!
//! Each test runs the archiver's own binary, pushes records to it, kills it,
//! and compares the records it answered with the ones in a real S3-compatible
//! store. A record may land twice. One answered and never landed is a failure.

use crate::at_least_once::wait_until;
use crate::common::{self, S3StoreFixture};
use dfe_archiver::compression::Compression;
use dfe_archiver::config::{Config, TRANSPORT_GRPC};
use dfe_archiver::io::create_backend;
use scalo::transport::{
    GrpcConfig, GrpcTransport, PayloadFormat, Record, RecordMeta, SendResult, TransportSender,
};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// The bucket every test archives into. Until a test creates it, every upload
/// fails, as with a store that is down.
const BUCKET: &str = "archive";

/// Records in one push.
const PUSH_RECORDS: u64 = 20;

/// Senders pushing at once.
const SENDERS: usize = 4;

/// Whether `grpc.spool` is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Spool {
    On,
    Off,
}

/// One archiver deployment: its config, its volume, and the records it has answered.
struct Deployment {
    dir: tempfile::TempDir,
    config: Config,
    /// The bucket it archives into.
    bucket: &'static str,
    metrics_addr: String,
    /// The next record id to push.
    next: Arc<AtomicU64>,
    answered: BTreeSet<u64>,
}

impl Deployment {
    /// An archiver on the direct transport, rolling each file after a second
    /// into `store`.
    fn new(store: &S3StoreFixture, bucket: &'static str, spool: Spool) -> Self {
        let dir = tempfile::TempDir::new().expect("a volume");
        let mut config = Config {
            transport: TRANSPORT_GRPC.to_string(),
            ..Config::default()
        };
        let listen = common::free_low_port(&[]);
        config.grpc.listen = Some(format!("127.0.0.1:{listen}"));
        config.grpc.spool.enabled = spool == Spool::On;
        config.archive.destination = format!("minio://{}/archive", store.name(bucket));
        config.archive.minio = Some(store.config(bucket));
        config.archive.roll_interval_secs = Some(1);
        config.compression = Compression::NONE;
        config.routing.mode = "topic".to_string();
        config.buffer.flush_age_secs = 1;
        config.buffer.flush_bytes = 16 * 1024;
        config.buffer.spool_dir = dir.path().join("volume").display().to_string();
        config.dlq.enabled = false;
        Self {
            dir,
            config,
            bucket,
            metrics_addr: format!("127.0.0.1:{}", common::free_low_port(&[listen])),
            next: Arc::default(),
            answered: BTreeSet::new(),
        }
    }

    fn volume(&self) -> PathBuf {
        PathBuf::from(&self.config.buffer.spool_dir)
    }

    /// Start the binary with files capped at `file_cap` bytes, which stops an
    /// append past it as a full disk does, and wait until it is ready.
    async fn start(&self, file_cap: Option<u64>) -> Process {
        let mut settings = serde_json::to_value(&self.config).expect("serialise the config");
        let minio = self.config.archive.minio.as_ref().expect("a store");
        // A serialised secret is redacted.
        settings["archive"]["minio"]["secret_key"] = minio.secret_key.expose().into();
        let config = self.dir.path().join("archiver.yaml");
        std::fs::write(&config, settings.to_string()).expect("write the config");

        // SIGXFSZ, which the cap raises, is ignored across the exec. `ulimit -f` counts 512 bytes.
        let limit = file_cap.map_or_else(String::new, |cap| {
            format!("trap '' XFSZ; ulimit -S -f {}; ", cap / 512)
        });
        let child = Command::new("sh")
            .arg("-c")
            .arg(format!(r#"{limit}exec "$0" "$@""#))
            .arg(env!("CARGO_BIN_EXE_dfe-archiver"))
            .arg("--config")
            .arg(&config)
            .args(["--metrics-addr", &self.metrics_addr])
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("DFE_ARCHIVER_VERSION_CHECK__ENABLED", "false")
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("start the archiver");
        let process = Process {
            child,
            metrics_addr: self.metrics_addr.clone(),
        };
        wait_until("the archiver is ready", || async {
            process.get("readyz").await.is_some()
        })
        .await;
        process
    }

    /// Push from every sender until `stop`, and count what was answered.
    fn traffic(&self) -> Traffic {
        let stop = Arc::new(AtomicBool::new(false));
        let endpoint = format!(
            "http://{}",
            self.config.grpc.listen.as_deref().expect("listen")
        );
        let senders = (0..SENDERS)
            .map(|_| {
                let (stop, next, endpoint) =
                    (Arc::clone(&stop), Arc::clone(&self.next), endpoint.clone());
                tokio::spawn(async move { push_until(&stop, &next, endpoint).await })
            })
            .collect();
        Traffic { stop, senders }
    }

    /// Push for `length`, kill `process` with pushes in flight, and keep what
    /// was answered.
    async fn push_and_kill(&mut self, process: Process, length: Duration) {
        let traffic = self.traffic();
        tokio::time::sleep(length).await;
        process.kill();
        self.answered.extend(traffic.stop().await);
    }

    /// Push `count` records with nothing killed.
    async fn push(&mut self, count: usize) {
        let before = self.answered.len();
        while self.answered.len() < before + count {
            let traffic = self.traffic();
            tokio::time::sleep(Duration::from_millis(50)).await;
            self.answered.extend(traffic.stop().await);
        }
    }

    /// Start once more with the store up, wait until the archiver holds
    /// nothing, and compare what it answered with what landed.
    async fn account(&self, store: &S3StoreFixture) -> Account {
        let process = self.start(None).await;
        process
            .wait_until_empty(self.config.grpc.spool.enabled)
            .await;
        process.kill();
        self.compare(store).await
    }

    async fn compare(&self, store: &S3StoreFixture) -> Account {
        let landed: Vec<u64> = store
            .lines(self.bucket)
            .await
            .iter()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line)
                    .ok()
                    .and_then(|record| record["id"].as_u64())
                    .unwrap_or_else(|| panic!("an archived line has no id: {line}"))
            })
            .collect();
        let distinct: BTreeSet<u64> = landed.iter().copied().collect();
        Account {
            answered: self.answered.len(),
            missing: self.answered.difference(&distinct).count(),
            repeated: landed.len() - distinct.len(),
        }
    }
}

/// What became of the records an archiver answered.
struct Account {
    answered: usize,
    missing: usize,
    repeated: usize,
}

impl std::fmt::Display for Account {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            answered,
            missing,
            repeated,
        } = self;
        write!(
            f,
            "{answered} answered, {missing} missing, {repeated} landed again"
        )
    }
}

impl Account {
    /// Fail unless every answered record landed. `test` heads the line of counts.
    fn assert_complete(&self, test: &str) {
        println!("KILL {test}: {self}");
        assert!(self.answered > 0, "nothing was pushed");
        assert_eq!(self.missing, 0, "{self}");
    }
}

/// Pushes running in the background.
struct Traffic {
    stop: Arc<AtomicBool>,
    senders: Vec<tokio::task::JoinHandle<Vec<u64>>>,
}

impl Traffic {
    async fn stop(self) -> Vec<u64> {
        self.stop.store(true, Ordering::Relaxed);
        let mut answered = Vec::new();
        for sender in self.senders {
            answered.extend(sender.await.expect("a sender"));
        }
        answered
    }
}

/// Push blocks of new records, one at a time, until `stop`. Returns the ids
/// of the records in every push answered `Ok`.
async fn push_until(stop: &AtomicBool, next: &AtomicU64, endpoint: String) -> Vec<u64> {
    let sender = GrpcTransport::new(&GrpcConfig {
        endpoint: Some(endpoint),
        ..GrpcConfig::default()
    })
    .await
    .expect("sender");
    let mut answered = Vec::new();
    while !stop.load(Ordering::Relaxed) {
        let first = next.fetch_add(PUSH_RECORDS, Ordering::Relaxed);
        let ids = first..first + PUSH_RECORDS;
        let block: Vec<Record> = ids.clone().map(record).collect();
        let pushed = tokio::time::timeout(Duration::from_secs(5), sender.send_batch(&block));
        if matches!(pushed.await, Ok(SendResult::Ok)) {
            answered.extend(ids);
        } else {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    answered
}

/// A record of about 220 bytes that zstd cannot shrink to much under half.
fn record(id: u64) -> Record {
    let mut state = id.wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let pad: [u64; 12] = std::array::from_fn(|_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    });
    Record {
        payload: format!(r#"{{"id":{id},"pad":{pad:?}}}"#).into(),
        key: Some(Arc::from("events")),
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    }
}

/// The archiver's own binary, killed when dropped.
struct Process {
    child: Child,
    metrics_addr: String,
}

impl Process {
    /// SIGKILL, and wait for the process to be gone.
    fn kill(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    /// Let the running process write files of any size again.
    fn lift_file_cap(&self) {
        let lifted = Command::new("prlimit")
            .arg(format!("--pid={}", self.child.id()))
            .arg("--fsize=unlimited:")
            .status()
            .expect("run prlimit, from util-linux");
        assert!(lifted.success(), "prlimit: {lifted}");
    }

    /// The body `path` serves on the metrics listener with a 2xx, else `None`.
    async fn get(&self, path: &str) -> Option<String> {
        let url = format!("http://{}/{path}", self.metrics_addr);
        let answer = reqwest::get(url).await.ok()?.error_for_status().ok()?;
        answer.text().await.ok()
    }

    /// The unlabelled metric `name`, or `None` before it is set.
    async fn metric(&self, name: &str) -> Option<f64> {
        let prefix = format!("{name} ");
        self.get("metrics")
            .await?
            .lines()
            .find_map(|line| line.strip_prefix(&prefix)?.trim().parse().ok())
    }

    async fn metric_reaches(&self, name: &str, value: f64) {
        wait_until(&format!("{name} reaches {value}"), || async {
            self.metric(name).await.is_some_and(|now| now >= value)
        })
        .await;
    }

    /// Wait until no record waits in the spool or in a staged file.
    async fn wait_until_empty(&self, spooled: bool) {
        let mut gauges = vec!["uploads_pending", "staged_bytes"];
        if spooled {
            gauges.extend(["intake_spool_records", "intake_spool_bytes"]);
        }
        wait_until("nothing waits to be archived", || async {
            for name in &gauges {
                if self.metric(name).await != Some(0.0) {
                    return false;
                }
            }
            true
        })
        .await;
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Records in complete staged files under `volume`, each of which has its manifest.
fn complete_staged_records(volume: &Path) -> usize {
    std::fs::read_dir(volume.join("uploads")).map_or(0, |entries| {
        entries
            .filter_map(|entry| {
                let manifest = entry.ok()?.path();
                let staged = manifest.to_str()?.strip_suffix(".json")?.to_string();
                let body = std::fs::read_to_string(staged).ok()?;
                Some(body.lines().count())
            })
            .sum()
    })
}

/// Kill the archiver ten times under traffic, at a different age each time, so
/// files are open, closing and uploading and a replay is running.
async fn kill_under_traffic(store: &S3StoreFixture, spool: Spool) -> Account {
    store.create_bucket(BUCKET).await;
    let mut deployment = Deployment::new(store, BUCKET, spool);
    for round in 0..10 {
        let process = deployment.start(None).await;
        let age = Duration::from_millis(150 + round * 211 % 1700);
        deployment.push_and_kill(process, age).await;
    }
    deployment.account(store).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archiver_killed_under_traffic_keeps_every_record_it_answered() {
    let Some(store) = common::acquire_s3_store("spool_kill_traffic").await else {
        return; // no Docker; acquire_s3_store said so and failed the run in CI
    };
    kill_under_traffic(&store, Spool::On)
        .await
        .assert_complete("under traffic, files open");
}

/// The control: the same kills lose answered records with the spool off, so
/// the test above can fail.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_kills_lose_records_with_the_spool_off() {
    let Some(store) = common::acquire_s3_store("spool_kill_control").await else {
        return;
    };
    let account = kill_under_traffic(&store, Spool::Off).await;
    println!("KILL control, spool off: {account}");
    assert!(account.missing > 0, "the kills reached no open file");
}

/// With the store down, records wait in staged files and in the spool. Kills
/// then, and through each replay of that backlog, lose none of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backlog_survives_kills_with_the_store_down_and_during_its_replay() {
    let Some(store) = common::acquire_s3_store("spool_kill_backlog").await else {
        return;
    };
    let mut deployment = Deployment::new(&store, BUCKET, Spool::On);
    for _ in 0..3 {
        let process = deployment.start(None).await;
        deployment
            .push_and_kill(process, Duration::from_millis(1800))
            .await;
    }
    assert!(
        complete_staged_records(&deployment.volume()) > 0,
        "no file was staged"
    );
    let mut replayed = Vec::new();
    for age in [0, 5, 20, 60, 150, 400] {
        let process = deployment.start(None).await;
        tokio::time::sleep(Duration::from_millis(age)).await;
        replayed.push(process.metric("intake_spool_replayed_total").await);
        process.kill();
    }
    println!("KILL records replayed before each kill: {replayed:?}");
    store.create_bucket(BUCKET).await;
    deployment
        .account(&store)
        .await
        .assert_complete("store down, then during replay");
}

/// At its cap the spool refuses pushes and the archiver stays ready. A kill
/// there loses nothing, and pushes are taken again once the store is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archiver_killed_with_its_spool_full_loses_nothing_and_takes_pushes_again() {
    let Some(store) = common::acquire_s3_store("spool_kill_cap").await else {
        return;
    };
    let mut deployment = Deployment::new(&store, BUCKET, Spool::On);
    deployment.config.grpc.spool.max_bytes = Some(32 * 1024);
    let process = deployment.start(None).await;
    let traffic = deployment.traffic();
    process
        .metric_reaches("intake_spool_refused_total", 1.0)
        .await;
    assert!(
        process.get("readyz").await.is_some(),
        "a full spool took the pod out of readiness"
    );
    process.kill();
    deployment.answered.extend(traffic.stop().await);

    // Full at the start too: its backlog has to be archived before a push fits.
    store.create_bucket(BUCKET).await;
    let process = deployment.start(None).await;
    deployment.push(200).await;
    process.kill();
    deployment
        .account(&store)
        .await
        .assert_complete("spool at its cap");
}

/// Started on a full disk, replay has no room to copy a block to the tail, so
/// it archives the backlog from the front. It empties the spool, through
/// kills, and takes pushes again once the disk has room.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backlog_replays_on_a_disk_that_is_full_from_the_start() {
    let Some(store) = common::acquire_s3_store("spool_kill_full_disk").await else {
        return;
    };
    let mut deployment = Deployment::new(&store, BUCKET, Spool::On);
    let process = deployment.start(None).await;
    // Above a staged file holding one block, below the segment every copy is appended to.
    let cap = 256 * 1024;
    let segment = deployment.volume().join("intake").join("0.q");
    while std::fs::metadata(&segment).expect("a segment").len() < 4 * cap {
        deployment.push(1000).await;
    }
    process.kill();

    store.create_bucket(BUCKET).await;
    for age in [30, 300, 900] {
        let process = deployment.start(Some(cap)).await;
        tokio::time::sleep(Duration::from_millis(age)).await;
        process.kill();
    }
    let process = deployment.start(Some(cap)).await;
    process.wait_until_empty(true).await;
    // Still on the full disk, so nothing but the replay can have archived them.
    deployment
        .compare(&store)
        .await
        .assert_complete("disk full at start");
    process.lift_file_cap();
    deployment.push(200).await;
    process.wait_until_empty(true).await;
    process.kill();
    deployment
        .compare(&store)
        .await
        .assert_complete("disk full, then freed");
}

/// A complete staged file whose records the spool does not hold is uploaded,
/// never deleted: one from before the spool was turned on, and one whose spool
/// was moved aside as damaged. Each survives a second kill with pushes taken
/// in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_file_the_spool_does_not_hold_is_uploaded_after_a_second_kill() {
    let Some(store) = common::acquire_s3_store("spool_kill_staged").await else {
        return;
    };
    for case in ["spool-turned-on", "spool-moved-aside"] {
        // A bucket each, so the store is down for both until the last start.
        let mut deployment = Deployment::new(&store, case, Spool::On);
        let moved_aside = case == "spool-moved-aside";
        if moved_aside {
            let process = deployment.start(None).await;
            deployment.push(500).await;
            let answered = deployment.answered.len();
            wait_until("every record is in a complete staged file", || async {
                complete_staged_records(&deployment.volume()) >= answered
            })
            .await;
            process.kill();
            let segment = deployment.volume().join("intake").join("0.q");
            let mut bytes = std::fs::read(&segment).expect("the spool's segment");
            bytes[0] ^= 0x04;
            std::fs::write(&segment, bytes).expect("damage its first header");
        } else {
            let before_the_spool = 1 << 40;
            stage_one_file(&deployment, before_the_spool).await;
            deployment.answered.insert(before_the_spool);
        }
        for _ in 0..2 {
            let process = deployment.start(None).await;
            if moved_aside {
                process.metric_reaches("intake_spool_set_aside", 1.0).await;
            }
            deployment
                .push_and_kill(process, Duration::from_millis(1500))
                .await;
        }
        store.create_bucket(case).await;
        deployment.account(&store).await.assert_complete(case);
    }
}

/// Leave one complete file in staging, as a process with no spool does.
async fn stage_one_file(deployment: &Deployment, id: u64) {
    let staging = dfe_archiver::io::Staging::open(deployment.volume().join("uploads"), u64::MAX)
        .expect("staging");
    let backend = create_backend(&deployment.config.archive, &staging).expect("backend");
    let path = "events/left-0001.jsonl";
    backend.create(path).await.expect("create");
    backend
        .append(path, format!("{{\"id\":{id}}}\n").as_bytes())
        .await
        .expect("append");
    drop(backend.close(path).await.expect("close"));
}
