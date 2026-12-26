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
use crate::common::{self, S3StoreFixture, SUITE};
use dfe_archiver::compression::Compression;
use dfe_archiver::config::{Config, TRANSPORT_GRPC};
use dfe_archiver::io::create_backend;
use scalo::deployment::test_support::mirror_image;
use scalo::deployment::test_support::shared_service::{self, docker};
use scalo::transport::kafka::test_support::OPENSSL_IMAGE;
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

const MIB: u64 = 1024 * 1024;

/// Whether `grpc.spool` is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Spool {
    On,
    Off,
}

/// A filesystem of 48 MiB, and the container the archiver runs in to reach it.
/// The volume outlives each archiver, as a pod's does.
struct SmallVolume {
    container: String,
}

impl SmallVolume {
    const PATH: &str = "/volume";

    /// Start `test`'s container, which sees `config_dir` and this host's
    /// programs and libraries read-only, so the binary built here runs in it.
    fn new(test: &str, config_dir: &Path) -> Self {
        let image = mirror_image(OPENSSL_IMAGE);
        common::require_pulled(&image);
        let container = shared_service::container_name(&SUITE, Some(test), "archiver");
        let mut args: Vec<String> = ["run", "--detach", "--network", "host"]
            .map(String::from)
            .to_vec();
        args.extend(["--name".to_string(), container.clone()]);
        args.push(format!("--tmpfs={}:size=48m", Self::PATH));
        for (key, value) in shared_service::labels(&SUITE, "archiver", std::process::id()) {
            args.extend(["--label".to_string(), format!("{key}={value}")]);
        }
        let config_dir = config_dir.display().to_string();
        for path in [
            "/usr",
            "/lib",
            "/lib64",
            env!("CARGO_BIN_EXE_dfe-archiver"),
            &config_dir,
        ] {
            if Path::new(path).exists() {
                args.push(format!("--volume={path}:{path}:ro"));
            }
        }
        args.extend(["--entrypoint".to_string(), "/usr/bin/sleep".to_string()]);
        args.extend([image, "infinity".to_string()]);
        let started = docker(&args.iter().map(String::as_str).collect::<Vec<_>>());
        assert!(started.status.success(), "{started:?}");
        shared_service::spawn_watcher(&SUITE, std::process::id(), Some(&container), None);
        Self { container }
    }

    fn sh(&self, script: &str) -> String {
        let ran = docker(&["exec", &self.container, "/usr/bin/sh", "-c", script]);
        assert!(ran.status.success(), "{script}: {ran:?}");
        String::from_utf8_lossy(&ran.stdout).trim().to_string()
    }

    fn free_kib(&self) -> u64 {
        let free = self.sh(&format!("df --output=avail -k {} | tail -n 1", Self::PATH));
        free.parse().expect("a number of KiB")
    }

    /// Remove every staged file, and take all but `free_kib` of the free space.
    fn fill_leaving(&self, free_kib: u64) {
        let path = Self::PATH;
        self.sh(&format!("rm -rf {path}/uploads"));
        let filler = (self.free_kib() - free_kib) * 1024;
        self.sh(&format!("head -c {filler} /dev/zero > {path}/filler"));
    }
}

impl Drop for SmallVolume {
    fn drop(&mut self) {
        let _ = docker(&["rm", "--force", "--volumes", &self.container]);
    }
}

/// One archiver deployment: its config, its volume, and the records it has answered.
struct Deployment {
    dir: tempfile::TempDir,
    /// The volume `spool_dir` is on, or `None` for a directory in `dir`.
    small: Option<SmallVolume>,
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
            small: None,
            config,
            bucket,
            metrics_addr: format!("127.0.0.1:{}", common::free_low_port(&[listen])),
            next: Arc::default(),
            answered: BTreeSet::new(),
        }
    }

    /// [`new`](Self::new) with the spool on, on a [`SmallVolume`] of its own.
    fn on_a_small_volume(store: &S3StoreFixture, bucket: &'static str) -> Self {
        let mut deployment = Self::new(store, bucket, Spool::On);
        deployment.small = Some(SmallVolume::new(bucket, deployment.dir.path()));
        deployment.config.buffer.spool_dir = SmallVolume::PATH.to_string();
        deployment
    }

    fn volume(&self) -> PathBuf {
        PathBuf::from(&self.config.buffer.spool_dir)
    }

    /// Start the binary and wait until it is ready.
    async fn start(&self) -> Process {
        let mut settings = serde_json::to_value(&self.config).expect("serialise the config");
        let minio = self.config.archive.minio.as_ref().expect("a store");
        // A serialised secret is redacted.
        settings["archive"]["minio"]["secret_key"] = minio.secret_key.expose().into();
        let config = self.dir.path().join("archiver.yaml");
        std::fs::write(&config, settings.to_string()).expect("write the config");

        let binary = env!("CARGO_BIN_EXE_dfe-archiver");
        let no_version_check = ("DFE_ARCHIVER_VERSION_CHECK__ENABLED", "false");
        let mut command = if let Some(small) = &self.small {
            let mut command = Command::new("docker");
            command
                .args(["exec", "--env"])
                .arg(format!("{}={}", no_version_check.0, no_version_check.1))
                .args([small.container.as_str(), binary]);
            command
        } else {
            let mut command = Command::new(binary);
            command
                .env_clear()
                .env("PATH", std::env::var_os("PATH").unwrap_or_default())
                .env(no_version_check.0, no_version_check.1);
            command
        };
        let child = command
            .arg("--config")
            .arg(&config)
            .args(["--metrics-addr", &self.metrics_addr])
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("start the archiver");
        let process = Process {
            child,
            container: self.small.as_ref().map(|small| small.container.clone()),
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

    /// Push for `length` and until a record answered is in an open file, kill
    /// `process` with pushes in flight, and keep what was answered.
    async fn push_and_kill(&mut self, process: Process, length: Duration) {
        let traffic = self.traffic();
        tokio::time::sleep(length).await;
        wait_until("an open file holds a record", || async {
            has_open_staged_file(&self.volume())
        })
        .await;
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
    async fn tally(&self, store: &S3StoreFixture) -> Tally {
        let process = self.start().await;
        process
            .wait_until_empty(self.config.grpc.spool.enabled)
            .await;
        process.kill();
        self.compare(store).await
    }

    async fn compare(&self, store: &S3StoreFixture) -> Tally {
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
        Tally {
            answered: self.answered.len(),
            missing: self.answered.difference(&distinct).count(),
            repeated: landed.len() - distinct.len(),
        }
    }
}

/// What became of the records an archiver answered.
struct Tally {
    answered: usize,
    missing: usize,
    repeated: usize,
}

impl std::fmt::Display for Tally {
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

impl Tally {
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
    /// The archiver, or the `docker exec` it runs under.
    child: Child,
    /// The container it runs in, if any.
    container: Option<String>,
    metrics_addr: String,
}

impl Process {
    /// SIGKILL, and wait for the process to be gone.
    fn kill(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        if let Some(container) = &self.container {
            // Killing the client would leave the archiver running. The client ends with it.
            let _ = docker(&["exec", container, "/usr/bin/pkill", "-KILL", "dfe-archiver"]);
        } else {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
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

/// Whether a staged file under `volume` holds records and has no manifest yet.
fn has_open_staged_file(volume: &Path) -> bool {
    std::fs::read_dir(volume.join("uploads")).is_ok_and(|mut entries| {
        entries.any(|entry| {
            entry.is_ok_and(|entry| {
                let file = entry.path();
                file.extension().is_some_and(|ext| ext == "part")
                    && entry.metadata().is_ok_and(|meta| meta.len() > 0)
                    && !file.with_added_extension("json").exists()
            })
        })
    })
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
async fn kill_under_traffic(store: &S3StoreFixture, spool: Spool) -> Tally {
    store.create_bucket(BUCKET).await;
    let mut deployment = Deployment::new(store, BUCKET, spool);
    for round in 0..10 {
        let process = deployment.start().await;
        let age = Duration::from_millis(150 + round * 211 % 1700);
        deployment.push_and_kill(process, age).await;
    }
    deployment.tally(store).await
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
    let tally = kill_under_traffic(&store, Spool::Off).await;
    println!("KILL control, spool off: {tally}");
    assert!(tally.missing > 0, "the kills reached no open file");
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
        let process = deployment.start().await;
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
        let process = deployment.start().await;
        tokio::time::sleep(Duration::from_millis(age)).await;
        replayed.push(process.metric("intake_spool_replayed_total").await);
        process.kill();
    }
    println!("KILL records replayed before each kill: {replayed:?}");
    store.create_bucket(BUCKET).await;
    deployment
        .tally(&store)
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
    let process = deployment.start().await;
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
    let process = deployment.start().await;
    deployment.push(200).await;
    process.kill();
    deployment
        .tally(&store)
        .await
        .assert_complete("spool at its cap");
}

/// Started on a volume with little room and only the spool on it, replay
/// leaves that room to the archive files. It empties the spool, through kills,
/// and takes pushes again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backlog_drains_on_a_volume_with_little_room_left() {
    let Some(store) = common::acquire_s3_store("spool_kill_little_room").await else {
        return;
    };
    let bucket = "little-room";
    let mut deployment = Deployment::on_a_small_volume(&store, bucket);
    deployment.config.buffer.min_free_spool_bytes = Some(4 * MIB);
    let process = deployment.start().await;
    while process.metric("intake_spool_bytes").await < Some(5.0 * MIB as f64) {
        deployment.push(1000).await;
    }
    process.kill();
    let small = deployment.small.as_ref().expect("a small volume");
    small.fill_leaving(6 * 1024);

    store.create_bucket(bucket).await;
    for age in [30, 300, 900] {
        let process = deployment.start().await;
        tokio::time::sleep(Duration::from_millis(age)).await;
        process.kill();
    }
    let process = deployment.start().await;
    process.wait_until_empty(true).await;
    deployment.push(200).await;
    process.wait_until_empty(true).await;
    process.kill();
    deployment
        .compare(&store)
        .await
        .assert_complete("little room at start");
}

/// Caps above the volume's size let the spool and the staged files fill it
/// while the store is down. Once the store is back the archiver frees the disk
/// by itself, whether it is still running or was killed on the full disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_disk_filled_while_the_store_is_down_frees_itself() {
    let Some(store) = common::acquire_s3_store("spool_kill_full_disk").await else {
        return;
    };
    for (bucket, killed) in [("full-running", false), ("full-killed", true)] {
        let mut deployment = Deployment::on_a_small_volume(&store, bucket);
        deployment.config.buffer.min_free_spool_bytes = Some(1);
        let mut process = deployment.start().await;
        let traffic = deployment.traffic();
        let small = deployment.small.as_ref().expect("a small volume");
        // A write that does not fit leaves a page or two free, so rarely 0.
        wait_until("the disk is full", || async { small.free_kib() < 64 }).await;
        // Past the flush age, so an archive write has met the full disk too.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let full = small.free_kib();
        deployment.answered.extend(traffic.stop().await);
        assert!(full < 64, "{full} KiB freed with the store down");
        if killed {
            process.kill();
            store.create_bucket(bucket).await;
            process = deployment.start().await;
        } else {
            store.create_bucket(bucket).await;
        }
        process.wait_until_empty(true).await;
        deployment.push(200).await;
        process.wait_until_empty(true).await;
        process.kill();
        deployment.compare(&store).await.assert_complete(bucket);
    }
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
            let process = deployment.start().await;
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
            let process = deployment.start().await;
            if moved_aside {
                process.metric_reaches("intake_spool_set_aside", 1.0).await;
            }
            deployment
                .push_and_kill(process, Duration::from_millis(1500))
                .await;
        }
        store.create_bucket(case).await;
        deployment.tally(&store).await.assert_complete(case);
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
