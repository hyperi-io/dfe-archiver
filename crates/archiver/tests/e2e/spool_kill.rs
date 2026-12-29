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
//!
//! A SIGKILL leaves the page cache, so no kill here proves the sync before an
//! answer. `an_answered_push_is_already_synced` does.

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
        let endpoint = self.endpoint();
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

    /// Push `count` records at once from one sender until they are answered.
    /// Only one alone is sure to be one spool entry, as a receive takes whatever
    /// records have come so far.
    async fn push_one(&mut self, sender: &GrpcTransport, count: u64) {
        let mut answered = Vec::new();
        while answered.is_empty() {
            answered = push_block(sender, &self.next, count).await;
        }
        self.answered.extend(answered);
    }

    fn endpoint(&self) -> String {
        let listen = self.config.grpc.listen.as_deref().expect("listen");
        format!("http://{listen}")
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

    /// The id of each record that landed, once for each time it did.
    async fn landed(&self, store: &S3StoreFixture) -> Vec<u64> {
        store
            .lines(self.bucket)
            .await
            .iter()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line)
                    .ok()
                    .and_then(|record| record["id"].as_u64())
                    .unwrap_or_else(|| panic!("an archived line has no id: {line}"))
            })
            .collect()
    }

    /// The records answered that never landed.
    async fn missing(&self, store: &S3StoreFixture) -> BTreeSet<u64> {
        let landed: BTreeSet<u64> = self.landed(store).await.into_iter().collect();
        self.answered.difference(&landed).copied().collect()
    }

    async fn compare(&self, store: &S3StoreFixture) -> Tally {
        let landed = self.landed(store).await;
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
    let sender = sender(endpoint).await;
    let mut answered = Vec::new();
    while !stop.load(Ordering::Relaxed) {
        answered.extend(push_block(&sender, next, PUSH_RECORDS).await);
    }
    answered
}

async fn sender(endpoint: String) -> GrpcTransport {
    GrpcTransport::new(&GrpcConfig {
        endpoint: Some(endpoint),
        ..GrpcConfig::default()
    })
    .await
    .expect("sender")
}

/// Push one block of `count` new records. Returns their ids once it is answered
/// `Ok`, and none after a short wait when it is not.
async fn push_block(sender: &GrpcTransport, next: &AtomicU64, count: u64) -> Vec<u64> {
    let first = next.fetch_add(count, Ordering::Relaxed);
    let ids = first..first + count;
    let block: Vec<Record> = ids.clone().map(record).collect();
    let pushed = tokio::time::timeout(Duration::from_secs(5), sender.send_batch(&block));
    if matches!(pushed.await, Ok(SendResult::Ok)) {
        return ids.collect();
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    Vec::new()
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
    assert!(tally.missing < tally.answered, "nothing was archived");
}

/// The pages of `file` the kernel has yet to put on disk, or `None` where it
/// does not say.
fn unsynced_pages(file: &Path) -> Option<u64> {
    // cachestat(2), number 451 on every architecture: dirty pages, then those being written.
    let script = r#"open(my $f, "<", $ARGV[0]) or die $!;
        my ($range, $stat) = (pack("Q2", 0, 0), "\0" x 40);
        syscall(451, fileno($f), $range, $stat, 0) == 0 or exit 3;
        my @pages = unpack("Q5", $stat);
        print $pages[1] + $pages[2];"#;
    let ran = Command::new("perl").args(["-e", script]).arg(file).output();
    let ran = ran.expect("run perl");
    if ran.status.code() == Some(3) {
        return None;
    }
    assert!(ran.status.success(), "{ran:?}");
    let pages = String::from_utf8_lossy(&ran.stdout);
    Some(pages.parse().expect("a number of pages"))
}

/// When a push is answered, the kernel has written every page of the spool's
/// segment out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answered_push_is_already_synced() {
    let Some(store) = common::acquire_s3_store("spool_kill_synced").await else {
        return;
    };
    // The system's temporary directory is often in memory, where a sync has no disk to reach.
    let volume = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a volume on disk");
    let control = volume.path().join("control");
    std::fs::write(&control, vec![1; 64 * 1024]).expect("write");
    if unsynced_pages(&control).unwrap_or(0) == 0 {
        println!("SKIP: this kernel or filesystem does not report unsynced pages");
        return;
    }
    let file = std::fs::File::open(&control).expect("open");
    file.sync_all().expect("sync");
    assert_eq!(unsynced_pages(&control), Some(0), "a sync leaves none");

    let mut deployment = Deployment::new(&store, BUCKET, Spool::On);
    deployment.config.archive.roll_interval_secs = NO_ROLL;
    deployment.config.buffer.spool_dir = volume.path().display().to_string();
    let process = deployment.start().await;
    let sender = sender(deployment.endpoint()).await;
    let segment = volume.path().join("intake").join("0.q");
    let mut size = 0;
    for push in 1..=20 {
        deployment.push_one(&sender, PUSH_RECORDS).await;
        assert_eq!(unsynced_pages(&segment), Some(0), "push {push}");
        let grown = std::fs::metadata(&segment).expect("the segment").len();
        assert!(grown > size, "push {push} is not in the segment");
        size = grown;
    }
    process.kill();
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
        replayed.push((
            process.metric("intake_spool_replayed_total").await,
            process.metric("intake_spool_backlog_bytes").await,
        ));
        process.kill();
    }
    println!("KILL records replayed and backlog bytes left before each kill: {replayed:?}");
    // The gauges can be a second old, so a backlog about to end doesn't count.
    assert!(
        replayed
            .iter()
            .any(|(records, left)| *records > Some(0.0) && *left > Some(MIB as f64)),
        "no kill landed during a replay"
    );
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
/// by itself, still running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_disk_filled_while_the_store_is_down_frees_itself() {
    if let Some(store) = common::acquire_s3_store("spool_kill_full_disk").await {
        fill_the_disk(&store, "full-running", false).await;
    }
}

/// The same after a kill on the full disk. A test of its own, because each
/// waits for a disk to fill.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_disk_filled_while_the_store_is_down_frees_itself_after_a_kill() {
    if let Some(store) = common::acquire_s3_store("spool_kill_full_disk_killed").await {
        fill_the_disk(&store, "full-killed", true).await;
    }
}

/// Fill the volume with the store down, bring the store back, with the
/// archiver `killed` on the full disk or still running, and expect every
/// record archived and pushes taken again.
async fn fill_the_disk(store: &S3StoreFixture, bucket: &'static str, killed: bool) {
    let mut deployment = Deployment::on_a_small_volume(store, bucket);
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
    deployment.compare(store).await.assert_complete(bucket);
}

/// Where the body of a segment's first block starts.
const BODY_BYTE: usize = 25;

/// Hold every record in the spool: no file closes, so no block is released.
const NO_ROLL: Option<u64> = Some(3600);

/// A damaged front block with no room on the disk to keep its bytes stays at
/// the front, and nothing behind it is touched. Once there is room its bytes
/// are kept, and every record outside it is archived.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_block_waits_for_room_to_be_set_aside() {
    let Some(store) = common::acquire_s3_store("spool_kill_aside_full").await else {
        return;
    };
    let bucket = "aside-full";
    let mut deployment = Deployment::on_a_small_volume(&store, bucket);
    deployment.config.buffer.min_free_spool_bytes = Some(1);
    let roll = std::mem::replace(&mut deployment.config.archive.roll_interval_secs, NO_ROLL);
    let process = deployment.start().await;
    // One record on its own is the front block's only one.
    let sender = sender(deployment.endpoint()).await;
    deployment.push_one(&sender, 1).await;
    let first = deployment.answered.clone();
    deployment.push(2000).await;
    process.kill();
    let small = deployment.small.as_ref().expect("a small volume");
    let intake = format!("{}/intake", SmallVolume::PATH);
    let body_byte = BODY_BYTE;
    small.sh(&format!(
        "was=$(od -An -tu1 -j{body_byte} -N1 {intake}/0.q) && printf \"\\\\$(printf %o $((was ^ 4)))\" | dd of={intake}/0.q bs=1 seek={body_byte} conv=notrunc"
    ));
    small.fill_leaving(0);
    let kept = || small.sh(&format!("find {intake} -path '*corrupt-*' -type f | wc -l"));

    deployment.config.archive.roll_interval_secs = roll;
    store.create_bucket(bucket).await;
    let process = deployment.start().await;
    // Long enough for a second try, a second after the first.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(small.free_kib(), 0, "the disk has room");
    assert_eq!(kept(), "0", "a copy landed on a full disk");
    let stepped_past = process.metric("intake_spool_replayed_total").await;
    assert_eq!(stepped_past.unwrap_or(0.0), 0.0, "replay went on");

    small.sh(&format!("rm {}/filler", SmallVolume::PATH));
    process.metric_reaches("intake_spool_set_aside", 1.0).await;
    process.wait_until_empty(true).await;
    assert_eq!(process.metric("intake_spool_set_aside").await, Some(1.0));
    assert_eq!(kept(), "1");
    process.kill();
    let missing = deployment.missing(&store).await;
    println!(
        "KILL {bucket}: {} answered, {} missing",
        deployment.answered.len(),
        missing.len()
    );
    assert_eq!(missing, first, "not the damaged block's records alone");
}

/// A write cut short on a full disk does not stop the next start, because only
/// a running archiver frees the disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_last_write_cut_short_on_a_full_disk_does_not_stop_the_start() {
    let Some(store) = common::acquire_s3_store("spool_kill_tail_full").await else {
        return;
    };
    let bucket = "tail-full";
    let mut deployment = Deployment::on_a_small_volume(&store, bucket);
    deployment.config.buffer.min_free_spool_bytes = Some(1);
    let roll = std::mem::replace(&mut deployment.config.archive.roll_interval_secs, NO_ROLL);
    let process = deployment.start().await;
    deployment.push(2000).await;
    process.kill();
    let small = deployment.small.as_ref().expect("a small volume");
    // The start of the first entry again, so its length runs past the file.
    let torn = small.sh(&format!(
        "cd {}/intake && head -c 40 0.q > part && cat part >> 0.q && rm part && tail -c 40 0.q | od -An -v -tx1",
        SmallVolume::PATH
    ));
    small.fill_leaving(0);

    deployment.config.archive.roll_interval_secs = roll;
    store.create_bucket(bucket).await;
    let process = deployment.start().await;
    // The filler leaves no staged file whose upload would free the disk.
    small.sh(&format!("rm {}/filler", SmallVolume::PATH));
    process.wait_until_empty(true).await;
    // With no room to copy it at the start, the torn write is kept in turn.
    assert_eq!(process.metric("intake_spool_set_aside").await, Some(1.0));
    let kept = small.sh(&format!(
        "find {}/intake -path '*corrupt-*' -type f -exec tail -c 40 {{}} \\; | od -An -v -tx1",
        SmallVolume::PATH
    ));
    assert_eq!(kept, torn, "the torn write is not what was kept");
    process.kill();
    deployment.compare(&store).await.assert_complete(bucket);
}

/// A damaged length in the first segment sets that segment aside whole. Every
/// record in the segments behind it is archived, through a kill mid-replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_length_costs_only_its_segment_through_a_restart() {
    let Some(store) = common::acquire_s3_store("spool_kill_length").await else {
        return;
    };
    let mut deployment = Deployment::new(&store, BUCKET, Spool::On);
    let roll = std::mem::replace(&mut deployment.config.archive.roll_interval_secs, NO_ROLL);
    let process = deployment.start().await;
    let intake = deployment.volume().join("intake");
    let segment = intake.join("0.q");
    let bytes = |file: &Path| std::fs::metadata(file).map_or(0, |meta| meta.len());
    while bytes(&segment) < 2 * MIB {
        deployment.push(1000).await;
    }
    let sender = sender(deployment.endpoint()).await;
    while bytes(&segment) < 4 * MIB - 64 * 1024 {
        deployment.push_one(&sender, PUSH_RECORDS).await;
    }
    // A record at a time to its end, to know which one opens the next segment.
    let mut first = BTreeSet::new();
    while bytes(&intake.join("1.q")) == 0 {
        first.clone_from(&deployment.answered);
        deployment.push_one(&sender, 1).await;
    }
    deployment.push(5000).await;
    process.kill();
    let mut damaged = std::fs::read(&segment).expect("the first segment");
    damaged[0] ^= 0x04;
    std::fs::write(&segment, &damaged).expect("damage its first length");

    deployment.config.archive.roll_interval_secs = roll;
    let process = deployment.start().await;
    process
        .metric_reaches("intake_spool_replayed_total", 1.0)
        .await;
    process.kill();
    store.create_bucket(BUCKET).await;
    let process = deployment.start().await;
    process.wait_until_empty(true).await;
    assert_eq!(process.metric("intake_spool_set_aside").await, Some(1.0));
    process.kill();
    let missing = deployment.missing(&store).await;
    println!(
        "KILL damaged length: {} answered, {} missing",
        deployment.answered.len(),
        missing.len()
    );
    assert_eq!(missing, first, "not the damaged segment's records alone");
    let kept = std::fs::read_dir(&intake)
        .expect("list the spool")
        .map(|entry| entry.expect("entry").path().join("0.q"))
        .find(|file| file.exists())
        .expect("the segment is kept");
    assert!(
        std::fs::read(kept).expect("read it") == damaged,
        "not whole"
    );
}

/// A complete staged file whose records the spool does not hold is uploaded,
/// never deleted: one from before the spool was turned on, and one whose
/// blocks were set aside as damaged. Each survives a second kill with pushes
/// taken in between.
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

/// The ids of the whole records in the files of `dir` that never completed.
fn incomplete_staged_ids(dir: &Path) -> BTreeSet<u64> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return BTreeSet::new();
    };
    entries
        .map(|entry| entry.expect("a staged file").path())
        .filter(|file| {
            file.extension().is_some_and(|ext| ext == "part")
                && !file.with_added_extension("json").exists()
        })
        .flat_map(|file| {
            let body = std::fs::read_to_string(file).expect("read a staged file");
            body.lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .filter_map(|record| record["id"].as_u64())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// What happens to the spool's first segment between a kill and the restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Segment {
    Whole,
    /// Its first block fails its checksum, with good ones behind it.
    BlockDamaged,
    /// Its first length is damaged, with no segment behind it.
    LengthDamaged,
    /// Removed, with no segment behind it.
    Removed,
    /// Removed, with another behind it.
    FirstOfTwoRemoved,
}

/// Every answered record is archived or kept after two restarts, whatever
/// became of the spool's copy: in quarantine, or in staging once quarantine is
/// full. A whole replay leaves neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_incomplete_staged_file_is_kept_until_the_spool_has_replayed_its_records() {
    let Some(store) = common::acquire_s3_store("spool_kill_incomplete").await else {
        return;
    };
    for (bucket, segment, quarantine_full) in [
        ("incomplete-whole", Segment::Whole, false),
        ("incomplete-block", Segment::BlockDamaged, false),
        ("incomplete-length", Segment::LengthDamaged, false),
        ("incomplete-removed", Segment::Removed, false),
        ("incomplete-first", Segment::FirstOfTwoRemoved, false),
        ("incomplete-no-room", Segment::BlockDamaged, true),
    ] {
        let mut deployment = Deployment::new(&store, bucket, Spool::On);
        store.create_bucket(bucket).await;
        let roll = std::mem::replace(&mut deployment.config.archive.roll_interval_secs, NO_ROLL);
        let process = deployment.start().await;
        deployment.push(500).await;
        let intake = deployment.volume().join("intake");
        while segment == Segment::FirstOfTwoRemoved && !intake.join("1.q").exists() {
            deployment.push(1000).await;
        }
        let uploads = deployment.volume().join("uploads");
        let quarantine = uploads.join("quarantine");
        wait_until("every record is in an open file", || async {
            incomplete_staged_ids(&uploads).is_superset(&deployment.answered)
        })
        .await;
        process.kill();
        if quarantine_full {
            std::fs::create_dir_all(&quarantine).expect("the quarantine");
            let filler = vec![b' '; usize::try_from(MIB).expect("a size")];
            std::fs::write(quarantine.join("earlier.part"), filler).expect("fill it");
            deployment.config.buffer.quarantine_bytes_cap = Some(MIB);
        }

        let file = intake.join("0.q");
        let flip = |at: usize| {
            let mut bytes = std::fs::read(&file).expect("the first segment");
            bytes[at] ^= 0x04;
            std::fs::write(&file, bytes).expect("damage it");
        };
        match segment {
            Segment::Whole => {}
            Segment::BlockDamaged => flip(BODY_BYTE),
            Segment::LengthDamaged => flip(0),
            Segment::Removed | Segment::FirstOfTwoRemoved => {
                std::fs::remove_file(&file).expect("remove the segment");
            }
        }

        deployment.config.archive.roll_interval_secs = roll;
        let whole = segment == Segment::Whole;
        for restart in 1..=2 {
            let process = deployment.start().await;
            process.wait_until_empty(true).await;
            let left = process.metric("staged_files_quarantine_full_total").await;
            assert_eq!(left.is_some_and(|files| files > 0.0), quarantine_full);
            process.kill();
            let missing = deployment.missing(&store).await;
            let quarantined = incomplete_staged_ids(&quarantine);
            let staged = incomplete_staged_ids(&uploads);
            println!(
                "KILL {bucket}, restart {restart}: {} answered, {} missing, {} in quarantine, {} in staging",
                deployment.answered.len(),
                missing.len(),
                quarantined.len(),
                staged.len()
            );
            let (kept, empty) = if quarantine_full {
                (staged, quarantined)
            } else {
                (quarantined, staged)
            };
            assert!(missing.is_subset(&kept), "{bucket}: a record is gone");
            assert_eq!(missing.is_empty(), whole, "{bucket}");
            assert_eq!(kept.is_empty(), whole, "{bucket}");
            assert!(empty.is_empty(), "{bucket}: a file is in the wrong place");
        }
    }
}

/// Files kept for a replay that take more disk than the staging cap don't hold
/// that replay up. Killed part way through one, with the store down so it
/// can't finish, the archiver still has every answered record: archived, or in
/// quarantine when a block was damaged, which only the first of these starts
/// finds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replay_with_kept_files_above_the_staging_cap_finishes_through_kills() {
    let Some(store) = common::acquire_s3_store("spool_kill_kept").await else {
        return;
    };
    for (bucket, kills, damaged) in [
        ("kept-no-kill", 0, false),
        ("kept-killed", 2, false),
        ("kept-killed-damaged", 2, true),
    ] {
        let mut deployment = Deployment::new(&store, bucket, Spool::On);
        let roll = std::mem::replace(&mut deployment.config.archive.roll_interval_secs, NO_ROLL);
        let process = deployment.start().await;
        deployment.push(6000).await;
        let uploads = deployment.volume().join("uploads");
        let all_kept = || incomplete_staged_ids(&uploads).is_superset(&deployment.answered);
        wait_until("every record is in an open file", || async { all_kept() }).await;
        process.kill();
        if damaged {
            let file = deployment.volume().join("intake").join("0.q");
            let mut bytes = std::fs::read(&file).expect("the first segment");
            bytes[BODY_BYTE] ^= 0x04;
            std::fs::write(&file, bytes).expect("damage it");
        }

        deployment.config.archive.roll_interval_secs = roll;
        deployment.config.buffer.staged_bytes_cap = Some(MIB / 4);
        for kill in 1..=kills {
            let process = deployment.start().await;
            process
                .metric_reaches("intake_spool_replayed_total", 1.0)
                .await;
            process.kill();
            let all_kept = incomplete_staged_ids(&uploads).is_superset(&deployment.answered);
            assert!(all_kept, "{bucket}: kill {kill} came after the replay");
        }
        store.create_bucket(bucket).await;
        let process = deployment.start().await;
        process.wait_until_empty(true).await;
        process.kill();
        let missing = deployment.missing(&store).await;
        let quarantined = incomplete_staged_ids(&uploads.join("quarantine"));
        println!(
            "KILL {bucket}: {} answered, {} missing, {} in quarantine",
            deployment.answered.len(),
            missing.len(),
            quarantined.len()
        );
        assert!(
            missing.is_subset(&quarantined),
            "{bucket}: a record is gone"
        );
        assert_eq!(missing.is_empty(), !damaged, "{bucket}");
        assert_eq!(quarantined.is_empty(), !damaged, "{bucket}");
        assert!(
            incomplete_staged_ids(&uploads).is_empty(),
            "{bucket}: a file is left in staging"
        );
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
