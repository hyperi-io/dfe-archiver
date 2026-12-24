// Project:   dfe-archiver
// File:      crates/archiver/tests/common/mod.rs
// Purpose:   Shared test utilities with dual-mode infrastructure
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

#![allow(dead_code, clippy::expect_used)]

use bytes::Bytes;
use dfe_archiver::archive::{ArchiveWriter, FlushStats};
use dfe_archiver::io::Staging;
use dfe_archiver::storage::Closed;
use scalo::deployment::test_support::shared_service::{
    self, OwnedContainer, Ready, ServiceSpec, SharedContainer, Suite,
};
use scalo::transport::kafka::test_support::{KAFKA_PORT, kafka_spec};
use std::env;
use std::net::ToSocketAddrs;
use std::time::Duration;

// -- Staged uploads ---------------------------------------------------

/// A staging area removed with the returned directory.
pub fn staging() -> (tempfile::TempDir, Staging) {
    let dir = tempfile::TempDir::new().expect("staging dir");
    let staging = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
    (dir, staging)
}

/// Upload a closed file now if it was staged, as the archiver's upload task
/// does in the background.
pub async fn finish(closed: Closed) {
    if let Closed::Pending(upload) = closed {
        upload.attempt().await.expect("upload");
    }
}

/// Append `records`, a newline after each, to `writer` as one block, as the
/// archiver appends a batch.
pub async fn append_records<R: AsRef<[u8]>>(
    writer: &mut ArchiveWriter,
    records: impl IntoIterator<Item = R>,
) -> dfe_archiver::Result<Option<FlushStats>> {
    let mut block = Vec::new();
    for record in records {
        block.extend_from_slice(record.as_ref());
        block.push(b'\n');
    }
    writer.append_block(Bytes::from(block)).await
}

/// Upload every file `writer` closed, as the archiver's upload tasks do.
pub async fn upload_closed(writer: &mut ArchiveWriter) {
    for file in writer.take_settled().uploads {
        file.upload.attempt().await.expect("upload");
    }
}

// -- Reachability -----------------------------------------------------

/// Is `host_port` accepting TCP connections?
///
/// Tries EVERY address the name resolves to. Taking only the first one is a
/// silent false negative on any dual-stack host: `localhost` resolves to `::1`
/// ahead of `127.0.0.1` here, and Docker's `-p 9000:9000` publishes the IPv4
/// mapping only, so a first-address-only probe reports a healthy service down.
/// Measured against a running `MinIO` -- `[::1]:9000` refused, `127.0.0.1:9000`
/// connected -- which is what made six `MinIO` tests skip and report green.
///
/// `timeout` is per address, so the worst case is `timeout` times the number of
/// resolved addresses. Keep it short: these are local services.
fn tcp_reachable(host_port: &str, timeout: Duration) -> bool {
    match host_port.to_socket_addrs() {
        Ok(mut addrs) => addrs.any(|a| std::net::TcpStream::connect_timeout(&a, timeout).is_ok()),
        Err(_) => false,
    }
}

/// Fail in CI where a test would otherwise skip for want of a service.
///
/// A skip in CI is the worst outcome available: the job is green and nothing was
/// tested. Outside CI a skip is legitimate -- a developer may not have the stack
/// up -- but the reason still has to be printed, because it is the only signal
/// that the test did not run.
pub fn require_service_in_ci(service: &str, reason: &str) {
    assert!(
        env::var_os("CI").is_none(),
        "no {service} available in CI ({reason}). Integration tests must RUN \
         here, not skip; skipping would report green while testing nothing."
    );
    eprintln!("{service} unavailable, test will skip: {reason}");
}

/// Is a Docker daemon reachable?
fn docker_available() -> bool {
    std::process::Command::new("docker")
        .args(["version", "--format", "{{.Server.Version}}"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Whether a test can start `service`: without a Docker daemon it skips, and
/// fails in CI. With one, a container that does not come up panics the test,
/// so a broken fixture never passes as a skip.
fn containers_available(service: &str) -> bool {
    if docker_available() {
        return true;
    }
    require_service_in_ci(service, "no Docker daemon answers");
    false
}

/// Test backend mode.
///
/// Controlled by `TEST_MODE` in `.env`:
/// - `"remote"` (default) -- use remote cluster endpoints from env vars
/// - `"docker"` -- use dfe-docker infra profile (localhost, no auth, no TLS)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestMode {
    Remote,
    Docker,
}

impl TestMode {
    pub fn detect() -> Self {
        load_dotenv();
        match env::var("TEST_MODE").unwrap_or_default().as_str() {
            "docker" => Self::Docker,
            _ => Self::Remote,
        }
    }
}

/// Load the workspace's own `.env`, never one in a directory above it.
pub fn load_dotenv() {
    let _ = dotenvy::from_path(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.env"));
}

// -- Kafka ------------------------------------------------------------

/// Kafka connection config for the active test mode.
///
/// Docker mode: `localhost:19092`, PLAINTEXT, no SASL.
/// Remote mode: from env vars (`DFE_ARCHIVER_KAFKA_BROKERS`, `DFE_ARCHIVER_KAFKA_SASL_MECHANISM`, etc.)
pub struct KafkaTestConfig {
    pub brokers: String,
    pub security_protocol: String,
    pub sasl_mechanism: Option<String>,
    pub sasl_user: Option<String>,
    pub sasl_password: Option<String>,
}

impl KafkaTestConfig {
    pub fn has_sasl(&self) -> bool {
        self.sasl_mechanism.is_some() && self.sasl_user.is_some()
    }

    /// Check if broker is reachable via TCP
    pub fn is_reachable(&self) -> bool {
        let first = self.brokers.split(',').next().unwrap_or(&self.brokers);
        tcp_reachable(first, Duration::from_secs(3))
    }
}

pub fn kafka_test_config() -> KafkaTestConfig {
    load_dotenv();
    match TestMode::detect() {
        TestMode::Docker => KafkaTestConfig {
            brokers: "localhost:19092".into(),
            security_protocol: "PLAINTEXT".into(),
            sasl_mechanism: None,
            sasl_user: None,
            sasl_password: None,
        },
        TestMode::Remote => KafkaTestConfig {
            brokers: env::var("DFE_ARCHIVER_KAFKA_BROKERS")
                .unwrap_or_else(|_| "localhost:9092".into()),
            security_protocol: env::var("DFE_ARCHIVER_KAFKA_SECURITY_PROTOCOL")
                .unwrap_or_else(|_| "SASL_PLAINTEXT".into()),
            sasl_mechanism: env::var("DFE_ARCHIVER_KAFKA_SASL_MECHANISM").ok(),
            sasl_user: env::var("DFE_ARCHIVER_KAFKA_SASL_USER").ok(),
            sasl_password: env::var("DFE_ARCHIVER_KAFKA_SASL_PASSWORD").ok(),
        },
    }
}

/// Skip test if Kafka is not available in the current test mode
#[macro_export]
macro_rules! skip_if_no_kafka {
    () => {
        let kf = $crate::common::kafka_test_config();
        if !kf.is_reachable() {
            eprintln!(
                "Skipping: Kafka not reachable at {} (TEST_MODE={:?})",
                kf.brokers,
                $crate::common::TestMode::detect()
            );
            return;
        }
    };
}

// -- The dev stack's S3 store: a precondition rather than a fixture -----

/// Host:port the `minio://` tests talk to, from `MINIO_ENDPOINT` or the dev
/// default.
fn minio_host_port() -> String {
    load_dotenv();
    let endpoint =
        env::var("MINIO_ENDPOINT").unwrap_or_else(|_| "http://localhost:9000".to_string());
    let addr = endpoint
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .split('/')
        .next()
        .unwrap_or("localhost:9000")
        .to_string();
    if addr.contains(':') {
        addr
    } else {
        format!("{addr}:9000")
    }
}

/// Is the shared dev-stack S3 store up? Returns false having said why, and
/// having failed the run outright in CI.
///
/// `archiver-s3` in `docker-compose.dev.yaml` is the DEVELOPER's stack, and it
/// is shared -- one store serves the whole suite, and the bucket prefixes keep
/// the tests out of each other's way. That makes it a PRECONDITION, not a
/// fixture: bring it up with
///
///     docker compose -f docker-compose.dev.yaml up -d s3
///
/// Starting it from a test would need a `compose down` on drop, and nextest
/// runs every test in its own PROCESS: all the `minio://` tests would race to
/// `compose up`, several would believe they owned the container, and the first
/// to finish would tear it down under the rest. There is no end-of-suite hook to
/// tear a shared container down from, so the honest options are "leak it" or
/// "do not start it".
///
/// The containers this suite starts for itself are the shared ones below.
pub fn ensure_minio() -> bool {
    let host_port = minio_host_port();
    // 2s, and every resolved address: see `tcp_reachable`.
    if tcp_reachable(&host_port, Duration::from_secs(2)) {
        return true;
    }
    require_service_in_ci(
        "the dev stack's S3 store",
        &format!(
            "nothing accepting TCP on {host_port} -- start the dev stack with \
             `docker compose -f docker-compose.dev.yaml up -d s3`"
        ),
    );
    false
}

// -- Container naming and cleanup --------------------------------------
//
// scalo's `shared_service` starts ONE container per service for the whole run,
// `dfe-archiver-test-integration-<service>-r<run>`, removed once the test
// runner exits. Tests keep apart on it with their own topics, consumer groups
// and buckets, named by `scoped`.
//
// A test that asserts what happens to its own container holds one alone, named
// `dfe-archiver-test-integration-<test>-<service>`, removed when it drops.
//
// The dev-stack containers (`archiver-s3` and friends in
// docker-compose.dev.yaml) are deliberately NOT renamed to this scheme. They
// belong to the developer who ran `docker compose up` and are correctly named
// for that -- see `ensure_minio`.
//
// The labels go on every container, so a sweep can find them when the names are
// not known:
//   docker rm -f $(docker ps -aq --filter label=io.hyperi.test.suite=dfe-archiver-integration)

/// Label marking every container this suite starts, for bulk cleanup.
pub const TEST_SUITE_LABEL: (&str, &str) = ("io.hyperi.test.suite", "dfe-archiver-integration");

/// What names and labels this suite's containers.
pub const SUITE: Suite = Suite {
    repo: "dfe-archiver",
    manifest_dir: env!("CARGO_MANIFEST_DIR"),
    tmp_dir: option_env!("CARGO_TARGET_TMPDIR"),
};

/// `text` as Docker, S3, Azure and Kafka all accept it in a name: lowercase,
/// with every other character collapsed to `-`.
fn slug(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect()
}

/// `name` as `test`'s own on a container every test shares.
fn scoped(name: &str, test: &str) -> String {
    format!("{name}-{}", slug(test))
}

/// The run's one container for `spec`, started by the first test to ask.
async fn shared(spec: ServiceSpec) -> SharedContainer {
    require_pulled(&spec.image);
    tokio::task::spawn_blocking(move || shared_service::acquire(&SUITE, &spec))
        .await
        .expect("acquire a shared container")
}

/// Set on the child process [`in_child_process`] runs a test in.
const CHILD_ENV: &str = "DFE_ARCHIVER_TEST_IN_CHILD";

/// Run the test `name` of `module` again in a child process of its own, for a
/// test that changes process-wide state. `true` in the parent, once the child
/// passed.
///
/// A parent that takes a shared container does so before this call: a container
/// lives as long as the process that started it.
pub async fn in_child_process(module: &str, name: &str) -> bool {
    if std::env::var_os(CHILD_ENV).is_some() {
        return false;
    }
    let module = module.split_once("::").map_or(module, |(_, rest)| rest);
    let test = format!("{module}::{name}");
    let output = tokio::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([test.as_str(), "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD_ENV, "1")
        // Without it the child would start shared containers of its own.
        .env("NEXTEST_RUN_ID", shared_service::run_id())
        .output()
        .await
        .expect("run the test in a child process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    print!("{stdout}");
    eprint!("{}", String::from_utf8_lossy(&output.stderr));
    assert!(
        output.status.success() && stdout.contains("test result: ok. 1 passed"),
        "{test} did not pass in its child process"
    );
    true
}

/// [`in_child_process`] under `cargo test`, for a test that reads the global
/// metrics recorder or other state one process holds once. nextest already
/// gives each test its own process.
pub async fn in_own_process(module: &str, name: &str) -> bool {
    std::env::var_os("NEXTEST").is_none() && in_child_process(module, name).await
}

/// Container name for a container one test holds alone.
///
/// Pass `Some(test)` -- the owning test. `None` is the form for a container
/// started once for a whole test binary; nothing does that.
///
/// Names are lowercased with non-alphanumerics collapsed to `-`, because Docker
/// only accepts `[a-zA-Z0-9][a-zA-Z0-9_.-]*` and a Rust test path
/// (`azure::test_azure_basic_operations`) has colons in it -- unnormalised it is
/// rejected at create time as what reads like a Docker fault.
#[must_use]
pub fn container_name(test: Option<&str>, service: &str) -> String {
    match test {
        Some(t) => format!(
            "dfe-archiver-test-integration-{}-{}",
            slug(t),
            slug(service)
        ),
        None => format!("dfe-archiver-test-integration-{}", slug(service)),
    }
}

/// Remove a DEAD container holding `name`, so a leak from a killed run cannot
/// block this one.
///
/// Only ever call this for a name that belongs to ONE test. On a shared name a
/// peer may have created the container a moment ago and not started it yet, and
/// removing that deletes the work of the run doing the right thing.
///
/// Never touches a RUNNING container even so. Two concurrent runs of this suite
/// on one machine share these names, and force-removing a live one sabotages a
/// process that did nothing wrong -- it surfaces over there as a baffling
/// mid-test failure. Leaving it means the start here fails with "name is already
/// in use", which says what actually happened.
///
/// Best-effort otherwise: no Docker, nothing to remove, or an already-gone
/// container are all fine. A failure here must not fail the test; the start that
/// follows reports the real problem.
pub fn reap_stale(name: &str) {
    let running = std::process::Command::new("docker")
        .args(["ps", "--quiet", "--filter", &format!("name=^{name}$")])
        .output();
    // Non-empty stdout means a container by this name is up. Leave it alone.
    if let Ok(out) = &running
        && !out.stdout.is_empty()
    {
        return;
    }
    let _ = std::process::Command::new("docker")
        .args(["rm", "--force", "--volumes", name])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status();
}

// -- Container images ---------------------------------------------------

/// The pull script nextest runs first, which holds the pins so it pulls what the fixtures start.
const PULL_SCRIPT: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../scripts/pull-test-images.sh"
));

/// The value `scripts/pull-test-images.sh` assigns to `name`, as in `KAFKA_TAG="4.3.1"`.
fn pin(name: &str) -> &'static str {
    let assignment = format!("{name}=\"");
    PULL_SCRIPT
        .lines()
        .find_map(|line| line.strip_prefix(assignment.as_str())?.strip_suffix('"'))
        .unwrap_or_else(|| panic!("scripts/pull-test-images.sh assigns no {name}"))
}

/// Every image the pull script pulls, its variables filled in.
pub fn pulled_images() -> Vec<String> {
    let listed = PULL_SCRIPT
        .split_once("IMAGES=(\n")
        .and_then(|(_, rest)| rest.split_once("\n)"))
        .expect("scripts/pull-test-images.sh lists its images in IMAGES")
        .0;
    listed
        .lines()
        .map(|line| {
            let mut image = line.trim().trim_matches('"').to_string();
            while let Some((head, rest)) = image.split_once("${") {
                let (name, tail) = rest.split_once('}').expect("a closed ${...}");
                image = format!("{head}{}{tail}", pin(name));
            }
            image
        })
        .collect()
}

/// Fail in CI on an image the run did not pull first: a pull inside a test
/// spends its timeout.
fn require_pulled(image: &str) {
    if env::var_os("CI").is_some() && env::var_os("NEXTEST").is_some() {
        let held = std::process::Command::new("docker")
            .args(["image", "inspect", image])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
        assert!(
            held,
            "{image} was not pulled before the run: nextest's pull-test-images \
             setup script pulls every image a fixture starts, so add it to \
             scripts/pull-test-images.sh"
        );
    }
}

/// How long an emulator may take from create to ready, a pull included.
const CONTAINER_STARTUP: Duration = Duration::from_secs(90);

/// `LocalStack` serving S3, the suite's S3 store.
fn localstack_spec() -> ServiceSpec {
    ServiceSpec {
        ports: vec![4566],
        // S3 only. LocalStack starts every service it is asked for.
        env: vec![("SERVICES".to_string(), "s3".to_string())],
        ready: Ready::Log("Ready."),
        ..ServiceSpec::new(
            "localstack",
            format!("localstack/localstack:{}", pin("LOCALSTACK_TAG")),
            CONTAINER_STARTUP,
        )
    }
}

/// Azurite serving blobs alone.
fn azurite_spec() -> ServiceSpec {
    ServiceSpec {
        ports: vec![10000],
        // --blobHost 0.0.0.0 is required or Azurite binds 127.0.0.1 INSIDE the
        // container, where the published port cannot reach it.
        args: ["azurite-blob", "--blobHost", "0.0.0.0"]
            .map(String::from)
            .to_vec(),
        ready: Ready::Log("Azurite Blob service successfully listens"),
        ..ServiceSpec::new(
            "azurite",
            format!(
                "mcr.microsoft.com/azure-storage/azurite:{}",
                pin("AZURITE_TAG")
            ),
            CONTAINER_STARTUP,
        )
    }
}

/// fake-gcs-server, in memory over plain HTTP.
fn fake_gcs_spec() -> ServiceSpec {
    ServiceSpec {
        ports: vec![4443],
        // -backend memory keeps it disposable, and plain http avoids having to
        // trust the emulator's self-signed certificate from a Rust client.
        args: ["-scheme", "http", "-backend", "memory"]
            .map(String::from)
            .to_vec(),
        ready: Ready::Log("server started at"),
        ..ServiceSpec::new(
            "fake-gcs",
            format!("fsouza/fake-gcs-server:{}", pin("FAKE_GCS_TAG")),
            CONTAINER_STARTUP,
        )
    }
}

/// scalo's single-node broker on the image this repo pins, taking the record
/// size broker, topic and producer agree on in a deployment.
fn kafka_service_spec() -> ServiceSpec {
    let mut spec = kafka_spec(None);
    spec.image = format!("apache/kafka:{}@{}", pin("KAFKA_TAG"), pin("KAFKA_DIGEST"));
    spec.env.extend(
        [
            (
                "KAFKA_MESSAGE_MAX_BYTES",
                scalo::transport::kafka::MESSAGE_MAX_BYTES.to_string(),
            ),
            (
                "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR",
                "1".to_string(),
            ),
            (
                "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR",
                "1".to_string(),
            ),
        ]
        .map(|(key, value)| (key.to_string(), value)),
    );
    spec
}

// -- Azurite (Azure Blob emulator) -------------------------------------

/// Azurite's published dev account. Fixed and documented by Microsoft, not a
/// secret -- it only ever unlocks an emulator on localhost.
const AZURITE_ACCOUNT: &str = "devstoreaccount1";
const AZURITE_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

/// An Azure Blob target for a test: a live account if one is configured, else an
/// Azurite, shared or this fixture's alone.
pub struct AzureFixture {
    /// Config pointed at the target, ready for `ObjectStoreBackend::new_azure`.
    pub config: dfe_archiver::config::AzureConfig,
    emulated: bool,
    /// The Azurite this fixture alone holds, removed when it drops.
    _alone: Option<OwnedContainer>,
}

impl AzureFixture {
    /// Is the target an Azurite this suite started? False when a live Azure
    /// account is configured, in which case there is no container to check.
    #[must_use]
    pub fn manages_container(&self) -> bool {
        self.emulated
    }
}

/// The live Azure account `AZURE_STORAGE_ACCOUNT` names, when it answers.
///
/// The account is probed rather than taken on trust because a stale
/// `AZURE_STORAGE_ACCOUNT` in a developer's `.env` would otherwise silently
/// steer every Azure test away from the emulator and into a DNS failure. Presence of a variable is not evidence of a service.
fn live_azure(container: &str) -> Option<AzureFixture> {
    load_dotenv();
    let account_name = env::var("AZURE_STORAGE_ACCOUNT").ok()?;
    let host_port = format!("{account_name}.blob.core.windows.net:443");
    if !tcp_reachable(&host_port, Duration::from_secs(3)) {
        eprintln!("the account AZURE_STORAGE_ACCOUNT names does not answer -- using Azurite");
        return None;
    }
    Some(AzureFixture {
        config: dfe_archiver::config::AzureConfig {
            account_name,
            account_key: env::var("AZURE_STORAGE_KEY")
                .ok()
                .map(dfe_archiver::config::sensitive::SensitiveString::from),
            sas_token: None,
            container: env::var("AZURE_CONTAINER").unwrap_or_else(|_| container.to_string()),
            use_emulator: false,
            endpoint: None,
        },
        emulated: false,
        _alone: None,
    })
}

/// An Azure Blob target for `test`, writing into a blob container of its own
/// named after `container`.
///
/// A live account wins when `AZURE_STORAGE_ACCOUNT` names one that ANSWERS;
/// otherwise the run's shared Azurite. Azurite is what makes the Azure backend
/// testable with no Azure subscription: `new_azure` talks to it over the same
/// `object_store` client it uses against Azure Blob.
///
/// Returns `None` when neither is available -- having failed the run in CI,
/// where a skip would be a green job that tested nothing.
pub async fn acquire_azure(test: &str, container: &str) -> Option<AzureFixture> {
    if let Some(live) = live_azure(container) {
        return Some(live);
    }
    if !containers_available("Azurite") {
        return None;
    }
    let azurite = shared(azurite_spec()).await;
    Some(azurite_fixture(&azurite, &scoped(container, test), None).await)
}

/// [`acquire_azure`] on an Azurite `test` holds alone, named for it and removed
/// when the fixture drops.
pub async fn acquire_azure_alone(test: &str, container: &str) -> Option<AzureFixture> {
    if let Some(live) = live_azure(container) {
        return Some(live);
    }
    if !containers_available("Azurite") {
        return None;
    }
    let name = container_name(Some(test), "azurite");
    // This name belongs to this test alone, so anything holding it is a leak.
    reap_stale(&name);
    let spec = azurite_spec();
    require_pulled(&spec.image);
    let owned =
        tokio::task::spawn_blocking(move || shared_service::start_alone(&SUITE, &spec, &name))
            .await
            .expect("start an Azurite of this test's own");
    let azurite = owned.container.clone();
    Some(azurite_fixture(&azurite, container, Some(owned)).await)
}

/// A fixture on the Azurite `azurite`, with blob container `container` created.
async fn azurite_fixture(
    azurite: &SharedContainer,
    container: &str,
    alone: Option<OwnedContainer>,
) -> AzureFixture {
    // Azurite serves the legacy emulator URL layout, account name in the path:
    // http://host:port/devstoreaccount1/<container>/<blob>. Baking the account
    // into the endpoint is what makes object_store's non-emulator code path
    // produce those URLs -- and the Shared Key signature it computes then
    // matches, because the canonicalised resource is /<account> plus the URL
    // path either way.
    //
    // `use_emulator` is deliberately NOT set. object_store's emulator branch
    // takes its URL from the AZURITE_BLOB_STORAGE_URL env var and ignores
    // `with_endpoint`, so it cannot address a random published port without
    // mutating process env -- unsound under `cargo test`, where tests share a
    // process.
    let endpoint = format!("http://{}/{AZURITE_ACCOUNT}", azurite.addr(10000));

    create_blob_container(&endpoint, container)
        .await
        .unwrap_or_else(|e| panic!("could not create blob container: {e}"));

    AzureFixture {
        config: dfe_archiver::config::AzureConfig {
            account_name: AZURITE_ACCOUNT.to_string(),
            account_key: Some(dfe_archiver::config::sensitive::SensitiveString::from(
                AZURITE_KEY.to_string(),
            )),
            sas_token: None,
            container: container.to_string(),
            use_emulator: false,
            endpoint: Some(endpoint),
        },
        emulated: true,
        _alone: alone,
    }
}

/// The API version every signed request below declares.
const AZURITE_API_VERSION: &str = "2025-05-05";

/// Send a Shared Key signed request to Azurite.
///
/// Needed because Azurite rejects unsigned requests (403 `AuthorizationFailure`)
/// and `object_store` exposes neither container creation nor a raw signed
/// request. Recipe per
/// <https://learn.microsoft.com/en-us/rest/api/storageservices/authorize-with-shared-key>,
/// checked field-by-field against Azurite's own `[STRING TO SIGN]` debug line.
///
/// `resource` is the path under the account (`<container>[/<blob>]`) and `query`
/// is appended to both the URL and the canonicalised resource -- it must already
/// be lowercase and sorted, which for the single-parameter calls here is free.
async fn azurite_signed(
    method: reqwest::Method,
    endpoint: &str,
    resource: &str,
    query: Option<(&str, &str)>,
) -> Result<reqwest::Response, String> {
    use base64::Engine as _;
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;

    // CanonicalizedResource is /<account> followed by the URL path -- which on
    // the emulator layout already starts with the account, so the account
    // appears twice. That is what Azurite expects.
    let account_path = endpoint
        .split_once("://")
        .and_then(|(_, rest)| rest.split_once('/'))
        .map(|(_, p)| p)
        .ok_or_else(|| format!("endpoint has no account path: {endpoint}"))?;

    let (url, canonical) = match query {
        Some((key, value)) => (
            format!("{endpoint}/{resource}?{key}={value}"),
            format!("/{AZURITE_ACCOUNT}/{account_path}/{resource}\n{key}:{value}"),
        ),
        None => (
            format!("{endpoint}/{resource}"),
            format!("/{AZURITE_ACCOUNT}/{account_path}/{resource}"),
        ),
    };

    let ms_date = jiff::Timestamp::now()
        .strftime("%a, %d %b %Y %H:%M:%S GMT")
        .to_string();

    // Field order is fixed by the spec: verb, then Content-Encoding,
    // Content-Language, Content-Length, Content-MD5, Content-Type, Date,
    // If-Modified-Since, If-Match, If-None-Match, If-Unmodified-Since, Range.
    // All empty here -- Content-Length is the empty string when zero and Date is
    // empty because x-ms-date carries it -- then the x-ms-* headers, then the
    // canonicalised resource.
    let string_to_sign = format!(
        "{method}\n\n\n\n\n\n\n\n\n\n\n\nx-ms-date:{ms_date}\nx-ms-version:{AZURITE_API_VERSION}\n{canonical}"
    );

    let key = base64::engine::general_purpose::STANDARD
        .decode(AZURITE_KEY)
        .map_err(|e| format!("emulator key is not base64: {e}"))?;
    let mut mac = Hmac::<Sha256>::new_from_slice(&key).map_err(|e| format!("hmac key: {e}"))?;
    mac.update(string_to_sign.as_bytes());
    let signature = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());

    reqwest::Client::new()
        .request(method.clone(), &url)
        .header("x-ms-date", &ms_date)
        .header("x-ms-version", AZURITE_API_VERSION)
        .header(
            "Authorization",
            format!("SharedKey {AZURITE_ACCOUNT}:{signature}"),
        )
        .send()
        .await
        .map_err(|e| format!("{method} {url}: {e}"))
}

/// Create a blob container, which `object_store` has no API for.
async fn create_blob_container(endpoint: &str, container: &str) -> Result<(), String> {
    let response = azurite_signed(
        reqwest::Method::PUT,
        endpoint,
        container,
        Some(("restype", "container")),
    )
    .await?;

    let status = response.status();
    // 409 ContainerAlreadyExists is success as far as a test is concerned.
    if status.is_success() || status == reqwest::StatusCode::CONFLICT {
        return Ok(());
    }
    let body = response.text().await.unwrap_or_default();
    Err(format!("create container {container} -> {status}: {body}"))
}

/// Byte length of a blob, from Azurite, via a signed HEAD.
///
/// `StorageBackend::exists` only reports existence, and existence is true of a
/// zero-byte blob -- so a multipart upload that committed an empty block list
/// would satisfy it. This asks the server how many bytes actually landed.
///
/// Only usable against an Azurite fixture (it signs with the emulator key).
pub async fn azurite_blob_len(
    config: &dfe_archiver::config::AzureConfig,
    prefix: &str,
    path: &str,
) -> Result<u64, String> {
    let endpoint = config
        .endpoint
        .as_deref()
        .ok_or_else(|| "not an Azurite fixture: no endpoint".to_string())?;
    let resource = if prefix.is_empty() {
        format!("{}/{path}", config.container)
    } else {
        format!("{}/{prefix}/{path}", config.container)
    };

    let response = azurite_signed(reqwest::Method::HEAD, endpoint, &resource, None).await?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("HEAD {resource} -> {status}"));
    }
    response
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .ok_or_else(|| format!("HEAD {resource} returned no usable Content-Length"))
}

// -- LocalStack (AWS S3 emulator) --------------------------------------

/// An S3 target for a test: a live bucket if one is configured, else the run's
/// shared `LocalStack`.
pub struct S3Fixture {
    /// Config pointed at the target, ready for `ObjectStoreBackend::new_s3`.
    pub config: dfe_archiver::config::S3Config,
    emulated: bool,
}

impl S3Fixture {
    /// Is the target the emulator this suite started?
    #[must_use]
    pub fn manages_container(&self) -> bool {
        self.emulated
    }
}

/// An S3 target for `test`, writing into a bucket of its own named after
/// `bucket`.
///
/// Live first, but only when `DFE_ARCHIVER_S3_BUCKET` comes with credentials -- a bucket name
/// on its own is not evidence of access, and the repo's `.env` sets one with no
/// keys, which is exactly the case that has to fall through to the emulator.
///
/// `LocalStack` rather than the dev-stack `MinIO` because the rest of the fleet
/// already standardises on it (dfe-fetcher, dfe-receiver) and because the run
/// removes its own container, which a shared compose service cannot.
/// `MinIO` keeps its own tests: `new_minio` is a separate code path.
///
/// Returns `None` when neither is available -- having failed the run in CI.
pub async fn acquire_s3(test: &str, bucket: &str) -> Option<S3Fixture> {
    load_dotenv();
    if let Ok(live_bucket) = env::var("DFE_ARCHIVER_S3_BUCKET") {
        let key_id = env::var("DFE_ARCHIVER_S3_ACCESS_KEY_ID").ok();
        let secret = env::var("DFE_ARCHIVER_S3_SECRET_ACCESS_KEY").ok();
        if key_id.is_some() && secret.is_some() {
            return Some(S3Fixture {
                config: dfe_archiver::config::S3Config {
                    bucket: live_bucket,
                    region: env::var("DFE_ARCHIVER_S3_REGION")
                        .ok()
                        .or_else(|| Some("ap-southeast-2".to_string())),
                    access_key_id: key_id,
                    secret_access_key: secret
                        .map(dfe_archiver::config::sensitive::SensitiveString::from),
                    endpoint: env::var("DFE_ARCHIVER_S3_ENDPOINT").ok(),
                    allow_http: env::var("DFE_ARCHIVER_S3_ALLOW_HTTP")
                        .is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true")),
                },
                emulated: false,
            });
        }
        eprintln!(
            "DFE_ARCHIVER_S3_BUCKET is set but DFE_ARCHIVER_S3_ACCESS_KEY_ID/DFE_ARCHIVER_S3_SECRET_ACCESS_KEY are not -- using LocalStack"
        );
    }

    if !containers_available("LocalStack") {
        return None;
    }
    let endpoint = localstack_endpoint().await;
    let bucket = scoped(bucket, test);
    create_s3_bucket(&endpoint, &bucket)
        .await
        .unwrap_or_else(|e| panic!("{e}"));

    Some(S3Fixture {
        config: dfe_archiver::config::S3Config {
            bucket,
            // object_store requires a region even where the server ignores it.
            region: Some("us-east-1".to_string()),
            access_key_id: Some("test".to_string()),
            secret_access_key: Some(dfe_archiver::config::sensitive::SensitiveString::from(
                "test".to_string(),
            )),
            endpoint: Some(endpoint),
            // The emulator speaks plain HTTP, so this has to be on -- which also
            // means the test exercises `S3Config.allow_http` doing its job.
            allow_http: true,
        },
        emulated: true,
    })
}

/// The shared `LocalStack`'s endpoint, once its S3 answers.
async fn localstack_endpoint() -> String {
    let localstack = shared(localstack_spec()).await;
    let endpoint = format!("http://{}", localstack.addr(4566));
    wait_for_localstack_s3(&endpoint)
        .await
        .unwrap_or_else(|e| panic!("LocalStack: {e}"));
    endpoint
}

/// Wait until `LocalStack`'s S3 is actually serving.
///
/// The "Ready." line the container waits on is printed by the supervisor BEFORE
/// the edge gateway finishes binding, so a bucket create immediately after it
/// fails with a connection error -- observed on 4 of 5 tests, the fifth passing
/// only because it happened to be slower. Poll the health endpoint instead,
/// which reports per-service state.
///
/// 60s ceiling, comfortably inside nextest's 120s terminate-after.
async fn wait_for_localstack_s3(endpoint: &str) -> Result<(), String> {
    let client = reqwest::Client::new();
    let url = format!("{endpoint}/_localstack/health");
    let mut last = "no response yet".to_string();
    for _ in 0..240 {
        match client.get(&url).send().await {
            Ok(response) if response.status().is_success() => {
                let body = response.text().await.unwrap_or_default();
                // "available" means not yet started but supported; "running"
                // means started. Either is enough -- LocalStack starts a service
                // lazily on first use, and the gateway is up by then.
                if body.contains("\"s3\"") {
                    return Ok(());
                }
                last = format!("health reports no s3: {body}");
            }
            Ok(response) => last = format!("health -> {}", response.status()),
            Err(e) => last = format!("health unreachable: {e}"),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Err(format!("S3 did not come up within 60s ({last})"))
}

/// Create an S3 bucket, which `object_store` has no API for.
///
/// Unsigned: `LocalStack` does not verify `SigV4`, so a bare PUT is enough. Verified
/// by hand -- `PUT /<bucket>` with no Authorization header returns 200 with an
/// `x-amz-bucket-arn`.
async fn create_s3_bucket(endpoint: &str, bucket: &str) -> Result<(), String> {
    let url = format!("{endpoint}/{bucket}");
    let response = reqwest::Client::new()
        .put(&url)
        .send()
        .await
        .map_err(|e| format!("PUT {url}: {e}"))?;
    let status = response.status();
    // 409 BucketAlreadyOwnedByYou is success as far as a test is concerned.
    if status.is_success() || status == reqwest::StatusCode::CONFLICT {
        return Ok(());
    }
    let body = response.text().await.unwrap_or_default();
    Err(format!("create bucket {bucket} -> {status}: {body}"))
}

/// Byte length of an object, from a HEAD straight at the emulator.
///
/// `StorageBackend::exists` is true of a zero-byte object, so a multipart upload
/// that completed with no parts would satisfy it. Unsigned, as above.
pub async fn localstack_object_len(
    config: &dfe_archiver::config::S3Config,
    prefix: &str,
    path: &str,
) -> Result<u64, String> {
    let endpoint = config
        .endpoint
        .as_deref()
        .ok_or_else(|| "not a LocalStack fixture: no endpoint".to_string())?;
    let key = if prefix.is_empty() {
        path.to_string()
    } else {
        format!("{prefix}/{path}")
    };
    let url = format!("{endpoint}/{}/{key}", config.bucket);

    let response = reqwest::Client::new()
        .head(&url)
        .send()
        .await
        .map_err(|e| format!("HEAD {url}: {e}"))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("HEAD {url} -> {status}"));
    }
    response
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .ok_or_else(|| format!("HEAD {url} returned no usable Content-Length"))
}

// -- fake-gcs-server (Google Cloud Storage emulator) -------------------

/// A GCS target for a test: a live bucket if credentials are configured, else
/// the run's shared fake-gcs-server.
pub struct GcsFixture {
    /// Config pointed at the target, ready for `ObjectStoreBackend::new_gcs`.
    pub config: dfe_archiver::config::GcsConfig,
    emulated: bool,
}

impl GcsFixture {
    /// Is the target the emulator this suite started?
    #[must_use]
    pub fn manages_container(&self) -> bool {
        self.emulated
    }

    /// Can this target serve the archiver's WRITE path?
    ///
    /// The emulator cannot: `put_multipart` on GCS is the XML multipart API and
    /// fake-gcs-server does not implement it (see `tests/e2e/gcs.rs`). So the
    /// write tests are `#[ignore]`d, and when someone runs them anyway with
    /// `--run-ignored all` they should say why they cannot run rather than fail
    /// on a 404 that reads like a bug. In CI they FAIL, because asking to run a
    /// credential test with no credentials should be loud.
    #[must_use]
    pub fn can_write(&self) -> bool {
        if !self.emulated {
            return true;
        }
        require_service_in_ci(
            "a live GCS bucket",
            "object_store's GCS put_multipart is the XML multipart API and \
             fake-gcs-server does not implement it, so the write path needs real \
             credentials (GCS_BUCKET plus GCS_SERVICE_ACCOUNT_KEY or \
             GOOGLE_APPLICATION_CREDENTIALS)",
        );
        false
    }
}

/// A GCS target for `test`, writing into a bucket of its own named after
/// `bucket`.
///
/// Live first, but only when `GCS_BUCKET` comes with a credential that actually
/// exists -- `storage.googleapis.com` always resolves, so unlike Azure there is
/// nothing to probe, and a bucket name on its own is not evidence of access. The
/// repo's `.env` sets `GCS_BUCKET` and no credential, which is exactly the case
/// that has to fall through to the emulator rather than fail on ADC lookup.
///
/// Returns `None` when neither is available -- having failed the run in CI.
pub async fn acquire_gcs(test: &str, bucket: &str) -> Option<GcsFixture> {
    load_dotenv();
    if let Ok(live_bucket) = env::var("GCS_BUCKET") {
        let inline_key = env::var("GCS_SERVICE_ACCOUNT_KEY").ok();
        // A path that does not exist is the same defect as no path at all.
        let key_path = env::var("GOOGLE_APPLICATION_CREDENTIALS")
            .ok()
            .filter(|p| std::path::Path::new(p).is_file());
        if inline_key.is_some() || key_path.is_some() {
            return Some(GcsFixture {
                config: dfe_archiver::config::GcsConfig {
                    bucket: live_bucket,
                    service_account_key: inline_key
                        .map(dfe_archiver::config::sensitive::SensitiveString::from),
                    credentials_path: key_path,
                },
                emulated: false,
            });
        }
        eprintln!("GCS_BUCKET is set but no usable credential is -- using fake-gcs-server instead");
    }

    if !containers_available("fake-gcs-server") {
        return None;
    }
    let fake_gcs = shared(fake_gcs_spec()).await;
    let base_url = format!("http://{}", fake_gcs.addr(4443));
    let bucket = scoped(bucket, test);
    fake_gcs_setup(&base_url, &bucket)
        .await
        .unwrap_or_else(|e| panic!("fake-gcs-server: {e}"));

    Some(GcsFixture {
        config: dfe_archiver::config::GcsConfig {
            bucket,
            // object_store reads `gcs_base_url` and `disable_oauth` out of the
            // service-account JSON, and that is the ONLY way to redirect its GCS
            // client -- `GcsConfig` has no endpoint field and the builder's
            // `with_base_url` is not reachable through `new_gcs`. Documented by
            // object_store itself as the emulator recipe, so the archiver
            // already supports this without any production-code change.
            service_account_key: Some(dfe_archiver::config::sensitive::SensitiveString::from(
                format!(
                    r#"{{"gcs_base_url":"{base_url}","disable_oauth":true,"client_email":"","private_key_id":"","private_key":""}}"#
                ),
            )),
            credentials_path: None,
        },
        emulated: true,
    })
}

/// Point fake-gcs-server at its reachable address and create the bucket.
///
/// `publicHost` is what makes this work at all. `object_store`'s GCS client
/// addresses objects the XML way -- `<base_url>/<bucket>/<object>` -- and
/// fake-gcs-server only routes that path when the request's Host matches its
/// public host, which defaults to `storage.googleapis.com`. Left alone it 404s
/// every head, get and delete, which reads as "the object is not there" rather
/// than "the emulator is not listening on that route". Verified by hand: 404
/// before the call, 200 after it.
///
/// It cannot be passed as a flag at start time because Docker assigns the
/// published port afterwards, hence the runtime config endpoint. `externalUrl`
/// goes with it so any URL the emulator hands back is reachable. Every test on
/// the shared server sends the same two values.
///
/// No call here needs credentials: the emulator has no auth.
async fn fake_gcs_setup(base_url: &str, bucket: &str) -> Result<(), String> {
    let client = reqwest::Client::new();
    let public_host = base_url.trim_start_matches("http://");

    // Bodies are built as strings rather than with `.json()`: reqwest is carried
    // here without its `json` feature and one emulator call is not a reason to
    // pull serde into the HTTP client.
    let config = client
        .put(format!("{base_url}/_internal/config"))
        .header("Content-Type", "application/json")
        .body(serde_json::json!({ "externalUrl": base_url, "publicHost": public_host }).to_string())
        .send()
        .await
        .map_err(|e| format!("PUT /_internal/config: {e}"))?;
    if !config.status().is_success() {
        return Err(format!(
            "PUT /_internal/config -> {} (without it the emulator 404s every \
             object request)",
            config.status()
        ));
    }

    let created = client
        .post(format!("{base_url}/storage/v1/b?project=dfe-archiver-test"))
        .header("Content-Type", "application/json")
        .body(serde_json::json!({ "name": bucket }).to_string())
        .send()
        .await
        .map_err(|e| format!("create bucket {bucket}: {e}"))?;
    let status = created.status();
    if status.is_success() || status == reqwest::StatusCode::CONFLICT {
        return Ok(());
    }
    let body = created.text().await.unwrap_or_default();
    Err(format!("create bucket {bucket} -> {status}: {body}"))
}

/// Put an object into fake-gcs-server directly, over its JSON media-upload API.
///
/// Needed because the archiver cannot write to this emulator: `object_store`'s
/// GCS `put_multipart` is XML-multipart-only (`POST ?uploads=`) and
/// fake-gcs-server does not implement that API -- it 404s. Seeding from the
/// fixture side is what lets the read, list and delete paths still be tested.
pub async fn fake_gcs_put_object(
    config: &dfe_archiver::config::GcsConfig,
    name: &str,
    body: &[u8],
) -> Result<(), String> {
    let base_url = fake_gcs_base_url(config)?;
    let url = format!(
        "{base_url}/upload/storage/v1/b/{}/o?uploadType=media&name={}",
        config.bucket,
        name.replace('/', "%2F")
    );
    let response = reqwest::Client::new()
        .post(&url)
        .header("Content-Type", "application/octet-stream")
        .body(body.to_vec())
        .send()
        .await
        .map_err(|e| format!("POST {url}: {e}"))?;
    if response.status().is_success() {
        return Ok(());
    }
    Err(format!("POST {url} -> {}", response.status()))
}

/// The emulator base URL, read back out of the fixture's service-account JSON.
fn fake_gcs_base_url(config: &dfe_archiver::config::GcsConfig) -> Result<String, String> {
    let key = config
        .service_account_key
        .as_ref()
        .ok_or_else(|| "not a fake-gcs-server fixture: no inline key".to_string())?;
    let parsed: serde_json::Value = serde_json::from_str(key.expose())
        .map_err(|e| format!("service account key is not JSON: {e}"))?;
    parsed
        .get("gcs_base_url")
        .and_then(serde_json::Value::as_str)
        .map(ToString::to_string)
        .ok_or_else(|| "not a fake-gcs-server fixture: no gcs_base_url".to_string())
}

/// Byte length of an object, from fake-gcs-server's JSON metadata API.
///
/// `StorageBackend::exists` is true of a zero-byte object, so a resumable upload
/// that committed nothing would satisfy it. This asks the server how many bytes
/// actually landed.
///
/// Only usable against a fake-gcs-server fixture: it reads the emulator base URL
/// back out of the service-account JSON, and sends no credentials.
pub async fn fake_gcs_object_len(
    config: &dfe_archiver::config::GcsConfig,
    prefix: &str,
    path: &str,
) -> Result<u64, String> {
    let base_url = fake_gcs_base_url(config)?;

    let object = if prefix.is_empty() {
        path.to_string()
    } else {
        format!("{prefix}/{path}")
    };
    // The object name is a single path segment in the URL, so its slashes have to
    // be escaped or the API reads them as more segments and 404s.
    let escaped = object.replace('/', "%2F");
    let url = format!("{base_url}/storage/v1/b/{}/o/{escaped}", config.bucket);

    let response = reqwest::Client::new()
        .get(&url)
        .send()
        .await
        .map_err(|e| format!("GET {url}: {e}"))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("GET {url} -> {status}"));
    }
    let body = response
        .text()
        .await
        .map_err(|e| format!("reading object metadata: {e}"))?;
    let meta: serde_json::Value =
        serde_json::from_str(&body).map_err(|e| format!("object metadata is not JSON: {e}"))?;
    // GCS reports size as a STRING in JSON, per the API's int64 encoding.
    meta.get("size")
        .and_then(serde_json::Value::as_str)
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(|| format!("no usable size in {meta}"))
}

// -- Fixed host ports below the ephemeral range --

/// First port probed for a fixed host mapping.
const LOW_PORT_FIRST: u16 = 5100;

/// How many ports past [`LOW_PORT_FIRST`] are probed.
const LOW_PORT_SPAN: u16 = 900;

/// Lock files for the ports this process has picked, held until it exits.
static HELD_PORTS: std::sync::Mutex<Vec<std::fs::File>> = std::sync::Mutex::new(Vec::new());

/// An exclusive lock on `port` that every test process on this host honours,
/// or `None` when another process holds it.
fn claim_port(port: u16) -> Option<std::fs::File> {
    let dir = std::env::temp_dir().join("dfe-archiver-test-ports");
    std::fs::create_dir_all(&dir).ok()?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(format!("{port}.lock")))
        .ok()?;
    lock.try_lock().ok()?;
    Some(lock)
}

/// A host port below 10240, where this host's ephemeral range starts, that
/// nothing listens on right now and no other test process on this host picked.
///
/// Docker publishes its random mappings from the ephemeral range, so a listener
/// a test opens takes a fixed port from here instead. The bind probe alone
/// races a second process between the probe and the listener's bind, so the
/// port is locked first and the lock is held until this process exits. `taken`
/// skips ports an earlier attempt could not bind.
pub fn free_low_port(taken: &[u16]) -> u16 {
    let offset = u16::try_from(std::process::id() % u32::from(LOW_PORT_SPAN)).unwrap_or(0);
    let (port, lock) = (0..LOW_PORT_SPAN)
        .map(|step| LOW_PORT_FIRST + (offset + step) % LOW_PORT_SPAN)
        .filter(|port| !taken.contains(port))
        .find_map(|port| {
            let lock = claim_port(port)?;
            std::net::TcpListener::bind(("0.0.0.0", port))
                .is_ok()
                .then_some((port, lock))
        })
        .expect("a free host port between 5100 and 6000");
    HELD_PORTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(lock);
    port
}

// -- S3-compatible store: the shared LocalStack --

/// Credentials the store is addressed with. `LocalStack` accepts any pair.
const S3_STORE_USER: &str = "test";
const S3_STORE_PASSWORD: &str = "test";

/// This test's view of the run's shared `LocalStack`. The archiver reaches it
/// through its `minio://` destination, the S3 client for an endpoint of the
/// operator's choosing. Every method takes a bucket by its short name and uses
/// this test's own bucket of that name.
pub struct S3StoreFixture {
    /// `http://127.0.0.1:<port>`.
    pub endpoint: String,
    test: String,
}

impl S3StoreFixture {
    /// This test's bucket called `bucket`, for a destination URL.
    #[must_use]
    pub fn name(&self, bucket: &str) -> String {
        scoped(bucket, &self.test)
    }

    /// The archiver's `minio` section for `bucket` on this store.
    #[must_use]
    pub fn config(&self, bucket: &str) -> dfe_archiver::config::MinioConfig {
        dfe_archiver::config::MinioConfig {
            endpoint: self.endpoint.clone(),
            access_key: S3_STORE_USER.to_string(),
            secret_key: dfe_archiver::config::sensitive::SensitiveString::from(
                S3_STORE_PASSWORD.to_string(),
            ),
            bucket: self.name(bucket),
            use_ssl: false,
        }
    }

    /// A signed S3 client, for the bucket, listing and read calls
    /// `object_store` does not offer.
    #[must_use]
    pub fn s3(&self) -> aws_sdk_s3::Client {
        let config = aws_sdk_s3::config::Builder::new()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .endpoint_url(&self.endpoint)
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                S3_STORE_USER,
                S3_STORE_PASSWORD,
                None,
                None,
                "s3-store-fixture",
            ))
            .force_path_style(true)
            .build();
        aws_sdk_s3::Client::from_conf(config)
    }

    /// Create `bucket`.
    pub async fn create_bucket(&self, bucket: &str) {
        let bucket = &self.name(bucket);
        self.s3()
            .create_bucket()
            .bucket(bucket)
            .send()
            .await
            .unwrap_or_else(|e| panic!("create bucket {bucket}: {e:?}"));
    }

    /// Every object key in `bucket`.
    pub async fn keys(&self, bucket: &str) -> Vec<String> {
        let bucket = &self.name(bucket);
        let listed = self
            .s3()
            .list_objects_v2()
            .bucket(bucket)
            .send()
            .await
            .unwrap_or_else(|e| panic!("list {bucket}: {e:?}"));
        listed
            .contents()
            .iter()
            .filter_map(|object| object.key().map(ToString::to_string))
            .collect()
    }

    /// The bytes of `key` in `bucket`.
    pub async fn read(&self, bucket: &str, key: &str) -> Vec<u8> {
        let bucket = &self.name(bucket);
        self.s3()
            .get_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await
            .unwrap_or_else(|e| panic!("get {bucket}/{key}: {e:?}"))
            .body
            .collect()
            .await
            .expect("read object body")
            .into_bytes()
            .to_vec()
    }

    /// Every NDJSON line across every object in `bucket`.
    pub async fn lines(&self, bucket: &str) -> Vec<String> {
        let mut lines = Vec::new();
        for key in self.keys(bucket).await {
            let body = self.read(bucket, &key).await;
            lines.extend(
                String::from_utf8_lossy(&body)
                    .lines()
                    .filter(|line| !line.is_empty())
                    .map(ToString::to_string),
            );
        }
        lines
    }

    /// Multipart uploads started in `bucket` and not yet completed.
    pub async fn open_uploads(&self, bucket: &str) -> usize {
        let bucket = &self.name(bucket);
        self.s3()
            .list_multipart_uploads()
            .bucket(bucket)
            .send()
            .await
            .unwrap_or_else(|e| panic!("list uploads in {bucket}: {e:?}"))
            .uploads()
            .len()
    }

    /// A proxy to this store that refuses every upload whose key contains
    /// `refused`, as a store refuses an object it can never accept, and passes
    /// every other request through. `LocalStack` itself refuses no key the
    /// archiver's own 1024-byte check lets through.
    pub async fn refusing_uploads(&self, refused: &str) -> RefusingProxy {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the refusing proxy");
        let endpoint = format!(
            "http://{}",
            listener.local_addr().expect("the proxy's address")
        );
        let upstream = self.endpoint.clone();
        let refused = refused.to_string();
        let task = tokio::spawn(async move {
            // Dropped with the accept loop, which ends every open connection.
            let mut connections = tokio::task::JoinSet::new();
            while let Ok((socket, _)) = listener.accept().await {
                connections.spawn(relay_requests(socket, upstream.clone(), refused.clone()));
            }
        });
        RefusingProxy {
            endpoint,
            test: self.test.clone(),
            task,
        }
    }
}

/// The answer a store gives for an object key it can never accept.
const KEY_REFUSAL: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>KeyTooLongError</Code><Message>Your key is too long</Message></Error>";

/// A proxy in front of an [`S3StoreFixture`] that refuses some uploads. It
/// stops when this is dropped.
pub struct RefusingProxy {
    /// `http://127.0.0.1:<port>`.
    pub endpoint: String,
    test: String,
    task: tokio::task::JoinHandle<()>,
}

impl RefusingProxy {
    /// The archiver's `minio` section for `bucket`, through this proxy.
    #[must_use]
    pub fn config(&self, bucket: &str) -> dfe_archiver::config::MinioConfig {
        dfe_archiver::config::MinioConfig {
            endpoint: self.endpoint.clone(),
            access_key: S3_STORE_USER.to_string(),
            secret_key: dfe_archiver::config::sensitive::SensitiveString::from(
                S3_STORE_PASSWORD.to_string(),
            ),
            bucket: scoped(bucket, &self.test),
            use_ssl: false,
        }
    }
}

impl Drop for RefusingProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// One HTTP/1.1 request, as a client sent it.
struct ProxiedRequest {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

/// Read the next request from `conn`, or `None` once the client is done.
async fn read_request(
    conn: &mut tokio::io::BufReader<tokio::net::TcpStream>,
) -> Option<ProxiedRequest> {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};

    let mut request_line = String::new();
    if conn.read_line(&mut request_line).await.ok()? == 0 {
        return None;
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();
    let mut headers = Vec::new();
    let mut length = 0usize;
    loop {
        let mut line = String::new();
        if conn.read_line(&mut line).await.ok()? == 0 {
            return None;
        }
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            let (name, value) = (name.trim().to_string(), value.trim().to_string());
            if name.eq_ignore_ascii_case("content-length") {
                length = value.parse().ok()?;
            }
            headers.push((name, value));
        }
    }
    let mut body = vec![0u8; length];
    conn.read_exact(&mut body).await.ok()?;
    Some(ProxiedRequest {
        method,
        target,
        headers,
        body,
    })
}

/// Serve one client connection: a request uploading a key that contains
/// `refused` gets [`KEY_REFUSAL`], and any other goes to `upstream`.
async fn relay_requests(socket: tokio::net::TcpStream, upstream: String, refused: String) {
    use tokio::io::AsyncWriteExt;

    let Ok(client) = reqwest::Client::builder().no_proxy().build() else {
        return;
    };
    let mut conn = tokio::io::BufReader::new(socket);
    while let Some(request) = read_request(&mut conn).await {
        let uploads = matches!(request.method.as_str(), "POST" | "PUT");
        let answer = if uploads && request.target.contains(&refused) {
            format!(
                "HTTP/1.1 400 Bad Request\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{KEY_REFUSAL}",
                KEY_REFUSAL.len()
            )
            .into_bytes()
        } else {
            match forward(&client, &upstream, request).await {
                Ok(answer) => answer,
                Err(_) => return,
            }
        };
        if conn.get_mut().write_all(&answer).await.is_err() {
            return;
        }
    }
}

/// Send `request` on to `upstream`, and return its answer as HTTP/1.1 bytes.
async fn forward(
    client: &reqwest::Client,
    upstream: &str,
    request: ProxiedRequest,
) -> Result<Vec<u8>, reqwest::Error> {
    use std::fmt::Write as _;

    // reqwest frames the body and the connection itself.
    const HOP_HEADERS: [&str; 3] = ["content-length", "transfer-encoding", "connection"];
    let method =
        reqwest::Method::from_bytes(request.method.as_bytes()).unwrap_or(reqwest::Method::GET);
    let mut outbound = client
        .request(method.clone(), format!("{upstream}{}", request.target))
        .body(request.body);
    for (name, value) in &request.headers {
        if !HOP_HEADERS.iter().any(|hop| name.eq_ignore_ascii_case(hop)) {
            outbound = outbound.header(name.as_str(), value.as_str());
        }
    }
    let response = outbound.send().await?;
    let status = response.status();
    let mut head = format!(
        "HTTP/1.1 {} {}\r\n",
        status.as_u16(),
        status.canonical_reason().unwrap_or("")
    );
    let object_length = response
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("0")
        .to_string();
    for (name, value) in response.headers() {
        if !HOP_HEADERS.contains(&name.as_str()) {
            let _ = write!(head, "{name}: {}\r\n", value.to_str().unwrap_or(""));
        }
    }
    let body = response.bytes().await?;
    // A HEAD answer carries the object's length and no body.
    let head_only = method == reqwest::Method::HEAD;
    let length = if head_only {
        object_length
    } else {
        body.len().to_string()
    };
    let _ = write!(head, "Content-Length: {length}\r\n\r\n");
    let mut answer = head.into_bytes();
    if !head_only {
        answer.extend_from_slice(&body);
    }
    Ok(answer)
}

/// `test`'s view of the shared `LocalStack`.
///
/// Returns `None` only when Docker is absent, having failed the run in CI.
pub async fn acquire_s3_store(test: &str) -> Option<S3StoreFixture> {
    if !containers_available("LocalStack") {
        return None;
    }
    Some(S3StoreFixture {
        endpoint: localstack_endpoint().await,
        test: test.to_string(),
    })
}

// -- Kafka: the shared broker --

/// This test's view of the run's shared `KRaft` broker. Every method takes a
/// topic or group by its short name and uses this test's own one of that name.
pub struct KafkaFixture {
    /// `127.0.0.1:<port>`.
    pub bootstrap: String,
    test: String,
    _broker: SharedContainer,
}

impl KafkaFixture {
    /// This test's topic or group called `name`, for an archiver's config.
    #[must_use]
    pub fn name(&self, name: &str) -> String {
        scoped(name, &self.test)
    }

    fn client(&self) -> rdkafka::config::ClientConfig {
        let mut config = rdkafka::config::ClientConfig::new();
        config.set("bootstrap.servers", &self.bootstrap);
        config
    }

    /// Create `topic` with one partition and the given topic configs.
    pub async fn create_topic(&self, topic: &str, configs: &[(&str, &str)]) {
        use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
        use rdkafka::client::DefaultClientContext;

        let topic = &self.name(topic);
        let admin: AdminClient<DefaultClientContext> =
            self.client().create().expect("kafka admin client");
        let mut spec = NewTopic::new(topic, 1, TopicReplication::Fixed(1));
        for (key, value) in configs {
            spec = spec.set(key, value);
        }
        for result in admin
            .create_topics(&[spec], &AdminOptions::new())
            .await
            .expect("create topics")
        {
            result.unwrap_or_else(|(name, code)| panic!("create topic {name}: {code}"));
        }
    }

    /// Delete `topic` from the broker.
    pub async fn delete_topic(&self, topic: &str) {
        use rdkafka::admin::{AdminClient, AdminOptions};
        use rdkafka::client::DefaultClientContext;

        let topic = &self.name(topic);
        let admin: AdminClient<DefaultClientContext> =
            self.client().create().expect("kafka admin client");
        for result in admin
            .delete_topics(&[topic], &AdminOptions::new())
            .await
            .expect("delete topics")
        {
            result.unwrap_or_else(|(name, code)| panic!("delete topic {name}: {code}"));
        }
    }

    /// Produce `payloads` to `topic` and wait for every delivery report.
    pub async fn produce(&self, topic: &str, payloads: &[Vec<u8>]) {
        use rdkafka::producer::{FutureProducer, FutureRecord};

        let topic = &self.name(topic);
        let producer: FutureProducer = self
            .client()
            .set("message.timeout.ms", "30000")
            .set(
                "message.max.bytes",
                scalo::transport::kafka::MESSAGE_MAX_BYTES.to_string(),
            )
            .create()
            .expect("kafka producer");
        for payload in payloads {
            producer
                .send(
                    FutureRecord::<(), [u8]>::to(topic).payload(payload.as_slice()),
                    Duration::from_secs(30),
                )
                .await
                .unwrap_or_else(|(e, _)| panic!("produce to {topic}: {e}"));
        }
    }

    /// How many records partition 0 of `topic` holds: its high watermark.
    pub fn records_in(&self, topic: &str) -> i64 {
        use rdkafka::consumer::{BaseConsumer, Consumer};

        let topic = &self.name(topic);
        let consumer: BaseConsumer = self
            .client()
            .set("group.id", self.name("watermark-probe"))
            .create()
            .expect("kafka consumer");
        let (_, high) = consumer
            .fetch_watermarks(topic, 0, Duration::from_secs(10))
            .unwrap_or_else(|e| panic!("watermarks of {topic}: {e}"));
        high
    }

    /// Every record on partition 0 of `topic`, oldest first.
    pub fn read_all(&self, topic: &str) -> Vec<Vec<u8>> {
        use rdkafka::Message;
        use rdkafka::consumer::{BaseConsumer, Consumer};
        use rdkafka::topic_partition_list::{Offset, TopicPartitionList};

        let end = self.records_in(topic);
        let topic = &self.name(topic);
        let consumer: BaseConsumer = self
            .client()
            .set("group.id", self.name("read-all-probe"))
            .set("enable.auto.commit", "false")
            .set(
                "fetch.message.max.bytes",
                scalo::transport::kafka::MESSAGE_MAX_BYTES.to_string(),
            )
            .create()
            .expect("kafka consumer");
        let mut from = TopicPartitionList::new();
        from.add_partition_offset(topic, 0, Offset::Beginning)
            .expect("partition offset");
        consumer.assign(&from).expect("assign");
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let mut records = Vec::new();
        while i64::try_from(records.len()).unwrap_or(i64::MAX) < end {
            assert!(
                std::time::Instant::now() < deadline,
                "read {} of {end} records from {topic}",
                records.len()
            );
            if let Some(message) = consumer.poll(Duration::from_millis(500)) {
                let message = message.unwrap_or_else(|e| panic!("read {topic}: {e}"));
                records.push(message.payload().unwrap_or_default().to_vec());
            }
        }
        records
    }

    /// The offset `group` has committed on partition 0 of `topic`, or `None`
    /// when it has committed nothing there.
    pub fn committed(&self, group: &str, topic: &str) -> Option<i64> {
        use rdkafka::consumer::{BaseConsumer, Consumer};
        use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
        use rdkafka::types::RDKafkaErrorCode;

        let (group, topic) = (&self.name(group), &self.name(topic));
        let consumer: BaseConsumer = self
            .client()
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .create()
            .expect("kafka consumer");
        let mut wanted = TopicPartitionList::new();
        wanted.add_partition(topic, 0);
        // A group coordinator that has not loaded yet answers at once with one
        // of these three codes, so only they are retried, up to the deadline.
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let committed = loop {
            match consumer.committed_offsets(wanted.clone(), Duration::from_secs(10)) {
                Err(e)
                    if std::time::Instant::now() < deadline
                        && matches!(
                            e.rdkafka_error_code(),
                            Some(
                                RDKafkaErrorCode::NotCoordinator
                                    | RDKafkaErrorCode::CoordinatorLoadInProgress
                                    | RDKafkaErrorCode::CoordinatorNotAvailable
                            )
                        ) =>
                {
                    std::thread::sleep(Duration::from_millis(250));
                }
                result => {
                    break result.unwrap_or_else(|e| {
                        panic!("committed offsets of {group} on {topic}: {e}")
                    });
                }
            }
        };
        committed
            .elements_for_topic(topic)
            .first()
            .and_then(|element| match element.offset() {
                Offset::Offset(offset) => Some(offset),
                _ => None,
            })
    }
}

/// `test`'s view of the shared Kafka broker.
///
/// Returns `None` only when Docker is absent, having failed the run in CI.
pub async fn acquire_kafka(test: &str) -> Option<KafkaFixture> {
    if !containers_available("Kafka") {
        return None;
    }
    let broker = shared(kafka_service_spec()).await;
    Some(KafkaFixture {
        bootstrap: broker.addr(KAFKA_PORT),
        test: test.to_string(),
        _broker: broker,
    })
}

// -- Test data helpers ------------------------------------------------

/// Generate unique topic name for tests
pub fn test_topic_name(prefix: &str) -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_millis();
    format!("{prefix}-test-{ts}")
}

/// Generate test JSON message
pub fn test_json_message(id: u64, org_id: &str, event_type: &str) -> Vec<u8> {
    serde_json::json!({
        "id": id,
        "_org_id": org_id,
        "event_type": event_type,
        "timestamp": jiff::Timestamp::now()
            .display_with_offset(jiff::tz::Offset::UTC)
            .to_string(),
        "data": {
            "field1": "value1",
            "field2": 123,
            "nested": {
                "key": "value"
            }
        }
    })
    .to_string()
    .into_bytes()
}

/// The test messages numbered `ids`, one per id.
pub fn test_json_messages(ids: std::ops::Range<u64>) -> Vec<Vec<u8>> {
    ids.map(|id| test_json_message(id, "test-org", "test-event"))
        .collect()
}
