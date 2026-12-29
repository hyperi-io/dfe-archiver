// Project:   dfe-archiver
// File:      crates/archiver/tests/e2e/container_hygiene.rs
// Purpose:   Pin the test-container naming and cleanup convention
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! The naming and cleanup convention for containers this suite starts.
//!
//! Several runs share a developer machine, so a container has to say what it is,
//! which suite started it, and whose run owns it -- otherwise `docker ps` shows a
//! wall of random hex and nobody can tell what is safe to remove. These tests
//! pin the scheme so it cannot drift back to Docker's random names.
//!
//! Note what is deliberately NOT in scope: the dev-stack containers in
//! `docker-compose.dev.yaml` (`archiver-redpanda`, `archiver-s3`). Those
//! belong to the developer who ran `docker compose up` and are correctly named
//! for that. The convention covers containers a TEST starts.

use crate::common::{self, SUITE};
use scalo::deployment::test_support::shared_service::container_name;

/// Concurrent picks of a fixed low port never hand out the same port twice.
///
/// Docker binds the port some time after the pick, so two processes that both
/// probed it free would both start a container on it and one would fail with
/// "port is already allocated".
#[test]
fn concurrent_low_port_picks_are_all_different() {
    const PICKERS: usize = 32;
    let start = std::sync::Arc::new(std::sync::Barrier::new(PICKERS));
    let pickers: Vec<std::thread::JoinHandle<u16>> = (0..PICKERS)
        .map(|_| {
            let start = std::sync::Arc::clone(&start);
            std::thread::spawn(move || {
                start.wait();
                common::free_low_port(&[])
            })
        })
        .collect();
    let mut ports: Vec<u16> = pickers
        .into_iter()
        .map(|picker| picker.join().expect("picker thread"))
        .collect();
    ports.sort_unstable();
    ports.dedup();
    assert_eq!(ports.len(), PICKERS, "two picks returned the same port");
}

/// A REAL container carries the name and labels Docker is asked to filter on,
/// and is gone afterwards.
#[tokio::test]
async fn a_started_container_carries_the_name_and_label_then_goes_away() {
    const TEST: &str = "container-hygiene-inspects-a-real-one";
    let expected = container_name(&SUITE, Some(TEST), "azurite");

    let inspect = |field: &str| {
        std::process::Command::new("docker")
            .args(["inspect", &expected, "--format", field])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
    };

    {
        let Some(azure) = common::acquire_azure_alone(TEST, "hygiene-test").await else {
            return; // no Docker; acquire_azure_alone said so and failed the run in CI
        };
        if !azure.manages_container() {
            eprintln!("skipping: a live Azure account is configured, so no container was started");
            return;
        }

        let name =
            inspect("{{.Name}}").expect("docker must know the container by its expected name");
        assert_eq!(
            name.trim_start_matches('/'),
            expected,
            "the container is not named per the convention"
        );

        // The label the sweep in `common` finds containers by.
        let suite = inspect(r#"{{index .Config.Labels "io.hyperi.test.suite"}}"#)
            .expect("docker inspect must report labels");
        assert_eq!(
            suite, "dfe-archiver-integration",
            "suite label missing or wrong"
        );

        let service = inspect(r#"{{index .Config.Labels "io.hyperi.test.service"}}"#)
            .expect("docker inspect must report labels");
        assert_eq!(service, "azurite", "service label missing or wrong");

        let owner = inspect(r#"{{index .Config.Labels "io.hyperi.test.owner-pid"}}"#)
            .expect("docker inspect must report labels");
        assert_eq!(
            owner,
            std::process::id().to_string(),
            "owner-pid label must name THIS test process, or it cannot answer whose run left it"
        );
    }

    // Dropped above. Removal is asynchronous, so give it a moment before
    // asserting -- a bare check here would be racy and fail for the wrong reason.
    for _ in 0..50 {
        if inspect("{{.Name}}").is_none() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("{expected} still exists after the holder was dropped -- the suite leaks containers");
}
