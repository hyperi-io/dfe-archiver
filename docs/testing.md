<!--
  Project:      dfe-archiver
  File:         docs/testing.md
  Purpose:      Which tests run where, and the containers they start
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Testing

Which of dfe-archiver's tests run where, what they need, and the containers they start.

## Levels

- core is `cargo nextest run`. It runs locally, and on a pull request or a push to `main` that changes a file outside the docs.
- full is `cargo nextest run --run-ignored all`. It runs nightly (`schedule` in `.github/workflows/ci.yml`) and before every release (`test.full.required_for_release: true`).

CI runs the suite under nextest (`test.rust.nextest: true`). The metric tests read a process-global recorder, and `cargo test` runs every test of a binary in one process. Under it the metric tests in `crates/archiver/tests` run themselves again in a child process. The unit tests in `crates/archiver/src` don't, so run those under nextest.

Core is everything not `#[ignore]`d in the three shipped crates: their unit tests, and in `crates/archiver/tests/` the smoke tests (`smoke.rs`), the integration tests (`integration/`) and the e2e tests (`e2e/`) against containers the run shares. The bench crate's tests run with `cargo nextest run -p dfe-archiver-bench`.

Core covers at-least-once delivery against Kafka and an S3 store, SIGKILLs of the real binary with its intake spool on and off (`e2e/spool_kill.rs`), the same binary on a full 48 MiB volume in a container, the disk-full writes (capped with `prlimit`, from util-linux), Azure on Azurite, S3 on LocalStack, the GCS reads on fake-gcs-server, and the Kafka consumer over TLS. Docker is required: a missing daemon fails the run in CI and skips with the reason locally.

## What full leaves out

Full adds the ignored tests, and in CI it skips them all again (`test.full.rust.skip` in `.hyperi-ci.yaml`) because each needs something a runner doesn't have:

- the GCS write tests need a live bucket and credentials (`GCS_BUCKET` with `GCS_SERVICE_ACCOUNT_KEY` or `GOOGLE_APPLICATION_CREDENTIALS`), because fake-gcs-server lacks the XML multipart API `object_store` uploads with
- the `minio::` tests need the developer's compose stack (`docker compose -f docker-compose.dev.yaml up -d s3`)
- `kafka::test_kafka_*` and `pipeline::test_e2e_kafka_to_*` need a broker: `DFE_ARCHIVER_KAFKA_BROKERS` and its SASL settings from the environment or the workspace `.env`, or with `TEST_MODE=docker` one on `localhost:19092`, which the compose stack's Redpanda serves

Run them by hand with those in place. A Kafka test with no broker it can reach skips and says so.

## Test containers

A run starts one container of each service through scalo's `shared_service`, called `dfe-archiver-test-integration-<service>-r<run>`, and removes it when the run ends. Each test takes its own topics, consumer groups, buckets and blob containers on it.

Two tests hold a container alone: the Kafka TLS test, whose broker has a private CA, and the container hygiene test, which checks that its Azurite is removed. Each container is labelled `io.hyperi.test.suite=dfe-archiver-integration` with the owning process.

| Service | Image |
|---|---|
| Kafka | `apache/kafka` |
| S3 store | `localstack/localstack` |
| Azure Blob | `mcr.microsoft.com/azure-storage/azurite` |
| GCS | `fsouza/fake-gcs-server` |
| Kafka over TLS | the Kafka image, certificates from `alpine/openssl` |

scalo's `TlsBroker` runs the TLS one. scalo picks the Kafka and OpenSSL images. `scripts/pull-test-images.sh` names the same ones beside the other tags. nextest runs it as a setup script before the e2e binary so no test spends its timeout on a pull. In CI a fixture fails when its image was not pulled first.

The pull script and the harness start containers with the docker CLI, which follows `DOCKER_HOST` or the current docker context.
