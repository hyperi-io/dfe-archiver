#!/usr/bin/env bash
# Project:   dfe-archiver
# File:      scripts/pull-test-images.sh
# Purpose:   Pull every container image the e2e fixtures start, before any test runs
# Language:  Bash
#
# License:   BUSL-1.1
# Copyright: (c) 2026 HYPERI PTY LIMITED
#
# nextest runs this as the `pull-test-images` setup script (.config/nextest.toml),
# so no test spends its own timeout on a pull. The fixtures in
# crates/archiver/tests/common/mod.rs read their pins from the assignments below,
# and `--list` prints the images and pulls none.

set -euo pipefail

# Each tag sits on the line after its `renovate:` comment, where the shared Renovate regex reads it.

# Pinned rather than `latest`: a floating tag retargets the suite with nothing in the diff to explain it.
# renovate: datasource=docker depName=mcr.microsoft.com/azure-storage/azurite
AZURITE_TAG="3.37.0"

# The maintained GCS emulator, pinned for the same reason as Azurite.
# renovate: datasource=docker depName=fsouza/fake-gcs-server
FAKE_GCS_TAG="1.56.1"

# The semver line only, the same pin as dfe-fetcher: the CalVer tags (2026.07.0 on) exit 55 with "License activation failed" unless LOCALSTACK_AUTH_TOKEN is set, so reject a CalVer bump.
# 4.x is the newest line that boots with no token, verified on 4.14.0 (build 2026-02-26).
# renovate: datasource=docker depName=localstack/localstack versioning=semver
LOCALSTACK_TAG="4.14"

# scalo pulls the images its Kafka brokers start through this mirror, and an empty override is Docker Hub itself.
MIRROR="${DEPLOYMENT__TEST_IMAGE_MIRROR-ghcr.io/hyperi-io/mirror}"
MIRROR="${MIRROR:+${MIRROR%/}/}"

# The certificate image. The same pin as scalo's transport::kafka::test_support.
# renovate: datasource=docker depName=alpine/openssl
OPENSSL_TAG="3.5.10"
# A digest sits on its own line because the Renovate regex stops at a colon.
OPENSSL_DIGEST="sha256:397a274428e17bcddd5c4b3a9d8d7ae8c37fe478ccba90456c4e2354153f86b0"

# The broker image. It moves with scalo's pin, and a test fails when they differ.
KAFKA_TAG="4.4.0"
KAFKA_DIGEST="sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f"

IMAGES=(
    "mcr.microsoft.com/azure-storage/azurite:${AZURITE_TAG}"
    "fsouza/fake-gcs-server:${FAKE_GCS_TAG}"
    "localstack/localstack:${LOCALSTACK_TAG}"
    "${MIRROR}alpine/openssl:${OPENSSL_TAG}@${OPENSSL_DIGEST}"
    "${MIRROR}apache/kafka:${KAFKA_TAG}@${KAFKA_DIGEST}"
)

main() {
    if [[ "${1:-}" == "--list" ]]; then
        printf '%s\n' "${IMAGES[@]}"
        return 0
    fi
    # With no Docker daemon the fixtures skip, or fail the run in CI, and say why.
    if ! docker version --format '{{.Server.Version}}' >/dev/null 2>&1; then
        echo "pull-test-images: no Docker daemon, nothing pulled" >&2
        return 0
    fi
    local image
    for image in "${IMAGES[@]}"; do
        if docker image inspect "${image}" >/dev/null 2>&1; then
            continue
        fi
        echo "pull-test-images: pulling ${image}" >&2
        docker pull --quiet "${image}" >/dev/null
    done
}

main "$@"
