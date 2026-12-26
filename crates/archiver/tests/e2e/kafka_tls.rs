// Project:   dfe-archiver
// File:      crates/archiver/tests/e2e/kafka_tls.rs
// Purpose:   The Kafka consumer against a real TLS broker with a private CA
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! A deployment that trusts a private Kafka CA through `SSL_CERT_FILE`, with
//! no `kafka.tls.ca_paths`, reads from a TLS broker that CA signed.

use crate::common::{self, SUITE};
use dfe_archiver::config::KafkaConfig;
use dfe_archiver::io::TransportAdapter;
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use scalo::deployment::test_support::mirror_image;
use scalo::transport::DeliveryStatus;
use scalo::transport::kafka::test_support::{
    KAFKA_IMAGE, OPENSSL_IMAGE, TlsBroker, require_docker,
};
use std::ffi::OsStr;
use std::path::Path;
use std::time::{Duration, Instant};

const TOPIC: &str = "tls-events";

/// Produce `count` records to [`TOPIC`] over the broker's TLS listener.
async fn produce(broker: &TlsBroker, count: u64) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &broker.tls)
        .set("security.protocol", "ssl")
        .set("ssl.ca.location", broker.pki.file("ca.crt"))
        .create()
        .expect("producer");
    for id in 0..count {
        let payload = format!(r#"{{"id":{id}}}"#);
        producer
            .send(
                FutureRecord::<(), _>::to(TOPIC).payload(&payload),
                Duration::from_secs(30),
            )
            .await
            .unwrap_or_else(|(e, _)| panic!("produce over TLS: {e}"));
    }
}

/// A consumer of [`TOPIC`] in `group`, built with `SSL_CERT_FILE` naming
/// `ca_file` and `OPENSSL_CONF` naming `floor`.
fn consumer(broker: &TlsBroker, group: &str, ca_file: &str, floor: &Path) -> TransportAdapter {
    let config = KafkaConfig {
        brokers: vec![broker.tls.clone()],
        group_id: group.to_string(),
        topics: vec![TOPIC.to_string()],
        security_protocol: "SSL".to_string(),
        ..KafkaConfig::default()
    };
    // The client reads both when it is built, and scalo refuses a Kafka TLS client without the OpenSSL floor file the image names.
    let vars = [
        ("SSL_CERT_FILE", Some(OsStr::new(ca_file))),
        ("OPENSSL_CONF", Some(floor.as_os_str())),
    ];
    tokio::task::block_in_place(|| {
        temp_env::with_vars(vars, || {
            tokio::runtime::Handle::current().block_on(TransportAdapter::new(&config, None))
        })
    })
    .expect("transport")
}

/// The records `transport` reads within `limit`, stopping at `want`.
async fn consume(transport: &TransportAdapter, want: usize, limit: Duration) -> usize {
    let deadline = Instant::now() + limit;
    let mut read = 0;
    while read < want && Instant::now() < deadline {
        let Ok(batch) = transport.recv(100).await else {
            tokio::time::sleep(Duration::from_millis(200)).await;
            continue;
        };
        let tokens: Vec<_> = batch.messages.iter().map(|m| m.token().clone()).collect();
        read += tokens.len();
        transport
            .release(&tokens, DeliveryStatus::Delivered)
            .await
            .expect("release");
    }
    read
}

/// The setup script pulls the images scalo's brokers start, by the name scalo
/// starts them under, whatever mirror the environment names.
#[test]
fn the_pull_script_names_scalos_broker_images() {
    for mirror in [None, Some("registry.example/mirror/"), Some("")] {
        temp_env::with_var("DEPLOYMENT__TEST_IMAGE_MIRROR", mirror, || {
            let pulled = common::pulled_images();
            for image in [OPENSSL_IMAGE, KAFKA_IMAGE] {
                let name = mirror_image(image);
                assert!(
                    pulled.contains(&name),
                    "{mirror:?}: {name} is not in {pulled:?}"
                );
            }
        });
    }
}

/// The CA named by `SSL_CERT_FILE` verifies the broker, and a CA that did
/// not sign it does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consumer_trusts_the_broker_ca_named_by_ssl_cert_file() {
    // OpenSSL reads its floor file once a process, so this test needs its own.
    if common::in_own_process(module_path!(), scalo::test_name!()).await {
        return;
    }
    if !require_docker() {
        return;
    }
    let broker = TlsBroker::start(&SUITE, "kafka_tls_ssl_cert_file")
        .await
        .unwrap_or_else(|e| panic!("TLS broker: {e}"));
    let floor_dir = tempfile::tempdir().expect("floor dir");
    let floor = floor_dir.path().join("openssl.cnf");
    let ca = broker.pki.file("ca.crt");
    // OpenSSL reads the floor file once, when the process first starts it, so
    // a scalo client writes the file before the producer below starts OpenSSL.
    let trusted = consumer(&broker, "tls-trusted", &ca, &floor);
    let rogue = broker.pki.file("rogue-ca.crt");
    let untrusted = consumer(&broker, "tls-untrusted", &rogue, &floor);
    produce(&broker, 20).await;

    // Side by side, so the untrusted one has the time a consumer needs on this host.
    let limit = Duration::from_secs(60);
    let mut stray = 0;
    let read = tokio::select! {
        read = consume(&trusted, 20, limit) => read,
        read = consume(&untrusted, 1, limit * 2) => { stray = read; 0 }
    };
    stray += consume(&untrusted, 1, Duration::from_secs(2)).await;
    assert_eq!(
        stray, 0,
        "a CA that did not sign the broker's certificate verified it"
    );
    assert_eq!(read, 20, "the consumer did not read every record over TLS");
    trusted.close().await.expect("close");
    untrusted.close().await.expect("close");
}
