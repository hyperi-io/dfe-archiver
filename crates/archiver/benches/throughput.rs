// Project:   dfe-archiver
// File:      crates/archiver/benches/throughput.rs
// Purpose:   Throughput benchmarks
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

#![allow(clippy::expect_used, clippy::cast_possible_wrap)]

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use dfe_archiver::compression::{Codec, Compression, compress_block};
use dfe_archiver::config::RoutingConfig;
use dfe_archiver::routing::Router;
use dfe_archiver::types::KafkaMessage;
use std::hint::black_box;

/// Generate test JSON data
fn generate_test_data(count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|i| {
            serde_json::json!({
                "id": i,
                "_org_id": format!("org-{}", i % 10),
                "event_type": "benchmark",
                "timestamp": "2026-02-03T12:00:00Z",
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
        })
        .collect()
}

fn bench_compression(c: &mut Criterion) {
    let data = generate_test_data(1000);
    let combined: Vec<u8> = data.iter().flat_map(|d| d.iter().copied()).collect();

    let mut group = c.benchmark_group("compression");
    group.throughput(Throughput::Bytes(combined.len() as u64));

    // Zstd compression
    let zstd = Compression::new(Codec::Zstd);
    group.bench_function("zstd_level3", |b| {
        b.iter(|| compress_block(zstd, black_box(&combined)));
    });

    // LZ4 compression
    let lz4 = Compression::new(Codec::Lz4);
    group.bench_function("lz4", |b| {
        b.iter(|| compress_block(lz4, black_box(&combined)));
    });

    // Snappy compression
    let snappy = Compression::new(Codec::Snappy);
    group.bench_function("snappy", |b| {
        b.iter(|| compress_block(snappy, black_box(&combined)));
    });

    // Gzip compression
    let gzip = Compression::new(Codec::Gzip);
    group.bench_function("gzip_level6", |b| {
        b.iter(|| compress_block(gzip, black_box(&combined)));
    });

    group.finish();
}

fn bench_routing(c: &mut Criterion) {
    let data = generate_test_data(1000);
    let messages: Vec<KafkaMessage> = data
        .into_iter()
        .enumerate()
        .map(|(i, payload)| KafkaMessage::for_test(payload, "benchmark-topic", 0, i as i64))
        .collect();

    let mut group = c.benchmark_group("routing");
    group.throughput(Throughput::Elements(messages.len() as u64));

    // Topic-based routing
    let topic_router = Router::new(RoutingConfig {
        mode: "topic".to_string(),
        ..Default::default()
    });

    group.bench_function("by_topic", |b| {
        b.iter(|| {
            for msg in &messages {
                black_box(topic_router.route(msg).expect("route"));
            }
        });
    });

    // Expression-based routing
    let expr_router = Router::new(RoutingConfig {
        mode: "expression".to_string(),
        expression_fields: Some(vec!["_org_id".to_string(), "event_type".to_string()]),
        default_segment: "default".to_string(),
    });

    group.bench_function("by_expression", |b| {
        b.iter(|| {
            for msg in &messages {
                black_box(expr_router.route(msg).expect("route"));
            }
        });
    });

    group.finish();
}

criterion_group!(benches, bench_compression, bench_routing);
criterion_main!(benches);
