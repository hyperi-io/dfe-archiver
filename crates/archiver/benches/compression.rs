// Project:   dfe-archiver
// File:      crates/archiver/benches/compression.rs
// Purpose:   Compression codec comparison benchmarks
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

#![allow(clippy::expect_used)]

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use dfe_archiver::compression::{Codec, Compression, compress_block, decompress_block};
use std::hint::black_box;

/// Generate realistic JSON log data
fn generate_log_data(size_kb: usize) -> Vec<u8> {
    let mut data = Vec::with_capacity(size_kb * 1024);
    let template = r#"{"timestamp":"2026-02-03T12:00:00.000Z","level":"INFO","logger":"app.service","message":"Processing request","context":{"request_id":"abc-123","user_id":"user-456","method":"POST","path":"/api/v1/data","duration_ms":42}}"#;

    while data.len() < size_kb * 1024 {
        data.extend_from_slice(template.as_bytes());
        data.push(b'\n');
    }

    data.truncate(size_kb * 1024);
    data
}

/// The codecs benched, each at its default level.
const CODECS: [Codec; 4] = [Codec::Zstd, Codec::Lz4, Codec::Snappy, Codec::Gzip];

fn bench_compression_ratios(c: &mut Criterion) {
    let sizes = [64, 256, 1024, 4096]; // KB

    for size in sizes {
        let data = generate_log_data(size);

        let mut group = c.benchmark_group(format!("compress_{size}kb"));
        group.throughput(Throughput::Bytes(data.len() as u64));

        for codec in CODECS {
            let compression = Compression::new(codec);

            group.bench_with_input(BenchmarkId::new(codec.name(), size), &data, |b, data| {
                b.iter(|| compress_block(compression, black_box(data)));
            });
        }

        group.finish();
    }
}

fn bench_decompression(c: &mut Criterion) {
    let data = generate_log_data(1024); // 1MB

    // Pre-compress data
    let compressed: Vec<(Codec, Vec<u8>)> = CODECS
        .iter()
        .map(|&codec| {
            let compressed = compress_block(Compression::new(codec), &data).expect("compress");
            (codec, compressed)
        })
        .collect();

    let mut group = c.benchmark_group("decompress_1mb");

    for (codec, compressed_data) in &compressed {
        let compression = Compression::new(*codec);

        group.throughput(Throughput::Bytes(data.len() as u64));
        group.bench_with_input(
            BenchmarkId::new(codec.name(), "1mb"),
            compressed_data,
            |b, compressed| {
                b.iter(|| decompress_block(compression, black_box(compressed), data.len()));
            },
        );
    }

    group.finish();

    // nextest lists benches with `--list` and rejects any line that doesn't name one.
    if std::env::args().any(|a| a == "--list") {
        return;
    }
    println!("\nCompression ratios (1MB JSON log data):");
    for (codec, compressed_data) in &compressed {
        let ratio = data.len() as f64 / compressed_data.len() as f64;
        let percentage = (1.0 - compressed_data.len() as f64 / data.len() as f64) * 100.0;
        println!(
            "  {}: {} -> {} bytes ({:.1}x, {:.1}% reduction)",
            codec,
            data.len(),
            compressed_data.len(),
            ratio,
            percentage
        );
    }
}

criterion_group!(benches, bench_compression_ratios, bench_decompression);
criterion_main!(benches);
