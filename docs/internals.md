<!--
  Project:      dfe-archiver
  File:         docs/internals.md
  Purpose:      How the pipeline moves a record from the transport into a file
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# How the archiver works

A record arrives on Kafka or the scalo Push listener, is routed to a destination, buffered in memory, compressed into that destination's open file, and released once the file is durable. Routing, compression and the storage backends are in [storage.md](storage.md). Delivery is in [delivery.md](delivery.md), every key in [configuration.md](configuration.md), every metric in [metrics.md](metrics.md). The parts, and why they are built this way, are in [architecture.md](architecture.md), and the crates in [CONTRIBUTING.md](../CONTRIBUTING.md#where-things-live).

## The pipeline

Each step is a part in [architecture.md](architecture.md) Figure 2. Here is where each lives in the code.

- Receive (`crates/io/src/transport.rs`) takes up to `kafka.batch_size` records a call, 10,000 by default. With the intake spool on, it takes one received batch of up to `grpc.recv_buffer_size` records, written as one or more blocks, or one block when replaying.
- Route (`crates/core/src/routing/`) picks each record's destination ([Routing](storage.md#routing)).
- Buffer (`crates/core/src/buffer/`) holds records in memory per destination ([Buffers and writers](#buffers-and-writers)).
- Write (`crates/core/src/archive/`, `crates/core/src/compression.rs`) compresses each flush into the open file and rolls it.
- Delivery (`crates/archiver/src/archiver.rs`, `crates/io/src/storage.rs`) syncs a local file or uploads a staged one, then releases its records ([delivery.md](delivery.md)).

## Two transports, one pipeline

`transport` picks how records arrive, and nothing after the receive knows which one delivered them.

| `transport` | How records arrive | Release point |
|---|---|---|
| `kafka` | a consumer group over the topics | the offset commit, once the record's file completes |
| `grpc` | the scalo Push listener, from the previous stage | the drop from the disk spool, or none with the spool off |

On `kafka` an empty `kafka.topics` turns on discovery, re-read every `kafka.topic_refresh_secs`, so a source added later is archived without a restart. It takes every topic `kafka.topic_exclude` keeps, by default all but Kafka's internal and `_dlq` topics, narrowed by `kafka.topic_include` when set. It never takes a `dfe_*_bookmarks` topic, where a DFE app keeps its own state, whatever `kafka.topic_exclude` says. Where a source has both `<name>_land` and `<name>_load`, it keeps `_land`, the record as it arrived, where dfe-loader keeps `_load`.

`grpc` lets a deployment with no broker still archive. The previous stage pushes each record to the listener on `grpc.listen`, by default `0.0.0.0:6000`, the contract's push port. A record is released when its file completes, long after any sender's deadline, so no push can wait for that. With `grpc.spool.enabled` a push is answered once its records are on disk in the [intake spool](intake-spool.md), and `pipeline_delivery_guarantee` reports `at_least_once_local`. With it off, the default, a push is answered once its records are queued in memory. The archive copy is then at-most-once, and the guarantee reads `best_effort` with reason `sink_cannot_confirm`, or `acks_disabled` under `grpc.acknowledgements.enabled: false`. There is no broker to dead-letter to, so the DLQ is off.

`grpc.listen_tls` serves the listener over TLS. It is scalo's server `tls` section, with `profile`, `cert_file`, `key_file`, `ca_files` and `client_auth` (scalo-rs `docs/api/tls.md`). Unset, the listener serves plaintext, which production (`APP_ENV=production`) refuses off loopback unless `grpc.allow_insecure_transport` is `true`.

The binary compiles in scalo's `transport-kafka` and `transport-grpc` alone, and `validate_config` rejects any other `transport`.

### Idle until configured

An archiver with no `archive.destination` starts anyway. It stays Ready, serves `/livez`, `/readyz` and `/metrics`, opens no broker connection, binds no listener, logs the reason once, reports the `work_config` health component `Degraded` and holds `pipeline_idle` at 1. A change to the `--config` file, or a SIGHUP, reloads the config, and one that names a destination starts the pipeline with no restart. The gate is scalo's (`scalo::lifecycle`), and the predicate is `Config::idle_reason`.

Startup rejects a structural fault, destination or not: an unknown transport, `grpc` with no listen address, `kafka` with no brokers, `grpc.spool` on with `grpc.acknowledgements` off or no free space kept, or a codec or routing mode that doesn't exist.

## Buffers and writers

Each destination gets a hot buffer in memory and an archive writer with one open file. Nothing spills to disk ahead of the writers but the intake spool's copy on `grpc`.

- At most 64 destinations buffer at once. A record for another first flushes the buffer that has gone longest without one, counted in `hot_buffer_evictions_total`.
- A buffer flushes at `buffer.flush_bytes` plus one record, at `buffer.flush_records`, or once its first record is `buffer.flush_age_secs` old.
- Age is checked as records arrive and by a timer that fires every `buffer.flush_age_secs`, so with no other traffic a record can wait close to twice that.
- All buffers together hold at most a quarter of the memory guard's limit. Past it the largest flush first, so `flush_bytes` is a ceiling per destination, never multiplied by the destination count.
- A buffer allocates nothing until a record arrives and hands its memory to the batch it flushes. The cap counts each record and the 48 bytes kept beside it, and a growing buffer's allocation can run to twice that.
- jemalloc hands freed memory back to the kernel about a second after a burst ends, with no traffic needed. `_RJEM_MALLOC_CONF` on the container overrides the built-in setting.
- Past `archive.max_writers` writers, the one that has gone longest without a write closes first and its file completes as on a roll (`writer_evictions_total`). The write that needed its place waits for that.
- A writer hands its data to the compressor at each flush, so an idle writer holds no buffer.

| Key | Default | What it sets |
|---|---|---|
| `buffer.flush_bytes` | 1 MiB | Size at which a destination's buffer flushes into its file |
| `buffer.flush_records` | 100,000 | Record count at which a buffer flushes, whatever its size |
| `buffer.flush_age_secs` | 60 | Age of the first record at which a buffer flushes |
| `buffer.writer_parallelism` | 2 | Object-store uploads at once, up to four parts each |
| `buffer.spool_dir` | `/var/spool/dfe/archiver` | Parent of the staging directory, `uploads/` |
| `buffer.staged_bytes_cap` | 8/9 of the spool budget | Disk staged files take before intake pauses, above 0 |
| `buffer.min_free_spool_bytes` | 1/9 of the spool budget | Free bytes needed at startup |
| `buffer.quarantine_bytes_cap` | 1/9 of the spool budget | Disk the quarantine directory may take |
| `grpc.spool.max_bytes` | 5/9 of the spool budget | Bytes the intake spool may hold, when it is on |
| `grpc.spool.min_free_bytes` | As `buffer`'s, or 1/9 of its own volume's budget | Free bytes below which the intake spool refuses pushes |
| `archive.max_writers` | 1024 | Archive writers open at once, closing ones included |
| `archive.max_concurrent_writes` | 64 | Batches written at once, and files closed at once |

Each write compresses one flush in memory, so lower `archive.max_concurrent_writes` under a small memory limit. It bounds closes at shutdown and as the intake spool replays on a full disk. Each upload part is `archive.multipart_chunk_size`. `buffer.min_free_spool_bytes` is checked at startup when nothing is left to upload or archive. The 64-buffer count and the quarter share are fixed.

The spool budget is 90% of the size limit declared for the spool volume, which the chart passes in `SCALO_WRITABLE_PATH_LIMITS` for each `emptyDir` with a `sizeLimit`. So the three caps are 80%, 10% and 10% of that limit, 8, 1 and 1 GiB on the contract's 10Gi volume, and a larger volume raises all three. With no limit declared, as in docker or on a bare host, they are 8, 1 and 1 GiB. A key that is set wins. With `grpc.spool.enabled` the 80% is split, 50% to the intake spool and 30% to staged files. The chart declares no limit for a persistent volume claim, so give the pod `SCALO_WRITABLE_PATH_LIMITS` as `<path>=<size>` there, or set the caps.

## Files roll by compressed size or age

A file closes when its compressed size reaches `archive.roll_size_bytes` (1 GiB) or its age reaches the roll interval, and `archive_roll_total{trigger}` counts each by `size` or `age`. Size counts compressed bytes in the file, never inbound or buffered bytes. A timer closes an aged file even when nothing arrives, and opens no empty successor. [A pause that open files hold](delivery.md#holding-costs-memory) closes them early, counted under neither trigger. A file no block reached, as after a failed first write, is removed and never uploaded.

The roll interval is `archive.roll_interval_secs`. Unset, it is 300 s when offsets are held (`kafka` with acknowledgements on) or on `grpc`, otherwise 3600 s, because held offsets cost memory ([delivery.md](delivery.md#holding-costs-memory)).

A file's key is the routed destination, then `archive.path_template` expanded, then `-<seq>-<writer id>`, then `archive.file_extension` (`jsonl`) and the codec's extension:

```text
events/acme/2026/10/29/03-0001-9c41d2e07b3a5f68.jsonl.zst
```

```yaml
archive:
  path_template: "{year}/{month}/{day}/{hour}"
```

The template has no topic placeholder, because the routed destination starts with the topic. It takes `{year}`, `{month}`, `{day}`, `{hour}` and `{minute}` in UTC, `{timestamp}` as Unix seconds and `{seq}`, the file's number in its writer, padded to four digits. The number runs on from one window to the next, so a clock set back never repeats a key. Validation rejects any other `{...}` token rather than let it reach the key as literal braces, and a layout with no room for `routing.default_segment` in every folder.

The writer id is 16 hex digits no other writer shares. A staged file is never checked against the store, so without it two replicas, or a writer reopened after an eviction, could pick one key and the later upload would replace the earlier object.

## Scaling

The deployment contract's ScaledObject scales on CPU alone and declares no raw Kafka lag trigger. dfe-infra adds the `scaling_pressure` trigger in the profiles that want it, and every app's triggers are on the engine's [KEDA scaling page](https://github.com/hyperi-io/dfe-engine/blob/main/docs/deployment/keda-scaling.md).

`scaling_pressure` is scalo's weighted composite of the three terms `scaling_components()` registers in `crates/archiver/src/lib.rs`, served at `/scaling/pressure`. `kafka_lag` is the consumer's position lag, records past its read position, because the committed-offset lag grows by up to a roll interval of intake as long as open files hold their commit. On `grpc` nothing sets it, so it stays at zero.

`buffer_depth` is the largest of three counts, each over [its cap](delivery.md#holding-costs-memory): the records whose offsets this pod holds, the staged bytes and the waiting uploads. Any one of them pauses intake. It gives all 30 points at `self_regulation.pause_above` of a cap, 0.8 by default. On `grpc` with the intake spool off, or with `kafka.acknowledgements.enabled: false`, the pod holds no offsets. A `file://` destination stages and uploads nothing.

`memory` is the guard's pressure ratio. An open sink circuit zeroes the composite. scalo's memory gate (`scaling.memory_gate_threshold`) sets the composite to 100 once the guard holds that share of its limit.
