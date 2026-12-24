<!--
  Project:      dfe-archiver
  File:         docs/performance.md
  Purpose:      Instruction counts for the archiver's intake path
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Performance counts

The `instr` bench counts the instructions an operation of the archiver's intake path costs, on fixed fixtures and one quiet host. It also holds the Criterion benches. Every count table shares this provenance:

- CPU: x86_64, a 12th-generation Intel Core mobile CPU with performance and efficiency cores, the run pinned to one logical CPU on each of two performance cores, their SMT siblings idle. DFE's default nodes are arm64 and there is no arm64 bench host, so there are no arm64 counts.
- Host for the current rows: none. No quiet-host `table` run has counted these arms yet, so the tables carry no counts.
- Build: the `bench` profile, which is the release profile's opt-level 3 and one codegen unit with thin LTO and unwinding panics. The shipped release build adds fat LTO, PGO and BOLT and aborts on panic, so a count here is not the shipped binary's.
- Allocator: jemalloc, as the release build links it.
- Runner: Gungraun and `gungraun-runner` at the version `Cargo.lock` resolves, recorded with each row.
- Backend and event: Gungraun's perf backend in direct mode, counting `instructions:u`. That is every userspace instruction any thread of the process runs between the start and the end of an arm's iterations.

## Running the instruction counts

The bench is the `instr` target of `crates/dfe-archiver-bench`, a member the shipped build never builds. On the quiet bench mule, in this order:

1. Take the lease, `hyperi-ai coord lease take bench-<mule> --mode exclusive`, and read `hyperi-ai coord lease show`.
2. Check the 1-minute load average is under 0.1.
3. Build unpinned: `cargo bench -p dfe-archiver-bench --bench instr --no-run`.
4. Pick one logical CPU on each of two physical performance cores (`/sys/devices/cpu_core/cpus`, cores from the `lscpu -e` CORE column) and leave their SMT siblings idle.
5. Warm both together for 45 s, one `taskset -c <cpu> timeout 45 sh -c 'while :; do :; done'` on each.
6. Run pinned to both, with `perf` on `PATH` and the `gungraun-runner` `Cargo.lock` resolves (`hyperi-ci bench install-runner`).
7. Read `hyperi-ai herd top <mule>` each minute of the run and `coord lease show` after it, then release the lease.

Steps 2 to 6 can go as one `hyperi-ai remote run --bench --host <mule> -- <cmd>` job. The `bench:` block in `.hyperi-ci.yaml` names the target for the `hyperi-ci bench` verbs. `hyperi-ci bench table --before <rev> --after <rev> --build-only --out <dir>` builds both revisions into one bundle, `--wait-load <dir> --cpus <a>,<b>` waits for a quiet host and warms the CPUs, and `--reuse <dir> --cpus <a>,<b>` reads both sides in three ABBA blocks and writes `table.tsv`. A repo with no baseline adds `--first-baseline` to the build and the read. Without the verbs:

```bash
taskset -c <a>,<b> cargo bench -p dfe-archiver-bench --bench instr -- --default-tool=perf --nocapture
```

perf's `cpu_core` and `cpu_atom` lines are summed. The harness is `bench-harness`, a dev-dependency on bench-harness-rs at the rev `crates/dfe-archiver-bench/Cargo.toml` pins. Fixtures come from `BENCH_FIXTURES`, else `corpus` beside the executable, else `crates/dfe-archiver-bench/benches/instr/fixtures` when cargo started the bench.

Each arm's setup warms one step. The arm's digest, the bytes of one step, is committed in its workload's `ARMS` table because the harness reads it before any fixture is open. A unit test holds each digest to the fixtures, so a fixture change fails `cargo nextest run -p dfe-archiver-bench` with the new value. Teardown checks the count is N x B, the bytes the steps made and the thread set, then appends one `BENCH_ROW` JSON line, record `observed`, to the file `BENCH_ROWS_FILE` names. The row's `cpus` has the pinned CPUs, their SMT siblings and their `/proc/stat` ticks across the counted run.

With `BENCH_ROWS_FILE` set, a run whose CPU mask the harness can't narrow to one logical CPU a performance core stops in setup. With it unset, the checks still run, no row is written and stderr says so. The run writes an `inventory` row an arm to `instr-inventory.jsonl` in Gungraun's home, `target/gungraun` under cargo. Rows the bench host counts under a confirmed lease go in [performance.tsv](performance.tsv), one row an arm a revision. The fixtures and how their expected files are made are in [the fixtures README](../crates/dfe-archiver-bench/benches/instr/fixtures/README.md).

## Techniques

Techniques that won on a W bench, carried to the rest of the code. None yet: a row needs a conclusive win against a baseline.

| Technique | What it does | Where it won | Gain | Code it needs |
|---|---|---|---|---|

## Tried and lost

None yet.

| Technique | Where | What it cost |
|---|---|---|

## Workloads

W1 is one poll of B = 100 JSON audit messages on the topic `events`, cycled from 8 events (`benches/instr/fixtures/w1/events.ndjson`), taken one stage further by each arm in the order the archiver runs them. The router runs on expression mode over `_org_id` and `event_type`.

<!-- doclint-disable-start DOC-TABLE-1 -->

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint | Standing | Cold | Runs |
|---|---|---|---:|---:|---|---|---|---|---|---|---|---|
| `control_copy_batch_b100` | A copy of each payload, the drift check no archiver change touches | control | 10,000 | 100 | batch | - | - | - | - | - | no | - |
| `route_batch_b100` | The message as the transport hands it, and its destination read from the record's fields | expression | 10,000 | 100 | batch | - | - | - | - | - | no | - |
| `buffer_batch_b100` | Each message pushed into the buffer under its destination, then the buffer flushed into staged batches | expression, buffered | 10,000 | 100 | batch | - | - | - | - | - | no | - |

<!-- doclint-disable-end -->

The arms run on one thread with no runtime. Outside every arm: the Kafka consume and commit, the parallel route fan-out of the polled batch, the writer, its compression and the storage.

W1 path files: `crates/core/src/routing/mod.rs`, `crates/core/src/types.rs` and `crates/core/src/buffer/tiered.rs`.

W2 is one staged block of B = 1,000 newline-joined records from the same events, compressed as the writer compresses it. The codec arms don't nest, so they are A/B against one another.

<!-- doclint-disable-start DOC-TABLE-1 -->

| Arm | Adds | Path | N | B | Unit | Instructions a batch | CPU time | Revision | Fixture fingerprint | Standing | Cold | Runs |
|---|---|---|---:|---:|---|---|---|---|---|---|---|---|
| `control_copy_block_b1000` | A copy of the block, the drift check no archiver change touches | control | 100 | 1,000 | batch | - | - | - | - | - | no | - |
| `zstd3_block_b1000` | zstd at level 3 | zstd | 100 | 1,000 | batch | - | - | - | - | - | no | - |
| `lz4_block_b1000` | lz4 | lz4 | 100 | 1,000 | batch | - | - | - | - | - | no | - |
| `snappy_block_b1000` | snappy | snappy | 100 | 1,000 | batch | - | - | - | - | - | no | - |
| `gzip6_block_b1000` | gzip at level 6 | gzip | 100 | 1,000 | batch | - | - | - | - | - | no | - |

<!-- doclint-disable-end -->

Each arm's count is the codec's `compress` call on the block, which the writer runs on a blocking thread. Outside every arm: that thread's hand-off, the append to storage and the upload.

W2 path files: `crates/core/src/compression/mod.rs`.

## Criterion benches

The `throughput` and `compression` benches in `crates/archiver` time, not count, the compressors over a block and the router over 1,000 messages:

```bash
cargo bench -p dfe-archiver --bench throughput
cargo bench -p dfe-archiver --bench compression
```
