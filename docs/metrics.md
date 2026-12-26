<!--
  Project:      dfe-archiver
  File:         docs/metrics.md
  Purpose:      Reference for the metrics the archiver records itself
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Metrics reference

The metrics listener, `0.0.0.0:9090` by default, serves `/metrics`, `/livez`, `/readyz` and `/scaling/pressure`. Names are bare unless `metrics.namespace` sets a prefix, and none is set by default. `dfe-archiver metrics-manifest` prints every series with its type, labels and description, scalo's runtime, transport and spool series included. The tables below are the series the archiver records itself.

## Counters

Every counter starts at 0 with the process. `archive_errors_total` leaves out a close that fails when every file closes, at shutdown or as the intake spool replays on a full disk. Each one is logged.

| Metric | What it counts |
|---|---|
| `messages_received_total` | Records received from the transport |
| `messages_written_total` | Records written to open files, before the store confirms |
| `messages_archived_total` | Records in archive files the store confirmed |
| `messages_dlq_total` | Records the DLQ confirmed it holds |
| `messages_dropped_total{reason}` | Records dropped for good, by reason |
| `bytes_written_total` | Uncompressed bytes written into archive files |
| `bytes_compressed_total` | Compressed bytes written into archive files |
| `files_created_total` | Archive files opened |
| `files_closed_total` | Archive files closed, by a roll, an eviction or shutdown |
| `archive_roll_total{trigger}` | Files rolled, by `size` or `age` |
| `writer_evictions_total` | Writers closed because `archive.max_writers` was reached |
| `hot_buffer_evictions_total` | Hot buffers flushed early to free a slot for a new one |
| `flush_operations_total` | Batches written into archive files |
| `archive_errors_total` | Failed write, close and upload attempts |
| `kafka_commit_errors_total` | Offset releases the transport failed |
| `routing_errors_total` | Records routing could not read, archived under their topic |
| `routing_fallback_total{field}` | Expression-routing fields a record lacked, by field path |
| `staged_files_recovered_total` | Complete staged files from a previous process, at startup |
| `staged_files_quarantined_total{reason}` | Staged files moved to quarantine, by reason |
| `staged_files_removed_total{reason}` | Staged files removed at startup, by reason |
| `intake_spool_replayed_total` | Records an earlier process left there, replayed by this one |
| `intake_spool_refused_total` | Pushed records the intake spool could not keep |
| `intake_spool_missing_total` | Records known missing from the spool, a lower bound |

## Reason labels

- `messages_dropped_total`: `refused` (the store or the codec, with the DLQ off), `dlq_too_large`, `too_deep` (with the DLQ and the intake spool off) or `unreplayable` (written nowhere, on `grpc` with the intake spool off or with acknowledgements off).
- `staged_files_quarantined_total`: `unreadable`, `incomplete`, `corrupt` or `no_store`.
- `staged_files_removed_total`: `replayed` or `quarantine_full`.

## Gauges

`kafka_lag` isn't inflated by the commit an open file holds. The `intake_spool_*` series are set with `grpc.spool.enabled` alone, and a held record there is one handed on whose archive file isn't complete. Records an earlier process left and this one hasn't replayed show in `intake_spool_backlog_bytes`. The buffer, upload, scaling and rate gauges are set after each batch and about once a second without one. While a failed local write is retried, the retry loop sets them, at most about 5 s apart. A `grpc.recv_timeout_ms` above 1000 slows an idle listener to the shorter of that timeout and `buffer.flush_age_secs`.

| Metric | What it holds |
|---|---|
| `kafka_lag` | Records past this pod's read position, all partitions |
| `pipeline_delivery_guarantee{guarantee,reason}` | 1 for the delivery guarantee in force |
| `hot_buffers_active` | Hot buffers, at most 64, empty ones included |
| `hot_buffers_bytes` | Bytes in the hot buffers |
| `buffer_bytes` | The same value as `hot_buffers_bytes` |
| `buffer_records` | Records in the hot buffers |
| `unique_destinations` | Archive writers open, one per destination |
| `uploads_pending` | Staged files the store hasn't confirmed |
| `staged_bytes` | Bytes staged and not yet uploaded |
| `intake_spool_bytes` | Bytes the intake spool holds on disk |
| `intake_spool_backlog_bytes` | The part of those bytes not yet replayed |
| `intake_spool_records` | Held records handed on from the intake spool |
| `intake_spool_oldest_seconds` | Age of the oldest block not archived, backlog included |
| `intake_spool_set_aside` | Damaged parts set aside and still on the volume |
| `compression_ratio` | Compressed over uncompressed bytes of the last batch written |
| `events_per_second` | Records received per second, 0 when none arrive |
| `pipeline_last_batch_timestamp_seconds` | Unix time of the last batch processed |

## Histograms

A batch is one buffer flush. A file holds many.

| Metric | What it measures |
|---|---|
| `batch_size_bytes` | Uncompressed size of each batch written |
| `flush_duration_seconds` | Time to write a batch into its file, retries included |
| `compression_duration_seconds` | Time to compress a batch |
| `archive_file_size_bytes` | Compressed size of each file closed |

## Shared scalo series

The archiver also feeds these series, which other scalo services share:

- Records: `records_received_total`, `records_delivered_total`, `records_processed_total`, `records_dlq_total` and `records_error_total`.
- Sink, by `backend`: `sink_duration_seconds` and `sink_errors_total`.
- Buffer: `buffer_flush_total`, `buffer_flush_duration_seconds` and `buffer_flush_trigger_total{trigger}`.
- Consumer: `consumer_poll_duration_seconds` and `offsets_committed_total`.
- Memory: `memory_used_bytes` and `memory_limit_bytes`.
- Transport, by `transport`: `transport_send_duration_seconds` (`storage`) and `transport_send_errors_total` (`http`), both on writes to the archive.
- State: `pipeline_ready`, `scaling_circuit_open` and `scaling_memory_pressure`.
