<!--
  Project:      dfe-archiver
  File:         docs/archiving.md
  Purpose:      Operator guide to archiving: what is written, where, how long it stays and how to restore
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Archiving

The archiver keeps a compressed copy of every record it receives, in files you can read with standard tools. This page is for the person running it. The design behind it is [internals.md](internals.md), and what can drop or repeat a record is [delivery.md](delivery.md).

It writes one JSON record per line, then a newline. A record that arrived over several lines goes on one: each line break between its parts becomes a space, and nothing else in it changes. A payload that isn't valid JSON is written as it arrived, so one that holds a newline spans two lines. The archiver keeps no Kafka key, offset or timestamp. Lines are compressed, `zstd` unless `compression.codec` says otherwise:

| Codec | File ends in |
|---|---|
| `zstd` (default) | `.jsonl.zst` |
| `lz4` | `.jsonl.lz4` |
| `snappy` | `.jsonl.sz` |
| `gzip` | `.jsonl.gz` |
| `none` | `.jsonl` |

`compression.codec: none` writes uncompressed files. `archive.file_extension` replaces the `jsonl` in the name.

Each flush appends one complete frame, so a file is a standard concatenated stream. `zstd -dc`, `lz4 -dc` or `gzip -dc` reads it whole.

A file closes when it reaches `archive.roll_size_bytes` compressed (1 GiB) or `archive.roll_interval_secs` old. Unset, the interval is 300 seconds when offsets are held and on `grpc`, otherwise 3600. Expect many small files on a quiet destination and few large ones on a busy one.

## Where it goes

`archive.destination` takes `file:///path`, `s3://bucket/prefix`, `minio://bucket/prefix`, `gs://bucket/prefix` or `az://container/prefix`.

Under it, a key is the routed destination, then the `archive.path_template` expansion, then `-<seq>-<writer id>` and the extension:

```text
s3://acme-archive/archives/events/acme/2026/10/29/03-0001-9c41d2e07b3a5f68.jsonl.zst
```

The routed part is the Kafka topic then the routing fields (`events/acme`). By default the field is `_org_id`. On `grpc` the topic is the push's routing key, which dfe-receiver leaves unset, so the key starts at the fields, `_source` then `_org_id` by default. A value is encoded before it becomes a path segment, so `a/b` is written `a=2Fb`. A record with no value for a field goes under `default`.

An object-store file is staged under `buffer.spool_dir/uploads` and uploaded whole once it closes. Nothing is visible in the bucket until then.

In a DFE deployment, dfe-infra's values set `DFE_ARCHIVER_DESTINATION` from `archive.localPath` alone, as a `file://` path, and mount an `emptyDir` there, so files on that path last as long as the pod and no longer. With no local path the variable is empty, the archiver reads it as unset, and the `archive.destination` in its config file stands. The values set an object store's `s3.endpoint` and `s3.bucket`. Store credentials come from the optional `dfe-archiver-s3` Secret, or from the store SDK's credential chain where the Secret doesn't exist.

The archiver never deletes an archived file, so retention belongs to the store. Set a lifecycle rule on the bucket or container, or clean the directory yourself on a `file://` path. Add a rule for incomplete multipart uploads as well. A failed attempt aborts its upload, and an abort that itself fails leaves parts behind until that rule removes them.

## Restore

There is no restore command. A file is the records, so you decompress it and put the records back where they came from.

1. List the keys for the destination and window you need, for example `aws s3 ls --recursive s3://acme-archive/archives/events/acme/2026/10/29/`.
2. Fetch the files and decompress them: `zstd -dc 03-0001-9c41d2e07b3a5f68.jsonl.zst > records.jsonl`.
3. On `kafka` the first part of the key is the topic. Produce the lines back to it, for example `kcat -P -b kafka:9092 -t events -l records.jsonl`. They then take the normal path. On `grpc` the key holds no topic, so send the records through the receiver again.

`kcat -l` sends each line as a message of its own, so a restore relies on every record being one line. An older archive can hold records that span lines. Join those first with `jq -c . records.jsonl > joined.jsonl` (jq 1.7 or later, which keeps long numbers whole) and send `joined.jsonl`. Leave out any payload jq stops at.

Check two things first:

- On `kafka` with acknowledgements on, the archive is at-least-once. A record can appear in two files after a rebalance or a restart, so a replay can write it twice.
- On `grpc` with `grpc.spool.enabled` the archive is at-least-once from the moment a push is answered, for as long as the spool's volume lasts. A kill can write a record twice. With no DLQ, a record nested too deep to route is under its topic or `default`, not under its fields.
- On `grpc` with the spool off the archive is at-most-once. A kill loses what the queue and the buffers held. An open file on a `file://` destination keeps what was written to it, and on an object store the unfinished staged file is moved to quarantine, never uploaded.

Which one applies depends on the deployment profile. In DFE, the slim and mesh profiles run the archiver on `grpc` with the DLQ off. Slim turns the spool on. Mesh runs several archivers with it off, so its archive is at-most-once. The single and scale profiles run it on `kafka`.
