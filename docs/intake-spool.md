<!--
  Project:      dfe-archiver
  File:         docs/intake-spool.md
  Purpose:      The disk spool that holds pushed records until they are archived
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# The intake spool

The intake spool keeps each record pushed over `grpc` on disk until the archive file holding it is complete, so a kill loses no record a push was answered for. It is off by default. `kafka` doesn't need it, because the topic holds the records.

With `grpc.spool.enabled: true` the listener writes each received batch to the spool, syncs it once and only then answers its pushes. A restart archives what is left. `pipeline_delivery_guarantee` reports `at_least_once_local`, because the answer proves a copy on this volume and not one in the store.

The spool is scalo's `Spool`, in `<buffer.spool_dir>/intake` unless `grpc.spool.path` names another directory. It drops blocks of records oldest first, each once all its records are archived, so one slow destination holds the blocks behind it.

- It lasts as long as its volume. An `emptyDir` survives a killed container and goes with the pod. A persistent volume claim survives the pod too.
- One archiver uses a spool at a time. A second on the same directory doesn't start.
- A kill can archive a record twice, when its file was complete and its block still queued.

## What happens on a restart, a full disk and a fault

- Blocks an earlier process left are archived beside new pushes, each copied to the end of the spool first. With no room for a copy the oldest block is archived alone, its files are completed at once and it is dropped, so a full disk empties itself.
- A complete staged file found at start is always uploaded. It can hold records the spool never had, from before the spool was turned on, and records the spool still has land twice.
- Past `grpc.spool.max_bytes`, or with less than `buffer.min_free_spool_bytes` free on the volume, a push is answered `Unavailable` and its sender keeps the records and tries again. The archiver stays ready, its `intake_spool` health component reads `Degraded`, and it takes pushes again by itself once uploads free space.
- One task owns the spool. If it ends by itself the archiver fails `/readyz` and exits non-zero, and the restart replays.

## Size the volume

The spool fills at the intake rate for as long as a file stays open and for as long as the store is down. It compresses with zstd at level 3.

```text
grpc.spool.max_bytes    >= records/s * bytes/record / ratio * (roll interval + outage), in seconds
buffer.staged_bytes_cap >= the same, at the archive codec's ratio
volume                  >= (max_bytes + staged_bytes_cap + quarantine_bytes_cap) / 0.9
```

At 2,000 records a second of 1 KB and a ratio of 8, a 300 s roll and an hour's outage need about 1 GB in each. The tenth left over is `buffer.min_free_spool_bytes`.

Unset, each cap is a share of the volume's declared size. [Buffers and writers](internals.md#buffers-and-writers) has the shares, and how to declare the size of a persistent volume claim.

## Archive what a damaged spool held

scalo moves a queue it can't read past into `corrupt-<time>` inside the spool's directory and starts an empty one. A block whose bytes don't decode goes to a file in `corrupt-blocks/`. Both can hold records whose senders were told they are safe. The archiver logs an error naming them, and `intake_spool_set_aside` counts them until they are removed.

To archive the records in a `corrupt-<time>` directory that has a `recv-metadata` file:

1. Move the directory out of the spool's directory, to a volume with room, and keep a copy.
2. Delete its lowest-numbered `.q` file, the one with the damage. The records in that file after the damaged point can't be read.
3. Run one archiver with `grpc.spool.path` set to that directory and the same `archive.destination`, until `intake_spool_bytes` reads 0.

A `corrupt-<time>` directory with one `.q` file and nothing else is the end of a file cut off at a damaged point, and nothing in it can be read back. A block that fails its checksum is dropped by scalo, and `intake_spool_missing_total` counts its records once the block after it is read.
