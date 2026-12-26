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
- With no DLQ, a record nested too deep to route is archived under its topic, or under `routing.default_segment` when it was pushed with none, and `routing_errors_total` counts it.

## What happens on a restart, a full disk and a fault

- Blocks an earlier process left are archived beside new pushes, each copied to the end of the spool first. Where a copy would take the free space an archive file needs, or can't be written, the oldest block is archived alone, its files are completed at once and it is dropped. A nearly full disk empties itself that way.
- A complete staged file found at start is always uploaded, so records the spool still has land twice. An incomplete one is removed when the spool still has its records.
- Past `grpc.spool.max_bytes`, or with less than `grpc.spool.min_free_bytes` free on its volume, a push is answered `Unavailable` and its sender keeps the records and tries again. Parts set aside as damaged count towards the cap. The archiver stays ready, its `intake_spool` health component reads `Degraded`, and it takes pushes again by itself once there is room and a write lands.
- A front block that can't be read turns `intake_spool` `Degraded` too, and is read again after 1 s, doubling to 30 s.
- One thread owns the spool. If it ends by itself the archiver fails `/readyz` and exits non-zero, and the restart replays.

## Size the volume

The spool fills at the intake rate for as long as a file stays open and for as long as the store is down. It compresses with zstd at level 3. Here `seconds` is the roll interval plus the longest outage to ride out:

```text
grpc.spool.max_bytes    >= records/s * bytes/record / ratio * seconds
buffer.staged_bytes_cap >= the same at the archive codec's ratio, / 0.8
memory limit            >= records/s * seconds * 32 bytes * 4 / 0.8 / 0.85
volume                  >= (max_bytes + staged_bytes_cap + quarantine_bytes_cap) / 0.9
```

Memory is often the tightest. Each record waiting costs 32 bytes in the quarter of the archiver's memory kept for them, and it uses 85% of the limit. Intake pauses at a `self_regulation.pause_above` share, 80% by default, of that quarter and of the staged cap.

At 2,000 records a second of 1 KB, a ratio of 8, a 300 s roll and an hour's outage, that is 1 GB for the spool, 1.2 GB staged and 1.5 GB of memory.

Unset, each cap is a share of the volume's declared size ([the shares](internals.md#buffers-and-writers)). A persistent volume claim has to have its size declared for that. The free space kept is `grpc.spool.min_free_bytes`, and an archiver whose spool volume is smaller than it doesn't start.

## Turn it off or move it

Empty the spool before `grpc.spool.enabled`, `grpc.spool.path` or `transport` changes: stop the senders, and wait until `intake_spool_bytes` and `uploads_pending` read 0.

An archiver that finds records in a spool directory its config doesn't use starts, and logs an error naming the directory at every start until they are gone. It looks in `<buffer.spool_dir>/intake`, in `grpc.spool.path`, and in each other directory it has used, listed in `<buffer.spool_dir>/intake-paths`.

To archive what is there, change the config back until the spool is empty, or run a second archiver on the directory beside the first:

- `transport: grpc`, `grpc.spool.enabled: true`, `grpc.spool.path` set to the directory, and the same `archive.destination`.
- A `buffer.spool_dir` of its own, empty. In the first archiver's it would take that one's open files for ones left behind.
- A `grpc.listen` address no sender uses, such as `127.0.0.1:6001`.

Stop it once `intake_spool_bytes`, `uploads_pending` and `intake_spool_set_aside` all read 0. If the last doesn't, the directory held more damage, and what was set aside needs the steps below.

## Archive what a damaged spool held

scalo moves a queue it can't read past into `corrupt-<time>` inside the spool's directory and starts an empty one. A block whose bytes don't decode goes to a file in `corrupt-blocks/`. Both can hold records whose senders were told they are safe. The archiver logs an error naming them, and `intake_spool_set_aside` counts them until they are removed.

To archive the records in a `corrupt-<time>` directory that has a `recv-metadata` file:

1. Move the directory out of the spool's directory, to a volume with room, and keep a copy.
2. Find why it was moved, in scalo's warning at that time. For a damaged entry header, delete the lowest-numbered `.q` file, the one with the damage: the records in it after that point can't be read. For a queue that failed to open, keep every numbered `.q` file and remove what isn't one.
3. Run a second archiver on the directory, as [above](#turn-it-off-or-move-it).

A `corrupt-<time>` directory with one `.q` file and nothing else is the end of a file cut off at a damaged point, and nothing in it can be read back.

No tool reads a file in `corrupt-blocks/`. It is one block, uncompressed: a 32-byte stamp, then each record as a 16-byte header, its key and its payload as pushed. Push the payloads again by hand, then remove the file.

scalo drops a block that fails its checksum and counts it in `spool_damaged_entries_total`, the series to alert on. `intake_spool_missing_total` counts the records it held where the blocks either side show the gap, so it is a lower bound and can read 0.
