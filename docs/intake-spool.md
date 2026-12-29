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
- A spool directory belongs to one `buffer.spool_dir`: never pair it with another while it holds records.
- A kill can archive a record twice, when its file was complete and its block still queued.
- With no DLQ, a record nested too deep to route is archived under its topic, or under `routing.default_segment` when it was pushed with none, and `routing_errors_total` counts it.

## What happens on a restart, a full disk and a fault

- Blocks an earlier process left are archived beside new pushes, each copied to the end of the spool first. Where a copy would take the free space an archive file needs, or can't be written, the oldest block is archived alone, its files are completed at once and it is dropped. A nearly full disk empties itself that way.
- A complete staged file found at start is always uploaded, so records the spool still has land twice. An incomplete one is kept, and counts towards `buffer.staged_bytes_cap`, until the spool has replayed. It is removed if every block was there, and moved to `<buffer.spool_dir>/uploads/quarantine` if any was damaged, cut off or missing.
- A staged file a full quarantine can't take stays in `<buffer.spool_dir>/uploads`, outside `buffer.staged_bytes_cap`. It is logged and counted in `staged_files_quarantine_full_total`, and each start tries the move again. Copy the quarantined files somewhere else to make room.
- Past `grpc.spool.max_bytes`, or with less than `grpc.spool.min_free_bytes` free on its volume, a push is answered `Unavailable` and its sender keeps the records and tries again. Parts set aside as damaged count towards the cap. The archiver stays ready, its `intake_spool` health component reads `Degraded`, and it takes pushes again by itself once there is room and a write lands.
- A front block that can't be read turns `intake_spool` `Degraded` too, and is read again after 1 s, doubling to 30 s.
- One thread owns the spool. If it ends by itself the archiver fails `/readyz` and exits non-zero, and the restart replays.

## Size the volume

The spool fills at the intake rate for as long as a file stays open and for as long as the store is down. It compresses with zstd at level 3. Here `seconds` is the roll interval plus the longest outage to ride out:

```text
grpc.spool.max_bytes    >= records/s * bytes/record / ratio * seconds
buffer.staged_bytes_cap >= the same at the archive codec's ratio, / 0.8
memory limit            >= records/s * seconds * 32 bytes * 4 / 0.8 / 0.85
volume                  >= (max_bytes + staged_bytes_cap + quarantine_bytes_cap + min_free_bytes) / 0.9
```

Memory is often the tightest. Each record waiting costs 32 bytes in the quarter of the archiver's memory kept for them, and it uses 85% of the limit. Intake pauses at a `self_regulation.pause_above` share, 80% by default, of that quarter and of the staged cap.

At 2,000 records a second of 1 KB, a ratio of 8, a 300 s roll and an hour's outage, that is 1 GB for the spool, 1.2 GB staged and 1.5 GB of memory.

Unset, each cap is a share of the volume's declared size ([the shares](internals.md#buffers-and-writers)). A persistent volume claim has to have its size declared for that. The free space kept is `grpc.spool.min_free_bytes`, and an archiver whose spool volume is smaller than it doesn't start.

## Turn it off or move it

Empty the spool before `grpc.spool.enabled`, `grpc.spool.path`, `buffer.spool_dir` or `transport` changes: stop the senders, and wait until `intake_spool_bytes` and `uploads_pending` read 0.

An archiver that finds records in a spool directory its config doesn't use starts, and logs an error naming the directory at every start until they are gone. It looks in `<buffer.spool_dir>/intake`, in `grpc.spool.path`, and in each other directory it has used, listed in `<buffer.spool_dir>/intake-paths`. A listed directory with no queue in it is named at every start too, in case its volume isn't mounted. Take its line out once it is gone for good. The list doesn't follow a change of `buffer.spool_dir`, so nothing names a spool left under the old one.

To archive what is there, change the config back until the spool is empty, or run a second archiver on the directory beside the first:

- `transport: grpc`, `grpc.spool.enabled: true`, `grpc.spool.path` set to the directory, and the same `archive.destination`.
- A `buffer.spool_dir` of its own, empty. In the first archiver's it would take that one's open files for ones left behind.
- A `grpc.listen` address no sender uses, such as `127.0.0.1:6001`.

Stop it once `intake_spool_bytes`, `uploads_pending`, `intake_spool_set_aside` and `intake_spool_cut_tails` all read 0. If either of the last two doesn't, part of it was [damaged](#when-part-of-the-spool-is-damaged).

## When part of the spool is damaged

A part that can't be read is kept and skipped, and replay goes on behind it. It can hold records whose senders were told they are safe. The archiver logs an error naming the file, and `intake_spool_set_aside`, the gauge to alert on, counts it until it is removed.

Each is kept in a directory of its own inside the spool's:

| Damage | Kept | What is skipped |
|---|---|---|
| A block fails its checksum | `corrupt-<time>/<n>-<offset>.entry` | That block |
| The disk can't read a block | `corrupt-<time>/<n>.q` | That block |
| A block's length, or a segment's end | `corrupt-<time>/<n>.q` | The rest of its segment |
| A block doesn't decode | `corrupt-blocks/<hash>-<bytes>.block` | That block |

- A damaged length hides where the next block starts, so good blocks behind it are kept and not archived. A segment is about 4 MiB, or one block when that is larger, which bounds the cost.
- A disk too full to keep the part leaves it at the front with nothing skipped, and `intake_spool` reads `Degraded` until there is room.
- A read that fails for lack of memory, file handles or permission skips nothing either. It is tried again until it succeeds.
- `corrupt-tail-<time>` is a last block that was not whole at a start. A write a kill or a power loss cut short looks like that, so `intake_spool_cut_tails` counts it apart. Disk damage to an answered last block looks the same, so check it before removing it. Several blocks cut off together count as damaged. A disk too full to copy it leaves it in its segment, which then counts as damaged when replay reaches it.
- `intake_spool_missing_total` counts the records skipped where the blocks either side show the gap, so it is a lower bound and can read 0.
- A queue that can't be opened stops the start, and nothing in it moves. On a disk with no room at all the error reads `opening the intake spool: failed to open spool at <path>: No space left on device`. Free some space or grow the volume, then start the archiver again.

## Get records back from a kept file

A quarantined staged file holds records as they would be archived, in the archive's own codec. Each write is one whole frame, so the codec's own tool reads every record up to a last write that was cut short. Its name doesn't say which destination it was for.

No tool reads the spool's kept files. A `.block` file is one block, uncompressed: a 32-byte stamp, then each record as a 16-byte header, its key and its payload as pushed. A `.entry` file is a 21-byte prefix and the same block under zstd. In a `.q` file each entry has a 4-byte length in front, and those before the offset in the log line are already archived. Push what can be recovered again by hand, then remove the file.
