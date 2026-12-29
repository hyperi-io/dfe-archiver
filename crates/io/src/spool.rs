// Project:   dfe-archiver
// File:      crates/io/src/spool.rs
// Purpose:   Keep each pushed record on disk until its archive file is durable
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! The disk spool in front of the direct transport.
//!
//! scalo's [`Spool`] is a first-in first-out queue that drops an entry when it
//! is popped. [`BlockSpool`] writes each received batch to it as blocks and
//! pops a block only once every record in it, and in every block before it, is
//! released, which the pipeline does when a record's archive file is durable.
//!
//! A block starts with a stamp: the id of the process start that wrote it and
//! its first record's sequence number. A block from another start is backlog.
//! It is replayed by copying it to the tail under this start's stamp and
//! popping the front, so a kill at any point leaves at least one copy.
//!
//! `BlockSpool::front` is the one place the front is read. It retries a read
//! that may succeed later and sets damaged data aside, so no entry stops the
//! ones behind it.

use crate::volume;
use bytes::Bytes;
use dfe_archiver_core::{Error, Result};
use scalo::backoff::Backoff;
use scalo::memory::MemoryGuard;
use scalo::spool::{CorruptionPolicy, Spool, SpoolConfig, SpoolError};
use scalo::transport::Record;
use std::collections::VecDeque;
use std::hash::{DefaultHasher, Hasher as _};
use std::io::{Read as _, Write as _};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;
use tracing::{error, info, warn};

/// What every block starts with, so bytes in another layout are never parsed.
const MAGIC: [u8; 4] = *b"DAB1";

/// The magic, the start id, the first sequence, the write time and the record count.
const STAMP_BYTES: usize = 4 + 8 + 8 + 8 + 4;

/// A record's key length, timestamp and payload length, ahead of both.
const RECORD_BYTES: usize = 4 + 8 + 4;

/// The key length of a record with no key.
const NO_KEY: u32 = u32::MAX;

/// The timestamp of a record with none.
const NO_TIMESTAMP: i64 = i64::MIN;

/// The most bytes a block of several records takes. One record larger than
/// this gets a block to itself.
const MAX_BLOCK_BYTES: usize = 16 * 1024 * 1024;

/// The largest record a block can hold: the 64 MiB an entry of scalo's spool
/// takes, less room for the stamp, the key and what zstd adds to bytes it
/// cannot compress.
pub const MAX_SPOOLED_RECORD_BYTES: usize = 63 * 1024 * 1024;

/// The bytes a segment file of the queue holds before the next is started. A
/// popped segment frees its disk whole, and a damaged entry header sets aside
/// the rest of its segment, so both cost at most about this much.
const SEGMENT_BYTES: u64 = 4 * 1024 * 1024;

/// The prefix scalo gives a directory it moves damaged data into. It leaves
/// every directory with this prefix in place, so blocks set aside live in one.
const ASIDE_PREFIX: &str = "corrupt-";

/// The prefix of a directory that holds a last block cut off at open. It
/// starts with [`ASIDE_PREFIX`], so scalo leaves it in place.
const TAIL_PREFIX: &str = "corrupt-tail-";

/// Where a block that cannot be decoded is kept, inside the spool's directory.
const UNREADABLE_DIR: &str = "corrupt-blocks";

/// The extension of a block kept there, and of one still being written.
const KEPT_EXTENSION: &str = "block";

/// The first sequence number of a block archived from the front. No block on
/// disk carries one, so the next start sees no gap where they were taken.
const IN_PLACE_FIRST: u64 = 1 << 62;

/// The waits between reads of a front that cannot be read.
const READ_RETRY: Backoff = Backoff::new(Duration::from_secs(1), Duration::from_secs(30));

/// Reads of one front that fail before it is set aside, about a minute of them.
const READ_ATTEMPTS: u32 = 7;

/// How long after a failed write the spool tries one of its own.
const WRITE_RETRY: Duration = Duration::from_secs(1);

/// The file a failed write is tried again with, in the spool's directory.
const PROBE_FILE: &str = "write-probe";

/// Why a push is refused with nothing wrong but the room left.
const NO_ROOM: &str = "it is at its cap or the volume is short of free space";

/// The file that says which blocks the queue should hold.
const MARK_FILE: &str = "queued-blocks";

/// Present from when a block of the backlog is found lost or damaged until the
/// staged files that can hold its records are settled.
const LOSS_FILE: &str = "backlog-damaged";

/// How often what is set aside is counted again, for files an operator removed.
const ASIDE_REFRESH: Duration = Duration::from_secs(30);

/// Where the spool lives and what it may hold.
#[derive(Debug, Clone)]
pub struct SpoolSettings {
    /// The spool's directory.
    pub path: PathBuf,
    /// Bytes queued and set aside past which a push is refused.
    pub max_bytes: u64,
    /// Free bytes on the volume below which a push is refused, and replay
    /// makes no copies, so there is room for the archive files that empty it.
    pub min_free_bytes: u64,
    /// Bytes of records a block takes before it is written.
    pub block_bytes: usize,
}

/// How far the backlog's replay has come.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Replay {
    /// Blocks are still to be handed on.
    #[default]
    Running,
    /// Every block the earlier process left was handed on.
    Whole,
    /// It is over, and a block was set aside, cut off or missing, or nothing
    /// says how many there should have been.
    Damaged,
}

/// What the spool holds and has done, for the gauges and the health check.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpoolStats {
    /// Bytes queued on disk.
    pub bytes: u64,
    /// The part of `bytes` an earlier process left and this one has not yet
    /// handed to the pipeline.
    pub backlog_bytes: u64,
    /// Records handed to the pipeline and not yet released.
    pub records: u64,
    /// Seconds since the oldest block not archived was written, the backlog's
    /// included.
    pub oldest_secs: u64,
    /// Records an earlier process left, handed to the pipeline by this one.
    pub replayed: u64,
    /// Records refused, each for its sender to send again.
    pub refused: u64,
    /// Records known missing from the queue, from a gap between two blocks.
    pub missing: u64,
    /// Damaged parts of the queue set aside for an operator.
    pub set_aside: u64,
    /// Last blocks cut off at open. A write cut short was never answered for,
    /// and disk damage to an answered block looks the same.
    pub cut_tails: u64,
    /// How far the backlog's replay has come.
    pub replay: Replay,
    /// Whether pushes are refused, or the spool cannot be read.
    pub degraded: bool,
}

/// One block on disk, tracked until its records are released.
#[derive(Debug)]
struct Tracked {
    first: u64,
    records: u32,
    /// Records not yet released.
    out: u32,
    bytes: u64,
    written_ms: u64,
}

impl Tracked {
    fn holds(&self, seq: u64) -> bool {
        (self.first..self.end()).contains(&seq)
    }

    fn end(&self) -> u64 {
        self.first + u64::from(self.records)
    }

    fn release_one(&mut self) {
        self.out = self.out.saturating_sub(1);
    }
}

/// The blocks this start wrote, oldest first, and the one replayed in place.
#[derive(Debug, Default)]
struct Ledger {
    blocks: VecDeque<Tracked>,
    /// The front block of the backlog, archived without being copied first.
    in_place: Option<Tracked>,
}

impl Ledger {
    /// Release the record `seq`, trying the block at `at` first, and return
    /// the index to try for the next one.
    fn release(&mut self, seq: u64, at: usize) -> usize {
        if let Some(block) = self.in_place.as_mut().filter(|block| block.holds(seq)) {
            block.release_one();
            return at;
        }
        let at = if self.blocks.get(at).is_some_and(|block| block.holds(seq)) {
            at
        } else {
            self.blocks.partition_point(|block| block.end() <= seq)
        };
        if let Some(block) = self.blocks.get_mut(at).filter(|block| block.holds(seq)) {
            block.release_one();
        }
        at
    }

    fn tracked(&self) -> impl Iterator<Item = &Tracked> {
        self.in_place.iter().chain(&self.blocks)
    }

    fn records(&self) -> u64 {
        self.tracked().map(|block| u64::from(block.out)).sum()
    }

    fn bytes(&self) -> u64 {
        self.blocks.iter().map(|block| block.bytes).sum()
    }

    /// When the oldest block with a record not yet released was written.
    fn oldest_held_ms(&self) -> Option<u64> {
        self.tracked()
            .filter(|block| block.out > 0)
            .map(|block| block.written_ms)
            .min()
    }
}

/// What the spool's owner and the pipeline share.
#[derive(Debug, Default)]
pub struct SpoolShared {
    ledger: parking_lot::Mutex<Ledger>,
    /// Woken by a release, so its blocks are popped without waiting for a push.
    released: Notify,
    bytes: AtomicU64,
    backlog_bytes: AtomicU64,
    /// When the oldest block of the backlog last read was written, or 0 with
    /// none left.
    backlog_ms: AtomicU64,
    replayed: AtomicU64,
    refused: AtomicU64,
    missing: AtomicU64,
    set_aside: AtomicU64,
    cut_tails: AtomicU64,
    /// Pushes are being refused.
    refusing: AtomicBool,
    /// The front of the queue cannot be read or popped.
    stuck: AtomicBool,
    replay: parking_lot::Mutex<Replay>,
}

impl SpoolShared {
    /// Release the records `seqs`, whose archive files are durable.
    pub fn release(&self, seqs: impl IntoIterator<Item = u64>) {
        {
            let mut ledger = self.ledger.lock();
            // Records arrive in runs from one block, so the last one matched is tried first.
            let mut at = 0;
            for seq in seqs {
                at = ledger.release(seq, at);
            }
        }
        self.released.notify_one();
    }

    /// Wait for a release, one since the last wait included.
    pub async fn released(&self) {
        self.released.notified().await;
    }

    /// Records handed to the pipeline and not yet released.
    #[must_use]
    pub fn held_records(&self) -> u64 {
        self.ledger.lock().records()
    }

    /// What the spool holds and has done.
    #[must_use]
    pub fn stats(&self) -> SpoolStats {
        let (records, held_ms) = {
            let ledger = self.ledger.lock();
            (ledger.records(), ledger.oldest_held_ms())
        };
        let backlog_ms = self.backlog_ms.load(Ordering::Relaxed);
        let oldest_ms = held_ms
            .into_iter()
            .chain((backlog_ms > 0).then_some(backlog_ms))
            .min();
        SpoolStats {
            bytes: self.bytes.load(Ordering::Relaxed),
            backlog_bytes: self.backlog_bytes.load(Ordering::Relaxed),
            records,
            oldest_secs: oldest_ms.map_or(0, |ms| now_ms().saturating_sub(ms) / 1000),
            replayed: self.replayed.load(Ordering::Relaxed),
            refused: self.refused.load(Ordering::Relaxed),
            missing: self.missing.load(Ordering::Relaxed),
            set_aside: self.set_aside.load(Ordering::Relaxed),
            cut_tails: self.cut_tails.load(Ordering::Relaxed),
            replay: *self.replay.lock(),
            degraded: self.refusing.load(Ordering::Relaxed) || self.stuck.load(Ordering::Relaxed),
        }
    }
}

/// A record read back from a block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Spooled {
    pub key: Option<Arc<str>>,
    pub payload: Bytes,
    pub timestamp_ms: Option<i64>,
}

/// A block of the backlog, handed to the pipeline again.
#[derive(Debug)]
pub struct Replayed {
    /// The sequence number of its first record.
    pub first: u64,
    pub records: Vec<Spooled>,
    /// The disk had no room for a copy, so the block is still at the front and
    /// nothing more replays until its records are released.
    pub in_place: bool,
}

/// What starts a block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stamp {
    start: u64,
    first: u64,
    written_ms: u64,
    records: u32,
}

impl Stamp {
    fn write(&self, block: &mut [u8]) {
        let mut at = 0;
        for field in [
            &MAGIC[..],
            &self.start.to_le_bytes(),
            &self.first.to_le_bytes(),
            &self.written_ms.to_le_bytes(),
            &self.records.to_le_bytes(),
        ] {
            block[at..at + field.len()].copy_from_slice(field);
            at += field.len();
        }
    }

    /// The stamp of `block`, or `None` when it has none.
    fn read(block: &[u8]) -> Option<Self> {
        let rest = block.strip_prefix(&MAGIC)?;
        let (start, rest) = rest.split_first_chunk()?;
        let (first, rest) = rest.split_first_chunk()?;
        let (written_ms, rest) = rest.split_first_chunk()?;
        let (records, _) = rest.split_first_chunk()?;
        Some(Self {
            start: u64::from_le_bytes(*start),
            first: u64::from_le_bytes(*first),
            written_ms: u64::from_le_bytes(*written_ms),
            records: u32::from_le_bytes(*records),
        })
    }

    fn end(&self) -> u64 {
        self.first.saturating_add(u64::from(self.records))
    }
}

/// The sequence numbers one process start still has queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Queued {
    start: u64,
    first: u64,
    next: u64,
}

/// Which blocks the queue should hold, for the next start to check its replay
/// against.
///
/// It is written after a sync or a pop and never synced itself, so one out of
/// date by a power loss names blocks already popped or a start it lacks.
#[derive(Debug)]
struct Mark {
    file: PathBuf,
    /// A block of this start was lost, so the next start gets no mark.
    lost: bool,
}

impl Mark {
    /// The ranges in `file`, or `None` when it does not hold a whole mark.
    fn read(file: &Path) -> Option<Vec<Queued>> {
        let bytes = std::fs::read(file).ok()?;
        let (count, mut rest) = bytes.strip_prefix(&MAGIC)?.split_first_chunk()?;
        let mut ranges = Vec::new();
        for _ in 0..u32::from_le_bytes(*count) {
            let (start, after) = rest.split_first_chunk()?;
            let (first, after) = after.split_first_chunk()?;
            let (next, after) = after.split_first_chunk()?;
            ranges.push(Queued {
                start: u64::from_le_bytes(*start),
                first: u64::from_le_bytes(*first),
                next: u64::from_le_bytes(*next),
            });
            rest = after;
        }
        Some(ranges)
    }

    /// Write `ranges` over the last ones, in place so a full disk takes them.
    fn write(&self, ranges: &[Queued]) {
        if self.lost {
            return;
        }
        let mut bytes = MAGIC.to_vec();
        let count = u32::try_from(ranges.len()).unwrap_or(u32::MAX);
        bytes.extend_from_slice(&count.to_le_bytes());
        for range in ranges {
            for field in [range.start, range.first, range.next] {
                bytes.extend_from_slice(&field.to_le_bytes());
            }
        }
        let written = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&self.file)
            .and_then(|mut file| file.write_all(&bytes));
        if let Err(e) = written {
            warn!(file = %self.file.display(), error = %e, "Could not record which blocks the intake spool holds; the next start quarantines the staged files left open");
            self.remove();
        }
    }

    fn remove(&self) {
        if let Err(e) = std::fs::remove_file(&self.file)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            error!(file = %self.file.display(), error = %e, "Could not remove an out-of-date record of the intake spool's blocks");
        }
    }
}

/// Note that the staged files an earlier process left open are settled, so the
/// spool in `path` forgets the damage to the backlog that held their records.
///
/// # Errors
/// Returns an error when the note of that damage cannot be removed.
pub fn staged_files_settled(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path.join(LOSS_FILE)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// The bytes [`encode`] adds for `record`.
fn encoded_bytes(record: &Record) -> usize {
    RECORD_BYTES + record.key.as_ref().map_or(0, |key| key.len()) + record.payload.len()
}

/// Append `record` to `block`, or return `false` when a length does not fit.
fn encode(block: &mut Vec<u8>, record: &Record) -> bool {
    let key = record.key.as_deref().map(str::as_bytes);
    let (Ok(key_len), Ok(payload_len)) = (
        key.map_or(Ok(NO_KEY), |key| u32::try_from(key.len())),
        u32::try_from(record.payload.len()),
    ) else {
        return false;
    };
    let timestamp = record.metadata.timestamp_ms.unwrap_or(NO_TIMESTAMP);
    block.extend_from_slice(&key_len.to_le_bytes());
    block.extend_from_slice(&timestamp.to_le_bytes());
    block.extend_from_slice(&payload_len.to_le_bytes());
    block.extend_from_slice(key.unwrap_or_default());
    block.extend_from_slice(&record.payload);
    true
}

/// Where a record sits in its block.
#[derive(Debug, PartialEq, Eq)]
struct Located {
    key: Option<Arc<str>>,
    payload: Range<usize>,
    timestamp_ms: Option<i64>,
}

/// The records of `block`, or `None` when its bytes are not exactly the
/// records its stamp counts.
fn decode(block: &[u8]) -> Option<Vec<Located>> {
    let stamp = Stamp::read(block)?;
    let mut at = STAMP_BYTES;
    let mut records: Vec<Located> = Vec::new();
    for _ in 0..stamp.records {
        let head = block.get(at..at + RECORD_BYTES)?;
        let (key_len, head) = head.split_first_chunk()?;
        let (timestamp, head) = head.split_first_chunk()?;
        let (payload_len, _) = head.split_first_chunk()?;
        at += RECORD_BYTES;

        let key_len = u32::from_le_bytes(*key_len);
        let key = if key_len == NO_KEY {
            None
        } else {
            let end = at.checked_add(usize::try_from(key_len).ok()?)?;
            let key = std::str::from_utf8(block.get(at..end)?).ok()?;
            at = end;
            // A run of records with one key shares its allocation.
            let last = records.last().and_then(|record| record.key.as_ref());
            Some(match last {
                Some(last) if **last == *key => Arc::clone(last),
                _ => Arc::from(key),
            })
        };
        let payload_len = usize::try_from(u32::from_le_bytes(*payload_len)).ok()?;
        let end = at.checked_add(payload_len)?;
        block.get(at..end)?;
        let timestamp = i64::from_le_bytes(*timestamp);
        records.push(Located {
            key,
            payload: at..end,
            timestamp_ms: (timestamp != NO_TIMESTAMP).then_some(timestamp),
        });
        at = end;
    }
    (at == block.len()).then_some(records)
}

/// Milliseconds since the Unix epoch.
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// What lies set aside for an operator.
#[derive(Debug, Default)]
struct SetAside {
    /// Each directory scalo moved damaged data into, and each block that could
    /// not be decoded.
    parts: Vec<PathBuf>,
    /// Directories holding a last block cut off at open.
    tails: u64,
    bytes: u64,
}

impl SetAside {
    fn under(path: &Path) -> Self {
        let list = |dir: &Path| -> Vec<PathBuf> {
            std::fs::read_dir(dir)
                .into_iter()
                .flatten()
                .filter_map(|entry| Some(entry.ok()?.path()))
                .collect()
        };
        let size = |file: &PathBuf| std::fs::metadata(file).map_or(0, |meta| meta.len());
        let mut found = Self::default();
        for entry in list(path) {
            let Some(name) = entry.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if !name.starts_with(ASIDE_PREFIX) || !entry.is_dir() {
                continue;
            }
            let files = list(&entry);
            found.bytes += files.iter().map(size).sum::<u64>();
            if name == UNREADABLE_DIR {
                let kept =
                    |file: &PathBuf| file.extension().is_some_and(|ext| ext == KEPT_EXTENSION);
                found.parts.extend(files.into_iter().filter(kept));
            } else if name.starts_with(TAIL_PREFIX) {
                found.tails += 1;
            } else {
                found.parts.push(entry);
            }
        }
        found.parts.sort();
        found
    }
}

/// Keep `block` under `dir`, whole and on disk when this returns its file.
///
/// The name comes from the bytes, so a retry writes the same file, and an
/// error leaves none behind.
fn keep_block(dir: &Path, block: &[u8]) -> std::io::Result<PathBuf> {
    let mut hasher = DefaultHasher::new();
    hasher.write(block);
    let file = dir.join(format!(
        "{:016x}-{}.{KEPT_EXTENSION}",
        hasher.finish(),
        block.len()
    ));
    std::fs::create_dir_all(dir)?;
    scalo::io::write_durable(&file, block)?;
    Ok(file)
}

/// Remove the unfinished copies under `dir`, whose blocks are still queued
/// because a block is popped only once its file is whole.
fn remove_unfinished(dir: &Path) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let file = entry.path();
        // `partial` is the name earlier releases wrote under, `tmp` is `write_durable`'s.
        if file
            .extension()
            .is_some_and(|ext| ext == "partial" || ext == "tmp")
            && let Err(e) = std::fs::remove_file(&file)
        {
            warn!(file = %file.display(), error = %e, "Could not remove an unfinished spool block copy");
        }
    }
}

/// Write `bytes` to `file`, on disk when this returns.
fn write_synced(file: &Path, bytes: &[u8]) -> std::io::Result<()> {
    std::fs::write(file, bytes)?;
    std::fs::File::open(file)?.sync_all()
}

/// Whether a write lands in `dir` now.
fn write_lands(dir: &Path) -> bool {
    let probe = dir.join(PROBE_FILE);
    let landed = write_synced(&probe, &[0; 4096]).is_ok();
    let removed = std::fs::remove_file(&probe).is_ok();
    landed && removed
}

/// Whether a read that failed with `error` may succeed later. Damage never does.
fn may_clear(error: &SpoolError) -> bool {
    !matches!(
        error,
        SpoolError::Corrupted(_) | SpoolError::Decompression(_)
    )
}

/// The config of the queue in `path`.
fn queue_config(path: &Path) -> SpoolConfig {
    // `Hold` leaves a damaged entry at the front for `BlockSpool::front` to
    // keep. Each batch is synced once by `append`, so a timed sync has nothing to add.
    SpoolConfig::new(path)
        .on_corruption(CorruptionPolicy::Hold)
        .compress(true)
        .segment_bytes(SEGMENT_BYTES)
        .sync_interval_ms(0)
}

/// What a zstd frame starts with. Each block is one frame.
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];

/// Whether `dir` holds at most one entry of scalo's queue: a 4-byte header
/// with the length in its low 26 bits, and up to that many bytes. More than
/// one was cut off behind a damaged length, and can have been answered for.
/// That length may run past the file, so the frames are counted too.
fn holds_one_entry(dir: &Path) -> std::io::Result<bool> {
    let Some(file) = std::fs::read_dir(dir)?.next().transpose()? else {
        return Ok(false);
    };
    let mut bytes = Vec::new();
    std::fs::File::open(file.path())?.read_to_end(&mut bytes)?;
    let Some((header, body)) = bytes.split_first_chunk::<4>() else {
        return Ok(true);
    };
    let length = u32::from_be_bytes(*header) & 0x03FF_FFFF;
    let frames = body
        .windows(ZSTD_MAGIC.len())
        .filter(|window| **window == ZSTD_MAGIC)
        .count();
    Ok(body.len() as u64 <= u64::from(length) && frames <= 1)
}

/// Open the queue `config` names. scalo keeps a last block that is cut short or
/// fails its checksum before cutting it off. Its directory is renamed to say so.
/// Returns the queue, and whether anything was cut off.
async fn open_queue(config: SpoolConfig) -> std::result::Result<(Spool, bool), SpoolError> {
    let path = config.path.clone();
    let before = SetAside::under(&path).parts;
    let spool = Spool::open(config).await?;
    let mut cut = false;
    for dir in SetAside::under(&path).parts {
        if before.contains(&dir) {
            continue;
        }
        cut = true;
        // One that cannot be read counts as damaged, the safe way round.
        if !holds_one_entry(&dir).unwrap_or(false) {
            continue;
        }
        let Some(rest) = dir
            .file_name()
            .and_then(|name| name.to_str()?.strip_prefix(ASIDE_PREFIX))
        else {
            continue;
        };
        let tail = dir.with_file_name(format!("{TAIL_PREFIX}{rest}"));
        if let Err(e) = std::fs::rename(&dir, &tail) {
            warn!(dir = %dir.display(), error = %e, "Could not rename a cut-off tail of the intake spool; it counts as a damaged part");
            continue;
        }
        warn!(
            dir = %tail.display(),
            "The intake spool's last block was not whole at start and is kept aside; a write a kill or a power loss cut short looks like this and was never answered for, and so does disk damage to a block that was"
        );
    }
    Ok((spool, cut))
}

/// What a spool's directory holds when this process is not to use it.
#[derive(Debug, PartialEq, Eq)]
pub enum LeftIn {
    /// A queue with every block archived and nothing set aside.
    Nothing,
    /// No queue: the directory is absent, or empty as a mount point is.
    Missing,
    /// A queue another process has open.
    InUse,
    /// Blocks no process is archiving.
    Queued { bytes: u64 },
    /// No block is queued, and this many damaged parts are set aside.
    Damaged { set_aside: u64 },
    /// A directory that cannot be listed or a queue that cannot be opened.
    Unreadable { error: String },
}

/// Look for blocks queued or set aside in `path`, creating nothing and handing
/// on none.
pub async fn left_in(path: &Path) -> LeftIn {
    let queue = match has_segment(path) {
        Ok(queue) => queue,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return LeftIn::Missing,
        Err(e) => {
            return LeftIn::Unreadable {
                error: e.to_string(),
            };
        }
    };
    if queue {
        let mut spool = match open_queue(queue_config(path)).await {
            Ok((spool, _)) => spool,
            Err(SpoolError::Locked { .. }) => return LeftIn::InUse,
            Err(e) => {
                return LeftIn::Unreadable {
                    error: e.to_string(),
                };
            }
        };
        // Read rather than counted: the count stops at a damaged length.
        let empty = matches!(spool.peek().await, Ok(None));
        let bytes = spool.queued_bytes();
        if let Err(e) = spool.close().await {
            warn!(path = %path.display(), error = %e, "Closing an unused intake spool failed");
        }
        if !empty {
            return LeftIn::Queued { bytes };
        }
    }
    let aside = SetAside::under(path);
    match aside.parts.len() as u64 + aside.tails {
        0 if queue => LeftIn::Nothing,
        0 => LeftIn::Missing,
        set_aside => LeftIn::Damaged { set_aside },
    }
}

/// Whether `dir` holds a segment of a queue.
fn has_segment(dir: &Path) -> std::io::Result<bool> {
    for entry in std::fs::read_dir(dir)? {
        if entry?.path().extension().is_some_and(|ext| ext == "q") {
            return Ok(true);
        }
    }
    Ok(false)
}

/// scalo's spool, holding each block until its records are released.
///
/// One task owns it. [`SpoolShared`] is the half the pipeline releases through.
pub struct BlockSpool {
    spool: Spool,
    settings: SpoolSettings,
    shared: Arc<SpoolShared>,
    /// Names this process start in every block it writes. Random, because a
    /// restored volume or a reused pid must not make an old block look new.
    start: u64,
    /// The next record's sequence number.
    next: u64,
    /// Whether the front of the queue may be an earlier start's block.
    replaying: bool,
    /// The stamp of the last backlog block handed on.
    last_replayed: Option<Stamp>,
    /// Replay is archiving blocks from the front, with no room to copy them.
    no_room_to_copy: bool,
    /// The sequence number of the next record archived from the front.
    in_place_next: u64,
    /// Reads of the front that have failed one after another.
    read_failures: u32,
    /// When a front that could not be read or removed is tried again.
    retry_at: Option<Instant>,
    /// When the last write failed, so room alone does not say the next lands.
    write_failed: Option<Instant>,
    /// Bytes set aside, which take room on the volume as queued ones do.
    aside_bytes: u64,
    aside_counted: Option<Instant>,
    /// The room the last refused block needed.
    refused_bytes: u64,
    /// What each earlier start should still have queued.
    expected: Vec<Queued>,
    /// No block of the backlog is known to be lost.
    whole: bool,
    mark: Mark,
    /// The block being built, reused.
    scratch: Vec<u8>,
}

impl BlockSpool {
    /// Open the spool, creating it if absent.
    ///
    /// # Errors
    /// Returns an error when another process holds the spool, it cannot be
    /// opened or created, or its volume is smaller than the free space kept.
    pub async fn open(settings: SpoolSettings, guard: Arc<MemoryGuard>) -> Result<Self> {
        let config = queue_config(&settings.path);
        Self::open_with(settings, config, guard).await
    }

    async fn open_with(
        settings: SpoolSettings,
        config: SpoolConfig,
        guard: Arc<MemoryGuard>,
    ) -> Result<Self> {
        let (spool, cut) = open_queue(config)
            .await
            .map_err(|e| Error::storage_with("opening the intake spool", e))?;
        let spool = spool.with_memory_guard(guard);
        let path = &settings.path;
        let volume = volume::total_bytes(path).map_err(|e| {
            Error::storage_with(format!("reading the size of {}", path.display()), e)
        })?;
        if volume < settings.min_free_bytes {
            return Err(Error::storage(format!(
                "the volume under {} holds {volume} bytes and the intake spool keeps {} of them free, so it could take no push: give it a larger volume or a lower grpc.spool.min_free_bytes",
                path.display(),
                settings.min_free_bytes
            )));
        }
        let mark = Mark {
            file: path.join(MARK_FILE),
            lost: false,
        };
        let expected = Mark::read(&mark.file);
        let whole = !cut && expected.is_some() && !path.join(LOSS_FILE).exists();
        let mut this = Self {
            spool,
            settings,
            shared: Arc::default(),
            start: rand::random(),
            next: 0,
            replaying: false,
            last_replayed: None,
            no_room_to_copy: false,
            in_place_next: IN_PLACE_FIRST,
            read_failures: 0,
            retry_at: None,
            write_failed: None,
            aside_bytes: 0,
            aside_counted: None,
            refused_bytes: 0,
            expected: expected.unwrap_or_default(),
            whole,
            mark,
            scratch: Vec::new(),
        };
        if !whole {
            this.note_loss();
        }
        // An error counts as backlog: something is there that cannot be read yet.
        let front = this.spool.peek().await;
        this.replaying = !matches!(front, Ok(None));
        this.note_backlog(front.ok().flatten().as_deref().and_then(Stamp::read));
        remove_unfinished(&this.settings.path.join(UNREADABLE_DIR));
        this.count_set_aside();
        this.publish_bytes();
        let short = !this.has_room(0);
        this.set_refusing(short.then_some(NO_ROOM));
        if !this.replaying {
            this.settle_replay();
        }
        this.write_mark();
        if this.replaying {
            info!(
                path = %this.settings.path.display(),
                bytes = this.spool.queued_bytes(),
                "The intake spool holds records an earlier process had not finished archiving; replaying them"
            );
        }
        Ok(this)
    }

    /// The half the pipeline releases through.
    #[must_use]
    pub fn shared(&self) -> Arc<SpoolShared> {
        Arc::clone(&self.shared)
    }

    /// Whether blocks an earlier process left are still to be handed on.
    #[must_use]
    pub fn replaying(&self) -> bool {
        self.replaying
    }

    /// Bytes queued. scalo's own count starts low when a segment cannot be
    /// read at open, so the blocks tracked here are the floor.
    fn queued_bytes(&self) -> u64 {
        let tracked = self.shared.ledger.lock().bytes();
        self.spool.queued_bytes().max(tracked)
    }

    /// Whether the volume has at least `bytes` free.
    fn has_free(&self, bytes: u64) -> bool {
        volume::free_bytes(&self.settings.path).is_ok_and(|free| free >= bytes)
    }

    /// Whether a block of `block_bytes` may be taken: with it, what is queued
    /// and set aside is within the cap, and the volume keeps the room that
    /// archiving needs. An empty queue takes a block larger than the cap,
    /// which would otherwise never land.
    fn has_room(&self, block_bytes: u64) -> bool {
        let queued = self.queued_bytes();
        let held = queued.saturating_add(self.aside_bytes);
        let max = self.settings.max_bytes;
        let fits = held < max && (queued == 0 || held.saturating_add(block_bytes) <= max);
        fits && self.has_free(self.settings.min_free_bytes.saturating_add(block_bytes))
    }

    /// Record that a block of the backlog is lost, on disk so a kill before
    /// the staged files are settled does not forget it.
    fn note_loss(&mut self) {
        self.whole = false;
        if let Err(e) = std::fs::write(self.settings.path.join(LOSS_FILE), []) {
            warn!(error = %e, "Could not record that part of the intake spool's backlog is lost; the next start quarantines the staged files left open");
            self.lose_mark();
        }
    }

    /// Leave the next start no mark, so it takes no replay for a whole one.
    fn lose_mark(&mut self) {
        self.mark.lost = true;
        self.mark.remove();
    }

    /// Note a loss in the backlog, or in this start's own blocks once it is done.
    fn note_aside(&mut self) {
        if self.replaying {
            self.note_loss();
        } else {
            self.lose_mark();
        }
    }

    /// Record which blocks the queue should hold.
    fn write_mark(&self) {
        let first = {
            let ledger = self.shared.ledger.lock();
            ledger.blocks.front().map_or(self.next, |block| block.first)
        };
        let mut ranges = self.expected.clone();
        ranges.push(Queued {
            start: self.start,
            first,
            next: self.next,
        });
        self.mark.write(&ranges);
    }

    /// Note a loss unless `stamp`'s block is one its start should have next.
    fn check_expected(&mut self, stamp: Stamp) {
        let due = self
            .expected
            .iter()
            .any(|range| range.start == stamp.start && stamp.first <= range.first);
        if !due && self.whole {
            error!(
                "Blocks are missing from the intake spool's backlog; the staged files left open are quarantined once it has replayed"
            );
            self.note_loss();
        }
    }

    /// The backlog's block `stamp` is popped, so it is no longer expected.
    fn passed(&mut self, stamp: Stamp) {
        for range in &mut self.expected {
            if range.start == stamp.start {
                range.first = range.first.max(stamp.end());
            }
        }
    }

    /// The backlog is done: publish whether all of it was there.
    fn settle_replay(&mut self) {
        let short = self.expected.iter().any(|range| range.first < range.next);
        if short && self.whole {
            error!(
                "Blocks are missing from the end of the intake spool's backlog; the staged files left open are quarantined"
            );
            self.note_loss();
        }
        self.expected.clear();
        *self.shared.replay.lock() = if self.whole {
            Replay::Whole
        } else {
            Replay::Damaged
        };
    }

    /// Whether replay may copy a block of `block_bytes` to the tail. The copy
    /// frees nothing until its segment is popped, and the archive file its
    /// records go into needs room beside it.
    fn has_room_to_copy(&self, block_bytes: usize) -> bool {
        let block_bytes = block_bytes as u64;
        let archive_file = SEGMENT_BYTES.saturating_add(block_bytes);
        let keep = self.settings.min_free_bytes.max(archive_file);
        self.has_free(keep.saturating_add(block_bytes))
    }

    /// Whether pushes that were refused may be taken again. After a write that
    /// failed, only one that lands says so.
    fn takes_pushes_again(&mut self) -> bool {
        if !self.has_room(self.refused_bytes) {
            return false;
        }
        match self.write_failed {
            None => true,
            Some(at) if at.elapsed() < WRITE_RETRY => false,
            Some(_) => {
                let landed = write_lands(&self.settings.path);
                self.write_failed = (!landed).then(Instant::now);
                landed
            }
        }
    }

    fn publish_bytes(&self) {
        let queued = self.queued_bytes();
        let backlog = if self.replaying {
            queued.saturating_sub(self.shared.ledger.lock().bytes())
        } else {
            0
        };
        self.shared.bytes.store(queued, Ordering::Relaxed);
        self.shared.backlog_bytes.store(backlog, Ordering::Relaxed);
    }

    /// Publish the write time of the backlog's `front`, or that there is none.
    fn note_backlog(&self, front: Option<Stamp>) {
        let written_ms = front.map_or(0, |stamp| stamp.written_ms);
        self.shared.backlog_ms.store(written_ms, Ordering::Relaxed);
    }

    /// Record why pushes are refused, or that they are taken, logging each change once.
    fn set_refusing(&self, why: Option<&str>) {
        if self.shared.refusing.swap(why.is_some(), Ordering::Relaxed) == why.is_some() {
            return;
        }
        let bytes = self.queued_bytes();
        if let Some(why) = why {
            warn!(
                bytes,
                set_aside_bytes = self.aside_bytes,
                max_bytes = self.settings.max_bytes,
                min_free_bytes = self.settings.min_free_bytes,
                why,
                "The intake spool cannot take records; pushes are refused and their senders retry"
            );
        } else {
            info!(bytes, "The intake spool takes records again");
        }
    }

    /// Record whether the front of the queue can be read and removed, logging
    /// each change once and backing off while it cannot.
    fn set_stuck(&mut self, error: Option<&Error>) {
        self.retry_at = error.map(|_| Instant::now() + READ_RETRY.delay(self.read_failures.max(1)));
        let was = self.shared.stuck.swap(error.is_some(), Ordering::Relaxed);
        match error {
            Some(error) if !was => warn!(
                path = %self.settings.path.display(),
                error = %error,
                "The front of the intake spool cannot be read or removed; retrying"
            ),
            None if was => info!("The intake spool can be read again"),
            _ => {}
        }
    }

    /// Whether a front that failed is still to be left alone.
    fn backing_off(&self) -> bool {
        self.retry_at.is_some_and(|at| Instant::now() < at)
    }

    /// Count what lies set aside, and name it when there is more than before.
    fn count_set_aside(&mut self) {
        let found = SetAside::under(&self.settings.path);
        self.aside_bytes = found.bytes;
        self.aside_counted = Some(Instant::now());
        self.shared.cut_tails.store(found.tails, Ordering::Relaxed);
        let count = found.parts.len() as u64;
        if count > self.shared.set_aside.swap(count, Ordering::Relaxed) {
            error!(
                found = ?found.parts,
                bytes = found.bytes,
                "Damaged parts of the intake spool are set aside, and can hold records whose senders were told they are safe; docs/intake-spool.md says how to get them back"
            );
        }
    }

    /// Write `records` as blocks and sync them once.
    ///
    /// Returns the first one's sequence number and how many are on disk. The
    /// rest are not, and their senders have to send them again.
    pub async fn append(&mut self, records: &[Record]) -> (u64, usize) {
        let first = self.next;
        // An idle receive says nothing about whether the next write will land.
        if records.is_empty() {
            return (first, 0);
        }
        let mut written = Vec::new();
        let mut taken = 0;
        let mut why: Option<String> = None;
        let mut write_failed = false;
        while taken < records.len() {
            let count = self.build(&records[taken..]);
            // Its size before compression.
            let block_bytes = self.scratch.len() as u64;
            if !self.has_room(block_bytes) {
                self.refused_bytes = block_bytes;
                why = Some(NO_ROOM.to_string());
                break;
            }
            match self.push_built(count).await {
                Ok(block) => {
                    taken += count;
                    written.push(block);
                }
                Err(e) => {
                    why = Some(e.to_string());
                    write_failed = true;
                    break;
                }
            }
        }
        if !written.is_empty()
            && let Err(e) = self.spool.sync().await
        {
            // Queued but not known to be on disk, so nothing waits on them and they pop in turn.
            for block in &mut written {
                block.out = 0;
            }
            taken = 0;
            why = Some(e.to_string());
            write_failed = true;
        }
        if !written.is_empty() {
            self.shared.ledger.lock().blocks.extend(written);
            self.write_mark();
        }
        self.publish_bytes();
        let refused = (records.len() - taken) as u64;
        self.shared.refused.fetch_add(refused, Ordering::Relaxed);
        self.write_failed = write_failed.then(Instant::now);
        self.set_refusing(why.as_deref());
        (first, taken)
    }

    /// Build the next block in `scratch` from the front of `records`, and
    /// return how many it holds.
    fn build(&mut self, records: &[Record]) -> usize {
        let limit = self.settings.block_bytes.min(MAX_BLOCK_BYTES);
        self.scratch.clear();
        // One huge record would otherwise keep its memory for good.
        self.scratch.shrink_to(limit.saturating_mul(2));
        self.scratch.resize(STAMP_BYTES, 0);
        let mut count = 0;
        for record in records {
            let after = self.scratch.len() + encoded_bytes(record);
            if (count > 0 && after > limit) || !encode(&mut self.scratch, record) {
                break;
            }
            count += 1;
        }
        count
    }

    /// Stamp and push the block in `scratch`, holding `count` records.
    async fn push_built(&mut self, count: usize) -> Result<Tracked> {
        let records = u32::try_from(count).unwrap_or(0);
        if records == 0 {
            return Err(Error::storage("a record too large for a spool block"));
        }
        let stamp = Stamp {
            start: self.start,
            first: self.next,
            written_ms: now_ms(),
            records,
        };
        stamp.write(&mut self.scratch);
        let scratch = std::mem::take(&mut self.scratch);
        let pushed = self.push(&scratch, stamp).await;
        self.scratch = scratch;
        pushed
    }

    /// Push `block`, which starts with `stamp`.
    async fn push(&mut self, block: &[u8], stamp: Stamp) -> Result<Tracked> {
        let before = self.spool.queued_bytes();
        self.spool
            .push(block)
            .await
            .map_err(|e| Error::storage_with("writing the intake spool", e))?;
        self.next = stamp.end();
        Ok(Tracked {
            first: stamp.first,
            records: stamp.records,
            out: stamp.records,
            bytes: self.spool.queued_bytes().saturating_sub(before),
            written_ms: stamp.written_ms,
        })
    }

    /// The front block, still queued.
    ///
    /// Damaged data is set aside and the entry behind it read. A read that may
    /// succeed later is returned, for the caller to back off, until it has
    /// failed [`READ_ATTEMPTS`] times. An entry the disk cannot read is then set
    /// aside too, and a host with no memory or file handles is waited for.
    async fn front(&mut self) -> Result<Option<Vec<u8>>> {
        loop {
            let unread = match self.spool.peek().await {
                Ok(front) => {
                    self.read_failures = 0;
                    return Ok(front);
                }
                Err(e) => e,
            };
            self.read_failures = self.read_failures.saturating_add(1);
            if may_clear(&unread) && self.read_failures < READ_ATTEMPTS {
                return Err(Error::storage_with("reading the intake spool", unread));
            }
            self.set_unread_aside(unread).await?;
            self.read_failures = 0;
        }
    }

    /// Move past the front entry scalo could not hand on for `error`, keeping
    /// its stored bytes on disk.
    ///
    /// # Errors
    /// The failure to keep them, a read that failed for another reason than
    /// damage, or `error` when the entry now reads. It is at the front each way.
    async fn set_unread_aside(&mut self, error: SpoolError) -> Result<()> {
        let aside = self.spool.set_front_aside().await.map_err(|e| {
            Error::storage_with("setting aside a damaged part of the intake spool", e)
        })?;
        let Some(aside) = aside else {
            return Err(Error::storage_with("reading the intake spool", error));
        };
        error!(
            file = %aside.path.display(),
            offset = aside.offset,
            bytes = aside.stored_bytes,
            whole_segment = aside.whole_segment,
            error = %error,
            "Part of the intake spool could not be read and is kept aside; replay goes on behind it"
        );
        self.note_aside();
        self.count_set_aside();
        Ok(())
    }

    async fn pop(&mut self) -> Result<()> {
        self.spool
            .pop()
            .await
            .map_err(|e| Error::storage_with("removing a block from the intake spool", e))
    }

    /// Hand on the oldest block an earlier process left. `None` once there is
    /// none, while a block handed on in place is still held, or while it backs
    /// off from an error.
    ///
    /// # Errors
    /// Returns an error when the front cannot be read or removed.
    pub async fn replay(&mut self) -> Result<Option<Replayed>> {
        if self.backing_off() || self.shared.ledger.lock().in_place.is_some() {
            return Ok(None);
        }
        let outcome = self.replay_front().await;
        self.set_stuck(outcome.as_ref().err());
        self.publish_bytes();
        outcome
    }

    async fn replay_front(&mut self) -> Result<Option<Replayed>> {
        while self.replaying {
            let Some(mut block) = self.front().await? else {
                self.end_replay(None);
                break;
            };
            let stamp = Stamp::read(&block);
            if let Some(stamp) = stamp.filter(|stamp| stamp.start == self.start) {
                self.end_replay(Some(stamp.first));
                break;
            }
            let (Some(stamp), Some(located)) = (stamp, decode(&block)) else {
                self.set_undecodable_aside(block).await?;
                continue;
            };
            self.note_backlog(Some(stamp));
            let (first, in_place) = self.keep_replayed(&mut block, stamp).await?;
            self.check_expected(stamp);
            // One archived in place is passed when it is popped.
            if !in_place {
                self.passed(stamp);
                self.write_mark();
            }
            // Only once the block is kept, so an error and a retry count a gap once.
            self.note_gap(stamp);
            self.last_replayed = Some(stamp);
            self.shared
                .replayed
                .fetch_add(u64::from(stamp.records), Ordering::Relaxed);
            // Each payload shares the block's one allocation.
            let block = Bytes::from(block);
            let records = located
                .into_iter()
                .map(|record| Spooled {
                    key: record.key,
                    payload: block.slice(record.payload),
                    timestamp_ms: record.timestamp_ms,
                })
                .collect();
            return Ok(Some(Replayed {
                first,
                records,
                in_place,
            }));
        }
        Ok(None)
    }

    /// Copy the front block to the tail under this start's stamp and pop it,
    /// or track it where it is when the volume has no room to spare or the
    /// copy cannot be made durable. Returns its first sequence number, and
    /// whether it stayed.
    async fn keep_replayed(&mut self, block: &mut [u8], stamp: Stamp) -> Result<(u64, bool)> {
        let restamped = Stamp {
            start: self.start,
            first: self.next,
            ..stamp
        };
        restamped.write(block);
        let pushed = if self.has_room_to_copy(block.len()) {
            self.push(block, restamped).await
        } else {
            Err(Error::storage(
                "the volume has only the free space an archive file needs",
            ))
        };
        let failed = match pushed {
            Ok(mut copy) => {
                let synced = self.spool.sync().await;
                let popped = match &synced {
                    Ok(()) => self.pop().await,
                    Err(_) => Ok(()),
                };
                // Unless the copy replaced the front, nothing waits on it.
                if synced.is_err() || popped.is_err() {
                    copy.out = 0;
                }
                self.shared.ledger.lock().blocks.push_back(copy);
                popped?;
                match synced {
                    Ok(()) => {
                        self.no_room_to_copy = false;
                        return Ok((restamped.first, false));
                    }
                    Err(e) => Error::storage_with("syncing the intake spool", e),
                }
            }
            Err(e) => e,
        };
        let first = self.in_place_next;
        self.in_place_next += u64::from(stamp.records);
        if !std::mem::replace(&mut self.no_room_to_copy, true) {
            warn!(
                error = %failed,
                "The intake spool's backlog could not be copied to its end; archiving it a block at a time from the front"
            );
        }
        self.shared.ledger.lock().in_place = Some(Tracked {
            first,
            records: stamp.records,
            out: stamp.records,
            bytes: 0,
            written_ms: stamp.written_ms,
        });
        Ok((first, true))
    }

    /// Count records missing between the last backlog block and `stamp`'s,
    /// which were in what was set aside between them.
    fn note_gap(&self, stamp: Stamp) {
        let missing = self
            .last_replayed
            .filter(|last| last.start == stamp.start)
            .map_or(0, |last| stamp.first.saturating_sub(last.end()));
        if missing > 0 {
            self.shared.missing.fetch_add(missing, Ordering::Relaxed);
            error!(
                records = missing,
                "Records are missing from the intake spool: a block between two others was damaged on disk"
            );
        }
    }

    /// Keep the front `block`, which scalo read whole and this version cannot
    /// decode, in a file, then pop it.
    async fn set_undecodable_aside(&mut self, block: Vec<u8>) -> Result<()> {
        let dir = self.settings.path.join(UNREADABLE_DIR);
        let file = keep_block(&dir, &block)
            .map_err(|e| Error::storage_with("keeping an unreadable spool block", e))?;
        self.pop().await?;
        self.note_aside();
        error!(
            file = %file.display(),
            bytes = block.len(),
            "A block of the intake spool could not be decoded; its bytes are kept"
        );
        self.count_set_aside();
        Ok(())
    }

    /// The backlog is done: the front is this start's block `front`, or there
    /// is none.
    fn end_replay(&mut self, front: Option<u64>) {
        self.replaying = false;
        self.note_backlog(None);
        self.forget_before(front);
        self.settle_replay();
        self.write_mark();
        info!(
            records = self.shared.replayed.load(Ordering::Relaxed),
            "The intake spool's backlog is replayed"
        );
    }

    /// Stop tracking blocks before `front`, which were set aside. The records
    /// not released are in the pipeline with no copy in the queue.
    fn forget_before(&mut self, front: Option<u64>) {
        let (mut blocks, mut records) = (0_u64, 0_u64);
        {
            let mut ledger = self.shared.ledger.lock();
            while ledger
                .blocks
                .front()
                .is_some_and(|block| front.is_none_or(|front| block.first < front))
                && let Some(block) = ledger.blocks.pop_front()
            {
                blocks += 1;
                records += u64::from(block.out);
            }
        }
        if records > 0 {
            self.lose_mark();
            error!(
                blocks,
                records,
                "The intake spool lost blocks it was holding; their records reach the archive only if this process keeps running"
            );
        }
        self.count_set_aside();
    }

    /// Pop the released blocks at the front, for about `slice` at most.
    /// Returns whether more may be waiting.
    pub async fn settle(&mut self, slice: Duration) -> bool {
        let started = Instant::now();
        let mut settled = false;
        let more = loop {
            match self.settle_front().await {
                Ok(true) => settled = true,
                Ok(false) => break false,
                Err(e) => {
                    self.set_stuck(Some(&e));
                    break false;
                }
            }
            self.set_stuck(None);
            if started.elapsed() >= slice {
                break true;
            }
        };
        if settled {
            // Before the position is saved, so a kill between the two shows no gap.
            self.write_mark();
            // Saves the read position, so a kill does not replay what was just popped.
            if let Err(e) = self.spool.sync().await {
                warn!(error = %e, "The intake spool's position was not saved; a restart replays released records");
            }
            self.publish_bytes();
        }
        if self
            .aside_counted
            .is_none_or(|at| at.elapsed() >= ASIDE_REFRESH)
        {
            self.count_set_aside();
        }
        if self.shared.refusing.load(Ordering::Relaxed) && self.takes_pushes_again() {
            self.set_refusing(None);
        }
        more
    }

    /// Pop the front block if its records are released. Returns whether a
    /// block was popped or forgotten.
    async fn settle_front(&mut self) -> Result<bool> {
        if self.backing_off() {
            return Ok(false);
        }
        let in_place = {
            let ledger = self.shared.ledger.lock();
            ledger.in_place.as_ref().map(|block| block.out)
        };
        match in_place {
            Some(0) => {
                let front = self.front().await?.as_deref().and_then(Stamp::read);
                if front == self.last_replayed {
                    self.pop().await?;
                }
                if let Some(stamp) = self.last_replayed {
                    self.passed(stamp);
                }
                self.shared.ledger.lock().in_place = None;
                return Ok(true);
            }
            Some(_) => return Ok(false),
            // An earlier start's block is at the front, so none of ours can be.
            None if self.replaying => return Ok(false),
            None => {}
        }
        let released = {
            let ledger = self.shared.ledger.lock();
            ledger
                .blocks
                .front()
                .filter(|block| block.out == 0)
                .map(|block| block.first)
        };
        let Some(first) = released else {
            return Ok(false);
        };
        // Read before the pop: once a damaged front is set aside, the front is a newer block.
        match self.front().await?.as_deref().and_then(Stamp::read) {
            Some(front) if front.first <= first => {
                self.pop().await?;
                if front.first == first {
                    self.shared.ledger.lock().blocks.pop_front();
                }
            }
            front => self.forget_before(front.map(|front| front.first)),
        }
        Ok(true)
    }

    /// Sync and close the spool.
    pub async fn close(self) {
        if let Err(e) = self.spool.close().await {
            warn!(error = %e, "Closing the intake spool failed; a restart replays released records");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scalo::memory::MemoryGuardConfig;
    use scalo::transport::{PayloadFormat, RecordMeta};

    /// Long enough for a test to pop everything it released.
    const SLICE: Duration = Duration::from_secs(5);

    fn record(key: Option<&str>, payload: &[u8]) -> Record {
        Record {
            key: key.map(Arc::from),
            payload: Bytes::copy_from_slice(payload),
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        }
    }

    fn settings(dir: &Path) -> SpoolSettings {
        SpoolSettings {
            path: dir.join("intake"),
            max_bytes: u64::MAX,
            min_free_bytes: 0,
            block_bytes: 1 << 20,
        }
    }

    fn guard() -> Arc<MemoryGuard> {
        Arc::new(MemoryGuard::new(MemoryGuardConfig::default()))
    }

    async fn open(dir: &Path) -> BlockSpool {
        BlockSpool::open(settings(dir), guard())
            .await
            .expect("open the spool")
    }

    /// The spool in `dir`, over a queue with `tune` applied to its config.
    async fn open_tuned(dir: &Path, tune: impl FnOnce(SpoolConfig) -> SpoolConfig) -> BlockSpool {
        let settings = settings(dir);
        let config = tune(queue_config(&settings.path));
        BlockSpool::open_with(settings, config, guard())
            .await
            .expect("open the spool")
    }

    /// A block per segment, so damage to one leaves the others whole.
    async fn open_segmented(dir: &Path) -> BlockSpool {
        open_tuned(dir, |queue| queue.segment_bytes(16)).await
    }

    /// Where an entry's length and its body start in a segment's first entry.
    const LENGTH: usize = 0;
    const BODY: usize = 4 + 21;

    /// Flip a bit of the byte `at` in the `segment`th segment file under `dir`.
    fn damage(dir: &Path, segment: usize, at: usize) {
        let file = dir.join("intake").join(format!("{segment}.q"));
        let mut bytes = std::fs::read(&file).expect("read the segment");
        bytes[at] ^= 0x04;
        std::fs::write(&file, bytes).expect("damage it");
    }

    /// Append one block a payload, and return each one's sequence number.
    async fn append_each(spool: &mut BlockSpool, payloads: &[&str]) -> Vec<u64> {
        let mut seqs = Vec::new();
        for payload in payloads {
            let (seq, stored) = spool.append(&[record(None, payload.as_bytes())]).await;
            assert_eq!(stored, 1, "{payload}");
            seqs.push(seq);
        }
        seqs
    }

    /// Replay until nothing more is handed on, as payload and sequence.
    async fn replay_all(spool: &mut BlockSpool) -> Vec<(String, u64)> {
        let mut replayed = Vec::new();
        while let Some(block) = spool.replay().await.expect("replay") {
            assert!(!block.in_place, "the disk had room for a copy");
            for (seq, record) in (block.first..).zip(block.records) {
                let payload = String::from_utf8(record.payload.to_vec()).expect("utf-8");
                replayed.push((payload, seq));
            }
        }
        replayed
    }

    fn payloads(replayed: &[(String, u64)]) -> Vec<&str> {
        replayed
            .iter()
            .map(|(payload, _)| payload.as_str())
            .collect()
    }

    /// Every field comes back, and a block that is not exactly its records --
    /// cut anywhere, padded, or in another layout -- never decodes.
    #[test]
    fn a_block_decodes_to_its_records_or_not_at_all() {
        let mut timed = record(Some("events"), b"{\"a\":1}");
        timed.metadata.timestamp_ms = Some(-1);
        let records = [
            timed,
            record(Some("events"), b""),
            record(None, b"\xff\x00"),
            record(Some(""), b"empty key"),
        ];
        let stamp = Stamp {
            start: 7,
            first: u64::MAX - 9,
            written_ms: 3,
            records: 4,
        };
        let mut block = vec![0; STAMP_BYTES];
        for record in &records {
            let before = block.len();
            assert!(encode(&mut block, record), "{record:?}");
            assert_eq!(block.len() - before, encoded_bytes(record));
        }
        stamp.write(&mut block);

        assert_eq!(Stamp::read(&block), Some(stamp));
        let located = decode(&block).expect("decode");
        assert_eq!(located.len(), records.len());
        for (located, record) in located.iter().zip(&records) {
            assert_eq!(located.key, record.key);
            assert_eq!(&block[located.payload.clone()], &record.payload[..]);
            assert_eq!(located.timestamp_ms, record.metadata.timestamp_ms);
        }

        for cut in 0..block.len() {
            assert_eq!(decode(&block[..cut]), None, "cut to {cut} bytes");
        }
        let mut padded = block.clone();
        padded.push(0);
        assert_eq!(decode(&padded), None);
        block[0] ^= 1;
        assert_eq!(decode(&block), None);
        assert_eq!(decode(br#"{"_raw":"a record in no block at all"}"#), None);
    }

    /// A released block behind one still held stays on disk, so a restart
    /// starts at the oldest record not released.
    #[tokio::test]
    async fn a_block_is_dropped_only_after_every_older_one() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open(dir.path()).await;
        let shared = spool.shared();
        let seqs = append_each(&mut spool, &["one", "two", "three"]).await;
        assert_eq!(shared.held_records(), 3);

        shared.release([seqs[1]]);
        spool.settle(SLICE).await;
        assert_eq!(spool.spool.len(), 3, "the oldest is still held");
        shared.release([seqs[0]]);
        spool.settle(SLICE).await;
        assert_eq!(spool.spool.len(), 1);
        assert_eq!(shared.stats().records, 1);
        drop(spool);

        let mut spool = open(dir.path()).await;
        assert!(spool.replaying(), "one block was not released");
        assert_eq!(payloads(&replay_all(&mut spool).await), ["three"]);
    }

    /// Every record of a block has to be released before it is dropped.
    #[tokio::test]
    async fn a_block_waits_for_each_of_its_records() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open(dir.path()).await;
        let shared = spool.shared();
        let batch = [record(None, b"a"), record(None, b"b"), record(None, b"c")];
        let (first, stored) = spool.append(&batch).await;
        assert_eq!((stored, spool.spool.len()), (3, 1), "one block");

        shared.release([first + 2, first]);
        spool.settle(SLICE).await;
        assert_eq!((shared.held_records(), spool.spool.len()), (1, 1));
        shared.release([first + 1]);
        spool.settle(SLICE).await;
        assert_eq!((shared.held_records(), spool.spool.len()), (0, 0));
        assert_eq!(shared.stats().bytes, 0);
    }

    /// Killed after any number of replayed blocks, and between the copy and
    /// the pop, the next start still replays every record not released.
    #[tokio::test]
    async fn a_kill_at_any_point_of_a_replay_loses_nothing() {
        let all = ["a", "b", "c", "d"];
        for replayed_before_kill in 0..=all.len() {
            let dir = tempfile::tempdir().expect("a spool directory");
            let mut spool = open(dir.path()).await;
            append_each(&mut spool, &all).await;
            drop(spool);

            let mut spool = open(dir.path()).await;
            for _ in 0..replayed_before_kill {
                spool.replay().await.expect("replay").expect("a block");
            }
            if replayed_before_kill < all.len() {
                // The copy is durable and the front not yet popped.
                let mut block = spool.front().await.expect("read").expect("a front");
                let stamp = Stamp {
                    start: spool.start,
                    first: spool.next,
                    ..Stamp::read(&block).expect("a stamp")
                };
                stamp.write(&mut block);
                spool.push(&block, stamp).await.expect("copy");
                spool.spool.sync().await.expect("sync");
            }
            drop(spool);

            let mut spool = open(dir.path()).await;
            let replayed = replay_all(&mut spool).await;
            let mut distinct = payloads(&replayed);
            distinct.sort_unstable();
            distinct.dedup();
            assert_eq!(distinct, all, "killed after {replayed_before_kill} blocks");
            let counted = spool.shared().stats().replayed;
            assert_eq!(counted, replayed.len() as u64);
            // The replayed records are held under their new numbers.
            spool.shared().release(replayed.iter().map(|(_, seq)| *seq));
            spool.settle(SLICE).await;
            assert_eq!(spool.spool.len(), 0);
        }
    }

    /// Over its cap or on a short volume the spool refuses records and says
    /// so, and takes them again by itself once there is room.
    #[tokio::test]
    async fn a_full_spool_refuses_records_until_there_is_room() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open(dir.path()).await;
        let shared = spool.shared();
        spool.settings.max_bytes = 1;
        let seqs = append_each(&mut spool, &["fits"]).await;
        assert!(!shared.stats().degraded, "nothing was refused yet");

        let batch = [record(None, b"x"), record(None, b"y")];
        assert_eq!(spool.append(&batch).await.1, 0);
        assert_eq!(spool.append(&[]).await.1, 0);
        let full = shared.stats();
        assert_eq!((full.refused, full.degraded), (2, true));
        assert_eq!(full.records, 1, "a refused record is not held");

        shared.release(seqs);
        spool.settle(SLICE).await;
        assert!(!shared.stats().degraded, "the release made room");
        assert_eq!(spool.append(&batch).await.1, 2);

        spool.settings.max_bytes = u64::MAX;
        spool.settings.min_free_bytes = u64::MAX;
        assert_eq!(spool.append(&batch).await.1, 0);
        assert!(shared.stats().degraded, "the volume is short");
        spool.settings.min_free_bytes = 0;
        spool.settle(SLICE).await;
        assert!(!shared.stats().degraded, "the volume has room again");
        assert_eq!(spool.append(&batch).await.1, 2);
    }

    /// The cap is met part way through a batch: the records written so far are
    /// kept, and the rest refused.
    #[tokio::test]
    async fn a_batch_is_kept_up_to_the_cap() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open(dir.path()).await;
        spool.settings.max_bytes = 1;
        spool.settings.block_bytes = 1;
        let batch = [record(None, b"kept"), record(None, b"refused")];
        assert_eq!(spool.append(&batch).await.1, 1);
        drop(spool);
        let mut spool = open(dir.path()).await;
        assert_eq!(payloads(&replay_all(&mut spool).await), ["kept"]);
    }

    /// With no room for a copy, replay hands on the front block alone, waits
    /// for its records, drops it and goes on.
    #[tokio::test]
    async fn a_replay_with_no_room_to_copy_goes_on_a_block_at_a_time() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open(dir.path()).await;
        append_each(&mut spool, &["a", "b", "c"]).await;
        drop(spool);

        // scalo's own cap at one byte refuses every push, as a full disk does.
        let mut spool = open_tuned(dir.path(), |queue| queue.max_size_bytes(1)).await;
        let shared = spool.shared();
        assert_eq!(spool.append(&[record(None, b"x")]).await.1, 0);
        spool.settle(SLICE).await;
        assert!(shared.stats().degraded, "a failed write is not yet over");
        for payload in ["a", "b", "c"] {
            let block = spool.replay().await.expect("replay").expect("a block");
            assert!(block.in_place, "{payload} was copied to a full spool");
            assert_eq!(&block.records[0].payload[..], payload.as_bytes());
            assert!(
                spool.replay().await.expect("replay").is_none(),
                "nothing more while {payload} is held"
            );
            spool.settle(SLICE).await;
            assert_eq!(shared.held_records(), 1, "{payload} is not released yet");
            shared.release([block.first]);
            spool.settle(SLICE).await;
            assert_eq!(shared.held_records(), 0);
        }
        assert!(
            spool.replay().await.expect("replay").is_none(),
            "every block was archived"
        );
        assert!(!spool.replaying(), "the backlog is done");
        assert_eq!(spool.spool.len(), 0);
    }

    /// A block that cannot be decoded is never dropped: its bytes go to a
    /// file, it is counted, and the blocks behind it replay.
    #[tokio::test]
    async fn an_undecodable_block_is_kept_in_a_file_and_replay_goes_on() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open(dir.path()).await;
        let foreign = b"{\"no\":\"stamp\"}";
        spool.spool.push(foreign).await.expect("push");
        let mut short = vec![0; STAMP_BYTES];
        Stamp {
            start: 1,
            first: 0,
            written_ms: 0,
            records: 2,
        }
        .write(&mut short);
        spool.spool.push(&short).await.expect("push");
        append_each(&mut spool, &["good"]).await;
        let kept_dir = spool.settings.path.join(UNREADABLE_DIR);
        drop(spool);
        // What a process killed part way through keeping a block leaves.
        std::fs::create_dir_all(&kept_dir).expect("create");
        let unfinished =
            ["0123-5.partial", ".0123-5.block.1.0.tmp"].map(|name| kept_dir.join(name));
        for file in &unfinished {
            std::fs::write(file, b"par").expect("write");
        }

        let mut spool = open(dir.path()).await;
        assert!(unfinished.iter().all(|file| !file.exists()), "left behind");
        assert_eq!(payloads(&replay_all(&mut spool).await), ["good"]);
        assert_eq!(spool.shared().stats().set_aside, 2);
        let mut kept: Vec<Vec<u8>> = SetAside::under(&spool.settings.path)
            .parts
            .iter()
            .map(|file| std::fs::read(file).expect("read"))
            .collect();
        kept.sort();
        let mut expected = vec![foreign.to_vec(), short];
        expected.sort();
        assert_eq!(kept, expected);
        drop(spool);

        assert_eq!(open(dir.path()).await.shared().stats().set_aside, 2);
    }

    /// The stamp of the block behind a damaged one shows how many records went
    /// with it.
    #[tokio::test]
    async fn records_lost_with_a_damaged_block_are_counted() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open_segmented(dir.path()).await;
        append_each(&mut spool, &["a"]).await;
        let damaged = [record(None, b"b"), record(None, b"c"), record(None, b"d")];
        assert_eq!(spool.append(&damaged).await.1, 3);
        append_each(&mut spool, &["e"]).await;
        drop(spool);
        damage(dir.path(), 1, BODY);

        let mut spool = open_segmented(dir.path()).await;
        assert_eq!(payloads(&replay_all(&mut spool).await), ["a", "e"]);
        assert_eq!(spool.shared().stats().missing, 3);
    }

    /// Damage to a block whose records are in the pipeline sets it aside when
    /// its turn comes to be dropped. The one behind it stays held.
    #[tokio::test]
    async fn a_held_block_damaged_on_disk_is_set_aside_and_forgotten() {
        for at in [LENGTH, BODY] {
            let dir = tempfile::tempdir().expect("a spool directory");
            let mut spool = open_segmented(dir.path()).await;
            let shared = spool.shared();
            let seqs = append_each(&mut spool, &["a", "b", "c"]).await;
            damage(dir.path(), 1, at);

            shared.release([seqs[0], seqs[1]]);
            spool.settle(SLICE).await;
            let stats = shared.stats();
            assert_eq!((stats.set_aside, stats.records), (1, 1), "byte {at}");
            assert!(!stats.degraded, "byte {at}");
            shared.release([seqs[2]]);
            shared.release(append_each(&mut spool, &["new"]).await);
            spool.settle(SLICE).await;
            assert_eq!((shared.held_records(), spool.spool.len()), (0, 0));
        }
    }

    /// Damage to a block, at either end of the queue or between two others,
    /// costs that block alone: its bytes are set aside and the rest replay. A
    /// last block that fails its check can be a torn write, so it counts apart.
    #[tokio::test]
    async fn a_damaged_block_is_set_aside_and_the_rest_replay() {
        // With no checksum the same damage reaches the decompressor.
        for (at, crc) in [(LENGTH, true), (BODY, true), (BODY, false)] {
            for (blocks, damaged) in [(3, 0), (3, 1), (3, 2), (1, 0)] {
                let case = format!("byte {at}, checksum {crc}, block {damaged} of {blocks}");
                let dir = tempfile::tempdir().expect("a spool directory");
                let tune = |queue: SpoolConfig| queue.crc(crc).segment_bytes(16);
                let mut all = vec!["a", "b", "c"];
                all.truncate(blocks);
                let mut spool = open_tuned(dir.path(), tune).await;
                append_each(&mut spool, &all).await;
                drop(spool);
                damage(dir.path(), damaged, at);

                let mut spool = open_tuned(dir.path(), tune).await;
                let replayed = replay_all(&mut spool).await;
                all.remove(damaged);
                assert_eq!(payloads(&replayed), all, "{case}");
                let stats = spool.shared().stats();
                let tail = u64::from(damaged + 1 == blocks && crc);
                assert_eq!(
                    (stats.set_aside, stats.cut_tails),
                    (1 - tail, tail),
                    "{case}"
                );
                assert!(!stats.degraded && !spool.replaying(), "{case}");

                append_each(&mut spool, &["new"]).await;
                drop(spool);
                all.push("new");
                let mut spool = open_tuned(dir.path(), tune).await;
                assert_eq!(payloads(&replay_all(&mut spool).await), all, "{case}");
            }
        }
    }

    /// A damaged length hides where the next block starts, so the rest of its
    /// segment is set aside with it and replay goes on at the next segment,
    /// through a restart on either side of the damage.
    #[tokio::test]
    async fn a_damaged_length_costs_no_block_outside_its_segment() {
        let tune = |queue: SpoolConfig| queue.compress(false).segment_bytes(300);
        let dir = tempfile::tempdir().expect("a spool directory");
        let segment = dir.path().join("intake").join("0.q");
        let all: Vec<String> = (0..9).map(|id| format!("block-{id}")).collect();
        let all: Vec<&str> = all.iter().map(String::as_str).collect();
        let mut spool = open_tuned(dir.path(), tune).await;
        append_each(&mut spool, &all[..1]).await;
        let second = std::fs::metadata(&segment).expect("the first segment");
        append_each(&mut spool, &all[1..]).await;
        drop(spool);
        let first_segment = std::fs::read(&segment).expect("read the first segment");
        let shares_it = |payload: &str| {
            let mut windows = first_segment.windows(payload.len());
            windows.any(|bytes| bytes == payload.as_bytes())
        };
        assert!(
            shares_it(all[2]) && !shares_it(all[8]),
            "the segments moved"
        );
        let second = usize::try_from(second.len()).expect("a small segment");
        damage(dir.path(), 0, second);

        let mut spool = open_tuned(dir.path(), tune).await;
        let front = spool.replay().await.expect("replay").expect("a block");
        assert_eq!(&front.records[0].payload[..], all[0].as_bytes());
        drop(spool);

        // The copy of the first block is behind the rest now.
        let mut reached = all.clone();
        reached.retain(|payload| !shares_it(payload));
        reached.push(all[0]);
        for restart in 1..=2 {
            let mut spool = open_tuned(dir.path(), tune).await;
            assert!(spool.replaying(), "restart {restart}");
            let replayed = replay_all(&mut spool).await;
            assert_eq!(payloads(&replayed), reached, "restart {restart}");
            assert_eq!(spool.shared().stats().set_aside, 1);
        }
    }

    /// Records whose sync fails are refused although they were written, and
    /// pushes are taken again once a sync lands.
    #[cfg(unix)]
    #[tokio::test]
    async fn records_whose_sync_fails_are_refused() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open_segmented(dir.path()).await;
        append_each(&mut spool, &["a"]).await;
        drop(spool);
        let mut spool = open_segmented(dir.path()).await;
        // The first sync after an open reaches every segment by its path.
        let segment = dir.path().join("intake").join("0.q");
        let hidden = dir.path().join("hidden");
        std::fs::rename(&segment, &hidden).expect("hide the segment");
        // A link to itself fails every open, for root too.
        std::os::unix::fs::symlink("0.q", &segment).expect("a segment nothing opens");
        let (_, stored) = spool.append(&[record(None, b"b")]).await;
        assert_eq!(stored, 0, "answered for with no sync");
        assert_eq!(spool.spool.len(), 2, "the write itself failed");
        assert!(spool.shared().stats().degraded, "health does not show it");

        // Renaming over the link replaces it.
        std::fs::rename(&hidden, &segment).expect("put the segment back");
        append_each(&mut spool, &["c"]).await;
        assert!(!spool.shared().stats().degraded, "it syncs again");
        assert_eq!(payloads(&replay_all(&mut spool).await), ["a"]);
    }

    /// A read that fails shows in health, is not tried again at once, and
    /// goes on by itself once the disk answers, with nothing lost.
    #[tokio::test]
    async fn a_read_that_fails_is_retried_until_it_succeeds() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open_segmented(dir.path()).await;
        append_each(&mut spool, &["a", "b", "c"]).await;
        drop(spool);
        let mut spool = open_segmented(dir.path()).await;
        let first = spool.replay().await.expect("replay").expect("a block");
        assert_eq!(&first.records[0].payload[..], b"a");
        // After the first sync, which reaches every segment by its path.
        let segment = dir.path().join("intake").join("1.q");
        let hidden = dir.path().join("hidden");
        std::fs::rename(&segment, &hidden).expect("hide the segment");
        // A folder opens and then fails every read, as a bad disk does.
        std::fs::create_dir(&segment).expect("an unreadable segment");
        // Past the tries that set damage aside, which this is not.
        for attempt in 1..=READ_ATTEMPTS + 1 {
            let outcome = spool.replay().await;
            assert!(outcome.is_err(), "attempt {attempt}: {outcome:?}");
            assert!(spool.shared().stats().degraded, "health does not show it");
            assert!(
                spool.replay().await.expect("backing off").is_none(),
                "it was read again at once"
            );
            spool.retry_at = None;
        }

        std::fs::remove_dir(&segment).expect("clear the way");
        std::fs::rename(&hidden, &segment).expect("put the segment back");
        assert_eq!(payloads(&replay_all(&mut spool).await), ["b", "c"]);
        let stats = spool.shared().stats();
        assert_eq!((stats.set_aside, stats.missing), (0, 0));
        assert!(!stats.degraded, "it reads again");
    }

    /// A segment somebody removed is passed, and its records are counted.
    #[tokio::test]
    async fn a_removed_segment_is_passed_and_counted() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open_segmented(dir.path()).await;
        append_each(&mut spool, &["a", "b", "c"]).await;
        drop(spool);
        let mut spool = open_segmented(dir.path()).await;
        let first = spool.replay().await.expect("replay").expect("a block");
        assert_eq!(&first.records[0].payload[..], b"a");
        std::fs::remove_file(dir.path().join("intake").join("1.q")).expect("remove the segment");
        assert_eq!(payloads(&replay_all(&mut spool).await), ["c"]);
        assert_eq!(spool.shared().stats().missing, 1);
    }

    /// A last write cut short anywhere is kept and counted apart from damage,
    /// and the blocks before it replay.
    #[tokio::test]
    async fn a_last_write_cut_short_counts_apart() {
        for left in [2, 4, BODY + 1] {
            let dir = tempfile::tempdir().expect("a spool directory");
            let mut spool = open(dir.path()).await;
            append_each(&mut spool, &["a", "b"]).await;
            let segment = dir.path().join("intake").join("0.q");
            let whole = std::fs::metadata(&segment).expect("the segment").len();
            append_each(&mut spool, &["c"]).await;
            drop(spool);
            let mut bytes = std::fs::read(&segment).expect("read the segment");
            bytes.truncate(usize::try_from(whole).expect("a small segment") + left);
            std::fs::write(&segment, bytes).expect("cut it");

            let mut spool = open(dir.path()).await;
            let replayed = replay_all(&mut spool).await;
            assert_eq!(payloads(&replayed), ["a", "b"], "{left} bytes of it");
            let stats = spool.shared().stats();
            assert_eq!((stats.set_aside, stats.cut_tails), (0, 1), "{left} bytes");
        }
    }

    /// A damaged length in the newest segment is met at open, which cuts the
    /// blocks behind it off too. They were answered for, so they count as
    /// damaged, also when the length now runs past the end of the file.
    #[tokio::test]
    async fn blocks_cut_off_behind_a_damaged_length_count_as_damaged() {
        for (byte, bit) in [(0, 0x04), (0, 0x02), (1, 0x80)] {
            cut_behind_a_damaged_length(byte, bit).await;
        }
    }

    async fn cut_behind_a_damaged_length(byte: usize, bit: u8) {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open(dir.path()).await;
        append_each(&mut spool, &["a"]).await;
        let segment = dir.path().join("intake").join("0.q");
        let second = std::fs::metadata(&segment).expect("the segment").len();
        append_each(&mut spool, &["b", "c"]).await;
        drop(spool);
        let second = usize::try_from(second).expect("a small segment");
        let whole = std::fs::read(&segment).expect("read the segment");
        let mut damaged = whole.clone();
        damaged[second + byte] ^= bit;
        std::fs::write(&segment, damaged).expect("damage it");

        let mut spool = open(dir.path()).await;
        assert_eq!(payloads(&replay_all(&mut spool).await), ["a"]);
        let stats = spool.shared().stats();
        assert_eq!((stats.set_aside, stats.cut_tails), (1, 0), "{byte} {bit}");
        assert_eq!(spool.aside_bytes, (whole.len() - second) as u64);
    }

    /// A segment that lost its end is set aside, wherever it was cut, and
    /// replay goes on at the next.
    #[tokio::test]
    async fn a_segment_cut_short_is_set_aside() {
        for left in [0, 2, 4, BODY] {
            let dir = tempfile::tempdir().expect("a spool directory");
            let mut spool = open_segmented(dir.path()).await;
            append_each(&mut spool, &["a", "b", "c"]).await;
            drop(spool);
            let segment = dir.path().join("intake").join("1.q");
            let mut bytes = std::fs::read(&segment).expect("read the segment");
            bytes.truncate(left);
            std::fs::write(&segment, bytes).expect("cut it");

            let mut spool = open_segmented(dir.path()).await;
            let replayed = replay_all(&mut spool).await;
            assert_eq!(payloads(&replayed), ["a", "c"], "{left} bytes left");
            let stats = spool.shared().stats();
            assert_eq!((stats.set_aside, stats.missing), (1, 1), "{left} bytes");
        }
    }

    /// Damage that cannot be set aside yet holds the spool up only until it
    /// can, with no restart.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failed_set_aside_recovers_without_a_restart() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("a spool directory");
        let path = dir.path().join("intake");
        let allow = |mode| {
            let mode = std::fs::Permissions::from_mode(mode);
            std::fs::set_permissions(&path, mode).expect("change the mode");
        };
        let mut spool = open_segmented(dir.path()).await;
        append_each(&mut spool, &["a", "b"]).await;
        drop(spool);
        damage(dir.path(), 0, LENGTH);

        let mut spool = open_segmented(dir.path()).await;
        allow(0o555);
        let probe = path.join("probe");
        if std::fs::write(&probe, b"").is_ok() {
            println!("SKIP: this user, such as root, writes to a read-only directory");
            return;
        }
        spool.replay().await.expect_err("it was set aside");
        assert!(spool.shared().stats().degraded, "health does not show it");
        allow(0o755);
        spool.retry_at = None;
        assert_eq!(payloads(&replay_all(&mut spool).await), ["b"]);
        let stats = spool.shared().stats();
        assert_eq!((stats.set_aside, stats.degraded), (1, false));
    }

    /// Bytes that cannot be kept are not reported as kept, leave no part of a
    /// file behind, and are kept once by the retry.
    #[test]
    fn a_block_kept_in_a_file_is_whole_or_absent() {
        let dir = tempfile::tempdir().expect("a directory");
        let kept = dir.path().join(UNREADABLE_DIR);
        std::fs::write(&kept, b"a file where the directory goes").expect("write");
        keep_block(&kept, b"block").expect_err("there is no directory");
        std::fs::remove_file(&kept).expect("clear the way");

        let file = keep_block(&kept, b"block").expect("keep it");
        assert_eq!(keep_block(&kept, b"block").expect("keep it again"), file);
        assert_eq!(std::fs::read(&file).expect("read"), b"block");
        // A directory where the kept file goes fails the rename, past the write.
        std::fs::remove_file(&file).expect("remove it");
        std::fs::create_dir(&file).expect("block the rename");
        keep_block(&kept, b"block").expect_err("the rename landed");
        let left = std::fs::read_dir(&kept).expect("list").count();
        assert_eq!(left, 1, "a partial file is left");
    }

    /// A directory nobody archives from is told apart from one in use and one
    /// drained, and looking at it changes none of them.
    #[tokio::test]
    async fn a_directory_left_behind_reports_what_it_holds() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let path = dir.path().join("intake");
        assert_eq!(left_in(&path).await, LeftIn::Missing);
        assert!(!path.exists(), "looking created the directory");
        std::fs::create_dir(&path).expect("a mount point");
        assert_eq!(left_in(&path).await, LeftIn::Missing);

        let mut spool = open(dir.path()).await;
        append_each(&mut spool, &["a"]).await;
        assert_eq!(left_in(&path).await, LeftIn::InUse);
        drop(spool);
        for _ in 0..2 {
            let left = left_in(&path).await;
            assert!(
                matches!(left, LeftIn::Queued { bytes } if bytes > 0),
                "{left:?}"
            );
        }

        let mut spool = open(dir.path()).await;
        let replayed = replay_all(&mut spool).await;
        assert_eq!(payloads(&replayed), ["a"], "the look handed it on");
        spool.shared().release(replayed.iter().map(|(_, seq)| *seq));
        spool.settle(SLICE).await;
        spool.close().await;
        assert_eq!(left_in(&path).await, LeftIn::Nothing);

        keep_block(&path.join(UNREADABLE_DIR), b"block").expect("keep a block");
        assert_eq!(left_in(&path).await, LeftIn::Damaged { set_aside: 1 });
        std::fs::remove_dir_all(&path).expect("clear the way");
        std::fs::write(&path, b"").expect("a file where the directory goes");
        assert!(matches!(left_in(&path).await, LeftIn::Unreadable { .. }));
    }

    /// Looking moves a damaged block aside, and every later look reports it.
    #[tokio::test]
    async fn a_directory_whose_only_block_is_damaged_never_reads_as_empty() {
        for at in [LENGTH, BODY] {
            let dir = tempfile::tempdir().expect("a spool directory");
            let mut spool = open(dir.path()).await;
            append_each(&mut spool, &["a"]).await;
            drop(spool);
            damage(dir.path(), 0, at);
            for _ in 0..2 {
                let left = left_in(&dir.path().join("intake")).await;
                assert_eq!(left, LeftIn::Damaged { set_aside: 1 }, "byte {at}");
            }
        }
    }

    /// What a restart finds wrong with the queue a stopped process left.
    #[derive(Debug, Clone, Copy)]
    enum Fault {
        None,
        /// This byte of this segment is damaged.
        Damaged(usize, usize),
        Removed(usize),
        NoMark,
    }

    /// A replay is whole only when every block still queued was handed on, at
    /// either end of the queue and between, through a kill part way. A loss is
    /// remembered until the staged files are settled.
    #[tokio::test]
    async fn a_replay_is_whole_only_with_every_block_handed_on() {
        for fault in [
            Fault::None,
            Fault::Damaged(1, BODY),
            Fault::Damaged(2, BODY),
            Fault::Damaged(3, BODY),
            Fault::Damaged(3, LENGTH),
            Fault::Removed(1),
            Fault::Removed(2),
            Fault::Removed(3),
            Fault::NoMark,
        ] {
            let expected = match fault {
                Fault::None => Replay::Whole,
                _ => Replay::Damaged,
            };
            for killed_after in 0..=2 {
                let case = format!("{fault:?}, killed after {killed_after}");
                let dir = tempfile::tempdir().expect("a spool directory");
                let path = dir.path().join("intake");
                let mut spool = open_segmented(dir.path()).await;
                // The first start has no mark and no staged file.
                staged_files_settled(&path).expect("settle");
                let seqs = append_each(&mut spool, &["released", "a", "b", "c"]).await;
                spool.shared().release([seqs[0]]);
                spool.settle(SLICE).await;
                drop(spool);
                match fault {
                    Fault::None => {}
                    Fault::Damaged(segment, at) => damage(dir.path(), segment, at),
                    Fault::Removed(segment) => {
                        let segment = path.join(format!("{segment}.q"));
                        std::fs::remove_file(segment).expect("remove the segment");
                    }
                    Fault::NoMark => {
                        std::fs::remove_file(path.join(MARK_FILE)).expect("remove the mark");
                    }
                }

                let mut spool = open_segmented(dir.path()).await;
                assert_eq!(spool.shared().stats().replay, Replay::Running, "{case}");
                for _ in 0..killed_after {
                    spool.replay().await.expect("replay").expect("a block");
                }
                drop(spool);
                for restart in 1..=2 {
                    let mut spool = open_segmented(dir.path()).await;
                    replay_all(&mut spool).await;
                    let replay = spool.shared().stats().replay;
                    assert_eq!(replay, expected, "{case}, restart {restart}");
                }

                staged_files_settled(&path).expect("settle");
                let mut spool = open_segmented(dir.path()).await;
                replay_all(&mut spool).await;
                let replay = spool.shared().stats().replay;
                assert_eq!(replay, Replay::Whole, "{case}, once settled");
            }
        }
    }

    /// An empty queue is whole when its blocks were archived, and not when its
    /// segment is gone.
    #[tokio::test]
    async fn an_empty_queue_is_whole_only_when_its_blocks_were_archived() {
        for (archived, expected) in [(true, Replay::Whole), (false, Replay::Damaged)] {
            let dir = tempfile::tempdir().expect("a spool directory");
            let mut spool = open(dir.path()).await;
            staged_files_settled(&spool.settings.path).expect("settle");
            let seqs = append_each(&mut spool, &["a"]).await;
            if archived {
                spool.shared().release(seqs);
                spool.settle(SLICE).await;
            }
            drop(spool);
            if !archived {
                let segment = dir.path().join("intake").join("0.q");
                std::fs::remove_file(segment).expect("remove the segment");
            }
            let spool = open(dir.path()).await;
            assert!(!spool.replaying());
            assert_eq!(spool.shared().stats().replay, expected);
        }
    }

    /// A block lost while its records are in the pipeline makes the next
    /// start's replay a damaged one.
    #[tokio::test]
    async fn a_held_block_lost_while_running_reaches_the_next_start() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open_segmented(dir.path()).await;
        staged_files_settled(&spool.settings.path).expect("settle");
        let seqs = append_each(&mut spool, &["a", "b", "c"]).await;
        damage(dir.path(), 1, BODY);
        spool.shared().release([seqs[0], seqs[1]]);
        spool.settle(SLICE).await;
        append_each(&mut spool, &["d"]).await;
        drop(spool);

        let mut spool = open_segmented(dir.path()).await;
        assert_eq!(payloads(&replay_all(&mut spool).await), ["c", "d"]);
        assert_eq!(spool.shared().stats().replay, Replay::Damaged);
    }

    /// The block to be written counts against the cap.
    #[tokio::test]
    async fn a_block_that_would_pass_the_cap_is_refused() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open(dir.path()).await;
        let mut payload = vec![0_u8; 10_000];
        rand::fill(&mut payload[..]);
        let batch = [record(None, &payload)];
        spool.settings.max_bytes = 15_000;
        assert_eq!(spool.append(&batch).await.1, 1);
        assert_eq!(spool.append(&batch).await.1, 0);
        spool.settle(SLICE).await;
        assert!(spool.shared().stats().degraded, "it still has no room");
        spool.settings.max_bytes = 25_000;
        assert_eq!(spool.append(&batch).await.1, 1);
    }

    /// A volume smaller than the free space kept would refuse every push, so
    /// it fails the start and names the setting.
    #[tokio::test]
    async fn a_volume_smaller_than_its_free_space_floor_fails_the_start() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let settings = SpoolSettings {
            min_free_bytes: u64::MAX,
            ..settings(dir.path())
        };
        let refused = BlockSpool::open(settings, guard()).await.err();
        let error = refused.expect("a spool that takes nothing").to_string();
        assert!(error.contains("grpc.spool.min_free_bytes"), "{error}");
    }

    /// Settle until `done`, failing after five seconds.
    async fn settle_until(spool: &mut BlockSpool, what: &str, done: impl Fn(&SpoolStats) -> bool) {
        let shared = spool.shared();
        let started = Instant::now();
        while !done(&shared.stats()) {
            assert!(started.elapsed() < SLICE, "timed out waiting until {what}");
            spool.settle(SLICE).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The spool in `dir`, taking at most `items` blocks.
    async fn open_holding(dir: &Path, items: usize) -> BlockSpool {
        open_tuned(dir, |queue| queue.max_items(items)).await
    }

    /// A write that failed on a volume with room leaves the spool degraded
    /// only until writes land again, with no push needed to find out.
    #[tokio::test]
    async fn a_failed_write_clears_by_itself() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open_holding(dir.path(), 1).await;
        let shared = spool.shared();
        let seqs = append_each(&mut spool, &["one"]).await;
        assert_eq!(spool.append(&[record(None, b"two")]).await.1, 0);
        assert!(shared.stats().degraded, "the write failed");
        shared.release(seqs);
        settle_until(&mut spool, "it is healthy again", |now| !now.degraded).await;
        assert_eq!(spool.append(&[record(None, b"two")]).await.1, 1);
    }

    /// Replay leaves the free space an archive file needs, and archives from
    /// the front once a copy would take it.
    #[tokio::test]
    async fn a_replay_never_copies_into_the_free_space_kept_back() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open(dir.path()).await;
        append_each(&mut spool, &["a"]).await;
        drop(spool);
        let mut spool = open(dir.path()).await;
        spool.settings.min_free_bytes = u64::MAX;
        let block = spool.replay().await.expect("replay").expect("a block");
        assert!(block.in_place, "a copy was written below the floor");
    }

    /// Records archived from the front leave no gap for the next start to
    /// count as lost.
    #[tokio::test]
    async fn a_replay_from_the_front_is_not_counted_as_a_loss() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open(dir.path()).await;
        append_each(&mut spool, &["a", "b"]).await;
        drop(spool);

        let mut spool = open_holding(dir.path(), 3).await;
        append_each(&mut spool, &["c"]).await;
        let front = spool.replay().await.expect("replay").expect("a block");
        assert!(front.in_place, "a copy fitted a full queue");
        spool.shared().release([front.first]);
        spool.settle(SLICE).await;
        append_each(&mut spool, &["d"]).await;
        drop(spool);

        let mut spool = open(dir.path()).await;
        assert_eq!(payloads(&replay_all(&mut spool).await), ["b", "c", "d"]);
        assert_eq!(spool.shared().stats().missing, 0);
    }

    /// What is set aside takes room under the cap, and stops counting once an
    /// operator removes it.
    #[tokio::test]
    async fn what_is_set_aside_counts_until_it_is_removed() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let aside = dir.path().join("intake").join("corrupt-20260101-000000-1");
        std::fs::create_dir_all(&aside).expect("a queue set aside");
        std::fs::write(aside.join("0.q"), [0; 1000]).expect("its segment");
        let mut spool = open(dir.path()).await;
        spool.settings.max_bytes = 900;
        assert_eq!(spool.shared().stats().set_aside, 1);
        assert_eq!(spool.append(&[record(None, b"x")]).await.1, 0);

        std::fs::remove_dir_all(&aside).expect("the operator removes it");
        spool.aside_counted = None;
        settle_until(&mut spool, "nothing is set aside", |now| now.set_aside == 0).await;
        assert_eq!(spool.append(&[record(None, b"x")]).await.1, 1);
    }

    /// The age is that of the oldest record not archived: a backlog block not
    /// yet replayed counts, and a released one still queued does not.
    #[tokio::test]
    async fn the_oldest_age_covers_the_backlog_and_no_released_block() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open(dir.path()).await;
        let stamp = Stamp {
            start: 1,
            first: 0,
            written_ms: 1,
            records: 1,
        };
        let mut block = vec![0; STAMP_BYTES];
        assert!(encode(&mut block, &record(None, b"old")));
        stamp.write(&mut block);
        spool.spool.push(&block).await.expect("push");
        drop(spool);

        let mut spool = open(dir.path()).await;
        let shared = spool.shared();
        assert!(shared.stats().oldest_secs > 0, "the backlog has no age");
        let replayed = replay_all(&mut spool).await;
        assert!(
            shared.stats().oldest_secs > 0,
            "the replayed block has none"
        );
        shared.release(replayed.iter().map(|(_, seq)| *seq));
        assert_eq!(shared.stats().oldest_secs, 0, "it is released");
    }

    /// A record zstd cannot shrink, at the largest size the config allows,
    /// still fits one entry.
    #[tokio::test]
    async fn the_largest_record_the_config_allows_fits_a_block() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open(dir.path()).await;
        let mut payload = vec![0_u8; MAX_SPOOLED_RECORD_BYTES];
        rand::fill(&mut payload[..]);
        let batch = [record(None, b"small"), record(Some("k"), &payload)];
        assert_eq!(spool.append(&batch).await.1, 2);
        assert_eq!(spool.spool.len(), 2, "the large one has a block to itself");
        drop(spool);

        let mut spool = open(dir.path()).await;
        let small = spool.replay().await.expect("replay").expect("a block");
        assert_eq!(&small.records[0].payload[..], b"small");
        let large = spool.replay().await.expect("replay").expect("a block");
        assert!(large.records[0].payload == payload, "the bytes differ");
    }
}
