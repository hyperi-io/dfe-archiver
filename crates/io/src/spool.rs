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

use bytes::Bytes;
use dfe_archiver_core::{Error, Result};
use scalo::memory::MemoryGuard;
use scalo::spool::{Spool, SpoolConfig};
use scalo::transport::Record;
use std::collections::VecDeque;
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

/// The prefix scalo gives a directory it moves a damaged queue into. It leaves
/// every directory with this prefix in place, so blocks set aside live in one.
const ASIDE_PREFIX: &str = "corrupt-";

/// Where a block that cannot be decoded is kept, inside the spool's directory.
const UNREADABLE_DIR: &str = "corrupt-blocks";

/// Where the spool lives and what it may hold.
#[derive(Debug, Clone)]
pub struct SpoolSettings {
    /// The spool's directory.
    pub path: PathBuf,
    /// Queued bytes past which a push is refused.
    pub max_bytes: u64,
    /// Free bytes on the volume below which a push is refused, so a restart
    /// has room to replay.
    pub min_free_bytes: u64,
    /// Bytes of records a block takes before it is written.
    pub block_bytes: usize,
}

/// What the spool holds and has done, for the gauges and the health check.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpoolStats {
    /// Bytes queued on disk.
    pub bytes: u64,
    /// Records handed to the pipeline and not yet released.
    pub records: u64,
    /// Seconds since the oldest unreleased block was written.
    pub oldest_secs: u64,
    /// Records an earlier process left, handed to the pipeline by this one.
    pub replayed: u64,
    /// Records refused, each for its sender to send again.
    pub refused: u64,
    /// Records known missing from the queue, from a gap between two blocks.
    pub missing: u64,
    /// Damaged queues and unreadable blocks set aside for an operator.
    pub set_aside: u64,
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
}

/// What the spool's owner and the pipeline share.
#[derive(Debug, Default)]
pub struct SpoolShared {
    ledger: parking_lot::Mutex<Ledger>,
    /// Woken by a release, so its blocks are popped without waiting for a push.
    released: Notify,
    bytes: AtomicU64,
    replayed: AtomicU64,
    refused: AtomicU64,
    missing: AtomicU64,
    set_aside: AtomicU64,
    /// Pushes are being refused.
    refusing: AtomicBool,
    /// The front of the queue cannot be read or popped.
    stuck: AtomicBool,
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
        let (records, oldest_ms) = {
            let ledger = self.ledger.lock();
            let oldest_ms = ledger.tracked().map(|block| block.written_ms).min();
            (ledger.records(), oldest_ms)
        };
        SpoolStats {
            bytes: self.bytes.load(Ordering::Relaxed),
            records,
            oldest_secs: oldest_ms.map_or(0, |ms| now_ms().saturating_sub(ms) / 1000),
            replayed: self.replayed.load(Ordering::Relaxed),
            refused: self.refused.load(Ordering::Relaxed),
            missing: self.missing.load(Ordering::Relaxed),
            set_aside: self.set_aside.load(Ordering::Relaxed),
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

/// What has been set aside under `path`: each queue scalo moved there, and
/// each block that could not be decoded.
fn set_aside_under(path: &Path) -> Vec<PathBuf> {
    let list = |dir: &Path| -> Vec<PathBuf> {
        std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .filter_map(|entry| Some(entry.ok()?.path()))
            .collect()
    };
    let mut found = Vec::new();
    for entry in list(path) {
        let Some(name) = entry.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if name == UNREADABLE_DIR {
            found.extend(list(&entry));
        } else if name.starts_with(ASIDE_PREFIX) && entry.is_dir() {
            found.push(entry);
        }
    }
    found.sort();
    found
}

/// Write `block` to `file` under `dir`, on disk when this returns.
fn keep_block(dir: &Path, file: &Path, block: &[u8]) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    std::fs::write(file, block)?;
    std::fs::File::open(file)?.sync_all()?;
    std::fs::File::open(dir)?.sync_all()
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
    /// The last write failed with room on the volume, so room alone does not
    /// say the next will land.
    write_failed: bool,
    /// The block being built, reused.
    scratch: Vec<u8>,
}

impl BlockSpool {
    /// Open the spool, creating it if absent.
    ///
    /// # Errors
    /// Returns an error when another process holds the spool, or it cannot be
    /// opened or created.
    pub async fn open(settings: SpoolSettings, guard: Arc<MemoryGuard>) -> Result<Self> {
        // Each batch is synced once by `append`, so a timed sync has nothing to add.
        let config = SpoolConfig::new(&settings.path)
            .compress(true)
            .sync_interval_ms(0);
        Self::open_with(settings, config, guard).await
    }

    async fn open_with(
        settings: SpoolSettings,
        config: SpoolConfig,
        guard: Arc<MemoryGuard>,
    ) -> Result<Self> {
        let spool = Spool::open(config)
            .await
            .map_err(|e| Error::storage_with("opening the intake spool", e))?
            .with_memory_guard(guard);
        let mut this = Self {
            spool,
            settings,
            shared: Arc::default(),
            start: rand::random(),
            next: 0,
            replaying: false,
            last_replayed: None,
            no_room_to_copy: false,
            write_failed: false,
            scratch: Vec::new(),
        };
        // An error counts as backlog: something is there that cannot be read yet.
        this.replaying = !matches!(this.spool.peek().await, Ok(None));
        this.report_set_aside();
        this.publish_bytes();
        let short = !this.has_room();
        this.set_refusing(short.then_some("it is at its cap or the volume is short of free space"));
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

    /// Whether a push may be taken: the spool is under its cap, and the volume
    /// keeps the room a replay needs.
    fn has_room(&self) -> bool {
        self.queued_bytes() < self.settings.max_bytes
            && fs2::available_space(&self.settings.path)
                .is_ok_and(|free| free >= self.settings.min_free_bytes)
    }

    fn publish_bytes(&self) {
        self.shared
            .bytes
            .store(self.queued_bytes(), Ordering::Relaxed);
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
                max_bytes = self.settings.max_bytes,
                min_free_bytes = self.settings.min_free_bytes,
                why,
                "The intake spool cannot take records; pushes are refused and their senders retry"
            );
        } else {
            info!(bytes, "The intake spool takes records again");
        }
    }

    /// Record whether the front of the queue can be read, logging each change once.
    fn set_stuck(&self, error: Option<&Error>) {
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

    /// Count what lies set aside, and name it when there is more than before.
    fn report_set_aside(&self) {
        let found = set_aside_under(&self.settings.path);
        let count = found.len() as u64;
        if count > self.shared.set_aside.swap(count, Ordering::Relaxed) {
            error!(
                found = ?found,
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
        while taken < records.len() {
            if !self.has_room() {
                why = Some("it is at its cap or the volume is short of free space".to_string());
                break;
            }
            let count = self.build(&records[taken..]);
            match self.push_built(count).await {
                Ok(block) => {
                    taken += count;
                    written.push(block);
                }
                Err(e) => {
                    why = Some(e.to_string());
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
        }
        self.shared.ledger.lock().blocks.extend(written);
        self.publish_bytes();
        let refused = (records.len() - taken) as u64;
        self.shared.refused.fetch_add(refused, Ordering::Relaxed);
        self.write_failed = why.is_some() && self.has_room();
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
    async fn peek(&mut self) -> Result<Option<Vec<u8>>> {
        self.spool
            .peek()
            .await
            .map_err(|e| Error::storage_with("reading the intake spool", e))
    }

    async fn pop(&mut self) -> Result<()> {
        self.spool
            .pop()
            .await
            .map_err(|e| Error::storage_with("removing a block from the intake spool", e))
    }

    /// Hand on the oldest block an earlier process left. `None` once there is
    /// none, or while a block handed on in place is still held.
    ///
    /// # Errors
    /// Returns an error when the front cannot be read or removed.
    pub async fn replay(&mut self) -> Result<Option<Replayed>> {
        if self.shared.ledger.lock().in_place.is_some() {
            return Ok(None);
        }
        let outcome = self.replay_front().await;
        self.set_stuck(outcome.as_ref().err());
        self.publish_bytes();
        outcome
    }

    async fn replay_front(&mut self) -> Result<Option<Replayed>> {
        while self.replaying {
            let Some(mut block) = self.peek().await? else {
                self.end_replay(None);
                break;
            };
            let stamp = Stamp::read(&block);
            if let Some(stamp) = stamp.filter(|stamp| stamp.start == self.start) {
                self.end_replay(Some(stamp.first));
                break;
            }
            let (Some(stamp), Some(located)) = (stamp, decode(&block)) else {
                self.set_front_aside(block).await?;
                continue;
            };
            self.note_gap(stamp);
            let (first, in_place) = self.keep_replayed(&mut block, stamp).await?;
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
    /// or track it where it is when the copy cannot be made durable. Returns
    /// its first sequence number, and whether it stayed.
    async fn keep_replayed(&mut self, block: &mut [u8], stamp: Stamp) -> Result<(u64, bool)> {
        let restamped = Stamp {
            start: self.start,
            first: self.next,
            ..stamp
        };
        restamped.write(block);
        let failed = match self.push(block, restamped).await {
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
        let first = self.next;
        self.next += u64::from(stamp.records);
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

    /// Count records missing between the last backlog block and `stamp`'s:
    /// scalo drops a block that fails its checksum and reads on.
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

    /// Keep the undecodable front `block`'s bytes in a file, then pop it.
    async fn set_front_aside(&mut self, block: Vec<u8>) -> Result<()> {
        let dir = self.settings.path.join(UNREADABLE_DIR);
        let file = dir.join(format!("{}-{:016x}.block", now_ms(), rand::random::<u64>()));
        let bytes = block.len();
        let target = file.clone();
        tokio::task::spawn_blocking(move || keep_block(&dir, &target, &block))
            .await
            .map_err(std::io::Error::other)
            .flatten()
            .map_err(|e| Error::storage_with("keeping an unreadable spool block", e))?;
        self.pop().await?;
        error!(
            file = %file.display(),
            bytes,
            "A block of the intake spool could not be decoded; its bytes are kept"
        );
        self.report_set_aside();
        Ok(())
    }

    /// The backlog is done: the front is this start's block `front`, or there
    /// is none.
    fn end_replay(&mut self, front: Option<u64>) {
        self.replaying = false;
        self.forget_before(front);
        info!(
            records = self.shared.replayed.load(Ordering::Relaxed),
            "The intake spool's backlog is replayed"
        );
    }

    /// Stop tracking blocks before `front`, which the queue no longer holds:
    /// scalo moved them aside with a damaged queue, or dropped one that failed
    /// its checksum. Their records are in the pipeline with no copy behind them.
    fn forget_before(&self, front: Option<u64>) {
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
        if blocks > 0 {
            error!(
                blocks,
                records,
                "The intake spool lost blocks it was holding; their records reach the archive only if this process keeps running"
            );
        }
        self.report_set_aside();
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
            // Saves the read position, so a kill does not replay what was just popped.
            if let Err(e) = self.spool.sync().await {
                warn!(error = %e, "The intake spool's position was not saved; a restart replays released records");
            }
            self.publish_bytes();
        }
        if self.shared.refusing.load(Ordering::Relaxed) && !self.write_failed && self.has_room() {
            self.set_refusing(None);
        }
        more
    }

    /// Pop the front block if its records are released. Returns whether a
    /// block was popped or forgotten.
    async fn settle_front(&mut self) -> Result<bool> {
        let in_place = {
            let ledger = self.shared.ledger.lock();
            ledger.in_place.as_ref().map(|block| block.out)
        };
        match in_place {
            Some(0) => {
                let front = self.peek().await?.as_deref().and_then(Stamp::read);
                if front == self.last_replayed {
                    self.pop().await?;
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
        // Read before the pop: once a damaged queue is moved aside, the front is a newer block.
        match self.peek().await?.as_deref().and_then(Stamp::read) {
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

    /// A block per segment, so damage to one leaves the others whole.
    async fn open_segmented(dir: &Path) -> BlockSpool {
        let settings = settings(dir);
        let config = SpoolConfig::new(&settings.path)
            .sync_interval_ms(0)
            .segment_bytes(16);
        BlockSpool::open_with(settings, config, guard())
            .await
            .expect("open the spool")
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
                let mut block = spool.peek().await.expect("peek").expect("a front");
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

        let settings = settings(dir.path());
        // scalo's own cap at one byte refuses every push, as a full disk does.
        let config = SpoolConfig::new(&settings.path)
            .compress(true)
            .sync_interval_ms(0)
            .max_size_bytes(1);
        let mut spool = BlockSpool::open_with(settings, config, guard())
            .await
            .expect("open the full spool");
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
        drop(spool);

        let mut spool = open(dir.path()).await;
        assert_eq!(payloads(&replay_all(&mut spool).await), ["good"]);
        assert_eq!(spool.shared().stats().set_aside, 2);
        let mut kept: Vec<Vec<u8>> = set_aside_under(&spool.settings.path)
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

    /// scalo drops a block that fails its checksum and reads on. The next
    /// block's stamp shows how many records went with it.
    #[tokio::test]
    async fn records_lost_with_a_damaged_block_are_counted() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open_segmented(dir.path()).await;
        append_each(&mut spool, &["a"]).await;
        let damaged = [record(None, b"b"), record(None, b"c"), record(None, b"d")];
        assert_eq!(spool.append(&damaged).await.1, 3);
        append_each(&mut spool, &["e"]).await;
        drop(spool);
        let segment = dir.path().join("intake").join("1.q");
        let mut bytes = std::fs::read(&segment).expect("the second block's segment");
        // Past it are the four bytes that end the segment.
        let last_of_block = bytes.len() - 5;
        bytes[last_of_block] ^= 0xFF;
        std::fs::write(&segment, bytes).expect("damage it");

        let mut spool = open_segmented(dir.path()).await;
        assert_eq!(payloads(&replay_all(&mut spool).await), ["a", "e"]);
        assert_eq!(spool.shared().stats().missing, 3);
    }

    /// A damaged header makes scalo move the whole queue aside. The spool
    /// counts it, forgets the blocks it no longer has, and takes new records.
    /// The procedure in docs/intake-spool.md then replays what was moved.
    #[tokio::test]
    async fn a_queue_moved_aside_is_counted_and_its_records_can_be_replayed() {
        let dir = tempfile::tempdir().expect("a spool directory");
        let mut spool = open_segmented(dir.path()).await;
        append_each(&mut spool, &["a", "b", "c", "d"]).await;
        drop(spool);
        let path = dir.path().join("intake");
        let mut bytes = std::fs::read(path.join("1.q")).expect("the second block's segment");
        bytes[0] ^= 0x04;
        std::fs::write(path.join("1.q"), bytes).expect("damage it");

        let mut spool = open_segmented(dir.path()).await;
        assert_eq!(payloads(&replay_all(&mut spool).await), ["a"]);
        let shared = spool.shared();
        assert_eq!(shared.stats().set_aside, 1);
        assert_eq!(shared.held_records(), 0, "its copy went with the queue");
        let seqs = append_each(&mut spool, &["new"]).await;
        shared.release(seqs);
        spool.settle(SLICE).await;
        assert_eq!((shared.held_records(), spool.spool.len()), (0, 0));

        let recovered = dir.path().join("recovered");
        std::fs::rename(set_aside_under(&path).remove(0), &recovered).expect("take it");
        let (_, lowest) = std::fs::read_dir(&recovered)
            .expect("list it")
            .filter_map(|entry| {
                let path = entry.expect("entry").path();
                let number: u64 = path.file_stem()?.to_str()?.parse().ok()?;
                (path.extension()? == "q").then_some((number, path))
            })
            .min()
            .expect("a segment");
        std::fs::remove_file(lowest).expect("remove the damaged segment");
        let settings = SpoolSettings {
            path: recovered,
            ..settings(dir.path())
        };
        let mut spool = BlockSpool::open(settings, guard())
            .await
            .expect("open what was moved aside");
        assert_eq!(payloads(&replay_all(&mut spool).await), ["c", "d", "a"]);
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
