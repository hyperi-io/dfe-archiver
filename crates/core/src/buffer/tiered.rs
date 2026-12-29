// Project:   dfe-archiver
// File:      crates/core/src/buffer/tiered.rs
// Purpose:   Tiered buffer manager for high destination cardinality
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

use crate::types::KafkaMessage;
use bytes::Bytes;
use compact_str::CompactString;
use dashmap::DashMap;
use indexmap::IndexMap;
use parking_lot::Mutex;
use scalo::metrics::FlushTrigger;
use scalo::transport::KafkaToken;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;
use tracing::{debug, trace};

/// Default spool directory, absolute because a relative one resolves under the
/// container WORKDIR. The image creates it owned by the app user, and the chart
/// mounts the spool volume here.
pub const DEFAULT_SPOOL_DIR: &str = "/var/spool/dfe/archiver";

/// Configuration for tiered buffer manager
#[derive(Debug, Clone)]
pub struct TieredBufferConfig {
    /// Maximum hot buffers in Tier 1 (default: 64)
    pub max_hot_buffers: usize,

    /// Bytes at which a destination's hot buffer flushes (default 1 MiB).
    pub hot_buffer_size: usize,

    /// Records at which a destination's hot buffer flushes, whatever its
    /// size (default 100,000).
    pub hot_buffer_records: usize,

    /// Bytes every destination's hot buffer may hold together, each record's
    /// offset included. Past it the largest buffers flush first, so
    /// `hot_buffer_size` is a ceiling per destination rather than a figure
    /// multiplied by the destination count.
    pub max_hot_bytes: usize,

    /// Flush age for hot buffers (seconds)
    pub hot_buffer_age_secs: u64,
}

impl Default for TieredBufferConfig {
    fn default() -> Self {
        Self {
            max_hot_buffers: 64,
            hot_buffer_size: 1024 * 1024,
            hot_buffer_records: 100_000,
            max_hot_bytes: usize::MAX,
            hot_buffer_age_secs: 30,
        }
    }
}

/// What a hot buffer keeps beside each record: its offset and where it ends.
const RECORD_INDEX_BYTES: usize = size_of::<KafkaToken>() + size_of::<usize>();

/// Whether `record` is JSON over several lines, so its line breaks become
/// spaces and it takes one line of its file.
///
/// A break in valid JSON sits between its tokens, so no value changes, and
/// neither does the length. A record that is not valid JSON stays as it arrived.
fn is_json_over_lines(record: &[u8]) -> bool {
    memchr::memchr2(b'\n', b'\r', record).is_some()
        && serde_json::from_slice::<serde::de::IgnoredAny>(record).is_ok()
}

/// Hot buffer for a single destination (Tier 1).
/// Appends payload+newline directly during push to avoid a separate
/// serialisation phase at flush time. Flush is a zero-cost `std::mem::take`.
struct HotBuffer {
    data: Vec<u8>,
    offsets: Vec<KafkaToken>,
    record_ends: Vec<usize>,
    record_count: usize,
    first_record_at: Instant,
}

impl HotBuffer {
    /// Allocates nothing until a record arrives, as a drained buffer does.
    fn new() -> Self {
        Self {
            data: Vec::new(),
            offsets: Vec::new(),
            record_ends: Vec::new(),
            record_count: 0,
            first_record_at: Instant::now(),
        }
    }

    /// Append `payload`, its line breaks turned to spaces when `join_lines`.
    fn push(&mut self, payload: &[u8], join_lines: bool, offset: KafkaToken) {
        if self.is_empty() {
            self.first_record_at = Instant::now();
        }
        let start = self.data.len();
        self.data.extend_from_slice(payload);
        if join_lines {
            for byte in &mut self.data[start..] {
                if matches!(byte, b'\n' | b'\r') {
                    *byte = b' ';
                }
            }
        }
        self.data.push(b'\n');
        self.offsets.push(offset);
        self.record_ends.push(self.data.len());
        self.record_count += 1;
    }

    fn drain(&mut self, destination: CompactString, trigger: FlushTrigger) -> StagedBatch {
        let record_count = self.record_count;
        self.record_count = 0;
        StagedBatch {
            destination,
            data: Bytes::from(std::mem::take(&mut self.data)),
            offsets: std::mem::take(&mut self.offsets),
            record_ends: std::mem::take(&mut self.record_ends),
            record_count,
            trigger,
        }
    }

    fn size(&self) -> usize {
        self.data.len()
    }

    /// The memory its records take, where each ends and its offset included.
    fn held(&self) -> usize {
        self.data.len() + self.record_count * RECORD_INDEX_BYTES
    }

    fn age_secs(&self) -> u64 {
        self.first_record_at.elapsed().as_secs()
    }

    fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
}

/// LRU tracking for hot buffers.
/// Lookup is O(1) via hash. Removal uses `shift_remove` (O(n) index shift)
/// but this is a fast memmove on a small array (`max_hot_buffers`, typically 64).
struct LruTracker {
    order: IndexMap<CompactString, ()>,
    capacity: usize,
}

impl LruTracker {
    fn new(capacity: usize) -> Self {
        Self {
            order: IndexMap::with_capacity(capacity),
            capacity,
        }
    }

    fn access(&mut self, key: &CompactString) -> Option<CompactString> {
        // A run of records for one destination finds it already most recent.
        if self.order.last().is_some_and(|(last, ())| last == key) {
            return None;
        }
        self.order.shift_remove(key);
        self.order.insert(key.clone(), ());
        if self.order.len() > self.capacity {
            self.order.shift_remove_index(0).map(|(k, ())| k)
        } else {
            None
        }
    }
}

/// Staged batch ready for archive writing
#[derive(Debug)]
pub struct StagedBatch {
    /// Destination key
    pub destination: CompactString,

    /// Serialized records (newline-delimited). Shared, so a write that is
    /// retried passes the same bytes again without copying them.
    pub data: Bytes,

    /// Commit tokens of the batch's records, released once the file they are
    /// written into completes
    pub offsets: Vec<KafkaToken>,

    /// Where each record ends in `data`, just past its newline, in the order
    /// of `offsets`. A record that is not JSON may itself hold a newline, so
    /// `data` alone does not say where one record ends.
    pub record_ends: Vec<usize>,

    /// Record count
    pub record_count: usize,

    /// Why the buffer flushed. The shared memory cap counts as size.
    pub trigger: FlushTrigger,
}

impl StagedBatch {
    /// Each record as it is written, without the newline the buffer appended,
    /// in the order of `offsets`.
    pub fn records(&self) -> impl Iterator<Item = &[u8]> {
        split_records(&self.data, &self.record_ends)
    }
}

/// Each record of a block's `data`, without the newline after it, by the
/// `ends` it was buffered with.
pub fn split_records<'a>(data: &'a [u8], ends: &[usize]) -> impl Iterator<Item = &'a [u8]> {
    let mut start = 0;
    ends.iter().map(move |&end| {
        let record = data.get(start..end.saturating_sub(1)).unwrap_or_default();
        start = end;
        record
    })
}

/// Tiered buffer manager
pub struct TieredBufferManager {
    config: TieredBufferConfig,
    hot_buffers: DashMap<CompactString, HotBuffer>,
    lru: Mutex<LruTracker>,
    stats: BufferStats,
}

/// Buffer statistics
#[derive(Default)]
pub struct BufferStats {
    /// Buffers holding records that an LRU eviction flushed to make room.
    pub hot_buffer_evictions: AtomicU64,
    pub current_hot_buffers: AtomicUsize,
    pub current_hot_bytes: AtomicUsize,
}

impl TieredBufferManager {
    /// Create new tiered buffer manager
    pub fn new(config: TieredBufferConfig) -> Self {
        Self {
            lru: Mutex::new(LruTracker::new(config.max_hot_buffers)),
            hot_buffers: DashMap::with_capacity(config.max_hot_buffers),
            config,
            stats: BufferStats::default(),
        }
    }

    /// Buffers holding records that an LRU eviction has flushed, since
    /// construction.
    #[must_use]
    pub fn evictions(&self) -> u64 {
        self.stats.hot_buffer_evictions.load(Ordering::Relaxed)
    }

    /// Buffer a message for a destination, and return the batches it closed:
    /// its own buffer at a flush threshold, one an LRU eviction flushed, and
    /// the largest ones past the shared cap.
    #[must_use]
    pub fn push(&self, destination: &str, message: KafkaMessage) -> Vec<StagedBatch> {
        let key = CompactString::from(destination);
        let (payload, offset) = message.into_parts();
        // Read before the map entry is held, because it parses the whole record.
        let join_lines = is_json_over_lines(&payload);

        let mut batches_to_write = Vec::new();

        let evict_key = {
            let mut lru = self.lru.lock();
            lru.access(&key)
        };

        if let Some(evict_key) = evict_key
            && let Some((_, mut buffer)) = self.hot_buffers.remove(&evict_key)
        {
            self.stats
                .current_hot_buffers
                .fetch_sub(1, Ordering::Relaxed);
            if !buffer.is_empty() {
                debug!(
                    evicted_dest = %evict_key,
                    records = buffer.record_count,
                    bytes = buffer.size(),
                    "LRU eviction triggered"
                );
                self.stats
                    .current_hot_bytes
                    .fetch_sub(buffer.held(), Ordering::Relaxed);
                batches_to_write.push(buffer.drain(evict_key, FlushTrigger::Eviction));
                self.stats
                    .hot_buffer_evictions
                    .fetch_add(1, Ordering::Relaxed);
            }
        }

        let mut entry = self.hot_buffers.entry(key.clone()).or_insert_with(|| {
            self.stats
                .current_hot_buffers
                .fetch_add(1, Ordering::Relaxed);
            HotBuffer::new()
        });

        let record_size = payload.len() + 1 + RECORD_INDEX_BYTES; // payload + newline
        entry.push(&payload, join_lines, offset);
        drop(payload); // free Kafka allocation immediately
        self.stats
            .current_hot_bytes
            .fetch_add(record_size, Ordering::Relaxed);

        trace!(
            destination = %key,
            buffer_size = entry.size(),
            buffer_records = entry.record_count,
            buffer_age_secs = entry.age_secs(),
            "Buffer state after push"
        );

        let trigger = if entry.size() >= self.config.hot_buffer_size {
            Some(FlushTrigger::Size)
        } else if entry.record_count >= self.config.hot_buffer_records {
            Some(FlushTrigger::Records)
        } else if entry.age_secs() >= self.config.hot_buffer_age_secs {
            Some(FlushTrigger::Age)
        } else {
            None
        };
        if let Some(trigger) = trigger {
            debug!(
                destination = %key,
                trigger = trigger.as_label(),
                records = entry.record_count,
                bytes = entry.size(),
                "Hot buffer flush"
            );
            let flush_bytes = entry.held();
            let batch = entry.drain(key, trigger);
            self.stats
                .current_hot_bytes
                .fetch_sub(flush_bytes, Ordering::Relaxed);
            batches_to_write.push(batch);
        }
        // The cap walks every buffer, so this destination's entry is released first.
        drop(entry);
        self.flush_largest_past_cap(&mut batches_to_write);

        batches_to_write
    }

    /// Flush the largest hot buffers until those left hold no more than
    /// `max_hot_bytes` together.
    fn flush_largest_past_cap(&self, batches: &mut Vec<StagedBatch>) {
        while self.stats.current_hot_bytes.load(Ordering::Relaxed) > self.config.max_hot_bytes {
            let largest = self
                .hot_buffers
                .iter()
                .filter(|entry| !entry.is_empty())
                .max_by_key(|entry| entry.held())
                .map(|entry| entry.key().clone());
            let Some(key) = largest else {
                break;
            };
            let Some(mut entry) = self.hot_buffers.get_mut(&key) else {
                break;
            };
            let bytes = entry.held();
            debug!(
                destination = %key,
                bytes,
                cap = self.config.max_hot_bytes,
                "Hot buffers reached their memory cap; flushing the largest"
            );
            batches.push(entry.drain(key, FlushTrigger::Size));
            self.stats
                .current_hot_bytes
                .fetch_sub(bytes, Ordering::Relaxed);
        }
    }

    /// Flush all hot buffers for shutdown
    pub fn flush_all(&self) -> Vec<StagedBatch> {
        let mut batches = Vec::new();
        let keys: Vec<_> = self.hot_buffers.iter().map(|e| e.key().clone()).collect();
        debug!(buffer_count = keys.len(), "Flushing all hot buffers");

        for key in keys {
            if let Some(mut entry) = self.hot_buffers.get_mut(&key)
                && !entry.is_empty()
            {
                trace!(
                    destination = %key,
                    records = entry.record_count,
                    bytes = entry.size(),
                    "Flushing hot buffer"
                );
                self.stats
                    .current_hot_bytes
                    .fetch_sub(entry.held(), Ordering::Relaxed);
                batches.push(entry.drain(key.clone(), FlushTrigger::Shutdown));
            }
        }

        batches
    }

    /// Flush buffers older than max age
    pub fn flush_aged(&self) -> Vec<StagedBatch> {
        let mut batches = Vec::new();
        let max_age = self.config.hot_buffer_age_secs;

        for mut entry in self.hot_buffers.iter_mut() {
            if entry.age_secs() >= max_age && !entry.is_empty() {
                let key = entry.key().clone();
                debug!(
                    destination = %key,
                    age_secs = entry.age_secs(),
                    records = entry.record_count,
                    bytes = entry.size(),
                    "Flushing aged hot buffer"
                );
                self.stats
                    .current_hot_bytes
                    .fetch_sub(entry.held(), Ordering::Relaxed);
                batches.push(entry.drain(key, FlushTrigger::Age));
            }
        }

        batches
    }

    /// Records the hot buffers hold, summed buffer by buffer so a push keeps
    /// no total of its own.
    #[must_use]
    pub fn held_records(&self) -> usize {
        self.hot_buffers
            .iter()
            .map(|entry| entry.record_count)
            .sum()
    }

    /// Get current stats snapshot
    pub fn stats(&self) -> BufferStatsSnapshot {
        BufferStatsSnapshot {
            current_hot_buffers: self.stats.current_hot_buffers.load(Ordering::Relaxed),
            current_hot_bytes: self.stats.current_hot_bytes.load(Ordering::Relaxed),
        }
    }

    /// Bytes the hot buffers hold, summed buffer by buffer rather than read
    /// from the running total.
    #[cfg(test)]
    fn held_bytes(&self) -> usize {
        self.hot_buffers.iter().map(|entry| entry.held()).sum()
    }
}

/// Snapshot of buffer statistics
#[derive(Debug, Clone)]
pub struct BufferStatsSnapshot {
    pub current_hot_buffers: usize,
    pub current_hot_bytes: usize,
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn make_message(payload: &[u8], topic: &str, offset: i64) -> KafkaMessage {
        KafkaMessage::for_test(payload.to_vec(), topic, 0, offset)
    }

    fn config_with(max_hot_buffers: usize, hot_buffer_size: usize) -> TieredBufferConfig {
        TieredBufferConfig {
            max_hot_buffers,
            hot_buffer_size,
            hot_buffer_age_secs: 3600,
            ..Default::default()
        }
    }

    #[test]
    fn test_lru_eviction() {
        let config = config_with(2, 10000);

        let manager = TieredBufferManager::new(config);

        let batches = manager.push("dest1", make_message(b"msg1", "topic", 0));
        assert!(batches.is_empty(), "no eviction yet");

        let batches = manager.push("dest2", make_message(b"msg2", "topic", 1));
        assert!(batches.is_empty(), "no eviction yet");

        assert_eq!(manager.evictions(), 0);

        let batches = manager.push("dest3", make_message(b"msg3", "topic", 2));
        assert_eq!(batches.len(), 1, "should evict one");
        assert_eq!(batches[0].destination.as_str(), "dest1");
        assert_eq!(batches[0].trigger, FlushTrigger::Eviction);
        assert_eq!(manager.evictions(), 1, "the eviction is counted");
    }

    /// An evicted buffer that already flushed holds nothing, so its eviction
    /// flushes nothing and is not counted.
    #[test]
    fn an_eviction_of_an_empty_buffer_is_not_counted() {
        let config = config_with(1, 1);
        let manager = TieredBufferManager::new(config);
        assert_eq!(manager.push("a", make_message(b"x", "t", 0)).len(), 1);
        assert_eq!(manager.push("b", make_message(b"y", "t", 1)).len(), 1);
        assert_eq!(manager.evictions(), 0);
    }

    #[test]
    fn test_size_based_flush() {
        let config = config_with(10, 10);

        let manager = TieredBufferManager::new(config);

        let batches = manager.push(
            "dest1",
            make_message(b"this is a longer message", "topic", 0),
        );

        assert_eq!(batches.len(), 1, "should flush");
        assert_eq!(batches[0].destination.as_str(), "dest1");
        assert_eq!(batches[0].trigger, FlushTrigger::Size);
    }

    #[test]
    fn test_flush_all() {
        let config = config_with(10, 10000);

        let manager = TieredBufferManager::new(config);

        for (offset, destination) in (0..).zip(["dest1", "dest2", "dest3"]) {
            assert!(
                manager
                    .push(destination, make_message(b"msg", "topic", offset))
                    .is_empty()
            );
        }

        let batches = manager.flush_all();
        assert_eq!(batches.len(), 3, "should flush all");
        assert!(batches.iter().all(|b| b.trigger == FlushTrigger::Shutdown));
    }

    #[test]
    fn test_lru_access_order() {
        let config = config_with(3, 100_000);
        let manager = TieredBufferManager::new(config);
        // The second "a" touches it, so "b" is the least recently used.
        for (offset, destination) in (0..).zip(["a", "b", "c", "a"]) {
            assert!(
                manager
                    .push(destination, make_message(b"1", "t", offset))
                    .is_empty()
            );
        }
        let batches = manager.push("d", make_message(b"5", "t", 4));
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].destination.as_str(), "b"); // "b" evicted, not "a"
    }

    #[test]
    fn test_lru_repeated_access_no_eviction() {
        let config = config_with(2, 100_000);
        let manager = TieredBufferManager::new(config);
        assert!(manager.push("a", make_message(b"1", "t", 0)).is_empty());
        assert!(manager.push("b", make_message(b"2", "t", 1)).is_empty());
        for i in 2..100 {
            let batches = manager.push(
                if i % 2 == 0 { "a" } else { "b" },
                make_message(b"x", "t", i),
            );
            assert!(batches.is_empty(), "no eviction for existing keys at i={i}");
        }
    }

    #[test]
    fn test_direct_append_ndjson_format() {
        let config = config_with(10, 100_000);
        let manager = TieredBufferManager::new(config);
        for (offset, line) in (0..).zip([&b"line1"[..], b"line2", b"line3"]) {
            assert!(
                manager
                    .push("dest", make_message(line, "t", offset))
                    .is_empty()
            );
        }
        let batches = manager.flush_all();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].record_count, 3);
        assert_eq!(&batches[0].data[..], b"line1\nline2\nline3\n");
    }

    #[test]
    fn test_direct_append_preserves_offsets() {
        let config = config_with(10, 100_000);
        let manager = TieredBufferManager::new(config);
        for i in 0..5 {
            assert!(
                manager
                    .push("dest", make_message(b"msg", "topic", i))
                    .is_empty()
            );
        }
        let batches = manager.flush_all();
        assert_eq!(batches[0].offsets.len(), 5);
        for (offset, token) in (0..).zip(&batches[0].offsets) {
            assert_eq!(token.offset, offset);
            assert_eq!(&*token.topic, "topic");
        }
    }

    #[test]
    fn test_size_flush_triggers_at_buffer_limit() {
        let config = config_with(10, 20);
        let manager = TieredBufferManager::new(config);
        let batches = manager.push("dest", make_message(b"fifteen_bytes!!", "t", 0));
        assert!(batches.is_empty(), "should not flush yet");
        let batches = manager.push("dest", make_message(b"more!", "t", 1));
        assert_eq!(batches.len(), 1, "should flush on size trigger");
        assert_eq!(batches[0].record_count, 2);
    }

    #[test]
    fn test_empty_payload_handling() {
        let config = config_with(10, 100_000);
        let manager = TieredBufferManager::new(config);
        assert!(manager.push("dest", make_message(b"", "t", 0)).is_empty());
        assert!(
            manager
                .push("dest", make_message(b"data", "t", 1))
                .is_empty()
        );
        let batches = manager.flush_all();
        assert_eq!(&batches[0].data[..], b"\ndata\n");
        assert_eq!(batches[0].record_count, 2);
    }

    /// Many destinations at a large per-destination flush size hold no more
    /// than the cap together, and every record pushed comes back once.
    #[test]
    fn hot_buffers_together_stay_under_the_cap_and_lose_nothing() {
        const RECORD: usize = 1024;
        const CAP: usize = 256 * 1024;
        const RECORDS: i64 = 20_000;
        let mut config = config_with(64, 1024 * 1024 * 1024);
        config.max_hot_bytes = CAP;
        let manager = TieredBufferManager::new(config);

        let mut batches = Vec::new();
        let mut most_held = 0;
        for offset in 0..RECORDS {
            let destination = format!("dest-{}", offset % 64);
            let payload = vec![b'x'; RECORD - 1];
            batches.extend(manager.push(&destination, make_message(&payload, "t", offset)));
            let held = manager.held_bytes();
            most_held = most_held.max(held);
            assert!(held <= CAP, "{held} bytes held after offset {offset}");
        }
        assert!(most_held > CAP / 2, "the cap was reached: {most_held}");
        batches.extend(manager.flush_all());

        let mut offsets: Vec<i64> = batches
            .iter()
            .flat_map(|batch| batch.offsets.iter().map(|token| token.offset))
            .collect();
        offsets.sort_unstable();
        assert_eq!(
            offsets,
            (0..RECORDS).collect::<Vec<_>>(),
            "each record once"
        );
        let bytes: usize = batches.iter().map(|batch| batch.data.len()).sum();
        assert_eq!(bytes, 20_000 * RECORD);
        assert_eq!(manager.held_bytes(), 0);
        assert_eq!(
            manager.stats().current_hot_bytes,
            0,
            "the total follows every flush"
        );
    }

    /// Small records take more memory for their offsets than for their bytes,
    /// and the cap bounds the two together.
    #[test]
    fn the_cap_counts_the_offset_kept_with_each_record() {
        const CAP: usize = 64 * 1024;
        let mut config = config_with(10, 1024 * 1024);
        config.max_hot_bytes = CAP;
        let manager = TieredBufferManager::new(config);

        let flushed = (0..50_000)
            .map(|offset| manager.push("dest", make_message(b"{}", "t", offset)))
            .find(|batches| !batches.is_empty())
            .expect("the cap flushes a buffer far short of its flush size");

        let record = b"{}\n".len() + size_of::<KafkaToken>() + size_of::<usize>();
        assert_eq!(
            flushed[0].record_count,
            CAP / record + 1,
            "flushed by the first record past the cap"
        );
    }

    /// At the cap the largest buffer flushes, and a smaller one keeps filling.
    #[test]
    fn the_largest_buffer_flushes_first_at_the_cap() {
        let record = b"123456789\n".len() + RECORD_INDEX_BYTES;
        let mut config = config_with(10, 1024 * 1024);
        // The fourth record passes it.
        config.max_hot_bytes = 4 * record - 1;
        let manager = TieredBufferManager::new(config);

        for offset in 0..3 {
            let flushed = manager.push("large", make_message(b"123456789", "t", offset));
            assert!(flushed.is_empty());
        }
        let flushed = manager.push("small", make_message(b"123456789", "t", 3));
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].destination.as_str(), "large");
        assert_eq!(flushed[0].record_count, 3);
        assert_eq!(flushed[0].trigger, FlushTrigger::Size);
        assert_eq!(
            manager.held_bytes(),
            record,
            "the small buffer keeps its record"
        );
    }

    /// Put the first record `destination` holds a minute into the past.
    fn a_minute_passes(manager: &TieredBufferManager, destination: &str) {
        manager
            .hot_buffers
            .get_mut(destination)
            .expect("a drained buffer stays")
            .first_record_at = Instant::now()
            .checked_sub(Duration::from_secs(60))
            .expect("the host has been up for a minute");
    }

    /// Flushing by age or for an eviction counts the flushed bytes off the
    /// running total, so the cap and the buffer gauges read what the buffers
    /// hold.
    #[test]
    fn an_aged_flush_counts_its_bytes_off_the_total() {
        let mut config = config_with(1, 1024 * 1024);
        config.hot_buffer_age_secs = 30;
        let manager = TieredBufferManager::new(config);
        assert!(
            manager
                .push("dest", make_message(b"aged", "t", 0))
                .is_empty()
        );
        a_minute_passes(&manager, "dest");

        let aged = manager.flush_aged();
        assert_eq!(aged.len(), 1);
        assert_eq!(aged[0].trigger, FlushTrigger::Age);
        assert_eq!(manager.held_bytes(), 0);
        assert_eq!(manager.stats().current_hot_bytes, 0);

        assert!(
            manager
                .push("dest", make_message(b"evicted", "t", 1))
                .is_empty()
        );
        let evicted = manager.push("other", make_message(b"kept", "t", 2));
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].trigger, FlushTrigger::Eviction);
        assert_eq!(manager.held_bytes(), b"kept\n".len() + RECORD_INDEX_BYTES);
        assert_eq!(manager.stats().current_hot_bytes, manager.held_bytes());
    }

    /// A buffer's age runs from the first record it holds, so an idle spell
    /// before that record doesn't count and a later record doesn't restart it.
    #[test]
    fn a_buffer_ages_from_its_first_record() {
        let mut config = config_with(10, 1024 * 1024);
        config.hot_buffer_age_secs = 30;
        let manager = TieredBufferManager::new(config);
        let before = manager.push("dest", make_message(b"before", "t", 0));
        assert!(before.is_empty());
        manager.flush_all();
        a_minute_passes(&manager, "dest");

        let pushed = manager.push("dest", make_message(b"after", "t", 1));
        assert!(pushed.is_empty(), "the first record flushed on its own");
        assert!(manager.flush_aged().is_empty());

        a_minute_passes(&manager, "dest");
        let pushed = manager.push("dest", make_message(b"later", "t", 2));
        assert_eq!(pushed.len(), 1, "the second record restarted the age");
        assert_eq!(pushed[0].record_count, 2);
        assert_eq!(pushed[0].trigger, FlushTrigger::Age);

        let pushed = manager.push("dest", make_message(b"quiet", "t", 3));
        assert!(pushed.is_empty());
        a_minute_passes(&manager, "dest");
        let aged = manager.flush_aged();
        assert_eq!(aged.len(), 1, "no later record, so the timer flushes it");
        assert_eq!(aged[0].record_count, 1);
        assert_eq!(aged[0].trigger, FlushTrigger::Age);
    }

    /// No more than `max_hot_buffers` destinations buffer at once, and the
    /// buffer count and the eviction count follow the evictions.
    #[test]
    fn no_more_than_max_hot_buffers_destinations_buffer_at_once() {
        let config = config_with(64, 1024 * 1024);
        let manager = TieredBufferManager::new(config);
        let evicted: usize = (0..100)
            .map(|offset| {
                manager
                    .push(&format!("dest-{offset}"), make_message(b"x", "t", offset))
                    .len()
            })
            .sum();
        assert_eq!(evicted, 36);
        assert_eq!(manager.evictions(), 36);
        assert_eq!(manager.hot_buffers.len(), 64);
        assert_eq!(manager.stats().current_hot_buffers, 64);
    }

    /// Each record comes back whole, one per offset. A JSON record printed over
    /// several lines is written on one, its values and length unchanged, and a
    /// record that is not valid JSON keeps its newlines. How deep it nests makes
    /// no difference.
    #[test]
    fn a_json_record_takes_one_line_and_any_other_is_written_as_it_arrived() {
        let nested = |gap: &str| format!("{}{gap}{}", "[".repeat(5000), "]".repeat(5000));
        let (deep, deep_on_one) = (nested("\n"), nested(" "));
        let cases: [(&[u8], &[u8]); 10] = [
            (deep.as_bytes(), deep_on_one.as_bytes()),
            (b"one", b"one"),
            (b"two\nlines", b"two\nlines"),
            (b"", b""),
            (br#"{"a": 1}"#, br#"{"a": 1}"#),
            (
                b"{\"host\":{\n\"name\":\"fw01\"\n},\"port\":443}",
                br#"{"host":{ "name":"fw01" },"port":443}"#,
            ),
            (b"{\r\n\t\"a\": \"x\\ny\"\r}\n", b"{  \t\"a\": \"x\\ny\" } "),
            (b"[\n1]", b"[ 1]"),
            (b"{\"a\":\"x\ny\"}", b"{\"a\":\"x\ny\"}"),
            (b"{\"a\":1}\n{\"a\":2}", b"{\"a\":1}\n{\"a\":2}"),
        ];
        let manager = TieredBufferManager::new(config_with(10, 100_000));
        for (offset, (payload, _)) in (0i64..).zip(cases) {
            assert!(
                manager
                    .push("dest", make_message(payload, "t", offset))
                    .is_empty()
            );
        }
        let batches = manager.flush_all();
        let records: Vec<&[u8]> = batches[0].records().collect();
        assert_eq!(records, cases.map(|(_, written)| written));
        assert_eq!(records.len(), batches[0].offsets.len());
    }
}
