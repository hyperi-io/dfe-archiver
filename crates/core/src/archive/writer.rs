// Project:   dfe-archiver
// File:      crates/core/src/archive/writer.rs
// Purpose:   Archive writer with rolling support
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

use crate::compression::{Compression, compress_block};
use crate::config::ArchiveConfig;
use crate::routing::encoded_len;
use crate::storage::{Closed, PendingUpload, StorageBackend, unique_token};
use crate::types::OffsetSet;
use crate::{Error, Result};
use bytes::Bytes;
use jiff::Timestamp;
use scalo::transport::KafkaToken;
use std::collections::BTreeMap;
use tracing::{debug, info};

/// A file complete on local disk and still to reach the store, with the
/// records it holds.
pub struct PendingFile {
    /// The upload that makes the file durable.
    pub upload: Box<dyn PendingUpload>,
    /// Offsets of the records in the file.
    pub offsets: OffsetSet,
    /// Records in the file, counted whether or not their offsets are held.
    pub records: u64,
    /// The routed destination the file's records were written for.
    pub destination: String,
    /// Where its records end, for the blocks whose lines don't say.
    pub record_ends: RecordEnds,
}

/// Where each record of a block ends, just past its newline, keyed by the
/// block's place in its file. It names only the blocks with a payload that
/// holds a newline of its own, and an empty list is a block whose records
/// can't be told apart.
pub type RecordEnds = BTreeMap<usize, Vec<usize>>;

impl std::fmt::Debug for PendingFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingFile")
            .field("path", &self.upload.path())
            .field("size", &self.upload.size())
            .field("records", &self.records)
            .finish_non_exhaustive()
    }
}

/// What a writer's files came to since its caller last drained them.
#[derive(Debug, Default)]
pub struct Settled {
    /// Records in files that are durable: archived.
    pub delivered: OffsetSet,
    /// Records `delivered` covers, counted whether or not offsets are held.
    pub delivered_records: u64,
    /// Records in files the store refused for good: dropped.
    pub dropped: OffsetSet,
    /// Records `dropped` covers, counted whether or not offsets are held.
    pub dropped_records: u64,
    /// Why the store refused the last dropped file.
    pub dropped_reason: Option<String>,
    /// Records the store refused for good and the DLQ confirmed it holds.
    pub rejected: OffsetSet,
    /// Records `rejected` covers, counted whether or not offsets are held.
    pub rejected_records: u64,
    /// Records of a refused file dropped because no DLQ backend can hold
    /// their dead letter. Their offsets travel with `rejected` or `dropped`.
    pub too_large_records: u64,
    /// Records in files whose write or completion failed on local disk: not
    /// written anywhere, so they must be read again.
    pub errored: OffsetSet,
    /// Records `errored` covers, counted whether or not offsets are held, so a
    /// source that cannot deliver them again still counts them.
    pub errored_records: u64,
    /// Files complete on local disk and still to reach the store.
    pub uploads: Vec<PendingFile>,
}

impl Settled {
    /// The records of a file the store holds.
    #[must_use]
    pub fn delivered(offsets: OffsetSet, records: u64) -> Self {
        Self {
            delivered: offsets,
            delivered_records: records,
            ..Self::default()
        }
    }

    /// The records of a file the store refused, and why.
    #[must_use]
    pub fn dropped(offsets: OffsetSet, records: u64, reason: String) -> Self {
        Self {
            dropped: offsets,
            dropped_records: records,
            dropped_reason: Some(reason),
            ..Self::default()
        }
    }

    /// The records of a file that will never be durable and must be read
    /// again.
    #[must_use]
    pub fn errored(offsets: OffsetSet, records: u64) -> Self {
        Self {
            errored: offsets,
            errored_records: records,
            ..Self::default()
        }
    }

    /// Move everything `other` settled into this one.
    pub fn absorb(&mut self, mut other: Self) {
        self.delivered.append(&mut other.delivered);
        self.delivered_records += other.delivered_records;
        self.dropped.append(&mut other.dropped);
        self.dropped_records += other.dropped_records;
        if other.dropped_reason.is_some() {
            self.dropped_reason = other.dropped_reason;
        }
        self.rejected.append(&mut other.rejected);
        self.rejected_records += other.rejected_records;
        self.too_large_records += other.too_large_records;
        self.errored.append(&mut other.errored);
        self.errored_records += other.errored_records;
        self.uploads.append(&mut other.uploads);
    }

    /// Whether nothing was settled.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.delivered_records == 0
            && self.delivered.is_empty()
            && self.dropped_records == 0
            && self.dropped.is_empty()
            && self.rejected_records == 0
            && self.rejected.is_empty()
            && self.too_large_records == 0
            && self.errored_records == 0
            && self.errored.is_empty()
            && self.uploads.is_empty()
    }
}

/// The placeholders `path_stem` and `generate_path` substitute, and the whole
/// set an operator may write in `archive.path_template`.
///
/// Keep this beside the substitutions below: an unlisted placeholder is not
/// rejected by the writer, it survives into the object key as literal braces,
/// and it is then baked into every object already written.
pub const PATH_TEMPLATE_PLACEHOLDERS: [&str; 7] = [
    "{year}",
    "{month}",
    "{day}",
    "{hour}",
    "{minute}",
    "{timestamp}",
    "{seq}",
];

/// The `{...}` tokens in `template` that no substitution handles.
///
/// A token runs from the last `{` before a `}`, so an unclosed brace shadows
/// nothing: `{stray/{year}` reports no unknown placeholder.
#[must_use]
pub fn unknown_placeholders(template: &str) -> Vec<String> {
    let mut unknown: Vec<String> = Vec::new();
    let mut open: Option<usize> = None;

    for (index, c) in template.char_indices() {
        match c {
            '{' => open = Some(index),
            '}' => {
                if let Some(start) = open.take() {
                    let token = &template[start..=index];
                    if !PATH_TEMPLATE_PLACEHOLDERS.contains(&token)
                        && !unknown.iter().any(|seen| seen.as_str() == token)
                    {
                        unknown.push(token.to_string());
                    }
                }
            }
            _ => {}
        }
    }

    unknown
}

/// The most bytes a key takes after `<routed destination>/`, with every time
/// and file number at its widest.
#[must_use]
pub fn longest_key_tail(config: &ArchiveConfig, compression: Compression) -> usize {
    const NUMBER: usize = "18446744073709551615".len();
    const TOKEN: usize = "0123456789abcdef".len();

    let mut stem = config.path_template.clone();
    for placeholder in PATH_TEMPLATE_PLACEHOLDERS {
        let width = match placeholder {
            "{year}" => "-9999".len(),
            "{timestamp}" | "{seq}" => NUMBER,
            _ => 2,
        };
        stem = stem.replace(placeholder, &"0".repeat(width));
    }
    let codec = compression
        .codec
        .extension()
        .map_or(0, |extension| ".".len() + extension.len());
    encoded_len(&stem) + "--.".len() + NUMBER + TOKEN + encoded_len(&config.file_extension) + codec
}

/// Stats returned from an appended block (for metrics wiring)
#[derive(Debug, Clone)]
pub struct FlushStats {
    /// Bytes after compression
    pub compressed_bytes: u64,
    /// Bytes before compression
    pub uncompressed_bytes: u64,
    /// Newlines in the block, more than its records when a payload holds one
    pub lines: usize,
    /// Time spent in the compressor
    pub compression_duration_secs: f64,
}

/// Stats returned from a roll/close operation (for metrics wiring)
#[derive(Debug, Clone)]
pub struct CloseStats {
    /// Total compressed bytes in the closed file
    pub compressed_bytes: u64,
    /// Records held in the closed file
    pub records: u64,
    /// Roll trigger reason (None for explicit close, Some for automatic roll)
    pub trigger: Option<&'static str>,
}

/// Rolling policy for archive files
#[derive(Debug, Clone)]
pub struct RollingPolicy {
    /// Roll when final compressed file size exceeds this (bytes)
    pub max_size_bytes: u64,

    /// Roll when file age exceeds this (seconds)
    pub max_age_secs: u64,
}

impl Default for RollingPolicy {
    fn default() -> Self {
        Self {
            max_size_bytes: 1024 * 1024 * 1024,
            max_age_secs: 3600,
        }
    }
}

/// The file a writer is appending to, and what it holds so far.
#[derive(Debug)]
struct ArchiveState {
    path: String,
    compressed_bytes: u64,
    uncompressed_bytes: u64,
    blocks: usize,
    record_ends: RecordEnds,
    created_at: Timestamp,
}

/// Archive writer with compression and rolling
pub struct ArchiveWriter {
    config: ArchiveConfig,
    policy: RollingPolicy,
    compression: Compression,
    storage: Box<dyn StorageBackend + Send + Sync>,
    state: Option<ArchiveState>,
    /// Files this writer has named.
    file_seq: u64,
    /// Files opened since the caller last drained the count. This crate owns no
    /// metrics, so the writer counts and the archiver crate records.
    files_opened: u64,
    /// Rolls completed since the caller last drained them, same reason as
    /// `files_opened`. Blocks can be appended between drains, so a single
    /// returned `CloseStats` would drop a roll and undercount the closes.
    rolls: Vec<CloseStats>,
    /// The file-name component no other writer shares.
    ///
    /// An object-store `create` stages the file locally and never asks the
    /// store whether the key is taken, so two writers on the same destination
    /// and window -- two replicas, or an evicted writer still closing beside
    /// its replacement -- would otherwise pick the same key, and the later
    /// upload would replace the earlier object.
    token: String,
    /// Offsets of the records appended to the open file.
    held: OffsetSet,
    /// Records appended to the open file.
    held_records: u64,
    /// Files completed, pending or failed since the caller last drained them.
    settled: Settled,
    /// The routed destination this writer's files hold, carried to uploads.
    destination: String,
}

impl ArchiveWriter {
    /// Create new archive writer
    pub fn new(
        config: ArchiveConfig,
        policy: RollingPolicy,
        compression: Compression,
        storage: Box<dyn StorageBackend + Send + Sync>,
    ) -> Self {
        Self {
            config,
            policy,
            compression,
            storage,
            state: None,
            file_seq: 0,
            files_opened: 0,
            rolls: Vec::new(),
            token: unique_token(),
            held: OffsetSet::default(),
            held_records: 0,
            settled: Settled::default(),
            destination: String::new(),
        }
    }

    /// Name the routed destination this writer's files hold, so a file that
    /// has to be dead-lettered carries the same destination a batch does.
    #[must_use]
    pub fn with_destination(mut self, destination: impl Into<String>) -> Self {
        self.destination = destination.into();
        self
    }

    /// Hold `offsets` and `records` against the open file until it is durable.
    ///
    /// Call once their records are appended to the file. With no file open
    /// the offsets are settled errored, so they are read again rather than
    /// released on a file their records never reached.
    pub fn hold(&mut self, offsets: impl IntoIterator<Item = KafkaToken>, records: u64) {
        if self.state.is_some() {
            self.held.extend(offsets);
            self.held_records += records;
        } else {
            self.settled.errored.extend(offsets);
            self.settled.errored_records += records;
        }
    }

    /// Keep where the records of the block just appended end, for a block with
    /// a payload that holds a newline of its own. Empty `ends` mark its
    /// records as ones that can't be told apart.
    pub fn keep_record_ends(&mut self, ends: Vec<usize>) {
        if let Some(state) = self.state.as_mut() {
            state
                .record_ends
                .insert(state.blocks.saturating_sub(1), ends);
        }
    }

    /// Take what the writer's files came to since the last call, resetting it.
    pub fn take_settled(&mut self) -> Settled {
        std::mem::take(&mut self.settled)
    }

    /// Complete the file `state` describes and settle what it holds: delivered
    /// when it is durable, a pending upload when it still has to reach the store.
    async fn finish(&mut self, state: &mut ArchiveState) -> Result<()> {
        let mut offsets = std::mem::take(&mut self.held);
        let records = std::mem::take(&mut self.held_records);
        match self.storage.close(&state.path).await {
            Ok(Closed::Durable) => {
                self.settled.delivered.append(&mut offsets);
                self.settled.delivered_records += records;
                Ok(())
            }
            Ok(Closed::Pending(upload)) => {
                self.settled.uploads.push(PendingFile {
                    upload,
                    offsets,
                    records,
                    destination: self.destination.clone(),
                    record_ends: std::mem::take(&mut state.record_ends),
                });
                Ok(())
            }
            Err(e) => {
                self.settle_failed(offsets, records, &e);
                Err(e)
            }
        }
    }

    /// Settle the records of a file that will never be durable: dropped when
    /// the store refused it for good, errored so they are read again otherwise.
    fn settle_failed(&mut self, mut offsets: OffsetSet, records: u64, error: &Error) {
        if error.is_refused() {
            self.settled.dropped.append(&mut offsets);
            self.settled.dropped_records += records;
            self.settled.dropped_reason = Some(error.to_string());
        } else {
            self.settled.errored.append(&mut offsets);
            self.settled.errored_records += records;
        }
    }

    /// Undo an append that failed: cut the open file back to its last whole
    /// block and keep it, and the records it holds, so the caller can write the
    /// same data again. A file that cannot be cut back is given up.
    async fn roll_back(&mut self, error: &Error) {
        if let Some(ref state) = self.state {
            let whole = state.compressed_bytes;
            if self.storage.truncate(&state.path, whole).await.is_ok() {
                debug!(path = %state.path, bytes = whole, error = %error, "Cut a file back after a failed append");
                return;
            }
        }
        self.abandon(error).await;
    }

    /// Give up the open file after a write into it failed, so the next write
    /// opens a fresh one instead of appending after the gap.
    async fn abandon(&mut self, error: &Error) {
        let Some(state) = self.state.take() else {
            return;
        };
        self.storage.abort(&state.path).await;
        let offsets = std::mem::take(&mut self.held);
        let records = std::mem::take(&mut self.held_records);
        self.settle_failed(offsets, records, error);
    }

    /// Take the number of files opened since the last call, resetting the count.
    ///
    /// The archiver crate drains this into `files_created_total`.
    pub fn take_files_opened(&mut self) -> u64 {
        std::mem::take(&mut self.files_opened)
    }

    /// Take the rolls completed since the last call, resetting the list.
    ///
    /// The archiver crate drains this into `archive_roll_total` and
    /// `files_closed_total`.
    pub fn take_rolls(&mut self) -> Vec<CloseStats> {
        std::mem::take(&mut self.rolls)
    }

    /// Compress `block` and append it to the open file as one frame or member,
    /// rolling first if the policy says so. Returns the compression stats, or
    /// `None` for an empty block, which writes nothing.
    ///
    /// The block is owned so the compression can run on a blocking thread
    /// without copying it, and a caller that retries a failed append passes a
    /// clone of the same `Bytes`.
    ///
    /// # Errors
    ///
    /// Returns an error when a roll or the open of a new file fails, when
    /// compression fails, or when the compressed bytes cannot be appended to
    /// storage. A failed append leaves the file as it was before the call, or
    /// gives the file up when it cannot be cut back.
    pub async fn append_block(&mut self, block: Bytes) -> Result<Option<FlushStats>> {
        if block.is_empty() {
            return Ok(None);
        }

        if let Some(trigger) = self.should_roll() {
            self.roll(trigger).await?;
        }

        if self.state.is_none() {
            self.open_new_file().await?;
        }

        let uncompressed_bytes = block.len() as u64;
        let compression = self.compression;

        let compress_start = std::time::Instant::now();
        let (compressed, lines) = tokio::task::spawn_blocking(move || {
            let lines = memchr::memchr_iter(b'\n', &block).count();
            (compress_block(compression, &block), lines)
        })
        .await
        .map_err(|e| crate::Error::Compression(format!("compression task join failed: {e}")))?;
        let compressed = compressed?;
        let compression_duration_secs = compress_start.elapsed().as_secs_f64();
        let compressed_bytes = compressed.len() as u64;

        let Some(state) = self.state.as_mut() else {
            unreachable!("invariant: the file opened above is still open");
        };
        let appended = self.storage.append(&state.path, &compressed).await;
        if let Err(e) = appended {
            self.roll_back(&e).await;
            return Err(e);
        }
        state.compressed_bytes += compressed_bytes;
        state.uncompressed_bytes += uncompressed_bytes;
        state.blocks += 1;
        debug!(
            path = %state.path,
            uncompressed = uncompressed_bytes,
            compressed = compressed_bytes,
            total_file_size = state.compressed_bytes,
            "Appended block to archive file"
        );

        Ok(Some(FlushStats {
            compressed_bytes,
            uncompressed_bytes,
            lines,
            compression_duration_secs,
        }))
    }

    /// Check if file should be rolled. Returns the trigger reason if so.
    fn should_roll(&self) -> Option<&'static str> {
        let state = self.state.as_ref()?;

        let file_size = state.compressed_bytes;
        if file_size >= self.policy.max_size_bytes {
            debug!(
                file_size,
                max = self.policy.max_size_bytes,
                "Rolling: final file size exceeded"
            );
            return Some("size");
        }

        let age = Timestamp::now().duration_since(state.created_at);
        #[allow(clippy::cast_possible_wrap)]
        if age.as_secs() >= self.policy.max_age_secs as i64 {
            debug!(
                age_secs = age.as_secs(),
                max = self.policy.max_age_secs,
                "Rolling: age exceeded"
            );
            return Some("age");
        }

        None
    }

    /// Give up a file no block reached: it holds no record, so it is neither
    /// completed nor uploaded. Records are held only once their block is in the
    /// file, and any held all the same are read again.
    async fn discard_empty(&mut self, path: &str) {
        self.storage.abort(path).await;
        self.settled.errored.append(&mut self.held);
        self.settled.errored_records += std::mem::take(&mut self.held_records);
    }

    /// Roll to a new file, recording the closed file in `rolls`.
    async fn roll(&mut self, trigger: &'static str) -> Result<()> {
        let closed = self.close_file(Some(trigger)).await?;
        self.rolls.extend(closed);
        self.open_new_file().await
    }

    /// Open a new archive file.
    async fn open_new_file(&mut self) -> Result<()> {
        let now = Timestamp::now();
        let path = self.next_path(&now);
        self.storage.create(&path).await?;

        self.state = Some(ArchiveState {
            path: path.clone(),
            compressed_bytes: 0,
            uncompressed_bytes: 0,
            blocks: 0,
            record_ends: RecordEnds::new(),
            created_at: now,
        });
        self.files_opened += 1;

        info!(path = %path, "Opened new archive file");
        Ok(())
    }

    /// Placeholders expand in UTC, which is what `Timestamp::strftime` formats in.
    fn path_stem(&self, timestamp: &Timestamp) -> String {
        let mut path = self.config.path_template.clone();

        path = path.replace("{year}", &timestamp.strftime("%Y").to_string());
        path = path.replace("{month}", &timestamp.strftime("%m").to_string());
        path = path.replace("{day}", &timestamp.strftime("%d").to_string());
        path = path.replace("{hour}", &timestamp.strftime("%H").to_string());
        path = path.replace("{minute}", &timestamp.strftime("%M").to_string());
        path = path.replace("{timestamp}", &timestamp.as_second().to_string());

        path
    }

    /// The path of the writer's next file, which none of its files has had.
    ///
    /// The number runs on across windows, because a clock set back brings an
    /// earlier window's stem round again.
    fn next_path(&mut self, timestamp: &Timestamp) -> String {
        self.file_seq += 1;
        self.generate_path(timestamp)
    }

    fn generate_path(&self, timestamp: &Timestamp) -> String {
        let path = self
            .path_stem(timestamp)
            .replace("{seq}", &format!("{:04}", self.file_seq));

        let ext = &self.config.file_extension;
        let token = &self.token;

        match self.compression.codec.extension() {
            None => format!("{path}-{:04}-{token}.{ext}", self.file_seq),
            Some(compression_ext) => format!(
                "{path}-{:04}-{token}.{ext}.{compression_ext}",
                self.file_seq
            ),
        }
    }

    /// Close the writer. Returns stats for the closed file, or `None` when no
    /// file was open or the open one held nothing.
    ///
    /// # Errors
    ///
    /// Returns an error when the finishing of the file fails.
    pub async fn close(&mut self) -> Result<Option<CloseStats>> {
        self.close_file(None).await
    }

    /// [`Self::close`], with what `trigger` rolled the file, if anything did.
    async fn close_file(&mut self, trigger: Option<&'static str>) -> Result<Option<CloseStats>> {
        let Some(mut state) = self.state.take() else {
            return Ok(None);
        };
        let compressed_bytes = state.compressed_bytes;
        if compressed_bytes == 0 {
            self.discard_empty(&state.path).await;
            return Ok(None);
        }
        let records = self.held_records;
        self.finish(&mut state).await?;
        info!(
            path = %state.path,
            file_size = compressed_bytes,
            uncompressed = state.uncompressed_bytes,
            records,
            trigger,
            "Closed archive file"
        );
        Ok(Some(CloseStats {
            compressed_bytes,
            records,
            trigger,
        }))
    }

    /// Close the open file if the rolling policy has expired, leaving no new
    /// file behind. Returns stats for the closed file.
    ///
    /// The caller drives this from its own timer, because `append_block` is otherwise
    /// the only thing that consults the policy: a destination that stops
    /// receiving data holds its file open until shutdown, and an active one
    /// overruns the interval by however long it waits for the next batch.
    ///
    /// Closing rather than rolling is the difference that matters for an idle
    /// destination -- `roll` would open a replacement, manufacturing an empty
    /// file every interval, while `append_block` opens on demand when data returns.
    ///
    /// # Errors
    ///
    /// Returns an error when [`Self::close`] fails.
    pub async fn close_if_aged(&mut self) -> Result<Option<CloseStats>> {
        let trigger = self.should_roll();
        if trigger.is_none() {
            return Ok(None);
        }
        self.close_file(trigger).await
    }

    /// Expose `generate_path` for testing
    #[cfg(test)]
    pub fn test_generate_path(&self, timestamp: &Timestamp) -> String {
        self.generate_path(timestamp)
    }

    /// Expose `should_roll` for testing
    #[cfg(test)]
    pub fn test_should_roll(&self) -> Option<&'static str> {
        self.should_roll()
    }

    /// Path of the currently open file for testing
    #[cfg(test)]
    pub fn test_current_path(&self) -> Option<&str> {
        self.state.as_ref().map(|s| s.path.as_str())
    }
}
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::compression::Codec;
    use crate::storage::StorageBackend;
    use async_trait::async_trait;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};

    /// What a mock's `close` answers.
    #[derive(Clone, Copy)]
    enum OnClose {
        /// The file is durable at once.
        Durable,
        /// The file is staged locally and still to be uploaded.
        Staged,
        /// The store refuses the file for good, as it does a key it rejects.
        Refused,
        /// The completion fails, as a multipart completion does.
        Failed,
    }

    /// What a mock's `append` does, counting appends from 0 across the mock's
    /// clones.
    #[derive(Clone, Copy)]
    enum OnAppend {
        /// Every append lands.
        Lands,
        /// Append number `n` fails, as a full disk does, and the file cannot
        /// be cut back.
        FailsAt(u32),
        /// Append number `n` writes half its bytes and fails, as a disk that
        /// fills mid-write does, and the file can be cut back.
        TearsAt(u32),
    }

    #[derive(Default)]
    struct Shared {
        files: Mutex<HashMap<String, Vec<u8>>>,
        appends: AtomicU32,
        aborted: Mutex<Vec<String>>,
    }

    /// In-memory storage with the faults a writer test needs. Clones share the
    /// files, so a test keeps one to read what the writer's copy wrote.
    #[derive(Clone)]
    struct MockBackend {
        shared: Arc<Shared>,
        on_close: OnClose,
        on_append: OnAppend,
    }

    impl MockBackend {
        fn new() -> Self {
            Self {
                shared: Arc::default(),
                on_close: OnClose::Durable,
                on_append: OnAppend::Lands,
            }
        }

        fn on_close(mut self, on_close: OnClose) -> Self {
            self.on_close = on_close;
            self
        }

        fn on_append(mut self, on_append: OnAppend) -> Self {
            self.on_append = on_append;
            self
        }

        fn file_count(&self) -> usize {
            self.shared.files.lock().expect("lock").len()
        }

        fn total_bytes(&self) -> usize {
            self.shared
                .files
                .lock()
                .expect("lock")
                .values()
                .map(Vec::len)
                .sum()
        }

        fn content(&self, path: &str) -> Vec<u8> {
            self.shared.files.lock().expect("lock")[path].clone()
        }

        fn aborted(&self) -> Vec<String> {
            self.shared.aborted.lock().expect("lock").clone()
        }
    }

    /// Stands in for a file staged locally for an object store.
    struct StagedFile(String);

    #[async_trait]
    impl PendingUpload for StagedFile {
        fn path(&self) -> &str {
            &self.0
        }
        fn size(&self) -> u64 {
            0
        }
        async fn attempt(&self) -> Result<()> {
            Ok(())
        }
        async fn block(&self, _index: usize) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn discard(&self) {}
    }

    #[async_trait]
    impl StorageBackend for MockBackend {
        async fn create(&self, path: &str) -> Result<()> {
            let mut files = self.shared.files.lock().expect("lock");
            if files.contains_key(path) {
                return Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists).into());
            }
            files.insert(path.to_string(), Vec::new());
            Ok(())
        }

        async fn append(&self, path: &str, data: &[u8]) -> Result<()> {
            let number = self.shared.appends.fetch_add(1, Ordering::Relaxed);
            let mut files = self.shared.files.lock().expect("lock");
            let file = files.get_mut(path).expect("file exists");
            match self.on_append {
                OnAppend::FailsAt(at) if number == at => {
                    Err(crate::Error::storage("no space left on device"))
                }
                OnAppend::TearsAt(at) if number == at => {
                    file.extend_from_slice(&data[..data.len() / 2]);
                    Err(crate::Error::Io(std::io::Error::from(
                        std::io::ErrorKind::StorageFull,
                    )))
                }
                _ => {
                    file.extend_from_slice(data);
                    Ok(())
                }
            }
        }

        async fn truncate(&self, path: &str, len: u64) -> Result<()> {
            if !matches!(self.on_append, OnAppend::TearsAt(_)) {
                return Err(crate::Error::storage(format!("{path} cannot be cut back")));
            }
            let mut files = self.shared.files.lock().expect("lock");
            let file = files.get_mut(path).expect("file exists");
            file.truncate(usize::try_from(len).expect("len"));
            Ok(())
        }

        async fn close(&self, path: &str) -> Result<Closed> {
            match self.on_close {
                OnClose::Durable => Ok(Closed::Durable),
                OnClose::Staged => Ok(Closed::Pending(Box::new(StagedFile(path.to_string())))),
                OnClose::Refused => Err(crate::Error::refused(format!("key rejected: {path}"))),
                OnClose::Failed => Err(crate::Error::storage(format!(
                    "local flush failed for {path}"
                ))),
            }
        }

        async fn abort(&self, path: &str) {
            self.shared
                .aborted
                .lock()
                .expect("lock")
                .push(path.to_string());
        }

        async fn exists(&self, path: &str) -> Result<bool> {
            Ok(self.shared.files.lock().expect("lock").contains_key(path))
        }

        async fn delete(&self, path: &str) -> Result<()> {
            self.shared.files.lock().expect("lock").remove(path);
            Ok(())
        }

        async fn list_prefix(&self, prefix: &str, limit: Option<usize>) -> Result<Vec<String>> {
            let mut keys: Vec<String> = self
                .shared
                .files
                .lock()
                .expect("lock")
                .keys()
                .filter(|k| k.starts_with(prefix))
                .cloned()
                .collect();
            if let Some(cap) = limit
                && keys.len() > cap
            {
                keys.truncate(cap);
            }
            Ok(keys)
        }

        fn name(&self) -> &'static str {
            "mock"
        }
    }

    fn block(data: &'static [u8]) -> Bytes {
        Bytes::from_static(data)
    }

    fn policy(max_size_bytes: u64, max_age_secs: u64) -> RollingPolicy {
        RollingPolicy {
            max_size_bytes,
            max_age_secs,
        }
    }

    fn test_writer(policy: RollingPolicy, codec: &str) -> (ArchiveWriter, MockBackend) {
        let backend = MockBackend::new();
        let writer = test_writer_on(&backend, policy, codec);
        (writer, backend)
    }

    fn test_writer_on(backend: &MockBackend, policy: RollingPolicy, codec: &str) -> ArchiveWriter {
        test_writer_with_template(
            backend,
            policy,
            codec,
            "{year}/{month}/{day}/{hour}/archive",
        )
    }

    fn test_writer_with_template(
        backend: &MockBackend,
        policy: RollingPolicy,
        codec: &str,
        template: &str,
    ) -> ArchiveWriter {
        let config = ArchiveConfig {
            destination: "memory://test".to_string(),
            path_template: template.to_string(),
            file_extension: "jsonl".to_string(),
            ..Default::default()
        };
        let compression = Compression::new(codec.parse::<Codec>().expect("codec"));
        ArchiveWriter::new(config, policy, compression, Box::new(backend.clone()))
    }

    /// An uncompressed writer on `backend`, which a test gives a fault.
    fn writer_on(backend: &MockBackend) -> ArchiveWriter {
        test_writer_on(backend, RollingPolicy::default(), "none")
    }

    #[test]
    fn test_path_template_expansion() {
        let config = ArchiveConfig {
            path_template: "{year}/{month}/{day}/{hour}/archive".to_string(),
            file_extension: "jsonl".to_string(),
            ..Default::default()
        };
        let compression = Compression::NONE;
        let backend = Box::new(MockBackend::new());
        let writer = ArchiveWriter::new(config, RollingPolicy::default(), compression, backend);

        let ts: Timestamp = "2026-03-15T14:30:00Z".parse().unwrap();
        let path = writer.test_generate_path(&ts);

        assert!(path.contains("2026"), "year missing: {path}");
        assert!(path.contains("03"), "month missing: {path}");
        assert!(path.contains("15"), "day missing: {path}");
        assert!(path.contains("14"), "hour missing: {path}");
        assert!(path.contains(".jsonl"), "extension missing: {path}");

        // Every placeholder, zero-padded, in UTC, pinned as object keys depend on it.
        let full = ArchiveWriter::new(
            ArchiveConfig {
                path_template: "{year}-{month}-{day}T{hour}:{minute}/{timestamp}/{seq}".to_string(),
                ..Default::default()
            },
            RollingPolicy::default(),
            Compression::NONE,
            Box::new(MockBackend::new()),
        );
        let early: Timestamp = "2026-01-02T03:04:05Z".parse().unwrap();
        for (at, stem) in [
            (ts, "2026-03-15T14:30/1773585000/{seq}"),
            (early, "2026-01-02T03:04/1767323045/{seq}"),
        ] {
            assert_eq!(full.path_stem(&at), stem);
        }
    }

    #[test]
    fn test_path_template_with_compression_extension() {
        let config = ArchiveConfig {
            path_template: "data/{timestamp}".to_string(),
            file_extension: "jsonl".to_string(),
            ..Default::default()
        };
        let compression = Compression::new(Codec::Zstd);
        let backend = Box::new(MockBackend::new());
        let writer = ArchiveWriter::new(config, RollingPolicy::default(), compression, backend);

        let ts = Timestamp::now();
        let path = writer.test_generate_path(&ts);

        assert!(path.ends_with(".jsonl.zst"), "should have .zst ext: {path}");
    }

    /// A snappy archive is in the snappy framing format, whose extension is `.sz`.
    #[test]
    fn a_snappy_archive_key_ends_in_the_framed_format_extension() {
        let config = ArchiveConfig {
            path_template: "data/{timestamp}".to_string(),
            file_extension: "jsonl".to_string(),
            ..Default::default()
        };
        let compression = Compression::new(Codec::Snappy);
        let writer = ArchiveWriter::new(
            config,
            RollingPolicy::default(),
            compression,
            Box::new(MockBackend::new()),
        );

        let path = writer.test_generate_path(&Timestamp::now());

        assert!(path.ends_with(".jsonl.sz"), "{path}");
    }

    #[tokio::test]
    async fn test_new_writer_does_not_truncate_existing_file() {
        let backend = MockBackend::new();
        let policy = policy(1024 * 1024, 3600);

        let mut first = test_writer_on(&backend, policy.clone(), "none");
        first
            .append_block(block(b"before_restart\n"))
            .await
            .expect("append");
        first.close().await.expect("close");

        let after_first = backend.total_bytes();
        assert_eq!(backend.file_count(), 1);
        assert!(after_first > 0);

        // Second writer on the same hour
        let mut second = test_writer_on(&backend, policy, "none");
        second
            .append_block(block(b"after_restart\n"))
            .await
            .expect("append");
        second.close().await.expect("close");

        assert_eq!(
            backend.file_count(),
            2,
            "second writer must open a new file, not reopen the first"
        );
        assert!(
            backend.total_bytes() > after_first,
            "first file was truncated: {after_first} bytes before, {} total after",
            backend.total_bytes()
        );
    }

    /// An object store replaces the object at a key used twice, so a clock set
    /// back to an earlier window must not bring one of its keys round again.
    #[test]
    fn a_clock_set_back_repeats_no_path() {
        let mut writer = test_writer_with_template(
            &MockBackend::new(),
            RollingPolicy::default(),
            "none",
            "data/{timestamp}",
        );
        let early = Timestamp::from_second(1_773_585_000).expect("timestamp");
        let late = Timestamp::from_second(1_773_585_001).expect("timestamp");

        let paths: std::collections::HashSet<String> = [early, late, early]
            .iter()
            .map(|now| writer.next_path(now))
            .collect();
        assert_eq!(paths.len(), 3, "{paths:?}");
    }

    #[test]
    fn test_should_roll_none_when_no_state() {
        let (writer, _) = test_writer(RollingPolicy::default(), "none");
        assert!(writer.test_should_roll().is_none());
    }

    #[tokio::test]
    async fn test_append_block_creates_file() {
        let (mut writer, backend) = test_writer(policy(1024 * 1024, 3600), "none");

        writer
            .append_block(block(b"hello world\n"))
            .await
            .expect("append");
        writer.close().await.expect("close");

        assert_eq!(backend.file_count(), 1);
        assert!(backend.total_bytes() > 0);
    }

    #[tokio::test]
    async fn test_close_without_write() {
        let (mut writer, backend) = test_writer(RollingPolicy::default(), "none");
        writer.close().await.expect("close on empty writer");
        assert_eq!(backend.file_count(), 0);
    }

    /// An empty block compresses to a frame that holds nothing, so it is not
    /// written and does not open a file.
    #[tokio::test]
    async fn an_empty_block_writes_nothing() {
        let (mut writer, backend) = test_writer(RollingPolicy::default(), "zstd");
        let stats = writer.append_block(Bytes::new()).await.expect("append");
        assert!(stats.is_none(), "an empty block returns no stats");
        assert_eq!(backend.file_count(), 0);
        assert!(writer.test_current_path().is_none());
    }

    #[tokio::test]
    async fn test_rolling_by_size_in_memory() {
        let (mut writer, backend) = test_writer(policy(100, 3600), "none");

        for batch in 0..5 {
            let records = (0..10)
                .map(|i| format!("record-{batch}-{i}\n"))
                .collect::<Vec<String>>()
                .concat();
            writer
                .append_block(Bytes::from(records))
                .await
                .expect("append");
        }
        writer.close().await.expect("close");

        assert!(
            backend.file_count() >= 3,
            "expected multiple rolled files, got {}",
            backend.file_count()
        );
    }

    #[tokio::test]
    async fn test_append_block_compresses_off_the_runtime() {
        let (mut writer, backend) = test_writer(policy(1024 * 1024, 3600), "zstd");
        let data = "x".repeat(10_000);
        let stats = writer
            .append_block(Bytes::from(data))
            .await
            .expect("append")
            .expect("should have stats");
        assert!(
            stats.compressed_bytes < stats.uncompressed_bytes,
            "zstd should compress"
        );
        assert!(stats.compression_duration_secs >= 0.0);
        writer.close().await.expect("close");
        assert_eq!(backend.file_count(), 1);
        assert!(backend.total_bytes() > 0);
    }

    #[tokio::test]
    async fn test_multiple_blocks_in_one_file() {
        let (mut writer, backend) = test_writer(policy(1024 * 1024, 3600), "lz4");
        for _ in 0..5 {
            let stats = writer
                .append_block(block(b"repeated data for compression test\n"))
                .await
                .expect("append");
            assert!(stats.is_some(), "each block should produce stats");
        }
        writer.close().await.expect("close");
        assert_eq!(backend.file_count(), 1);
    }

    /// A block appended while the previous file is due to roll closes it first,
    /// and a caller draining only now still sees every close.
    #[tokio::test]
    async fn test_every_roll_between_drains_is_reported() {
        // A zero-second interval rolls on every block after the first.
        let (mut writer, backend) = test_writer(policy(1024 * 1024, 0), "none");

        for data in [&b"first\n"[..], b"second\n", b"third\n"] {
            writer
                .append_block(Bytes::copy_from_slice(data))
                .await
                .expect("append");
        }

        let rolls = writer.take_rolls();
        assert_eq!(rolls.len(), 2, "the second and third blocks each rolled");
        assert!(rolls.iter().all(|r| r.trigger == Some("age")));
        assert!(
            writer.take_rolls().is_empty(),
            "draining twice must not double-count"
        );
        assert_eq!(backend.file_count(), rolls.len() + 1);
    }

    /// The archiver appends a batch with `append_block` and `hold`, so the
    /// count of a closed file is what `hold` was given.
    #[tokio::test]
    async fn a_closed_file_reports_the_records_held_against_it() {
        // A zero-second interval rolls the file at the start of the second block.
        let (mut writer, _) = test_writer(policy(1024 * 1024, 0), "none");

        writer.append_block(block(b"a\nb\n")).await.expect("append");
        writer.hold(offsets(0, 0..2), 2);

        writer.append_block(block(b"c\n")).await.expect("append");
        writer.hold(offsets(0, 2..3), 1);

        let rolls = writer.take_rolls();
        assert_eq!(rolls.len(), 1, "the second block rolled the first file");
        assert_eq!(rolls[0].records, 2, "records of the file a roll closed");

        let closed = writer
            .close()
            .await
            .expect("close")
            .expect("a file was open");
        assert_eq!(closed.records, 1, "records of the file close finished");
    }

    /// The rolling policy has to be enforceable from the caller's timer: an
    /// idle destination otherwise holds its file open until shutdown.
    #[tokio::test]
    async fn test_close_if_aged_closes_without_opening_a_replacement() {
        let (mut writer, backend) = test_writer(policy(1024 * 1024, 0), "none");

        writer.append_block(block(b"idle\n")).await.expect("append");
        let before = backend.file_count();

        let stats = writer
            .close_if_aged()
            .await
            .expect("close if aged")
            .expect("a file was open");
        assert_eq!(stats.trigger, Some("age"));
        assert_eq!(
            backend.file_count(),
            before,
            "an idle destination must not be handed an empty replacement file"
        );
        assert!(
            writer.close_if_aged().await.expect("second call").is_none(),
            "nothing is left open to close"
        );
    }

    /// A file still inside its interval is left alone, so the timer does not
    /// shred an active destination into one file per tick.
    #[tokio::test]
    async fn test_close_if_aged_leaves_a_live_file_open() {
        let (mut writer, backend) = test_writer(policy(1024 * 1024, 3600), "none");

        writer.append_block(block(b"live\n")).await.expect("append");

        assert!(
            writer
                .close_if_aged()
                .await
                .expect("close if aged")
                .is_none()
        );
        assert!(writer.test_current_path().is_some());
        assert_eq!(backend.file_count(), 1);
    }

    /// An object-store create never asks the store whether a key is taken, so
    /// two writers on one destination and window must pick different keys.
    #[test]
    fn two_writers_on_one_stem_and_sequence_pick_different_keys() {
        let backend = MockBackend::new();
        let first = test_writer_on(&backend, RollingPolicy::default(), "none");
        let second = test_writer_on(&backend, RollingPolicy::default(), "none");
        let now = Timestamp::now();

        let (a, b) = (
            first.test_generate_path(&now),
            second.test_generate_path(&now),
        );
        assert_ne!(a, b, "two writers share a key");
        assert!(a.contains("-0000-") && b.contains("-0000-"), "{a} / {b}");
    }

    fn offsets(partition: i32, range: std::ops::Range<i64>) -> Vec<KafkaToken> {
        range
            .map(|offset| KafkaToken::new(Arc::from("events"), partition, offset))
            .collect()
    }

    fn settled_offsets(set: &OffsetSet) -> Vec<i64> {
        let mut out: Vec<i64> = set.tokens().into_iter().map(|t| t.offset).collect();
        out.sort_unstable();
        out
    }

    /// Offsets held against an open file are released only when it completes.
    #[tokio::test]
    async fn held_offsets_settle_delivered_when_the_file_completes() {
        let (mut writer, _) = test_writer(RollingPolicy::default(), "none");
        writer.append_block(block(b"one\n")).await.expect("append");
        writer.hold(offsets(0, 0..3), 3);

        assert!(
            writer.take_settled().is_empty(),
            "an open file settles nothing"
        );

        writer.close().await.expect("close");
        let settled = writer.take_settled();
        assert_eq!(settled_offsets(&settled.delivered), vec![0, 1, 2]);
        assert_eq!(settled.delivered_records, 3);
        assert!(settled.errored.is_empty());
        assert!(
            writer.take_settled().is_empty(),
            "draining twice must not release twice"
        );
    }

    /// A file that still has to reach the store is not delivered at close:
    /// its offsets, its records and where they end travel with the upload.
    #[tokio::test]
    async fn a_staged_file_hands_its_offsets_to_the_upload() {
        let mut writer = writer_on(&MockBackend::new().on_close(OnClose::Staged));
        writer
            .append_block(block(b"staged\n"))
            .await
            .expect("append");
        writer.hold(offsets(1, 4..5), 1);
        let stats = writer
            .append_block(block(b"two\nlines\n"))
            .await
            .expect("append")
            .expect("a block with bytes");
        assert_eq!(stats.lines, 2);
        writer.hold(offsets(1, 5..6), 1);
        writer.keep_record_ends(vec![10]);

        writer.close().await.expect("close");
        let settled = writer.take_settled();
        assert!(settled.delivered.is_empty(), "nothing is archived yet");
        assert_eq!(settled.delivered_records, 0);
        assert_eq!(settled.uploads.len(), 1);
        assert_eq!(settled_offsets(&settled.uploads[0].offsets), vec![4, 5]);
        assert_eq!(settled.uploads[0].records, 2);
        assert_eq!(
            settled.uploads[0].record_ends,
            RecordEnds::from([(1, vec![10])]),
            "the second block's"
        );
    }

    /// A file the store refused for good is dropped with its reason, never
    /// errored.
    #[tokio::test]
    async fn a_refused_file_settles_its_records_dropped_with_the_reason() {
        let mut writer = writer_on(&MockBackend::new().on_close(OnClose::Refused));
        writer
            .append_block(block(b"refused\n"))
            .await
            .expect("append");
        writer.hold(offsets(2, 0..3), 3);

        writer.close().await.expect_err("close must fail");
        let settled = writer.take_settled();
        assert_eq!(settled_offsets(&settled.dropped), vec![0, 1, 2]);
        assert_eq!(settled.dropped_records, 3);
        assert!(
            settled
                .dropped_reason
                .as_deref()
                .is_some_and(|reason| reason.contains("key rejected")),
            "{:?}",
            settled.dropped_reason
        );
        assert!(settled.errored.is_empty());
    }

    /// A failed append leaves a gap in the file, so the file is given up, its
    /// earlier records are read again, and the next block opens a new file.
    #[tokio::test]
    async fn a_failed_append_gives_up_the_file_and_the_next_block_opens_another() {
        let backend = MockBackend::new().on_append(OnAppend::FailsAt(1));
        let mut writer = writer_on(&backend);

        writer
            .append_block(block(b"first\n"))
            .await
            .expect("first append lands");
        writer.hold(offsets(0, 0..1), 1);
        let first = writer.test_current_path().expect("open file").to_string();

        writer
            .append_block(block(b"second\n"))
            .await
            .expect_err("second append fails");
        assert!(
            writer.test_current_path().is_none(),
            "the broken file is given up"
        );
        assert_eq!(backend.aborted(), vec![first.clone()]);
        let settled = writer.take_settled();
        assert_eq!(settled_offsets(&settled.errored), vec![0]);

        writer
            .append_block(block(b"third\n"))
            .await
            .expect("the next block lands");
        let next = writer.test_current_path().expect("a new file").to_string();
        assert_ne!(first, next);
        assert_eq!(backend.file_count(), 2);
    }

    /// An append that fails part way is cut back off the file, which keeps its
    /// earlier records held, so writing the same data again leaves one copy.
    #[tokio::test]
    async fn a_failed_append_is_cut_back_and_the_file_kept() {
        let backend = MockBackend::new().on_append(OnAppend::TearsAt(1));
        let mut writer = writer_on(&backend);

        writer
            .append_block(block(b"first\n"))
            .await
            .expect("first append lands");
        writer.hold(offsets(0, 0..1), 1);
        let path = writer.test_current_path().expect("open file").to_string();

        writer
            .append_block(block(b"second\n"))
            .await
            .expect_err("second append tears");
        assert_eq!(
            writer.test_current_path(),
            Some(path.as_str()),
            "the file is kept"
        );
        assert!(
            writer.take_settled().is_empty(),
            "nothing is errored or released"
        );

        writer
            .append_block(block(b"second\n"))
            .await
            .expect("the retry lands");
        writer.hold(offsets(0, 1..2), 1);
        writer.close().await.expect("close");

        assert_eq!(
            backend.content(&path),
            b"first\nsecond\n",
            "one whole copy of each block"
        );
        let settled = writer.take_settled();
        assert_eq!(settled_offsets(&settled.delivered), vec![0, 1]);
        assert!(settled.errored.is_empty());
    }

    /// An append that fails on a file's first block leaves the file open with
    /// nothing in it. However that file then ends, it is dropped: no upload,
    /// no roll counted.
    #[tokio::test]
    async fn a_file_no_block_reached_is_dropped_however_it_ends() {
        for ending in ["the next append rolls it", "close", "close_if_aged"] {
            let backend = MockBackend::new()
                .on_append(OnAppend::TearsAt(0))
                .on_close(OnClose::Staged);
            let mut writer = test_writer_on(&backend, policy(1024 * 1024, 0), "none");
            writer
                .append_block(block(b"first\n"))
                .await
                .expect_err("the first append tears");
            let empty = writer.test_current_path().expect("kept open").to_string();

            match ending {
                "close" => assert!(writer.close().await.expect("close").is_none()),
                "close_if_aged" => {
                    assert!(writer.close_if_aged().await.expect("close").is_none());
                }
                _ => {
                    writer
                        .append_block(block(b"first\n"))
                        .await
                        .expect("the retry lands");
                }
            }

            assert_eq!(backend.aborted(), vec![empty], "{ending}");
            assert!(writer.take_settled().is_empty(), "{ending}");
            assert!(writer.take_rolls().is_empty(), "{ending}");
        }
    }

    /// A roll completes the old file, so its offsets settle then and the new
    /// file's do not.
    #[tokio::test]
    async fn a_roll_settles_the_offsets_of_the_file_it_completes() {
        let (mut writer, _) = test_writer(policy(1024 * 1024, 0), "none");
        writer
            .append_block(block(b"first\n"))
            .await
            .expect("append");
        writer.hold(offsets(0, 0..2), 2);

        writer
            .append_block(block(b"second\n"))
            .await
            .expect("append rolls first");
        writer.hold(offsets(0, 2..4), 2);

        let settled = writer.take_settled();
        assert_eq!(settled_offsets(&settled.delivered), vec![0, 1]);
        assert!(settled.errored.is_empty());
    }

    /// A file that never completed wrote nothing, so its offsets settle
    /// errored and are read again.
    #[tokio::test]
    async fn a_failed_completion_settles_its_offsets_errored() {
        let mut writer = writer_on(&MockBackend::new().on_close(OnClose::Failed));
        writer.append_block(block(b"lost\n")).await.expect("append");
        writer.hold(offsets(3, 7..9), 2);

        writer.close().await.expect_err("close must fail");
        let settled = writer.take_settled();
        assert!(settled.delivered.is_empty());
        assert_eq!(settled_offsets(&settled.errored), vec![7, 8]);
    }

    /// Offsets handed over with no file open never reached a file.
    #[test]
    fn offsets_held_with_no_file_open_settle_errored() {
        let (mut writer, _) = test_writer(RollingPolicy::default(), "none");
        writer.hold(offsets(0, 5..6), 1);

        let settled = writer.take_settled();
        assert!(settled.delivered.is_empty());
        assert_eq!(settled_offsets(&settled.errored), vec![5]);
    }

    #[test]
    fn test_unknown_placeholders_names_every_unsupported_token() {
        assert_eq!(
            unknown_placeholders("{year}/{month}/{day}/{hour}/archive"),
            Vec::<String>::new()
        );
        assert_eq!(
            unknown_placeholders("data/{timestamp}-{seq}"),
            Vec::<String>::new()
        );
        assert_eq!(
            unknown_placeholders("archive/plain/path"),
            Vec::<String>::new()
        );

        assert_eq!(
            unknown_placeholders("{topic}/{year}/{date}"),
            vec!["{topic}".to_string(), "{date}".to_string()],
        );
        assert_eq!(
            unknown_placeholders("{topic}/{year}/{topic}"),
            vec!["{topic}".to_string()],
            "a repeated token is reported once"
        );
        assert!(
            unknown_placeholders("{stray/{year}").is_empty(),
            "an unclosed brace shadows nothing"
        );
    }

    /// The list and the substitutions live beside each other precisely so they
    /// cannot drift: every advertised placeholder must actually be replaced.
    #[test]
    fn test_every_advertised_placeholder_is_substituted() {
        let config = ArchiveConfig {
            path_template: PATH_TEMPLATE_PLACEHOLDERS.join("/"),
            file_extension: "jsonl".to_string(),
            ..Default::default()
        };
        let compression = Compression::NONE;
        let backend = Box::new(MockBackend::new());
        let writer = ArchiveWriter::new(config, RollingPolicy::default(), compression, backend);

        let path = writer.test_generate_path(&Timestamp::now());
        assert!(
            !path.contains('{') && !path.contains('}'),
            "an advertised placeholder survived into the key: {path}"
        );
    }

    /// No file's key runs past the length its destination was given room beside.
    #[test]
    fn no_key_is_longer_than_the_longest_key_tail() {
        let template = PATH_TEMPLATE_PLACEHOLDERS.join("/");
        for codec in ["none", "zstd", "snappy"] {
            let mut writer = test_writer_with_template(
                &MockBackend::new(),
                RollingPolicy::default(),
                codec,
                &template,
            );
            writer.file_seq = u64::MAX;
            let longest = longest_key_tail(&writer.config, writer.compression);
            for at in [Timestamp::MIN, Timestamp::MAX, Timestamp::now()] {
                let path = writer.test_generate_path(&at);
                assert!(path.len() <= longest, "{codec}: {path} is past {longest}");
            }
        }
    }
}
