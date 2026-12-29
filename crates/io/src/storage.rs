// Project:   dfe-archiver
// File:      crates/io/src/storage.rs
// Purpose:   Storage backend implementations (file, S3, MinIO, GCS, Azure)
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

use crate::volume;
use async_trait::async_trait;
use dfe_archiver_core::config::{
    ArchiveConfig, AzureConfig, Destination, GcsConfig, MAX_OBJECT_KEY_BYTES, MinioConfig,
    S3Config, Store,
};
use dfe_archiver_core::storage::{
    Closed, PendingUpload, RecoveredFile, StorageBackend, confine, unique_token,
};
use dfe_archiver_core::{Error, Result};
use futures::{StreamExt, TryStreamExt};
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::azure::{AzureConfigKey, MicrosoftAzureBuilder};
use object_store::client::{HttpClient, HttpConnector};
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use object_store::path::Path as ObjectPath;
use object_store::{
    ClientConfigKey, ClientOptions, MultipartUpload, ObjectStore, ObjectStoreExt, PutPayload,
};
use scalo::config::sensitive::SensitiveString;
use scalo::http_client::require_secure_url;
use scalo::metrics::counter;
use scalo::tls::{ClientTls, ClientTlsConfig, TlsError, TlsException};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Mutex;
use tracing::{debug, error, info, trace, warn};

/// Default multipart chunk size: 8MB
const DEFAULT_MULTIPART_CHUNK_SIZE: usize = 8 * 1024 * 1024;

/// Parts of one upload in flight at once, which bounds its memory to this
/// many chunks.
const UPLOAD_PART_CONCURRENCY: usize = 4;

/// The directory under staging where files that are not uploaded are moved.
const QUARANTINE_DIR: &str = "quarantine";

/// Counts staged files the quarantine directory could not take.
const QUARANTINE_FULL_TOTAL: &str = "staged_files_quarantine_full_total";

/// The extension of a staged file.
const STAGED_EXTENSION: &str = "part";

/// The end of a staged file's name when the intake spool holds its records
/// until it is uploaded.
const SPOOLED_SUFFIX: &str = ".spooled.part";

/// The end of a staged file's name when no source delivers its records again.
const ONLY_COPY_SUFFIX: &str = ".only.part";

/// Added to a staged file's name for its manifest, written once it is complete.
const MANIFEST_SUFFIX: &str = ".json";

/// Added to a manifest's name while it is written, so a manifest is whole or
/// absent.
const MANIFEST_TEMP_SUFFIX: &str = ".tmp";

/// What a complete staged file needs to be uploaded by another process.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct StagedManifest {
    /// The file's path under the destination.
    pub path: String,
    /// The length of each block appended, in order.
    pub blocks: Vec<u64>,
}

/// Decode a staged manifest's bytes.
///
/// # Errors
///
/// Returns an error when `body` is not a manifest.
pub fn decode_manifest(body: &[u8]) -> std::io::Result<StagedManifest> {
    serde_json::from_slice(body).map_err(std::io::Error::other)
}

/// `local` with `suffix` added to its file name.
fn with_suffix(local: &Path, suffix: &str) -> PathBuf {
    let mut name = local.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

/// Write `manifest` beside the staged file `local`, whole or not at all, and
/// return its size.
async fn write_manifest(local: &Path, manifest: &StagedManifest) -> std::io::Result<u64> {
    let body = serde_json::to_vec(manifest).map_err(std::io::Error::other)?;
    let size = body.len() as u64;
    let path = with_suffix(local, MANIFEST_SUFFIX);
    let temp = with_suffix(&path, MANIFEST_TEMP_SUFFIX);
    let written = async {
        tokio::fs::write(&temp, body).await?;
        tokio::fs::rename(&temp, &path).await
    };
    if let Err(e) = written.await {
        // The error that matters is the one above, and the next start removes what is left.
        let _ = tokio::fs::remove_file(&temp).await;
        return Err(e);
    }
    Ok(size)
}

/// The manifest of the staged file `local`: `None` when it has none, which is
/// a file its process never completed.
fn read_manifest(local: &Path) -> Option<std::io::Result<StagedManifest>> {
    match std::fs::read(with_suffix(local, MANIFEST_SUFFIX)) {
        Ok(body) => Some(decode_manifest(&body)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => Some(Err(e)),
    }
}

/// Whether `blocks` add up to exactly `size` bytes without overflow, which
/// also bounds each block by the file it is read from.
pub fn blocks_fill(blocks: &[u64], size: u64) -> bool {
    blocks
        .iter()
        .try_fold(0u64, |sum, len| sum.checked_add(*len))
        == Some(size)
}

/// Which records of the files a previous process staged the source delivers
/// again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Redelivers {
    /// Every one: their offsets were never committed.
    All,
    /// Those the intake spool held while their file was open, once its backlog
    /// has replayed whole.
    Spooled,
    /// None of them.
    Nothing,
}

impl Redelivers {
    /// How the name of a file staged from this source ends.
    const fn suffix(self) -> &'static str {
        match self {
            Self::All => ".part",
            Self::Spooled => SPOOLED_SUFFIX,
            Self::Nothing => ONLY_COPY_SUFFIX,
        }
    }

    /// The source the staged file `local` came from.
    fn of(local: &Path) -> Self {
        let name = local.as_os_str().as_encoded_bytes();
        if name.ends_with(SPOOLED_SUFFIX.as_bytes()) {
            Self::Spooled
        } else if name.ends_with(ONLY_COPY_SUFFIX.as_bytes()) {
            Self::Nothing
        } else {
            Self::All
        }
    }
}

/// What opening staging found that a previous process left.
#[derive(Debug, Default)]
pub struct Recovery {
    /// Complete files to upload.
    pub complete: Vec<RecoveredFile>,
    /// Files removed because the source delivers their records again.
    pub replayed: u64,
    /// Files never completed, kept until the intake spool's backlog has replayed.
    pub kept: u64,
    /// Files never completed, moved to quarantine.
    pub incomplete: u64,
    /// Files whose manifest could not be read, moved to quarantine.
    pub corrupt: u64,
    /// Files left in staging, because the quarantine directory could not take
    /// them, whose names still say the intake spool holds their records.
    pub misnamed: u64,
}

impl Recovery {
    /// Count a misnamed file, and return how many files `placed` moved.
    fn moved(&mut self, placed: Quarantined) -> u64 {
        match placed {
            Quarantined::Moved => 1,
            Quarantined::Left { misnamed } => {
                self.misnamed += u64::from(misnamed);
                0
            }
            Quarantined::Gone => 0,
        }
    }
}

/// Where [`Staging::quarantine`] put a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Quarantined {
    /// Moved into the quarantine directory.
    Moved,
    /// Left in staging, because the quarantine directory was at its cap or
    /// could not take it. `misnamed` when its name still says the intake spool
    /// holds its records.
    Left {
        /// The file could not be renamed.
        misnamed: bool,
    },
    /// There was no file to move.
    Gone,
}

/// Local disk where object-store files are written before they upload.
///
/// A file stays here until the store confirms it, so an outage of any length
/// costs disk rather than records. A completed file carries a manifest, so a
/// restart can upload what a stopped process left.
#[derive(Clone, Debug)]
pub struct Staging {
    dir: PathBuf,
    /// Bytes the quarantine directory may hold. With the staged-bytes cap it
    /// has to stay under the spool volume's size limit, past which kubelet
    /// evicts the pod and the volume with it.
    quarantine_bytes_cap: u64,
    /// The source of each file staged.
    source: Redelivers,
    /// The disk the volume gives a file at a time.
    block_bytes: u64,
    /// The disk every staged file and its manifest take.
    bytes: Arc<AtomicU64>,
    /// Files done with whose removal failed, still counted in `bytes` until
    /// [`retry_removals`](Self::retry_removals) removes them.
    stranded: Arc<parking_lot::Mutex<Vec<Stranded>>>,
    /// Files a previous process left open, until the backlog that holds their
    /// records has replayed. `None` once settled.
    kept: Arc<parking_lot::Mutex<Option<Vec<Stranded>>>>,
}

/// A staged file no upload owns.
#[derive(Debug)]
struct Stranded {
    local: PathBuf,
    /// What it is counted as in the staging total.
    disk: u64,
}

impl Staging {
    /// Stage under `dir`, with at most `quarantine_bytes_cap` bytes in its
    /// quarantine directory. What a previous process left there stays until
    /// [`recover`](Self::recover) decides its fate.
    ///
    /// # Errors
    /// Returns an error when the directory cannot be created.
    pub fn open(dir: impl Into<PathBuf>, quarantine_bytes_cap: u64) -> Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        Ok(Self {
            block_bytes: volume::block_bytes(&dir),
            dir,
            quarantine_bytes_cap,
            source: Redelivers::All,
            bytes: Arc::new(AtomicU64::new(0)),
            stranded: Arc::new(parking_lot::Mutex::new(Vec::new())),
            kept: Arc::default(),
        })
    }

    /// The disk a file of `size` bytes takes: whole blocks.
    fn disk(&self, size: u64) -> u64 {
        size.next_multiple_of(self.block_bytes)
    }

    /// The disk the file at `path` takes, or 0 when there is none.
    fn disk_of(&self, path: &Path) -> u64 {
        std::fs::metadata(path).map_or(0, |meta| self.disk(meta.len()))
    }

    /// The disk the files directly in `dir` take, or 0 when it does not exist.
    fn disk_under(&self, dir: &Path) -> u64 {
        std::fs::read_dir(dir).map_or(0, |entries| {
            entries
                .filter_map(|entry| entry.ok()?.metadata().ok())
                .filter(std::fs::Metadata::is_file)
                .map(|meta| self.disk(meta.len()))
                .sum()
        })
    }

    /// Name each file staged from now on for `source`, which the next start's
    /// [`recover`](Self::recover) reads.
    #[must_use]
    pub fn sourced(mut self, source: Redelivers) -> Self {
        self.source = source;
        self
    }

    /// Settle what a previous process left in staging, before anything new is
    /// staged.
    ///
    /// A file whose records the source delivers again is removed, and one the
    /// intake spool is to replay is kept for
    /// [`settle_kept`](Self::settle_kept). For the rest, a complete file is
    /// returned to upload, and one never completed, or whose manifest cannot be
    /// read, is quarantined. What `redelivers` says applies only to a file
    /// staged from the same source.
    ///
    /// # Errors
    /// Returns an error when the directory cannot be read.
    pub fn recover(&self, redelivers: Redelivers) -> Result<Recovery> {
        let mut recovery = Recovery::default();
        let mut staged = Vec::new();
        let mut manifests = Vec::new();
        let mut kept = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let path = entry?.path();
            if !path.is_file() {
                continue;
            }
            if path.extension().is_some_and(|ext| ext == STAGED_EXTENSION) {
                staged.push(path);
            } else if path.to_string_lossy().ends_with(MANIFEST_TEMP_SUFFIX) {
                // A manifest never finished: its file is incomplete, and handled as one.
                remove_quietly(&path);
            } else if path.to_string_lossy().ends_with(MANIFEST_SUFFIX) {
                manifests.push(path);
            }
        }
        for manifest in manifests {
            if !staged.contains(&manifest.with_extension("")) {
                remove_quietly(&manifest);
            }
        }
        for local in staged {
            let manifest = read_manifest(&local);
            let same_source = Redelivers::of(&local) == redelivers;
            if redelivers == Redelivers::Spooled && same_source && manifest.is_none() {
                let disk = self.disk_of(&local);
                self.bytes.fetch_add(disk, Ordering::Relaxed);
                kept.push(Stranded { local, disk });
                recovery.kept += 1;
                continue;
            }
            if redelivers == Redelivers::All && same_source {
                remove_quietly(&local);
                remove_quietly(&with_suffix(&local, MANIFEST_SUFFIX));
                recovery.replayed += 1;
                continue;
            }
            let size = std::fs::metadata(&local).map_or(0, |meta| meta.len());
            match manifest {
                // A file no block reached holds no record, so it goes as it would at close.
                Some(Ok(manifest)) if size == 0 && blocks_fill(&manifest.blocks, size) => {
                    remove_quietly(&local);
                    remove_quietly(&with_suffix(&local, MANIFEST_SUFFIX));
                }
                Some(Ok(manifest)) if blocks_fill(&manifest.blocks, size) => {
                    let disk =
                        self.disk(size) + self.disk_of(&with_suffix(&local, MANIFEST_SUFFIX));
                    self.bytes.fetch_add(disk, Ordering::Relaxed);
                    recovery.complete.push(RecoveredFile {
                        local,
                        path: manifest.path,
                        size,
                        disk,
                        blocks: manifest.blocks,
                    });
                }
                Some(_) => {
                    let placed = self.quarantine(&local);
                    recovery.corrupt += recovery.moved(placed);
                }
                // Quarantined even when empty: appends aren't synced, so a power loss can
                // empty a file that held records.
                None => {
                    let placed = self.quarantine(&local);
                    recovery.incomplete += recovery.moved(placed);
                }
            }
        }
        if redelivers == Redelivers::Spooled {
            *self.kept.lock() = Some(kept);
        }
        Ok(recovery)
    }

    /// The disk counted for the files kept for the intake spool's replay, or
    /// `None` once they are settled.
    #[must_use]
    pub fn kept_bytes(&self) -> Option<u64> {
        let kept = self.kept.lock();
        let files = kept.as_ref()?;
        Some(files.iter().map(|file| file.disk).sum())
    }

    /// Take the kept files off the staging total.
    pub fn uncount_kept(&self) {
        for file in self.kept.lock().iter_mut().flatten() {
            let disk = std::mem::take(&mut file.disk);
            self.bytes.fetch_sub(disk, Ordering::Relaxed);
        }
    }

    /// Settle the files kept for the intake spool's replay: removed when it was
    /// `whole`, and quarantined when a block of it was not handed on.
    #[must_use]
    pub fn settle_kept(&self, whole: bool) -> Recovery {
        let mut recovery = Recovery::default();
        for file in self.kept.lock().take().unwrap_or_default() {
            if whole {
                remove_quietly(&file.local);
                recovery.replayed += 1;
            } else {
                let placed = self.quarantine(&file.local);
                recovery.incomplete += recovery.moved(placed);
            }
            self.bytes.fetch_sub(file.disk, Ordering::Relaxed);
        }
        recovery
    }

    /// Move a staged file and its manifest into the quarantine directory for
    /// an operator, or leave them in staging, counted and logged, when it is at
    /// its byte cap. Each start tries a file left there again.
    #[must_use]
    pub fn quarantine(&self, local: &Path) -> Quarantined {
        let manifest = with_suffix(local, MANIFEST_SUFFIX);
        let size = match std::fs::metadata(local) {
            Ok(meta) => meta.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                remove_quietly(&manifest);
                return Quarantined::Gone;
            }
            Err(e) => {
                counter!(QUARANTINE_FULL_TOTAL).increment(1);
                error!(local = %local.display(), error = %e, "Could not read a staged file's size, so it stays in staging");
                return Quarantined::Left {
                    misnamed: Redelivers::of(local) == Redelivers::Spooled,
                };
            }
        };
        let dir = self.dir.join(QUARANTINE_DIR);
        let held = self.disk_under(&dir);
        let taken = self.disk(size) + self.disk_of(&manifest);
        let moved = held.saturating_add(taken) <= self.quarantine_bytes_cap
            && std::fs::create_dir_all(&dir).is_ok()
            && local
                .file_name()
                .is_some_and(|name| std::fs::rename(local, dir.join(name)).is_ok());
        if !moved {
            let (kept, misnamed) = keep_as_only_copy(local, &manifest);
            counter!(QUARANTINE_FULL_TOTAL).increment(1);
            error!(
                local = %kept.display(),
                quarantine_bytes = held,
                cap = self.quarantine_bytes_cap,
                "The quarantine directory is full or cannot take a staged file, so it stays in staging, outside the staging cap; the next start tries again"
            );
            return Quarantined::Left { misnamed };
        }
        if let Some(name) = manifest.file_name()
            && manifest.exists()
            && let Err(e) = std::fs::rename(&manifest, dir.join(name))
        {
            warn!(manifest = %manifest.display(), error = %e, "Could not quarantine a staged file's manifest");
        }
        Quarantined::Moved
    }

    /// Refuse a volume with less than `required` bytes free, unless recovery
    /// kept files to upload or the intake spool has a `backlog`: only a running
    /// process clears either, so refusing then would keep it on disk for good.
    /// A write that later finds the disk full is held and retried while the
    /// uploads free it.
    ///
    /// # Errors
    /// [`Error::Storage`] when the room is short or the free space cannot be read.
    pub fn ensure_room(&self, required: u64, backlog: bool) -> Result<()> {
        let available = volume::free_bytes(&self.dir).map_err(|e| {
            Error::storage_with(
                format!("reading the free space under {}", self.dir.display()),
                e,
            )
        })?;
        self.room_for(available, required, backlog)
    }

    /// [`ensure_room`](Self::ensure_room) with the free space already read.
    fn room_for(&self, available: u64, required: u64, backlog: bool) -> Result<()> {
        let staged = self.bytes.load(Ordering::Relaxed);
        if staged == 0 && !backlog && available < required {
            return Err(Error::storage(format!(
                "insufficient disk space under {}: {available} bytes free, {required} required",
                self.dir.display()
            )));
        }
        if available < required {
            warn!(
                dir = %self.dir.display(),
                available,
                staged,
                required,
                "The spool volume is short of free space; starting to archive what a previous process left, and a write that finds the disk full waits for those uploads"
            );
        }
        Ok(())
    }

    /// The disk taken by files not yet uploaded or discarded, their manifests
    /// included.
    #[must_use]
    pub fn bytes(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.bytes)
    }

    /// Where files are staged.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Remove a staged file done with, and its manifest, counting the `disk`
    /// they took off the total once the file is gone. One that cannot be
    /// removed stays counted and is retried by
    /// [`retry_removals`](Self::retry_removals).
    async fn remove(&self, local: &Path, disk: u64) {
        match remove_staged(local).await {
            Ok(()) => {
                self.bytes.fetch_sub(disk, Ordering::Relaxed);
            }
            Err(e) => {
                warn!(
                    local = %local.display(),
                    error = %e,
                    "Could not remove a staged file; its bytes stay counted against the staging cap and the removal is retried"
                );
                self.stranded.lock().push(Stranded {
                    local: local.to_path_buf(),
                    disk,
                });
            }
        }
    }

    /// Remove again the files whose removal failed, and return how many are
    /// still there.
    pub async fn retry_removals(&self) -> usize {
        let pending = std::mem::take(&mut *self.stranded.lock());
        let mut left = Vec::new();
        for file in pending {
            match remove_staged(&file.local).await {
                Ok(()) => {
                    self.bytes.fetch_sub(file.disk, Ordering::Relaxed);
                }
                Err(e) => {
                    debug!(local = %file.local.display(), error = %e, "A staged file still cannot be removed");
                    left.push(file);
                }
            }
        }
        let count = left.len();
        self.stranded.lock().extend(left);
        count
    }

    /// A local file name no other staged file shares, this process's or a
    /// previous one's whose files are still here.
    fn next_file(&self) -> PathBuf {
        let token = unique_token();
        self.dir.join(format!("{token}{}", self.source.suffix()))
    }
}

/// Rename an open file staged from the intake spool so that no later replay
/// settles it, and return its path and whether that failed. A file with a
/// manifest keeps its name, because no replay settles one.
fn keep_as_only_copy(local: &Path, manifest: &Path) -> (PathBuf, bool) {
    if Redelivers::of(local) != Redelivers::Spooled || manifest.exists() {
        return (local.to_path_buf(), false);
    }
    // "x.spooled.part" loses both extensions.
    let renamed = with_suffix(
        &local.with_extension("").with_extension(""),
        ONLY_COPY_SUFFIX,
    );
    match std::fs::rename(local, &renamed) {
        Ok(()) => (renamed, false),
        Err(e) => {
            warn!(local = %local.display(), error = %e, "Could not rename a staged file the quarantine directory cannot take");
            (local.to_path_buf(), true)
        }
    }
}

/// Remove a staged file, which may already be gone, then its manifest.
async fn remove_staged(local: &Path) -> std::io::Result<()> {
    match tokio::fs::remove_file(local).await {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let manifest = with_suffix(local, MANIFEST_SUFFIX);
    if let Err(e) = tokio::fs::remove_file(&manifest).await
        && e.kind() != std::io::ErrorKind::NotFound
    {
        warn!(manifest = %manifest.display(), error = %e, "Could not remove a staged file's manifest");
    }
    Ok(())
}

/// Remove `path`, which may already be gone.
fn remove_quietly(path: &Path) {
    if let Err(e) = std::fs::remove_file(path)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        warn!(path = %path.display(), error = %e, "Could not remove a staged file");
    }
}

/// Classify an object store error: refused for good when the same object can
/// never be accepted, a storage error to retry otherwise.
fn store_error(backend: &str, what: &str, path: &str, e: object_store::Error) -> Error {
    let message = format!("{backend}: {what} failed for {path}");
    if refused_for_good(&e) {
        Error::refused_with(message, e)
    } else {
        Error::storage_with(message, e)
    }
}

/// The store error codes that refuse the object itself.
const PERMANENT_CODES: [&str; 3] = ["KeyTooLongError", "EntityTooLarge", "InvalidObjectName"];

/// How `object_store` opens the text of a response the store sent.
const STORE_RESPONSE_PREFIX: &str = "Server returned ";

/// Whether the store rejects this object whatever is retried.
///
/// Deliberately narrow: an unrecognised refusal is retried, which holds the
/// commit rather than dropping records. `object_store` does not export its
/// request error, so the code is read from the `<Code>` element of the
/// store's own response, never from the rest of the chain, whose request URI
/// holds key segments taken from records.
fn refused_for_good(e: &object_store::Error) -> bool {
    match e {
        object_store::Error::InvalidPath { .. } => return true,
        object_store::Error::NotFound { .. }
        | object_store::Error::PermissionDenied { .. }
        | object_store::Error::Unauthenticated { .. } => return false,
        _ => {}
    }
    let mut cause: Option<&dyn std::error::Error> = Some(e);
    while let Some(err) = cause {
        let text = err.to_string();
        if text.starts_with(STORE_RESPONSE_PREFIX)
            && PERMANENT_CODES
                .iter()
                .any(|code| text.contains(&format!("<Code>{code}</Code>")))
        {
            return true;
        }
        cause = err.source();
    }
    false
}

/// Local filesystem backend
pub struct FileBackend {
    base_path: PathBuf,
}

impl FileBackend {
    /// Create new file backend
    pub fn new(base_path: impl Into<PathBuf>) -> Self {
        Self {
            base_path: base_path.into(),
        }
    }

    /// `path` under the base, refused when it could name anything outside it.
    fn full_path(&self, path: &str) -> Result<PathBuf> {
        confine(path)?;
        Ok(self.base_path.join(path))
    }
}

/// Flush a directory's entries to disk. An empty path is the working
/// directory, which a bare relative destination writes under.
async fn sync_dir(dir: &Path) -> std::io::Result<()> {
    let dir = if dir.is_empty() { Path::new(".") } else { dir };
    tokio::fs::File::open(dir).await?.sync_all().await
}

/// The directories that hold the entries `create_dir_all(dir)` would add:
/// every ancestor above `dir` up to and including the nearest that exists.
async fn new_entry_parents(dir: &Path) -> Vec<PathBuf> {
    let mut missing = 0;
    for ancestor in dir.ancestors() {
        let exists = ancestor.is_empty() || tokio::fs::try_exists(ancestor).await.unwrap_or(false);
        if exists {
            break;
        }
        missing += 1;
    }
    dir.ancestors()
        .skip(1)
        .take(missing)
        .map(Path::to_path_buf)
        .collect()
}

#[async_trait]
impl StorageBackend for FileBackend {
    async fn create(&self, path: &str) -> Result<()> {
        let full_path = self.full_path(path)?;
        let refuse_name = |e: std::io::Error| {
            if e.kind() == std::io::ErrorKind::InvalidFilename {
                // Too long a name is the same refusal on every retry.
                Error::refused_with(format!("{path} cannot be named on this filesystem"), e)
            } else {
                Error::Io(e)
            }
        };

        if let Some(parent) = full_path.parent() {
            let entries = new_entry_parents(parent).await;
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(refuse_name)?;
            for dir in &entries {
                sync_dir(dir).await?;
            }
        }

        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&full_path)
            .await
            .map_err(refuse_name)?;
        debug!(path = %full_path.display(), "Created file");

        Ok(())
    }

    async fn append(&self, path: &str, data: &[u8]) -> Result<()> {
        let full_path = self.full_path(path)?;

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&full_path)
            .await?;

        file.write_all(data).await?;
        file.flush().await?;

        trace!(path = %full_path.display(), bytes = data.len(), "Appended to file");

        Ok(())
    }

    async fn truncate(&self, path: &str, len: u64) -> Result<()> {
        let full_path = self.full_path(path)?;
        let file = OpenOptions::new().write(true).open(&full_path).await?;
        file.set_len(len).await?;
        Ok(())
    }

    /// Syncs the file, then every directory from its parent up to the base
    /// path, because a directory entry is durable only once its parent is
    /// synced. `create` synced the entries of any directory it made at or
    /// above the base path.
    async fn close(&self, path: &str) -> Result<Closed> {
        let full_path = self.full_path(path)?;
        tokio::fs::File::open(&full_path).await?.sync_all().await?;
        for dir in Path::new(path).ancestors().skip(1) {
            sync_dir(&self.base_path.join(dir)).await?;
        }
        debug!(path = %full_path.display(), "File synced to disk");
        Ok(Closed::Durable)
    }

    /// Removes the partial file, whose records are read again or dropped, so
    /// no half-written line is left in the archive.
    async fn abort(&self, path: &str) {
        let Ok(full_path) = self.full_path(path) else {
            return;
        };
        if let Err(e) = tokio::fs::remove_file(&full_path).await
            && e.kind() != std::io::ErrorKind::NotFound
        {
            warn!(path = %full_path.display(), error = %e, "Could not remove an abandoned archive file");
        }
    }

    async fn exists(&self, path: &str) -> Result<bool> {
        let full_path = self.full_path(path)?;
        Ok(full_path.exists())
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let full_path = self.full_path(path)?;
        tokio::fs::remove_file(&full_path).await?;
        Ok(())
    }

    async fn list_prefix(&self, prefix: &str, limit: Option<usize>) -> Result<Vec<String>> {
        let search_dir = self.full_path(prefix)?;
        let base = &self.base_path;
        let mut results = Vec::new();

        let walk_dir = if search_dir.is_dir() {
            search_dir.clone()
        } else {
            search_dir.parent().unwrap_or(&search_dir).to_path_buf()
        };

        if walk_dir.exists() {
            let mut stack = vec![walk_dir];
            'walk: while let Some(dir) = stack.pop() {
                let mut entries = tokio::fs::read_dir(&dir).await?;
                while let Some(entry) = entries.next_entry().await? {
                    let path = entry.path();
                    if path.is_dir() {
                        stack.push(path);
                    } else if let Ok(rel) = path.strip_prefix(base) {
                        let rel_str = rel.to_string_lossy().to_string();
                        if rel_str.starts_with(prefix) {
                            results.push(rel_str);
                            if let Some(cap) = limit
                                && results.len() >= cap
                            {
                                break 'walk;
                            }
                        }
                    }
                }
            }
        }

        Ok(results)
    }

    fn name(&self) -> &'static str {
        "file"
    }
}

/// A staged file still being written.
struct OpenFile {
    local: PathBuf,
    file: tokio::fs::File,
    size: u64,
    /// What it is counted as in the staging total.
    disk: u64,
    /// The length of each block appended, in order.
    blocks: Vec<u64>,
}

/// Cloud object store backend.
///
/// Supports S3, `MinIO`, GCS, and Azure Blob via the `object_store` crate.
/// A file is written to [`Staging`] and uploaded whole once it closes, in one
/// request or, past `chunk_size`, in parts of it, so the store is never on the
/// write path and a failed upload can be tried again from the local copy with
/// fresh credentials.
pub struct ObjectStoreBackend {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    backend_name: &'static str,
    chunk_size: usize,
    staging: Staging,
    /// Files being written, by archive path.
    open: Mutex<HashMap<String, OpenFile>>,
}

impl ObjectStoreBackend {
    /// Stage files for `store` under `staging`.
    #[must_use]
    pub fn with_store(
        store: Arc<dyn ObjectStore>,
        prefix: String,
        backend_name: &'static str,
        chunk_size: usize,
        staging: &Staging,
    ) -> Self {
        Self {
            store,
            prefix,
            backend_name,
            chunk_size,
            staging: staging.clone(),
            open: Mutex::new(HashMap::new()),
        }
    }

    /// Create backend for AWS S3
    ///
    /// # Errors
    ///
    /// Returns an error when the S3 client cannot be built from `config`.
    pub fn new_s3(
        config: &S3Config,
        transport: &StoreTransport,
        prefix: String,
        chunk_size: usize,
        staging: &Staging,
    ) -> Result<Self> {
        let builder = s3_builder(config);
        let client = |key| builder.get_config_value(&AmazonS3ConfigKey::Client(key));
        guard_transport_security(
            "s3",
            setting_on(client(ClientConfigKey::AllowInvalidCertificates)),
            setting_on(client(ClientConfigKey::AllowHttp))
                .then_some("s3.allow_http or AWS_ALLOW_HTTP"),
        )?;
        // In the order `build` takes them.
        let endpoint = builder
            .get_config_value(&AmazonS3ConfigKey::S3Endpoint)
            .or_else(|| builder.get_config_value(&AmazonS3ConfigKey::Endpoint));
        if let Some(endpoint) = &endpoint {
            transport.check_endpoint(
                "s3",
                "s3.endpoint, AWS_ENDPOINT or AWS_ENDPOINT_URL_S3",
                Some(endpoint),
                scalo::env::is_production(),
            )?;
        }
        let store = builder
            .with_http_connector(transport.connector("s3", s3_public_cloud(endpoint.as_deref()))?)
            .build()
            .map_err(|e| Error::storage_with("failed to create S3 client", e))?;

        info!(bucket = %config.bucket, prefix = %prefix, chunk_size, "S3 backend initialized");

        Ok(Self::with_store(
            Arc::new(store),
            prefix,
            "s3",
            chunk_size,
            staging,
        ))
    }

    /// Create backend for `MinIO` (S3-compatible)
    ///
    /// # Errors
    ///
    /// Returns an error when the `MinIO` client cannot be built from `config`.
    pub fn new_minio(
        config: &MinioConfig,
        transport: &StoreTransport,
        prefix: String,
        chunk_size: usize,
        staging: &Staging,
    ) -> Result<Self> {
        let scheme = if config.use_ssl { "https" } else { "http" };
        let endpoint = if config.endpoint.starts_with("http") {
            config.endpoint.clone()
        } else {
            format!("{scheme}://{}", config.endpoint)
        };

        guard_transport_security(
            "minio",
            false,
            (!config.use_ssl).then_some("minio.use_ssl: false"),
        )?;
        transport.check_endpoint(
            "minio",
            "minio.endpoint",
            Some(&endpoint),
            scalo::env::is_production(),
        )?;
        let builder = AmazonS3Builder::new()
            .with_bucket_name(&config.bucket)
            .with_endpoint(&endpoint)
            .with_access_key_id(&config.access_key)
            .with_secret_access_key(config.secret_key.expose())
            .with_region("us-east-1") // MinIO doesn't care but object_store requires it
            .with_allow_http(!config.use_ssl)
            .with_http_connector(transport.connector("minio", None)?);

        let store = builder
            .build()
            .map_err(|e| Error::storage_with("failed to create MinIO client", e))?;

        info!(
            endpoint = %endpoint,
            bucket = %config.bucket,
            prefix = %prefix,
            "MinIO backend initialized"
        );

        Ok(Self::with_store(
            Arc::new(store),
            prefix,
            "minio",
            chunk_size,
            staging,
        ))
    }

    /// Create backend for Google Cloud Storage
    ///
    /// GCS credentials are resolved via (in order):
    /// 1. `service_account_key` (inline JSON key)
    /// 2. `credentials_path` (path to service account JSON file)
    /// 3. `GOOGLE_APPLICATION_CREDENTIALS` env var (Application Default Credentials)
    /// 4. Instance metadata (when running on GCP)
    ///
    /// # Errors
    ///
    /// Returns an error when the GCS client cannot be built from `config`.
    pub fn new_gcs(
        config: &GcsConfig,
        transport: &StoreTransport,
        prefix: String,
        chunk_size: usize,
        staging: &Staging,
    ) -> Result<Self> {
        let builder = gcs_builder(config);
        let client = |key| builder.get_config_value(&GoogleConfigKey::Client(key));
        guard_transport_security(
            "gcs",
            setting_on(client(ClientConfigKey::AllowInvalidCertificates)),
            setting_on(client(ClientConfigKey::AllowHttp)).then_some("GOOGLE_ALLOW_HTTP"),
        )?;
        let store = builder
            .with_http_connector(transport.connector("gcs", Some(gcs_public_cloud()))?)
            .build()
            .map_err(|e| Error::storage_with("failed to create GCS client", e))?;

        info!(bucket = %config.bucket, prefix = %prefix, "GCS backend initialized");

        Ok(Self::with_store(
            Arc::new(store),
            prefix,
            "gcs",
            chunk_size,
            staging,
        ))
    }

    /// Create backend for Azure Blob Storage
    ///
    /// # Errors
    ///
    /// Returns an error when the Azure client cannot be built from `config`.
    pub fn new_azure(
        config: &AzureConfig,
        transport: &StoreTransport,
        prefix: String,
        chunk_size: usize,
        staging: &Staging,
    ) -> Result<Self> {
        let builder = azure_builder(config)?;
        let client = |key| builder.get_config_value(&AzureConfigKey::Client(key));
        let plaintext =
            if named_opt(config.endpoint.as_ref()).is_some_and(|e| e.starts_with("http://")) {
                Some("azure.endpoint")
            } else if config.use_emulator {
                Some("azure.use_emulator")
            } else if config.endpoint.is_none() && setting_on(client(ClientConfigKey::AllowHttp)) {
                Some("AZURE_ALLOW_HTTP")
            } else {
                None
            };
        guard_transport_security(
            "azure",
            setting_on(client(ClientConfigKey::AllowInvalidCertificates)),
            plaintext,
        )?;
        let is_production = scalo::env::is_production();
        if let Some(endpoint) = named_opt(config.endpoint.as_ref()) {
            transport.check_endpoint("azure", "azure.endpoint", Some(endpoint), is_production)?;
        } else if config.use_emulator {
            // The emulator's URL comes from AZURITE_BLOB_STORAGE_URL, out of sight here.
            transport.check_endpoint("azure", "azure.use_emulator", None, is_production)?;
        } else if let Some(endpoint) = builder.get_config_value(&AzureConfigKey::Endpoint) {
            let setting = "AZURE_STORAGE_ENDPOINT";
            transport.check_endpoint("azure", setting, Some(&endpoint), is_production)?;
        }

        let public_cloud = azure_public_cloud(
            builder
                .get_config_value(&AzureConfigKey::Endpoint)
                .as_deref(),
            setting_on(builder.get_config_value(&AzureConfigKey::UseEmulator)),
        );
        let store = builder
            .with_http_connector(transport.connector("azure", public_cloud)?)
            .build()
            .map_err(|e| Error::storage_with("failed to create Azure client", e))?;

        info!(
            account = %config.account_name,
            container = %config.container,
            prefix = %prefix,
            "Azure Blob backend initialized"
        );

        Ok(Self::with_store(
            Arc::new(store),
            prefix,
            "azure",
            chunk_size,
            staging,
        ))
    }

    /// A backend on the same store client, staging its own files.
    fn sibling(&self) -> Self {
        Self::with_store(
            Arc::clone(&self.store),
            self.prefix.clone(),
            self.backend_name,
            self.chunk_size,
            &self.staging,
        )
    }

    fn object_path(&self, path: &str) -> ObjectPath {
        if self.prefix.is_empty() {
            ObjectPath::from(path)
        } else {
            ObjectPath::from(format!("{}/{}", self.prefix, path))
        }
    }
}

/// Whether an `object_store` boolean setting is on, read the way the client reads it.
fn setting_on(value: Option<String>) -> bool {
    value.is_some_and(|value| {
        matches!(
            value.to_ascii_lowercase().as_str(),
            "1" | "true" | "on" | "yes" | "y"
        )
    })
}

/// Refuse a store client that skips certificate checks in production, as
/// scalo refuses its own unchecked TLS there, and warn at startup outside it.
/// A client that permits plain HTTP, named by `plaintext`, is warned about.
///
/// The SDKs read `*_ALLOW_INVALID_CERTIFICATES` and `*_ALLOW_HTTP` from the
/// environment, so neither shows in the config file.
fn guard_transport_security(
    backend: &str,
    skips_certificates: bool,
    plaintext: Option<&str>,
) -> Result<()> {
    if skips_certificates {
        if scalo::env::is_production() {
            return Err(Error::Config(format!(
                "{backend}: allow_invalid_certificates turns the store's certificate check off, \
                 which is not permitted in production"
            )));
        }
        warn!(
            backend,
            "allow_invalid_certificates is set, so the store's certificate is not checked"
        );
    }
    if let Some(setting) = plaintext {
        warn!(
            backend,
            setting,
            "The store client permits plain HTTP, so archive data and credentials can cross the network unencrypted"
        );
    }
    Ok(())
}

/// How the object store clients connect: scalo's client TLS config, and
/// whether a plain `http://` endpoint off loopback may run in production.
#[derive(Debug, Clone, Default)]
pub struct StoreTransport {
    /// scalo's client TLS section: profile, trust and CA files.
    pub tls: ClientTlsConfig,
    /// Permit a plain `http://` endpoint off loopback in production.
    pub allow_insecure_transport: bool,
}

impl From<&ArchiveConfig> for StoreTransport {
    fn from(config: &ArchiveConfig) -> Self {
        Self {
            tls: config.tls.clone(),
            allow_insecure_transport: config.allow_insecure_transport,
        }
    }
}

impl StoreTransport {
    /// The connector every client of `backend` is built through, on
    /// [`client_tls`](Self::client_tls).
    fn connector(
        &self,
        backend: &str,
        public_cloud: Option<TlsException>,
    ) -> Result<ProfileConnector> {
        if self.tls.server_name.is_some() {
            return Err(Error::Config(
                "archive.tls.server_name is not taken: the store endpoint's host is the name checked"
                    .to_string(),
            ));
        }
        let tls = self
            .client_tls(backend, public_cloud)
            .and_then(|tls| scalo::tls::build_client_tls(&tls))
            .map_err(|e| Error::Config(format!("archive.tls: {e}")))?;
        info!(backend, profile = %self.tls.profile, "Object store client TLS profile");
        Ok(ProfileConnector { tls })
    }

    /// `archive.tls` for `backend`, taking `public_cloud` as its exception when
    /// the section names none and runs the default profile.
    fn client_tls(
        &self,
        backend: &str,
        public_cloud: Option<TlsException>,
    ) -> std::result::Result<ClientTls, TlsError> {
        let mut tls = self.tls.client_tls()?;
        // Only the default profile needs it: `cnsa2-strict` takes none and `public-web` has it all.
        if let Some(exception) = public_cloud
            && tls.exception.is_none()
            && tls.profile == scalo::tls::CryptoProfile::DEFAULT
        {
            tls = tls.with_exception(exception);
        }
        Ok(tls.with_connection(backend))
    }

    /// Refuse an `endpoint` that is not https off loopback at `setting` when
    /// `is_production`, unless `allow_insecure_transport` opts in. `None` is
    /// an endpoint whose host is not known here, held to the same rule.
    fn check_endpoint(
        &self,
        backend: &str,
        setting: &str,
        endpoint: Option<&str>,
        is_production: bool,
    ) -> Result<()> {
        if !is_production || self.allow_insecure_transport {
            return Ok(());
        }
        if endpoint.is_some_and(|endpoint| require_secure_url(endpoint, false).is_ok()) {
            return Ok(());
        }
        Err(Error::Config(format!(
            "{backend}: {setting} is not https off loopback, which sends the archive and the \
             store credential unencrypted and is not permitted in production -- use https, or \
             set archive.allow_insecure_transport to opt in"
        )))
    }
}

/// `signatures: public_pki` alone, for a store on a public cloud's own
/// endpoint, which presents a public CA chain `cnsa2` can't verify.
fn public_pki(name: &str, reason: &str) -> TlsException {
    TlsException::new(name, reason).signatures(["public_pki"])
}

/// The exception an S3 client takes on AWS's own endpoint: `endpoint` unset,
/// or a host under `amazonaws.com`.
fn s3_public_cloud(endpoint: Option<&str>) -> Option<TlsException> {
    endpoint
        .is_none_or(|endpoint| host_under(endpoint, "amazonaws.com"))
        .then(|| {
            public_pki(
                "aws-s3",
                "AWS S3 and STS serve public CA chains signed with RSA",
            )
        })
}

/// The exception a GCS client takes, since it always calls Google's own endpoints.
fn gcs_public_cloud() -> TlsException {
    public_pki(
        "gcs",
        "Google Cloud Storage and its OAuth endpoint serve public CA chains on ECDSA P-256",
    )
}

/// The exception an Azure client takes on Azure's own endpoint: off the
/// emulator, with `endpoint` unset or a host under `core.windows.net`.
fn azure_public_cloud(endpoint: Option<&str>, emulator: bool) -> Option<TlsException> {
    (!emulator && endpoint.is_none_or(|endpoint| host_under(endpoint, "core.windows.net"))).then(
        || {
            public_pki(
                "azure-blob",
                "Azure Blob Storage and Entra ID serve public CA chains signed with RSA",
            )
        },
    )
}

/// Whether `endpoint`'s host is `domain` or a name under it.
fn host_under(endpoint: &str, domain: &str) -> bool {
    reqwest::Url::parse(endpoint)
        .ok()
        .and_then(|url| url.host_str().map(str::to_ascii_lowercase))
        .is_some_and(|host| {
            host == domain
                || host
                    .strip_suffix(domain)
                    .is_some_and(|name| name.ends_with('.'))
        })
}

/// An `object_store` connector that builds each store client on scalo's
/// rustls config, carrying the store's own client options across.
#[derive(Debug)]
struct ProfileConnector {
    tls: Arc<rustls::ClientConfig>,
}

impl HttpConnector for ProfileConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        store_client(&self.tls, options)
            .map(HttpClient::new)
            .map_err(|source| object_store::Error::Generic {
                store: "archive",
                source: source.into(),
            })
    }
}

/// The reqwest client `object_store` builds from `options`, on `tls` in place
/// of reqwest's own TLS.
fn store_client(
    tls: &rustls::ClientConfig,
    options: &ClientOptions,
) -> std::result::Result<reqwest::Client, String> {
    use ClientConfigKey as Key;

    let value = |key: Key| options.get_config_value(&key);
    let on = |key: Key| setting_on(value(key));
    let duration = |key: Key| {
        value(key)
            .map(|v| {
                humantime::parse_duration(&v).map_err(|e| format!("{}: {v}: {e}", key.as_ref()))
            })
            .transpose()
    };
    let number = |key: Key| {
        value(key)
            .map(|v| {
                v.parse::<u64>()
                    .map_err(|e| format!("{}: {v}: {e}", key.as_ref()))
            })
            .transpose()
    };

    if on(Key::NoSystemCertificates) {
        return Err(
            "no_system_certificates is not taken: set archive.tls.trust to bundle".to_string(),
        );
    }
    if value(Key::ProxyCaCertificate).is_some() {
        return Err(
            "proxy_ca_certificate is not taken: add the proxy's CA to archive.tls.ca_paths"
                .to_string(),
        );
    }

    let mut builder = reqwest::Client::builder()
        .user_agent(
            value(Key::UserAgent)
                .unwrap_or_else(|| concat!("dfe-archiver/", env!("CARGO_PKG_VERSION")).to_owned()),
        )
        // A decoded body no longer matches its Content-Length, which sizes objects.
        .no_gzip()
        .no_brotli()
        .no_zstd()
        .no_deflate()
        .https_only(!on(Key::AllowHttp));
    if on(Key::AllowInvalidCertificates) {
        // reqwest can't skip verification on a preconfigured config.
        builder = builder.tls_danger_accept_invalid_certs(true);
    } else {
        let mut tls = tls.clone();
        tls.alpn_protocols = if on(Key::Http1Only) {
            vec![b"http/1.1".to_vec()]
        } else if on(Key::Http2Only) {
            vec![b"h2".to_vec()]
        } else {
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        };
        builder = builder.use_preconfigured_tls(tls);
    }
    if let Some(url) = value(Key::ProxyUrl) {
        let mut proxy = reqwest::Proxy::all(&url).map_err(|e| format!("proxy_url: {e}"))?;
        if let Some(excludes) = value(Key::ProxyExcludes) {
            proxy = proxy.no_proxy(reqwest::NoProxy::from_string(&excludes));
        }
        builder = builder.proxy(proxy);
    }
    if let Some(timeout) = duration(Key::Timeout)? {
        builder = builder.timeout(timeout);
    }
    if let Some(timeout) = duration(Key::ConnectTimeout)? {
        builder = builder.connect_timeout(timeout);
    }
    if let Some(timeout) = duration(Key::ReadTimeout)? {
        builder = builder.read_timeout(timeout);
    }
    if let Some(timeout) = duration(Key::PoolIdleTimeout)? {
        builder = builder.pool_idle_timeout(timeout);
    }
    if let Some(max) = number(Key::PoolMaxIdlePerHost)? {
        builder = builder.pool_max_idle_per_host(usize::try_from(max).unwrap_or(usize::MAX));
    }
    if let Some(interval) = duration(Key::Http2KeepAliveInterval)? {
        builder = builder.http2_keep_alive_interval(interval);
    }
    if let Some(timeout) = duration(Key::Http2KeepAliveTimeout)? {
        builder = builder.http2_keep_alive_timeout(timeout);
    }
    if on(Key::Http2KeepAliveWhileIdle) {
        builder = builder.http2_keep_alive_while_idle(true);
    }
    if let Some(size) = number(Key::Http2MaxFrameSize)? {
        let size = u32::try_from(size).map_err(|e| format!("http2_max_frame_size: {e}"))?;
        builder = builder.http2_max_frame_size(Some(size));
    }
    if on(Key::Http1Only) {
        builder = builder.http1_only();
    }
    if on(Key::Http2Only) {
        builder = builder.http2_prior_knowledge();
    }
    if on(Key::RandomizeAddresses) {
        builder = builder.dns_resolver(ShuffleResolver);
    }
    builder.build().map_err(|e| format!("store client: {e}"))
}

/// Resolves a store host with its addresses shuffled, so connections spread
/// across the store's servers.
#[derive(Debug)]
struct ShuffleResolver;

impl reqwest::dns::Resolve for ShuffleResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let mut addrs: Vec<std::net::SocketAddr> =
                tokio::net::lookup_host((host.as_str(), 0)).await?.collect();
            rand::seq::SliceRandom::shuffle(addrs.as_mut_slice(), &mut rand::rng());
            let addrs: reqwest::dns::Addrs = Box::new(addrs.into_iter());
            Ok(addrs)
        })
    }
}

/// `value` when it names something, `None` when it is empty or blank.
///
/// The client builders start from the cloud's own environment variables and a
/// config value replaces one, so a setting the config leaves empty must not
/// reach the builder: `""` would overwrite the account, bucket or credential
/// the environment supplies.
fn named(value: &str) -> Option<&str> {
    (!value.trim().is_empty()).then_some(value)
}

/// [`named`] over an optional string setting.
fn named_opt(value: Option<&String>) -> Option<&str> {
    value.map(String::as_str).and_then(named)
}

/// [`named`] over an optional secret setting.
fn named_secret(value: Option<&SensitiveString>) -> Option<&str> {
    value.map(SensitiveString::expose).and_then(named)
}

/// The S3 client builder for `config`, over the `AWS_*` environment.
fn s3_builder(config: &S3Config) -> AmazonS3Builder {
    let mut builder = AmazonS3Builder::from_env().with_allow_http(config.allow_http);

    if let Some(bucket) = named(&config.bucket) {
        builder = builder.with_bucket_name(bucket);
    }
    if let Some(region) = named_opt(config.region.as_ref()) {
        builder = builder.with_region(region);
    }
    if let Some(endpoint) = named_opt(config.endpoint.as_ref()) {
        // Both keys, or `AWS_ENDPOINT_URL_S3` would win over the config.
        builder = builder
            .with_endpoint(endpoint)
            .with_config(AmazonS3ConfigKey::S3Endpoint, endpoint);
    }
    if let Some(key_id) = named_opt(config.access_key_id.as_ref()) {
        builder = builder.with_access_key_id(key_id);
    }
    if let Some(secret) = named_secret(config.secret_access_key.as_ref()) {
        builder = builder.with_secret_access_key(secret);
    }
    builder
}

/// The GCS client builder for `config`, over the `GOOGLE_*` environment.
fn gcs_builder(config: &GcsConfig) -> GoogleCloudStorageBuilder {
    let mut builder = GoogleCloudStorageBuilder::from_env();

    if let Some(bucket) = named(&config.bucket) {
        builder = builder.with_bucket_name(bucket);
    }
    if let Some(key) = named_secret(config.service_account_key.as_ref()) {
        builder = builder.with_service_account_key(key);
    }
    if let Some(path) = named_opt(config.credentials_path.as_ref()) {
        builder = builder.with_service_account_path(path);
    }
    builder
}

/// The Azure client builder for `config`, over the `AZURE_*` environment.
fn azure_builder(config: &AzureConfig) -> Result<MicrosoftAzureBuilder> {
    let mut builder = MicrosoftAzureBuilder::from_env();

    if let Some(account) = named(&config.account_name) {
        builder = builder.with_account(account);
    }
    if let Some(container) = named(&config.container) {
        builder = builder.with_container_name(container);
    }
    if let Some(key) = named_secret(config.account_key.as_ref()) {
        builder = builder.with_access_key(key);
    }
    if let Some(sas) = named_secret(config.sas_token.as_ref()) {
        builder = builder.with_sas_authorization(parse_sas_pairs(sas));
    }
    // `use_emulator` and `endpoint` cannot both apply. object_store's
    // emulator branch takes its URL from the `AZURITE_BLOB_STORAGE_URL` env
    // var (default `http://127.0.0.1:10000`) and never reads
    // `with_endpoint`, so setting both would drop the endpoint in silence
    // and address whatever answered on the local default port -- or, with
    // nothing there, `<account>.blob.core.windows.net` out on the internet,
    // which resolves for `devstoreaccount1` and returns 403.
    //
    // So an explicit endpoint wins. An emulator behind one needs its own
    // credential, because there is no managed identity to fall back on and
    // the emulator's key is not ours to assume.
    if let Some(endpoint) = named_opt(config.endpoint.as_ref()) {
        let has_credential = [AzureConfigKey::AccessKey, AzureConfigKey::SasKey]
            .iter()
            .any(|key| builder.get_config_value(key).is_some())
            || named_secret(config.sas_token.as_ref()).is_some();
        if config.use_emulator && !has_credential {
            return Err(Error::Config(
                "azure.use_emulator together with azure.endpoint needs \
                 azure.account_key or azure.sas_token, or AZURE_STORAGE_ACCOUNT_KEY or \
                 AZURE_STORAGE_SAS_TOKEN in the environment (for Azurite, its published \
                 devstoreaccount1 key); or drop azure.endpoint and let \
                 AZURITE_BLOB_STORAGE_URL address the emulator"
                    .to_string(),
            ));
        }
        builder = builder
            .with_endpoint(endpoint.to_string())
            .with_allow_http(true);
    } else if config.use_emulator {
        builder = builder.with_use_emulator(true);
    }

    Ok(builder)
}

/// Parse SAS token query string into key-value pairs.
///
/// Values are percent-decoded so that Azure SDK receives the raw signature
/// bytes (SAS tokens often contain `%3D`, `%20`, etc.).
fn parse_sas_pairs(sas: &str) -> Vec<(String, String)> {
    let sas = sas.strip_prefix('?').unwrap_or(sas);
    sas.split('&')
        .filter_map(|pair| {
            let mut parts = pair.splitn(2, '=');
            let key = parts.next()?;
            let value = parts.next().unwrap_or("");
            let decoded_value = percent_encoding::percent_decode_str(value)
                .decode_utf8_lossy()
                .into_owned();
            Some((key.to_string(), decoded_value))
        })
        .collect()
}

/// Whether a failure reading a staged copy is one no retry changes: the copy
/// is gone, not ours to read, or shorter than what was written.
fn unreadable_for_good(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::NotFound
            | std::io::ErrorKind::PermissionDenied
            | std::io::ErrorKind::UnexpectedEof
            | std::io::ErrorKind::InvalidData
            | std::io::ErrorKind::IsADirectory
    )
}

/// Read from `file` until `buf` is full or the file ends, returning the bytes
/// read, so every part but the last is the full chunk size a store requires.
async fn fill(file: &mut tokio::fs::File, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..]).await? {
            0 => break,
            read => filled += read,
        }
    }
    Ok(filled)
}

/// A file staged for an object store, uploaded whole on each attempt.
struct StagedUpload {
    store: Arc<dyn ObjectStore>,
    object_path: ObjectPath,
    path: String,
    local: PathBuf,
    size: u64,
    /// What the copy and its manifest are counted as in the staging total.
    disk: u64,
    /// The length of each block appended, in order.
    blocks: Vec<u64>,
    chunk_size: usize,
    backend_name: &'static str,
    staging: Staging,
    /// Set once the local copy is gone, so its bytes are counted off once.
    removed: AtomicBool,
}

impl StagedUpload {
    /// Take the local copy to give up, once. `false` when it was already
    /// given up.
    fn give_up(&self) -> bool {
        !self.removed.swap(true, Ordering::AcqRel)
    }

    /// Remove the local copy and its manifest, and count their disk off the
    /// staging total once the copy is gone.
    async fn remove_local(&self) {
        if self.give_up() {
            self.staging.remove(&self.local, self.disk).await;
        }
    }

    /// A failure reading the local copy: unreadable for good, or a storage
    /// error to retry.
    fn local_error(&self, what: &str, e: std::io::Error) -> Error {
        let message = format!("{what} the staged copy of {} failed", self.path);
        if unreadable_for_good(&e) {
            Error::unreadable_with(message, e)
        } else {
            Error::storage_with(message, e)
        }
    }

    /// Put the local copy in the store: whole in one request when it fits one
    /// part, otherwise as a multipart upload.
    async fn upload(&self) -> Result<()> {
        // An empty file holds no record, so it puts no object.
        if self.size == 0 {
            return Ok(());
        }
        let file = tokio::fs::File::open(&self.local)
            .await
            .map_err(|e| self.local_error("opening", e))?;
        match usize::try_from(self.size) {
            Ok(size) if size <= self.chunk_size => self.put_whole(file, size).await,
            _ => self.put_parts(file).await,
        }
    }

    /// Put a local copy of `size` bytes in one request, which leaves nothing in
    /// the store when it fails.
    async fn put_whole(&self, mut file: tokio::fs::File, size: usize) -> Result<()> {
        // One byte over, so a copy longer than was written is caught too.
        let mut body = vec![0u8; size + 1];
        let read = fill(&mut file, &mut body)
            .await
            .map_err(|e| self.local_error("reading", e))?;
        self.require_whole(read as u64)?;
        body.truncate(size);
        self.store
            .put(&self.object_path, PutPayload::from(body))
            .await
            .map(|_| ())
            .map_err(|e| store_error(self.backend_name, "upload", &self.path, e))
    }

    /// Refuse a local copy that read back as other than the bytes staged, which
    /// would reach the store as if it were whole.
    fn require_whole(&self, read: u64) -> Result<()> {
        if read == self.size {
            return Ok(());
        }
        Err(self.local_error(
            "reading",
            std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("{read} of {} bytes", self.size),
            ),
        ))
    }

    /// Stream the local copy into one multipart upload, aborting the upload on
    /// any failure so no part is left behind in the store.
    async fn put_parts(&self, file: tokio::fs::File) -> Result<()> {
        let mut upload = self
            .store
            .put_multipart(&self.object_path)
            .await
            .map_err(|e| store_error(self.backend_name, "multipart init", &self.path, e))?;
        let uploaded =
            match self.stream_parts(file, upload.as_mut()).await {
                Ok(()) => upload.complete().await.map(|_| ()).map_err(|e| {
                    store_error(self.backend_name, "multipart complete", &self.path, e)
                }),
                Err(e) => Err(e),
            };
        if uploaded.is_err()
            && let Err(e) = upload.abort().await
        {
            warn!(
                path = %self.path,
                backend = self.backend_name,
                error = %e,
                "Could not abort a failed multipart upload; its parts stay in the store until a lifecycle rule removes them"
            );
        }
        uploaded
    }

    /// The outcome of one part's upload task.
    fn part_outcome(
        &self,
        joined: std::result::Result<object_store::Result<()>, tokio::task::JoinError>,
    ) -> Result<()> {
        match joined {
            Ok(uploaded) => {
                uploaded.map_err(|e| store_error(self.backend_name, "part upload", &self.path, e))
            }
            Err(e) => Err(Error::storage_with(
                format!(
                    "{}: a part upload of {} did not finish",
                    self.backend_name, self.path
                ),
                e,
            )),
        }
    }

    /// Read the local copy into `upload` one `chunk_size` part at a time, each
    /// uploading in its own task while the next is read, at most
    /// [`UPLOAD_PART_CONCURRENCY`] in flight, which bounds its memory.
    async fn stream_parts(
        &self,
        mut file: tokio::fs::File,
        upload: &mut dyn MultipartUpload,
    ) -> Result<()> {
        // Dropped on an early return, which aborts every part still uploading.
        let mut in_flight = tokio::task::JoinSet::new();
        let mut read_total: u64 = 0;
        loop {
            let mut part = vec![0u8; self.chunk_size];
            let filled = fill(&mut file, &mut part)
                .await
                .map_err(|e| self.local_error("reading", e))?;
            if filled == 0 {
                break;
            }
            read_total += filled as u64;
            part.truncate(filled);
            in_flight.spawn(upload.put_part(PutPayload::from(part)));
            if in_flight.len() >= UPLOAD_PART_CONCURRENCY
                && let Some(joined) = in_flight.join_next().await
            {
                self.part_outcome(joined)?;
            }
            if filled < self.chunk_size {
                break;
            }
        }
        while let Some(joined) = in_flight.join_next().await {
            self.part_outcome(joined)?;
        }
        self.require_whole(read_total)
    }
}

#[async_trait]
impl PendingUpload for StagedUpload {
    fn path(&self) -> &str {
        &self.path
    }

    fn size(&self) -> u64 {
        self.size
    }

    async fn attempt(&self) -> Result<()> {
        let start = std::time::Instant::now();
        self.upload().await?;
        if self.size > 0 {
            info!(
                path = %self.path,
                backend = self.backend_name,
                bytes = self.size,
                duration_ms = start.elapsed().as_millis(),
                "Uploaded archive file"
            );
        }
        self.remove_local().await;
        Ok(())
    }

    async fn block(&self, index: usize) -> Result<Option<Vec<u8>>> {
        let Some(&len) = self.blocks.get(index) else {
            return Ok(None);
        };
        let what = format!("reading block {index} of");
        let unreadable = |e: std::io::Error| self.local_error(&what, e);
        let start: u64 = self.blocks.iter().take(index).sum();
        let mut file = tokio::fs::File::open(&self.local)
            .await
            .map_err(unreadable)?;
        file.seek(std::io::SeekFrom::Start(start))
            .await
            .map_err(unreadable)?;
        let mut block = vec![0u8; usize::try_from(len).unwrap_or(usize::MAX)];
        file.read_exact(&mut block).await.map_err(unreadable)?;
        Ok(Some(block))
    }

    async fn discard(&self) {
        self.remove_local().await;
    }

    async fn quarantine(&self) -> bool {
        if !self.give_up() {
            return false;
        }
        self.staging.bytes.fetch_sub(self.disk, Ordering::Relaxed);
        let staging = self.staging.clone();
        let local = self.local.clone();
        // Blocking filesystem calls, so off the runtime's worker threads.
        tokio::task::spawn_blocking(move || staging.quarantine(&local))
            .await
            .is_ok_and(|placed| placed == Quarantined::Moved)
    }
}

#[async_trait]
impl StorageBackend for ObjectStoreBackend {
    /// Stages the file locally. The key is refused here when the store would
    /// refuse it, before any record is written into the file.
    async fn create(&self, path: &str) -> Result<()> {
        confine(path)?;
        let object_path = self.object_path(path);
        if object_path.as_ref().len() > MAX_OBJECT_KEY_BYTES {
            return Err(Error::refused(format!(
                "{}: the object key for {path} is {} bytes, past the {MAX_OBJECT_KEY_BYTES}-byte limit",
                self.backend_name,
                object_path.as_ref().len()
            )));
        }

        let local = self.staging.next_file();
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&local)
            .await
            .map_err(|e| {
                Error::storage_with(format!("could not stage {path} at {}", local.display()), e)
            })?;
        self.open.lock().await.insert(
            path.to_string(),
            OpenFile {
                local,
                file,
                size: 0,
                disk: 0,
                blocks: Vec::new(),
            },
        );

        debug!(path = %path, backend = self.backend_name, "Staged a new archive file");
        Ok(())
    }

    async fn append(&self, path: &str, data: &[u8]) -> Result<()> {
        let mut open = self.open.lock().await;
        let staged = open.get_mut(path).ok_or_else(|| {
            Error::storage(format!("{}: no staged file for {path}", self.backend_name))
        })?;
        // tokio hands a write to a blocking task and reports its error on the
        // next operation, so the flush makes this append's result its own.
        let written = match staged.file.write_all(data).await {
            Ok(()) => staged.file.flush().await,
            Err(e) => Err(e),
        };
        written.map_err(|e| {
            Error::storage_with(
                format!("staging {path} at {} failed", staged.local.display()),
                e,
            )
        })?;
        staged.size += data.len() as u64;
        staged.blocks.push(data.len() as u64);
        let disk = self.staging.disk(staged.size);
        self.staging
            .bytes
            .fetch_add(disk - staged.disk, Ordering::Relaxed);
        staged.disk = disk;
        trace!(path = %path, bytes = data.len(), "Staged bytes");
        Ok(())
    }

    /// Cuts the staged copy back to the blocks appended before the one that
    /// failed, which are all `size` and `blocks` count.
    async fn truncate(&self, path: &str, len: u64) -> Result<()> {
        let mut open = self.open.lock().await;
        let staged = open.get_mut(path).ok_or_else(|| {
            Error::storage(format!("{}: no staged file for {path}", self.backend_name))
        })?;
        if len != staged.size {
            return Err(Error::storage(format!(
                "{}: {path} holds {} whole bytes, not {len}",
                self.backend_name, staged.size
            )));
        }
        let local = staged.local.display().to_string();
        let cut = |e: std::io::Error| {
            Error::storage_with(format!("cutting {path} back at {local} failed"), e)
        };
        staged.file.set_len(len).await.map_err(cut)?;
        staged
            .file
            .seek(std::io::SeekFrom::Start(len))
            .await
            .map_err(cut)?;
        Ok(())
    }

    /// Hands back the staged file to upload. Nothing reaches the store here.
    ///
    /// The file gets a manifest naming where it belongs, so a process that
    /// stops before the upload lands leaves it for the next one to upload.
    async fn close(&self, path: &str) -> Result<Closed> {
        let staged = self.open.lock().await.remove(path).ok_or_else(|| {
            Error::storage(format!("{}: no staged file for {path}", self.backend_name))
        })?;
        let OpenFile {
            local,
            mut file,
            size,
            mut disk,
            blocks,
        } = staged;
        file.flush().await.map_err(|e| {
            Error::storage_with(format!("staging {path} at {} failed", local.display()), e)
        })?;
        drop(file);
        let manifest = StagedManifest {
            path: path.to_string(),
            blocks,
        };
        // Only a restart reads the manifest, so a file without one still uploads.
        match write_manifest(&local, &manifest).await {
            Ok(manifest_size) => {
                let manifest_disk = self.staging.disk(manifest_size);
                self.staging
                    .bytes
                    .fetch_add(manifest_disk, Ordering::Relaxed);
                disk += manifest_disk;
            }
            Err(e) => warn!(
                local = %local.display(),
                error = %e,
                "Could not write a staged file's manifest; a restart before it uploads quarantines it, or removes it once the intake spool has replayed its records"
            ),
        }

        Ok(Closed::Pending(Box::new(StagedUpload {
            store: Arc::clone(&self.store),
            object_path: self.object_path(path),
            path: path.to_string(),
            local,
            size,
            disk,
            blocks: manifest.blocks,
            chunk_size: self.chunk_size,
            backend_name: self.backend_name,
            staging: self.staging.clone(),
            removed: AtomicBool::new(false),
        })))
    }

    fn adopt(
        &self,
        file: RecoveredFile,
    ) -> std::result::Result<Box<dyn PendingUpload>, RecoveredFile> {
        if confine(&file.path).is_err() {
            return Err(file);
        }
        Ok(Box::new(StagedUpload {
            store: Arc::clone(&self.store),
            object_path: self.object_path(&file.path),
            path: file.path,
            local: file.local,
            size: file.size,
            disk: file.disk,
            blocks: file.blocks,
            chunk_size: self.chunk_size,
            backend_name: self.backend_name,
            staging: self.staging.clone(),
            removed: AtomicBool::new(false),
        }))
    }

    async fn abort(&self, path: &str) {
        let Some(staged) = self.open.lock().await.remove(path) else {
            return;
        };
        drop(staged.file);
        self.staging.remove(&staged.local, staged.disk).await;
    }

    async fn exists(&self, path: &str) -> Result<bool> {
        let object_path = self.object_path(path);
        match self.store.head(&object_path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(Error::storage_with(
                format!("{}: head failed for {path}", self.backend_name),
                e,
            )),
        }
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let object_path = self.object_path(path);
        self.store.delete(&object_path).await.map_err(|e| {
            Error::storage_with(
                format!("{}: delete failed for {path}", self.backend_name),
                e,
            )
        })?;
        debug!(path = %object_path, backend = self.backend_name, "Deleted object");
        Ok(())
    }

    async fn list_prefix(&self, prefix: &str, limit: Option<usize>) -> Result<Vec<String>> {
        let object_prefix = self.object_path(prefix);
        let list_prefix = Some(&object_prefix);

        // Stream the list and stop early at `limit` rather than collecting
        // everything first. For S3/GCS/Azure this lets the caller cap the
        // number of API pages fetched (object_store internally paginates).
        let stream = self.store.list(list_prefix);
        let stream = if let Some(cap) = limit {
            futures::StreamExt::take(stream, cap).boxed()
        } else {
            stream
        };

        let objects: Vec<_> = stream.try_collect().await.map_err(|e| {
            Error::storage_with(
                format!("{}: list failed for prefix {prefix}", self.backend_name),
                e,
            )
        })?;

        Ok(objects
            .into_iter()
            .map(|meta| meta.location.to_string())
            .collect())
    }

    fn name(&self) -> &'static str {
        self.backend_name
    }
}

/// Create storage backend from destination URL. Object-store files are
/// staged under `staging` until they upload.
///
/// # Errors
///
/// Returns an error when the destination scheme is unsupported or its backend cannot be built.
pub fn create_backend(
    config: &ArchiveConfig,
    staging: &Staging,
) -> Result<Box<dyn StorageBackend + Send + Sync>> {
    BackendFactory::new(config, staging).map(|backends| backends.backend())
}

/// The backends of one destination: an object store's client is built once
/// and shared by every backend, and each backend stages its own files.
pub enum BackendFactory {
    /// A local directory.
    File(PathBuf),
    /// An object store, through the client every backend shares.
    Store(ObjectStoreBackend),
}

impl BackendFactory {
    /// The backends `config.destination` names, building its store client.
    ///
    /// # Errors
    ///
    /// Returns an error when the destination scheme is unsupported or its client cannot be built.
    pub fn new(config: &ArchiveConfig, staging: &Staging) -> Result<Self> {
        let Destination {
            store,
            bucket,
            path,
        } = Destination::parse(&config.destination)?;
        let chunk_size = if config.multipart_chunk_size > 0 {
            config.multipart_chunk_size
        } else {
            DEFAULT_MULTIPART_CHUNK_SIZE
        };
        let transport = StoreTransport::from(config);
        let prefix = path.to_string();

        let backend = match store {
            Store::File => return Ok(Self::File(PathBuf::from(path))),
            Store::S3 => {
                let mut s3 = config.s3.clone().unwrap_or_default();
                fill_bucket(&mut s3.bucket, bucket);
                ObjectStoreBackend::new_s3(&s3, &transport, prefix, chunk_size, staging)
            }
            Store::Minio => {
                let mut minio = config.minio.clone().ok_or_else(|| {
                    Error::Config("minio:// destination requires minio config section".to_string())
                })?;
                fill_bucket(&mut minio.bucket, bucket);
                ObjectStoreBackend::new_minio(&minio, &transport, prefix, chunk_size, staging)
            }
            Store::Gcs => {
                let mut gcs = config.gcs.clone().unwrap_or_default();
                fill_bucket(&mut gcs.bucket, bucket);
                ObjectStoreBackend::new_gcs(&gcs, &transport, prefix, chunk_size, staging)
            }
            Store::Azure => {
                let mut azure = config.azure.clone().unwrap_or_default();
                fill_bucket(&mut azure.container, bucket);
                ObjectStoreBackend::new_azure(&azure, &transport, prefix, chunk_size, staging)
            }
        }?;
        Ok(Self::Store(backend))
    }

    /// A backend of its own for one writer.
    #[must_use]
    pub fn backend(&self) -> Box<dyn StorageBackend + Send + Sync> {
        match self {
            Self::File(base) => Box::new(FileBackend::new(base.clone())),
            Self::Store(store) => Box::new(store.sibling()),
        }
    }
}

/// Take the destination URL's bucket when the backend's section names none.
///
/// The section exists without a bucket whenever only its credentials are set,
/// which is what the chart's `S3_ACCESS_KEY_ID` Secret does, and a backend built
/// on an empty bucket addresses the endpoint's root instead of the bucket.
fn fill_bucket(configured: &mut String, from_url: &str) {
    if configured.is_empty() {
        *configured = from_url.to_string();
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use scalo::config::sensitive::SensitiveString;
    use scalo::tls::ClientTlsConfig;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_file_backend_roundtrip() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let backend = FileBackend::new(temp_dir.path());

        backend.create("test/file.txt").await.expect("create");
        backend
            .append("test/file.txt", b"hello ")
            .await
            .expect("append 1");
        backend
            .append("test/file.txt", b"world")
            .await
            .expect("append 2");
        backend.close("test/file.txt").await.expect("close");

        assert!(backend.exists("test/file.txt").await.expect("exists"));

        let content = std::fs::read(temp_dir.path().join("test/file.txt")).expect("read");
        assert_eq!(content, b"hello world");

        backend.delete("test/file.txt").await.expect("delete");
        assert!(!backend.exists("test/file.txt").await.expect("not exists"));
    }

    /// A completed file releases its records' offsets, so a close that cannot
    /// sync the file to disk fails instead of reporting it complete.
    #[tokio::test]
    async fn test_file_backend_close_fails_when_the_file_cannot_be_synced() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let backend = FileBackend::new(temp_dir.path());

        backend.create("hour/lost.jsonl").await.expect("create");
        std::fs::remove_file(temp_dir.path().join("hour/lost.jsonl")).expect("remove");

        backend
            .close("hour/lost.jsonl")
            .await
            .expect_err("a file that is gone cannot be synced");
    }

    /// A bare relative destination writes under the working directory, which
    /// the directory sync has to reach rather than open an empty path.
    #[tokio::test]
    async fn test_file_backend_close_syncs_under_an_empty_base_path() {
        let temp_dir = TempDir::new_in(".").expect("create temp dir under the working directory");
        let dir_name = temp_dir
            .path()
            .file_name()
            .and_then(|name| name.to_str())
            .expect("utf-8 temp dir name");
        let backend = FileBackend::new("");
        let path = format!("{dir_name}/file.jsonl");

        backend.create(&path).await.expect("create");
        backend
            .close(&path)
            .await
            .expect("close syncs up to the working directory");
    }

    /// Every directory `create` makes, the destination itself included, has
    /// its entry in a parent that is synced, up to the nearest one that was
    /// already there.
    #[tokio::test]
    async fn test_new_directories_are_synced_into_the_parent_that_existed() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let root = temp_dir.path();
        let dir = root.join("dest/hour");
        let cases: [(&[&str], Vec<PathBuf>); 3] = [
            (&[], vec![root.join("dest"), root.to_path_buf()]),
            (&["dest"], vec![root.join("dest")]),
            (&["dest", "dest/hour"], Vec::new()),
        ];
        for (existing, want) in cases {
            for made in existing {
                std::fs::create_dir_all(root.join(made)).expect("make dir");
            }
            assert_eq!(
                new_entry_parents(&dir).await,
                want,
                "with {existing:?} already there"
            );
        }

        let backend = FileBackend::new(root.join("fresh"));
        backend.create("hour/file.jsonl").await.expect("create");
        backend.close("hour/file.jsonl").await.expect("close");
        assert!(root.join("fresh/hour/file.jsonl").is_file());
    }

    #[tokio::test]
    async fn test_file_backend_create_refuses_to_clobber() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let backend = FileBackend::new(temp_dir.path());

        backend.create("hour/06-0001.jsonl").await.expect("create");
        backend
            .append("hour/06-0001.jsonl", b"before_restart")
            .await
            .expect("append");
        backend.close("hour/06-0001.jsonl").await.expect("close");

        let err = backend
            .create("hour/06-0001.jsonl")
            .await
            .expect_err("second create must not clobber");
        assert!(
            matches!(&err, Error::Io(e) if e.kind() == std::io::ErrorKind::AlreadyExists),
            "{err:?}"
        );

        let content = std::fs::read(temp_dir.path().join("hour/06-0001.jsonl")).expect("read");
        assert_eq!(content, b"before_restart", "existing file was truncated");
    }

    #[tokio::test]
    async fn test_file_backend_list_prefix_honours_limit() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let backend = FileBackend::new(temp_dir.path());

        for i in 0..10 {
            let path = format!("data/{i:02}.jsonl");
            backend.create(&path).await.expect("create");
            backend
                .append(&path, format!("row{i}\n").as_bytes())
                .await
                .expect("append");
            backend.close(&path).await.expect("close");
        }

        // Unbounded -- gets all entries.
        let all = backend.list_prefix("data/", None).await.expect("list all");
        assert_eq!(all.len(), 10, "expected all 10 entries with limit=None");

        // Capped -- stops walking as soon as cap is met.
        let capped = backend
            .list_prefix("data/", Some(3))
            .await
            .expect("list capped");
        assert_eq!(capped.len(), 3, "expected exactly 3 entries with limit=3");

        // Limit larger than result set returns everything available.
        let big_cap = backend
            .list_prefix("data/", Some(100))
            .await
            .expect("list big cap");
        assert_eq!(big_cap.len(), 10, "limit > available returns all");
    }

    #[test]
    fn test_parse_sas_pairs() {
        let pairs = parse_sas_pairs("?sv=2021-08-06&ss=b&srt=sco&sp=rwdlacup");
        assert_eq!(pairs.len(), 4);
        assert_eq!(pairs[0], ("sv".to_string(), "2021-08-06".to_string()));
        assert_eq!(pairs[1], ("ss".to_string(), "b".to_string()));

        let pairs = parse_sas_pairs("sv=2021-08-06&ss=b");
        assert_eq!(pairs.len(), 2);
    }

    #[test]
    fn test_parse_sas_pairs_url_decodes_values() {
        // Real SAS tokens contain percent-encoded signature/timestamp values
        let pairs = parse_sas_pairs("?sig=abc%2Bdef%2Fghi%3D&se=2026-04-16T12%3A00%3A00Z&sp=rwdl");
        assert_eq!(pairs.len(), 3);
        assert_eq!(pairs[0], ("sig".to_string(), "abc+def/ghi=".to_string()));
        assert_eq!(
            pairs[1],
            ("se".to_string(), "2026-04-16T12:00:00Z".to_string())
        );
        assert_eq!(pairs[2], ("sp".to_string(), "rwdl".to_string()));
    }

    #[test]
    fn test_parse_sas_pairs_empty_value() {
        let pairs = parse_sas_pairs("sv=&key=value");
        assert_eq!(pairs.len(), 2);
        assert_eq!(pairs[0], ("sv".to_string(), String::new()));
        assert_eq!(pairs[1], ("key".to_string(), "value".to_string()));
    }

    /// A staging area in its own temporary directory.
    fn staging() -> (TempDir, Staging) {
        let dir = TempDir::new().expect("create temp dir");
        let staging = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        (dir, staging)
    }

    fn in_memory(staging: &Staging) -> (Arc<object_store::memory::InMemory>, ObjectStoreBackend) {
        let store = Arc::new(object_store::memory::InMemory::new());
        let backend = ObjectStoreBackend::with_store(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            "archive".to_string(),
            "memory",
            5 * 1024 * 1024,
            staging,
        );
        (store, backend)
    }

    /// Nothing reaches the store until the closed file uploads, and the upload
    /// carries every staged byte and leaves no local copy behind.
    #[tokio::test]
    async fn a_staged_file_reaches_the_store_only_when_it_uploads() {
        let (_dir, staging) = staging();
        let (store, backend) = in_memory(&staging);

        backend.create("events/a.jsonl").await.expect("create");
        backend
            .append("events/a.jsonl", b"one\n")
            .await
            .expect("append");
        backend
            .append("events/a.jsonl", b"two\n")
            .await
            .expect("append");
        assert_eq!(staging.bytes().load(Ordering::Relaxed), staging.block_bytes);

        let closed = backend.close("events/a.jsonl").await.expect("close");
        assert!(
            matches!(closed, Closed::Pending(_)),
            "an object-store file has to upload"
        );
        let Closed::Pending(upload) = closed else {
            return;
        };
        assert!(
            store
                .head(&ObjectPath::from("archive/events/a.jsonl"))
                .await
                .is_err(),
            "closing stages, it does not upload"
        );

        upload.attempt().await.expect("upload");
        let object = store
            .get(&ObjectPath::from("archive/events/a.jsonl"))
            .await
            .expect("uploaded")
            .bytes()
            .await
            .expect("bytes");
        assert_eq!(object.as_ref(), b"one\ntwo\n");
        assert_eq!(staging.bytes().load(Ordering::Relaxed), 0);
        assert_eq!(
            std::fs::read_dir(staging.dir()).expect("dir").count(),
            0,
            "the local copy is removed once the store holds the file"
        );
    }

    /// The staging total is the disk the files and their manifests take, not
    /// the bytes in them, and a restart counts the same.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_staging_total_is_the_disk_its_files_take() {
        use std::os::unix::fs::MetadataExt as _;

        let dir = TempDir::new().expect("create temp dir");
        let open = || Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        let staging = open();
        let block = usize::try_from(staging.block_bytes).expect("a block size");
        let (_store, backend) = in_memory(&staging);
        for (index, size) in [1, block - 1, block, block + 1, 3 * block]
            .into_iter()
            .enumerate()
        {
            let path = format!("events/{index}.jsonl");
            backend.create(&path).await.expect("create");
            // Two appends, so the second fills what is left of a block first.
            let bytes = vec![b'x'; size];
            let (head, tail) = bytes.split_at(size / 2);
            backend.append(&path, head).await.expect("append");
            backend.append(&path, tail).await.expect("append");
            drop(backend.close(&path).await.expect("close"));
        }

        let on_disk: u64 = std::fs::read_dir(staging.dir())
            .expect("dir")
            .map(|entry| {
                let file = std::fs::File::open(entry.expect("entry").path()).expect("open");
                // A filesystem that allocates late reports no blocks until a sync.
                file.sync_all().expect("sync");
                file.metadata().expect("metadata").blocks() * 512
            })
            .sum();
        // Files of 1, 1, 1, 2 and 3 blocks, and a manifest of one each.
        assert_eq!(on_disk, 13 * staging.block_bytes);
        assert_eq!(staging.bytes().load(Ordering::Relaxed), on_disk);

        let restarted = open();
        let recovery = restarted.recover(Redelivers::Nothing).expect("recover");
        assert_eq!(recovery.complete.len(), 5);
        assert_eq!(restarted.bytes().load(Ordering::Relaxed), on_disk);
    }

    /// Each appended block reads back whole and in order, so a compressed
    /// flush decompresses on its own, and nothing is returned past the last.
    #[tokio::test]
    async fn a_staged_file_reads_back_block_by_block() {
        let (_dir, staging) = staging();
        let (_store, backend) = in_memory(&staging);

        backend.create("events/a.jsonl").await.expect("create");
        for block in [&b"one\n"[..], b"", b"two\nthree\n"] {
            backend
                .append("events/a.jsonl", block)
                .await
                .expect("append");
        }
        let Closed::Pending(upload) = backend.close("events/a.jsonl").await.expect("close") else {
            unreachable!("an object-store file is staged");
        };

        assert_eq!(
            upload.block(0).await.expect("read"),
            Some(b"one\n".to_vec())
        );
        assert_eq!(upload.block(1).await.expect("read"), Some(Vec::new()));
        assert_eq!(
            upload.block(2).await.expect("read"),
            Some(b"two\nthree\n".to_vec())
        );
        assert_eq!(upload.block(3).await.expect("read"), None);
    }

    /// `object` decoded by the codec's own crate, every frame or member of it.
    fn decode_with_the_codecs_reader(codec: &str, object: &[u8]) -> Vec<u8> {
        use std::io::Read;

        let mut out = Vec::new();
        match codec {
            "zstd" => {
                zstd::stream::read::Decoder::new(object)
                    .expect("zstd decoder")
                    .read_to_end(&mut out)
                    .expect("zstd read");
            }
            "gzip" => {
                flate2::read::MultiGzDecoder::new(object)
                    .read_to_end(&mut out)
                    .expect("gzip read");
            }
            "lz4" => {
                // The frame decoder ends its stream at each frame's end.
                let mut rest = object;
                while !rest.is_empty() {
                    lz4_flex::frame::FrameDecoder::new(&mut rest)
                        .read_to_end(&mut out)
                        .expect("lz4 frame read");
                }
            }
            "snappy" => {
                snap::read::FrameDecoder::new(object)
                    .read_to_end(&mut out)
                    .expect("snappy frame read");
            }
            other => unreachable!("no reader for {other}"),
        }
        out
    }

    /// `object` decoded by the codec's command-line tool, or `None` when the
    /// host has none.
    fn decode_with_the_command_line_tool(codec: &str, object: &[u8]) -> Option<Vec<u8>> {
        use std::io::Write;
        use std::process::{Command, Stdio};

        let program = match codec {
            "zstd" | "gzip" | "lz4" => codec,
            _ => return None,
        };
        let mut child = Command::new(program)
            .args(["-d", "-c"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .ok()?;
        child
            .stdin
            .take()?
            .write_all(object)
            .expect("feed the tool");
        let output = child.wait_with_output().expect("run the tool");
        assert!(output.status.success(), "{program} -d refused the object");
        Some(output.stdout)
    }

    /// An archive object written as the pipeline writes one, three flushes
    /// staged and uploaded, reads back whole through a decoder that is not
    /// the archiver's: the codec's own reader, and its command-line tool where
    /// the host has one. Each staged block also decompresses on its own.
    #[tokio::test]
    async fn every_codec_uploads_an_object_standard_decoders_read() {
        use dfe_archiver_core::archive::{ArchiveWriter, RollingPolicy};
        use dfe_archiver_core::compression::{Codec, Compression, decompress_block};
        use dfe_archiver_core::config::ArchiveConfig;

        let flushes: [&[u8]; 3] = [
            b"{\"id\":0}\n{\"id\":1}\n",
            b"{\"id\":2}\n",
            b"{\"id\":3}\n{\"id\":4}\n",
        ];
        let records = flushes.concat();
        for codec in [Codec::Zstd, Codec::Gzip, Codec::Lz4, Codec::Snappy] {
            let (_dir, staging) = staging();
            let (store, backend) = in_memory(&staging);
            let compression = Compression::new(codec);
            let mut writer = ArchiveWriter::new(
                ArchiveConfig::default(),
                RollingPolicy::default(),
                compression,
                Box::new(backend),
            );
            for flush in flushes {
                writer
                    .append_block(bytes::Bytes::from_static(flush))
                    .await
                    .expect("append");
            }
            writer.close().await.expect("close");
            let file = writer.take_settled().uploads.pop().expect("a staged file");

            let mut blocks = Vec::new();
            while let Some(block) = file.upload.block(blocks.len()).await.expect("block") {
                blocks.push(block);
            }
            assert_eq!(blocks.len(), 3, "{codec}: one block a flush");
            let per_block: Vec<u8> = blocks
                .iter()
                .flat_map(|block| {
                    decompress_block(compression, block, usize::MAX).expect("block decompress")
                })
                .collect();
            assert_eq!(
                per_block, records,
                "{codec}: each block decompresses on its own"
            );

            file.upload.attempt().await.expect("upload");
            let object = store
                .get(&ObjectPath::from(format!("archive/{}", file.upload.path())))
                .await
                .expect("uploaded")
                .bytes()
                .await
                .expect("bytes");
            assert_eq!(
                decode_with_the_codecs_reader(codec.name(), &object),
                records,
                "{codec}: the codec's own reader reads every flush"
            );
            if let Some(decoded) = decode_with_the_command_line_tool(codec.name(), &object) {
                assert_eq!(
                    decoded, records,
                    "{codec}: the command-line tool reads every flush"
                );
            }
        }
    }

    /// A key the store would refuse is refused before any record is staged.
    #[tokio::test]
    async fn a_key_past_the_store_limit_is_refused_at_create() {
        let (_dir, staging) = staging();
        let (_store, backend) = in_memory(&staging);
        let long = format!("events/{}.jsonl", "k".repeat(MAX_OBJECT_KEY_BYTES));

        let err = backend.create(&long).await.expect_err("too long");
        assert!(err.is_refused(), "{err:?}");
        assert_eq!(std::fs::read_dir(staging.dir()).expect("dir").count(), 0);
    }

    /// Paths that step out of the destination, refused by both backends alike,
    /// before anything is created.
    const ESCAPING: [&str; 5] = [
        "../escape.jsonl",
        "events/../../escape.jsonl",
        "/etc/escape.jsonl",
        "./events/a.jsonl",
        "events/./a.jsonl",
    ];

    #[tokio::test]
    async fn the_file_backend_refuses_a_path_outside_its_base() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let base = temp_dir.path().join("archive");
        let backend = FileBackend::new(&base);

        for path in ESCAPING {
            let err = backend.create(path).await.expect_err(path);
            assert!(err.is_refused(), "{path}: {err:?}");
            assert!(backend.append(path, b"x").await.is_err(), "{path}");
            assert!(backend.close(path).await.is_err(), "{path}");
        }
        assert_eq!(
            std::fs::read_dir(temp_dir.path()).expect("dir").count(),
            0,
            "nothing was created anywhere"
        );
    }

    #[tokio::test]
    async fn the_object_store_backend_refuses_the_same_paths() {
        let (_dir, staging) = staging();
        let (_store, backend) = in_memory(&staging);

        for path in ESCAPING {
            let err = backend.create(path).await.expect_err(path);
            assert!(err.is_refused(), "{path}: {err:?}");
        }
        assert_eq!(std::fs::read_dir(staging.dir()).expect("dir").count(), 0);
    }

    /// A name longer than the filesystem allows is refused for good, so the
    /// batch goes to the DLQ rather than retrying the same name for ever.
    #[tokio::test]
    async fn a_name_the_filesystem_cannot_hold_is_refused() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let backend = FileBackend::new(temp_dir.path());
        let long = format!("events/{}.jsonl", "n".repeat(300));

        let err = backend.create(&long).await.expect_err("too long a name");
        assert!(err.is_refused(), "{err:?}");
    }

    /// A routed segment names the local file and the object alike: the object
    /// store keeps every byte `path_segment` writes as it is, so a destination
    /// reads the same under `file://` and in a bucket.
    #[tokio::test]
    async fn a_routed_segment_names_the_file_and_the_object_alike() {
        use dfe_archiver_core::routing::path_segment;

        let values = [
            "..",
            ".",
            "",
            "a/b",
            "a\\b",
            "nul\u{0}",
            "=3D",
            "{x}",
            "a%2Fb",
            "caf\u{e9}",
            "q?#|*",
        ];
        let (_dir, staging) = staging();
        let (store, backend) = in_memory(&staging);
        let local = TempDir::new().expect("create temp dir");
        let file_backend = FileBackend::new(local.path());

        for value in values {
            let segment = path_segment(value);
            assert_eq!(
                ObjectPath::from(segment.as_ref()).as_ref(),
                segment.as_ref(),
                "{value:?}: the object store re-encodes {segment:?}"
            );
            let path = format!("events/{segment}/a.jsonl");
            backend.create(&path).await.expect("stage");
            backend.append(&path, b"x\n").await.expect("append");
            let Closed::Pending(upload) = backend.close(&path).await.expect("close") else {
                unreachable!("an object-store file is staged");
            };
            upload.attempt().await.expect("upload");
            store
                .head(&ObjectPath::from(format!("archive/{path}").as_str()))
                .await
                .unwrap_or_else(|e| panic!("{value:?}: no object at archive/{path}: {e}"));

            file_backend.create(&path).await.expect("create");
            file_backend.close(&path).await.expect("close");
            assert!(
                local.path().join(&path).is_file(),
                "{value:?}: no file at {path}"
            );
        }
    }

    /// The only file in the staging directory.
    fn only_staged_file(staging: &Staging) -> PathBuf {
        let mut files: Vec<PathBuf> = std::fs::read_dir(staging.dir())
            .expect("dir")
            .map(|entry| entry.expect("entry").path())
            .filter(|path| path.is_file())
            .collect();
        assert_eq!(files.len(), 1, "{files:?}");
        files.remove(0)
    }

    /// A staged copy torn by a failed append is cut back to its whole blocks,
    /// and the next append lands straight after them.
    #[tokio::test]
    async fn a_torn_staged_copy_is_cut_back_to_its_whole_blocks() {
        let (_dir, staging) = staging();
        let (store, backend) = in_memory(&staging);

        backend.create("events/a.jsonl").await.expect("create");
        backend
            .append("events/a.jsonl", b"one\n")
            .await
            .expect("append");
        // The half of a block a full disk leaves behind.
        std::fs::OpenOptions::new()
            .append(true)
            .open(only_staged_file(&staging))
            .and_then(|mut file| std::io::Write::write_all(&mut file, b"tw"))
            .expect("tear the copy");

        backend
            .truncate("events/a.jsonl", 3)
            .await
            .expect_err("only the whole blocks' length is accepted");
        backend
            .truncate("events/a.jsonl", 4)
            .await
            .expect("cut back");
        backend
            .append("events/a.jsonl", b"two\n")
            .await
            .expect("append after the cut");
        let Closed::Pending(upload) = backend.close("events/a.jsonl").await.expect("close") else {
            unreachable!("an object-store file is staged");
        };
        upload.attempt().await.expect("upload");
        let object = store
            .get(&ObjectPath::from("archive/events/a.jsonl"))
            .await
            .expect("uploaded")
            .bytes()
            .await
            .expect("bytes");
        assert_eq!(object.as_ref(), b"one\ntwo\n");
    }

    /// A local file torn by a failed append is cut back the same way.
    #[tokio::test]
    async fn a_torn_local_file_is_cut_back_to_its_whole_blocks() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let backend = FileBackend::new(temp_dir.path());

        backend.create("events/a.jsonl").await.expect("create");
        backend
            .append("events/a.jsonl", b"one\ntw")
            .await
            .expect("append");
        backend
            .truncate("events/a.jsonl", 4)
            .await
            .expect("cut back");
        backend
            .append("events/a.jsonl", b"two\n")
            .await
            .expect("append");
        let content = std::fs::read(temp_dir.path().join("events/a.jsonl")).expect("read");
        assert_eq!(content, b"one\ntwo\n");
    }

    /// An abandoned file leaves no local copy and no staged bytes behind.
    #[tokio::test]
    async fn an_aborted_file_is_removed_from_staging() {
        let (_dir, staging) = staging();
        let (_store, backend) = in_memory(&staging);

        backend.create("events/b.jsonl").await.expect("create");
        backend
            .append("events/b.jsonl", b"gone\n")
            .await
            .expect("append");
        backend.abort("events/b.jsonl").await;

        assert_eq!(staging.bytes().load(Ordering::Relaxed), 0);
        assert_eq!(std::fs::read_dir(staging.dir()).expect("dir").count(), 0);
    }

    /// Every writer of one destination shares the one store client, and each
    /// stages its own files, so a churning destination never rebuilds the
    /// client and its connection pool.
    #[tokio::test]
    async fn every_writer_of_a_destination_shares_one_store_client() {
        let (_dir, staging) = staging();
        let (store, backend) = in_memory(&staging);
        let backends = BackendFactory::Store(backend);
        let clients = Arc::strong_count(&store);

        let writers: Vec<_> = (0..3).map(|_| backends.backend()).collect();
        assert_eq!(Arc::strong_count(&store), clients + 3);
        for writer in &writers {
            writer.create("events/a.jsonl").await.expect("create");
        }
        let staged = std::fs::read_dir(staging.dir()).expect("dir").count();
        assert_eq!(staged, 3, "each writer stages a file of its own");
    }

    /// A staged copy that cannot be removed stays in the staging total, so
    /// the intake cap still sees the disk it holds, and its removal is
    /// retried until it goes.
    #[tokio::test]
    async fn a_staged_copy_that_cannot_be_removed_stays_counted_until_it_goes() {
        let (_dir, staging) = staging();
        let (_store, backend) = in_memory(&staging);
        backend.create("events/a.jsonl").await.expect("create");
        backend
            .append("events/a.jsonl", b"held\n")
            .await
            .expect("append");
        let Closed::Pending(upload) = backend.close("events/a.jsonl").await.expect("close") else {
            unreachable!("an object-store file is staged");
        };
        let local = std::fs::read_dir(staging.dir())
            .expect("dir")
            .map(|entry| entry.expect("entry").path())
            .find(|path| path.extension().is_some_and(|ext| ext == STAGED_EXTENSION))
            .expect("the staged copy");
        // No user, root included, can remove_file a directory.
        std::fs::remove_file(&local).expect("remove the copy");
        std::fs::create_dir(&local).expect("a directory in its place");
        std::fs::write(local.join("pin"), b"").expect("pin the directory");

        // The copy and its manifest, a block each.
        let held = 2 * staging.block_bytes;
        upload.discard().await;
        assert_eq!(staging.bytes().load(Ordering::Relaxed), held);
        assert_eq!(staging.retry_removals().await, 1, "still a directory");
        assert_eq!(staging.bytes().load(Ordering::Relaxed), held);

        std::fs::remove_dir_all(&local).expect("clear the directory");
        std::fs::write(&local, b"held\n").expect("the copy back");
        assert_eq!(staging.retry_removals().await, 0);
        assert!(!local.exists(), "the retry removed the copy");
        assert_eq!(staging.bytes().load(Ordering::Relaxed), 0);
    }

    /// Leave in staging, as a process that stopped would, one complete file
    /// holding `complete` and one never completed holding `incomplete`.
    async fn leave_staged(staging: &Staging, complete: &[&[u8]], incomplete: &[u8]) {
        let (_store, backend) = in_memory(staging);
        backend
            .create("events/complete.jsonl")
            .await
            .expect("create");
        for block in complete {
            backend
                .append("events/complete.jsonl", block)
                .await
                .expect("append");
        }
        let Closed::Pending(upload) = backend.close("events/complete.jsonl").await.expect("close")
        else {
            unreachable!("an object-store file is staged");
        };
        // The process stops before the upload runs.
        drop(upload);
        backend.create("events/open.jsonl").await.expect("create");
        backend
            .append("events/open.jsonl", incomplete)
            .await
            .expect("append");
    }

    /// Files a previous process left in staging, when the source delivers
    /// their records again because their offsets were never committed, are
    /// removed rather than uploaded as duplicates.
    #[tokio::test]
    async fn recovery_removes_what_the_source_delivers_again() {
        let dir = TempDir::new().expect("create temp dir");
        let first = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        leave_staged(&first, &[b"one\n"], b"two\n").await;

        let staging = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        let recovery = staging.recover(Redelivers::All).expect("recover");
        assert_eq!(recovery.replayed, 2);
        assert_eq!(recovery.complete, Vec::<RecoveredFile>::new());
        assert_eq!(recovery.incomplete, 0);
        assert_eq!(std::fs::read_dir(staging.dir()).expect("dir").count(), 0);
        assert_eq!(staging.bytes().load(Ordering::Relaxed), 0);

        // Nothing kept to upload, so a short volume refuses at once.
        staging
            .room_for(100, 100, false)
            .expect("exactly the room needed");
        let short = staging
            .room_for(100, 101, false)
            .expect_err("one byte short of the room");
        assert!(
            short.to_string().contains("insufficient disk space"),
            "{short}"
        );
        // Records waiting in the intake spool are cleared only by a running process.
        staging
            .room_for(100, 101, true)
            .expect("a spool to archive never refuses the start");
    }

    /// An open file the intake spool held the records of is kept and counted
    /// until the spool has replayed, then removed after a whole replay and
    /// quarantined after any other. A complete one uploads whatever the source.
    #[tokio::test]
    async fn recovery_keeps_an_open_spooled_file_until_the_replay_is_settled() {
        let holds_open_file = |dir: PathBuf| {
            std::fs::read_dir(dir).is_ok_and(|mut entries| {
                entries.any(|entry| {
                    std::fs::read(entry.expect("entry").path()).is_ok_and(|body| body == b"half")
                })
            })
        };
        for (from, redelivers, whole, kept) in [
            (Redelivers::Spooled, Redelivers::Spooled, true, 1),
            (Redelivers::Spooled, Redelivers::Spooled, false, 1),
            (Redelivers::All, Redelivers::Spooled, true, 0),
            (Redelivers::Nothing, Redelivers::Spooled, true, 0),
            (Redelivers::Nothing, Redelivers::All, true, 0),
            (Redelivers::Spooled, Redelivers::Nothing, true, 0),
            (Redelivers::Spooled, Redelivers::All, true, 0),
        ] {
            let case = format!("from: {from:?}, {redelivers:?}, whole: {whole}");
            let dir = TempDir::new().expect("create temp dir");
            let open = || Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
            leave_staged(&open().sourced(from), &[b"one\n"], b"half").await;

            let staging = open();
            let recovery = staging.recover(redelivers).expect("recover");
            assert_eq!(
                (recovery.kept, recovery.incomplete, recovery.replayed),
                (kept, 1 - kept, 0),
                "{case}"
            );
            assert_eq!(recovery.complete.len(), 1, "{case}");
            let complete = recovery.complete[0].disk;
            let bytes = staging.bytes();
            let counted = staging.kept_bytes().unwrap_or(0);
            assert_eq!(counted > 0, kept == 1, "{case}");
            assert_eq!(bytes.load(Ordering::Relaxed), complete + counted, "{case}");
            let in_place = holds_open_file(staging.dir().to_path_buf());
            assert_eq!(in_place, kept == 1, "{case}");

            let settled = staging.settle_kept(whole);
            let removed = if whole { kept } else { 0 };
            assert_eq!(
                (settled.replayed, settled.incomplete),
                (removed, kept - removed),
                "{case}"
            );
            assert_eq!(bytes.load(Ordering::Relaxed), complete, "{case}");
            let quarantined = holds_open_file(staging.dir().join(QUARANTINE_DIR));
            assert_eq!(quarantined, removed == 0, "{case}");
            assert_eq!(staging.kept_bytes(), None, "{case}");
        }
    }

    /// A kept file taken off the total is settled without being taken off twice.
    #[tokio::test]
    async fn an_uncounted_kept_file_is_still_settled() {
        let dir = TempDir::new().expect("create temp dir");
        let open = || Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        let (_store, backend) = in_memory(&open().sourced(Redelivers::Spooled));
        backend.create("events/open.jsonl").await.expect("create");
        let appended = backend.append("events/open.jsonl", b"half").await;
        appended.expect("append");

        let staging = open();
        let recovery = staging.recover(Redelivers::Spooled).expect("recover");
        assert_eq!(recovery.kept, 1);
        staging.uncount_kept();
        assert_eq!(staging.kept_bytes(), Some(0));
        assert_eq!(staging.settle_kept(false).incomplete, 1);
        assert_eq!(staging.bytes().load(Ordering::Relaxed), 0);
    }

    /// A manifest whose file is gone is removed at start, and no other is.
    #[tokio::test]
    async fn recovery_removes_a_manifest_with_no_file() {
        let dir = TempDir::new().expect("create temp dir");
        let staging = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        leave_staged(&staging, &[b"one\n"], b"half").await;
        let orphan = staging.dir().join("gone.part.json");
        std::fs::write(&orphan, b"{}").expect("write");
        let recovery = staging.recover(Redelivers::Nothing).expect("recover");
        assert_eq!(recovery.complete.len(), 1, "its own manifest was removed");
        assert!(!orphan.exists());
    }

    /// With no source to deliver them again, a complete file is handed back
    /// and uploads whole, and one never completed is quarantined, not removed.
    #[tokio::test]
    async fn recovery_uploads_a_complete_file_and_quarantines_an_incomplete_one() {
        let dir = TempDir::new().expect("create temp dir");
        let first = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        leave_staged(&first, &[b"one\n", b"two\n"], b"half").await;

        let staging = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        let mut recovery = staging.recover(Redelivers::Nothing).expect("recover");
        assert_eq!(recovery.incomplete, 1, "{recovery:?}");
        assert_eq!(recovery.replayed, 0);
        assert_eq!(recovery.complete.len(), 1, "{recovery:?}");
        let file = recovery.complete.remove(0);
        assert_eq!(file.path, "events/complete.jsonl");
        assert_eq!(file.blocks, vec![4, 4]);
        assert_eq!(staging.bytes().load(Ordering::Relaxed), file.disk);
        // Only a running process uploads the kept file, so no shortage of room refuses the start.
        staging
            .room_for(0, u64::MAX, false)
            .expect("a backlog to upload never refuses the start");
        let quarantined: Vec<Vec<u8>> = std::fs::read_dir(staging.dir().join(QUARANTINE_DIR))
            .expect("quarantine dir")
            .map(|entry| std::fs::read(entry.expect("entry").path()).expect("read"))
            .collect();
        assert_eq!(quarantined, vec![b"half".to_vec()]);

        let (store, backend) = in_memory(&staging);
        let upload = backend.adopt(file).expect("adopted");
        assert_eq!(
            upload.block(1).await.expect("block"),
            Some(b"two\n".to_vec())
        );
        upload.attempt().await.expect("upload");
        let object = store
            .get(&ObjectPath::from("archive/events/complete.jsonl"))
            .await
            .expect("uploaded")
            .bytes()
            .await
            .expect("bytes");
        assert_eq!(object.as_ref(), b"one\ntwo\n");
        assert_eq!(staging.bytes().load(Ordering::Relaxed), 0);
        let left: Vec<PathBuf> = std::fs::read_dir(staging.dir())
            .expect("dir")
            .map(|entry| entry.expect("entry").path())
            .filter(|path| path.is_file())
            .collect();
        assert!(
            left.is_empty(),
            "the copy and its manifest are removed: {left:?}"
        );
    }

    /// Close a file no block reached, as a writer whose first append failed
    /// would leave it.
    async fn close_unreached(backend: &ObjectStoreBackend, path: &str) -> Box<dyn PendingUpload> {
        backend.create(path).await.expect("create");
        let Closed::Pending(upload) = backend.close(path).await.expect("close") else {
            unreachable!("an object-store file is staged");
        };
        upload
    }

    /// An empty file holds no record, so recovery removes it and its manifest.
    #[tokio::test]
    async fn recovery_removes_a_file_no_block_reached() {
        let dir = TempDir::new().expect("create temp dir");
        let first = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        let (_store, backend) = in_memory(&first);
        drop(close_unreached(&backend, "events/empty.jsonl").await);

        let staging = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
        let recovery = staging.recover(Redelivers::Nothing).expect("recover");

        assert_eq!(recovery.complete, Vec::<RecoveredFile>::new());
        assert_eq!(recovery.corrupt + recovery.incomplete, 0, "{recovery:?}");
        assert_eq!(std::fs::read_dir(staging.dir()).expect("dir").count(), 0);
    }

    #[tokio::test]
    async fn an_empty_staged_file_puts_no_object() {
        let (_dir, staging) = staging();
        let (store, backend) = in_memory(&staging);
        let upload = close_unreached(&backend, "events/empty.jsonl").await;

        upload.attempt().await.expect("nothing to upload");

        let found = store
            .head(&ObjectPath::from("archive/events/empty.jsonl"))
            .await;
        assert!(
            matches!(found, Err(object_store::Error::NotFound { .. })),
            "{found:?}"
        );
        assert!(
            std::fs::read_dir(staging.dir())
                .expect("dir")
                .all(|entry| entry.expect("entry").path().is_dir()),
            "the copy and its manifest are removed"
        );
    }

    /// The quarantine cap is the one passed to `open`, in disk taken: a file
    /// that fits moves in, and the next that would pass it stays in staging with
    /// its manifest.
    #[tokio::test]
    async fn quarantine_holds_up_to_the_cap_it_was_opened_with() {
        let dir = TempDir::new().expect("create temp dir");
        // Room for one 8-byte file and its manifest, a block each.
        let cap = 3 * volume::block_bytes(dir.path());
        let staging = Staging::open(dir.path().join("uploads"), cap).expect("staging");
        let files: Vec<PathBuf> = ["a", "b"]
            .iter()
            .map(|name| {
                let local = staging.dir().join(format!("{name}.{STAGED_EXTENSION}"));
                std::fs::write(&local, [0u8; 8]).expect("stage a file");
                std::fs::write(with_suffix(&local, MANIFEST_SUFFIX), b"{}").expect("manifest");
                local
            })
            .collect();

        assert_eq!(staging.quarantine(&files[0]), Quarantined::Moved);
        let left = Quarantined::Left { misnamed: false };
        assert_eq!(staging.quarantine(&files[1]), left);
        assert!(files[1].exists(), "the file past the cap stays");
        assert!(
            with_suffix(&files[1], MANIFEST_SUFFIX).exists(),
            "and so does its manifest"
        );
    }

    /// An open file a full quarantine cannot take after a damaged replay stays
    /// in staging and off its total. A later whole replay does not settle it,
    /// and it moves once the quarantine has room.
    #[tokio::test]
    async fn an_open_file_a_full_quarantine_cannot_take_outlives_later_replays() {
        let dir = TempDir::new().expect("create temp dir");
        let open = |cap| Staging::open(dir.path().join("uploads"), cap).expect("staging");
        let (_store, backend) = in_memory(&open(0).sourced(Redelivers::Spooled));
        backend.create("events/open.jsonl").await.expect("create");
        let appended = backend.append("events/open.jsonl", b"half").await;
        appended.expect("append");

        for (start, whole) in [("damaged", false), ("whole", true), ("whole again", true)] {
            let staging = open(0);
            let recovery = staging.recover(Redelivers::Spooled).expect("recover");
            assert_eq!(recovery.kept, u64::from(start == "damaged"), "{start}");
            let settled = staging.settle_kept(whole);
            assert_eq!(
                (settled.replayed, settled.incomplete, settled.misnamed),
                (0, 0, 0),
                "{start}"
            );
            assert_eq!(staging.bytes().load(Ordering::Relaxed), 0, "{start}");
            let bodies: Vec<Vec<u8>> = std::fs::read_dir(staging.dir())
                .expect("dir")
                .map(|entry| entry.expect("entry").path())
                .filter(|path| path.is_file())
                .map(|path| std::fs::read(path).expect("read"))
                .collect();
            assert_eq!(bodies, vec![b"half".to_vec()], "{start}");
        }

        let staging = open(u64::MAX);
        let recovery = staging.recover(Redelivers::Spooled).expect("recover");
        assert_eq!((recovery.kept, recovery.incomplete), (0, 1));
        let quarantined = std::fs::read_dir(staging.dir().join(QUARANTINE_DIR));
        assert_eq!(quarantined.expect("quarantine dir").count(), 1);
    }

    /// A manifest that cannot be read, or that disagrees with its file, says
    /// nothing reliable about where the file belongs, so it is quarantined.
    #[tokio::test]
    async fn a_file_with_an_unreadable_manifest_is_quarantined() {
        // `None` keeps the manifest and empties the file it describes.
        let cases: [(&str, Option<&[u8]>); 4] = [
            ("not json", Some(b"{not json")),
            (
                "blocks short of the file",
                Some(br#"{"path":"p","blocks":[3]}"#),
            ),
            (
                "blocks that wrap to the file's 4 bytes",
                Some(br#"{"path":"p","blocks":[18446744073709551615,5]}"#),
            ),
            ("a file cut to nothing", None),
        ];
        for (case, body) in cases {
            let dir = TempDir::new().expect("create temp dir");
            let first = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
            leave_staged(&first, &[b"one\n"], b"").await;
            let manifest = std::fs::read_dir(first.dir())
                .expect("dir")
                .map(|entry| entry.expect("entry").path())
                .find(|path| path.to_string_lossy().ends_with(MANIFEST_SUFFIX))
                .expect("a manifest");
            if let Some(body) = body {
                std::fs::write(&manifest, body).expect("corrupt the manifest");
            } else {
                let name = manifest.to_string_lossy();
                let local = name.strip_suffix(MANIFEST_SUFFIX).expect("a suffix");
                std::fs::write(local, b"").expect("empty the staged file");
            }

            let staging = Staging::open(dir.path().join("uploads"), u64::MAX).expect("staging");
            let recovery = staging.recover(Redelivers::Nothing).expect("recover");
            assert_eq!(recovery.corrupt, 1, "{case}: {recovery:?}");
            assert_eq!(recovery.complete, Vec::<RecoveredFile>::new(), "{case}");
            assert_eq!(
                std::fs::read_dir(staging.dir().join(QUARANTINE_DIR))
                    .expect("quarantine dir")
                    .count(),
                3,
                "{case}: the corrupt file, its manifest and the incomplete file"
            );
        }
    }

    /// Wraps an in-memory store so every multipart completion fails, as a
    /// store answering the completion with an error does, and counts aborts.
    #[derive(Debug)]
    struct FailingCompletion {
        inner: object_store::memory::InMemory,
        aborts: Arc<AtomicU64>,
    }

    impl std::fmt::Display for FailingCompletion {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("FailingCompletion")
        }
    }

    #[derive(Debug)]
    struct FailingUpload {
        inner: Box<dyn MultipartUpload>,
        aborts: Arc<AtomicU64>,
    }

    #[async_trait]
    impl MultipartUpload for FailingUpload {
        fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
            self.inner.put_part(data)
        }
        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            Err(object_store::Error::Generic {
                store: "failing",
                source: "completion refused with 503".into(),
            })
        }
        async fn abort(&mut self) -> object_store::Result<()> {
            self.aborts.fetch_add(1, Ordering::Relaxed);
            self.inner.abort().await
        }
    }

    #[async_trait]
    impl ObjectStore for FailingCompletion {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            let inner = self.inner.put_multipart_opts(location, opts).await?;
            Ok(Box::new(FailingUpload {
                inner,
                aborts: Arc::clone(&self.aborts),
            }))
        }
        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A multipart upload whose completion fails is aborted, so its parts are
    /// not left in the store, and the file stays staged for the next attempt.
    #[tokio::test]
    async fn a_failed_completion_aborts_the_multipart_upload() {
        let (_dir, staging) = staging();
        let aborts = Arc::new(AtomicU64::new(0));
        // Parts of 3 bytes, so the 4-byte file takes two.
        let backend = failing_completion(3, &aborts, &staging);
        backend.create("events/a.jsonl").await.expect("create");
        backend
            .append("events/a.jsonl", b"one\n")
            .await
            .expect("append");
        let Closed::Pending(upload) = backend.close("events/a.jsonl").await.expect("close") else {
            unreachable!("an object-store file is staged");
        };

        let err = upload.attempt().await.expect_err("completion fails");
        assert!(!err.is_refused() && !err.is_unreadable(), "{err:?}");
        assert_eq!(aborts.load(Ordering::Relaxed), 1, "the upload is aborted");
        assert_eq!(
            staging.bytes().load(Ordering::Relaxed),
            2 * staging.block_bytes,
            "the staged copy is kept for the next attempt"
        );
    }

    /// A backend whose store fails every multipart completion and takes a
    /// single put.
    fn failing_completion(
        chunk_size: usize,
        aborts: &Arc<AtomicU64>,
        staging: &Staging,
    ) -> ObjectStoreBackend {
        ObjectStoreBackend::with_store(
            Arc::new(FailingCompletion {
                inner: object_store::memory::InMemory::new(),
                aborts: Arc::clone(aborts),
            }),
            "archive".to_string(),
            "failing",
            chunk_size,
            staging,
        )
    }

    /// A file of up to one part goes in one request, with no multipart upload.
    #[tokio::test]
    async fn a_file_that_fits_one_part_is_put_in_one_request() {
        for (size, whole) in [(1, true), (4, true), (5, false)] {
            let (_dir, staging) = staging();
            let aborts = Arc::new(AtomicU64::new(0));
            let backend = failing_completion(4, &aborts, &staging);
            backend.create("events/a.jsonl").await.expect("create");
            let bytes = &b"12345"[..size];
            backend
                .append("events/a.jsonl", bytes)
                .await
                .expect("append");
            let Closed::Pending(upload) = backend.close("events/a.jsonl").await.expect("close")
            else {
                unreachable!("an object-store file is staged");
            };

            assert_eq!(upload.attempt().await.is_ok(), whole, "{size} bytes");
            assert_eq!(aborts.load(Ordering::Relaxed), u64::from(!whole));
            assert_eq!(
                backend.exists("events/a.jsonl").await.expect("head"),
                whole,
                "{size} bytes"
            );
        }
    }

    /// A staged copy that is gone, or not the length written, cannot be uploaded
    /// by any retry, and never reaches the store as if whole.
    #[tokio::test]
    async fn a_missing_or_short_staged_copy_is_unreadable_for_good() {
        let (_dir, staging) = staging();
        let store = Arc::new(object_store::memory::InMemory::new());
        // An 11-byte file, in one request and in parts.
        for (name, damage, chunk_size) in [
            ("gone", None, 64),
            ("short", Some(&b"012"[..]), 64),
            ("long", Some(&b"0123456789\n+"[..]), 64),
            ("short-in-parts", Some(&b"012"[..]), 4),
        ] {
            let backend = ObjectStoreBackend::with_store(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                "archive".to_string(),
                "memory",
                chunk_size,
                &staging,
            );
            let path = format!("events/{name}.jsonl");
            backend.create(&path).await.expect("create");
            backend
                .append(&path, b"0123456789\n")
                .await
                .expect("append");
            let Closed::Pending(upload) = backend.close(&path).await.expect("close") else {
                unreachable!("an object-store file is staged");
            };
            let local = std::fs::read_dir(staging.dir())
                .expect("dir")
                .map(|entry| entry.expect("entry").path())
                .find(|path| path.extension().is_some_and(|ext| ext == STAGED_EXTENSION))
                .expect("the staged copy");
            if let Some(bytes) = damage {
                std::fs::write(&local, bytes).expect("damage the copy");
            } else {
                std::fs::remove_file(&local).expect("remove the copy");
            }

            let err = upload.attempt().await.expect_err("unreadable");
            assert!(err.is_unreadable(), "{name}: {err:?}");
            assert!(
                store
                    .head(&ObjectPath::from(format!("archive/{path}").as_str()))
                    .await
                    .is_err(),
                "{name}: nothing reached the store"
            );
            let _ = upload.quarantine().await;
        }
        assert!(!unreadable_for_good(&std::io::Error::from(
            std::io::ErrorKind::Interrupted
        )));
        assert!(!unreadable_for_good(&std::io::Error::from_raw_os_error(5)));
    }

    /// Only a refusal the store gives for the object itself is permanent.
    /// Everything else, including credentials and missing buckets, retries.
    #[test]
    fn only_an_object_level_refusal_is_permanent() {
        #[derive(Debug)]
        struct Response(&'static str);
        impl std::fmt::Display for Response {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.0)
            }
        }
        impl std::error::Error for Response {}
        /// The request's own text, naming its URI, over the store's response.
        #[derive(Debug)]
        struct Request {
            uri: &'static str,
            response: Response,
        }
        impl std::fmt::Display for Request {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(
                    f,
                    "Error performing PUT {} in 1s - {}",
                    self.uri, self.response
                )
            }
        }
        impl std::error::Error for Request {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.response)
            }
        }
        let generic = |body: &'static str| object_store::Error::Generic {
            store: "S3",
            source: Box::new(Response(body)),
        };
        let requested = |uri: &'static str, body: &'static str| object_store::Error::Generic {
            store: "S3",
            source: Box::new(Request {
                uri,
                response: Response(body),
            }),
        };

        assert!(refused_for_good(&generic(
            "Server returned non-2xx status code: 400 Bad Request: <Code>KeyTooLongError</Code>"
        )));
        assert!(refused_for_good(&requested(
            "https://s3/archive/events/x.jsonl",
            "Server returned non-2xx status code: 400 Bad Request: <Code>EntityTooLarge</Code>"
        )));
        // Key segments come from records, so a code in the URI or the key is not the store's answer.
        for (uri, body) in [
            (
                "https://s3/archive/KeyTooLongError/x.jsonl",
                "Server returned non-2xx status code: 503 Service Unavailable: ",
            ),
            (
                "https://s3/archive/EntityTooLarge/x.jsonl",
                "Server returned non-2xx status code: 503 Service Unavailable: <Key>archive/EntityTooLarge/x.jsonl</Key>",
            ),
        ] {
            assert!(!refused_for_good(&requested(uri, body)), "{uri}");
        }
        assert!(!refused_for_good(&generic(
            "Error performing PUT https://s3/archive/InvalidObjectName/x.jsonl in 30s - timed out"
        )));
        assert!(refused_for_good(&object_store::Error::InvalidPath {
            source: object_store::path::Error::EmptySegment {
                path: "a//b".to_string(),
            },
        }));
        assert!(!refused_for_good(&generic(
            "Server returned non-2xx status code: 503 Service Unavailable"
        )));
        assert!(!refused_for_good(&object_store::Error::NotFound {
            path: "bucket".to_string(),
            source: Box::new(Response("NoSuchBucket")),
        }));
        assert!(!refused_for_good(&object_store::Error::NotFound {
            path: "archive/KeyTooLongError/x.jsonl".to_string(),
            source: Box::new(Response(
                "Server returned non-2xx status code: 404 Not Found: <Code>KeyTooLongError</Code>"
            )),
        }));
        assert!(!refused_for_good(&object_store::Error::PermissionDenied {
            path: "key".to_string(),
            source: Box::new(Response("AccessDenied")),
        }));
    }

    #[test]
    fn test_create_backend_file_url() {
        let (_dir, staging) = staging();
        let config = ArchiveConfig {
            destination: "file:///tmp/test-archive".to_string(),
            ..Default::default()
        };
        let backend = create_backend(&config, &staging).expect("create file backend");
        assert_eq!(backend.name(), "file");
    }

    #[test]
    fn test_create_backend_bare_path_falls_back_to_file() {
        let (_dir, staging) = staging();
        let config = ArchiveConfig {
            destination: "/tmp/bare-path".to_string(),
            ..Default::default()
        };
        let backend = create_backend(&config, &staging).expect("bare path -> file backend");
        assert_eq!(backend.name(), "file");
    }

    /// The request line of the one HTTP request the test socket takes, which
    /// it answers 403 so the client does not retry.
    async fn answer_one_request_forbidden(listener: tokio::net::TcpListener) -> String {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut request = Vec::new();
        let mut chunk = [0u8; 4096];
        while !request.windows(4).any(|end| end == b"\r\n\r\n") {
            let read = socket.read(&mut chunk).await.expect("read request");
            if read == 0 {
                break;
            }
            request.extend_from_slice(&chunk[..read]);
        }
        socket
            .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .expect("answer");
        String::from_utf8_lossy(&request)
            .lines()
            .next()
            .unwrap_or_default()
            .to_string()
    }

    /// An `s3:` section holding only credentials, as the chart's
    /// `S3_ACCESS_KEY_ID` Secret leaves it, still addresses the bucket the
    /// destination names, and the store's own refusal reaches the error an
    /// operator reads.
    #[tokio::test]
    async fn an_s3_destination_addresses_its_bucket_and_reports_the_refusal() {
        for (section_bucket, addressed) in
            [("", "url-bucket"), ("section-bucket", "section-bucket")]
        {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
            let server = tokio::spawn(answer_one_request_forbidden(listener));
            let config = ArchiveConfig {
                destination: "s3://url-bucket/archive".to_string(),
                s3: Some(S3Config {
                    region: Some("us-east-1".to_string()),
                    endpoint: Some(endpoint),
                    access_key_id: Some("probe-key".to_string()),
                    secret_access_key: Some("probe-secret".to_string().into()),
                    bucket: section_bucket.to_string(),
                    allow_http: true,
                }),
                ..Default::default()
            };
            let (_dir, staging) = staging();

            let backend = create_backend(&config, &staging).expect("s3 backend builds");
            let err = dfe_archiver_core::storage::probe_sink(backend.as_ref())
                .await
                .expect_err("the store answered 403");
            let request = server.await.expect("server task");

            assert!(
                request.starts_with(&format!("GET /{addressed}")),
                "section bucket {section_bucket:?} must address {addressed}, the client sent: {request}"
            );
            assert!(
                err.to_string().contains("403"),
                "the store's refusal must reach the error, got: {err}"
            );
        }
    }

    #[test]
    fn test_create_backend_minio_requires_config() {
        let (_dir, staging) = staging();
        let config = ArchiveConfig {
            destination: "minio://bucket/prefix".to_string(),
            minio: None,
            ..Default::default()
        };
        let result = create_backend(&config, &staging);
        assert!(result.is_err(), "minio:// without config should fail");
    }

    /// An SDK told by the environment to skip certificate checks is refused in
    /// production and only warned about elsewhere.
    #[test]
    fn an_unchecked_store_certificate_is_refused_in_production() {
        let (_dir, staging) = staging();
        let s3 = S3Config {
            bucket: "archive".to_string(),
            region: Some("us-east-1".to_string()),
            ..S3Config::default()
        };
        for (app_env, refused) in [(Some("production"), true), (None, false)] {
            let built = temp_env::with_vars(
                [
                    ("APP_ENV", app_env),
                    ("ENVIRONMENT", None),
                    ("ENV", None),
                    ("AWS_ALLOW_INVALID_CERTIFICATES", Some("true")),
                ],
                || {
                    ObjectStoreBackend::new_s3(
                        &s3,
                        &StoreTransport::default(),
                        String::new(),
                        DEFAULT_MULTIPART_CHUNK_SIZE,
                        &staging,
                    )
                },
            );
            match built {
                Ok(_) => assert!(!refused, "APP_ENV={app_env:?}: the client was built"),
                Err(e) => {
                    assert!(refused, "APP_ENV={app_env:?}: {e}");
                    assert!(e.to_string().contains("allow_invalid_certificates"), "{e}");
                }
            }
        }
    }

    /// `use_emulator` with an `endpoint` needs a credential, because
    /// `object_store`'s emulator branch reads `AZURITE_BLOB_STORAGE_URL` and
    /// ignores the endpoint.
    #[test]
    fn test_azure_emulator_with_endpoint_needs_a_credential() {
        let config = AzureConfig {
            account_name: "devstoreaccount1".to_string(),
            account_key: None,
            sas_token: None,
            container: "archive-test".to_string(),
            use_emulator: true,
            endpoint: Some("http://127.0.0.1:32769/devstoreaccount1".to_string()),
        };
        let (_dir, staging) = staging();
        let err = temp_env::with_vars_unset(
            ["AZURE_STORAGE_ACCOUNT_KEY", "AZURE_STORAGE_SAS_TOKEN"],
            || {
                ObjectStoreBackend::new_azure(
                    &config,
                    &StoreTransport::default(),
                    String::new(),
                    8 * 1024 * 1024,
                    &staging,
                )
            },
        )
        .err()
        .expect("use_emulator with an endpoint and no credential must be rejected");
        let message = err.to_string();
        assert!(
            message.contains("azure.account_key"),
            "the error must name the setting that fixes it, got: {message}"
        );
    }

    /// The same pair WITH a credential is the Azurite-on-a-random-port case the
    /// e2e tests use, and it must build.
    #[test]
    fn test_azure_emulator_with_endpoint_and_key_builds() {
        let config = AzureConfig {
            account_name: "devstoreaccount1".to_string(),
            account_key: Some(dfe_archiver_core::config::sensitive::SensitiveString::from(
                "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==".to_string(),
            )),
            sas_token: None,
            container: "archive-test".to_string(),
            use_emulator: true,
            endpoint: Some("http://127.0.0.1:32769/devstoreaccount1".to_string()),
        };
        let (_dir, staging) = staging();
        let backend = ObjectStoreBackend::new_azure(
            &config,
            &StoreTransport::default(),
            String::new(),
            8 * 1024 * 1024,
            &staging,
        )
        .expect("emulator behind an explicit endpoint with a key must build");
        assert_eq!(backend.name(), "azure");
    }

    /// A setting the config leaves empty is not a setting: the client builder
    /// keeps what the cloud's own environment variable names, and a value the
    /// config does name still wins over it.
    #[test]
    fn an_empty_s3_setting_leaves_the_environment_value() {
        use object_store::aws::AmazonS3ConfigKey as Key;
        type Set = fn(&mut S3Config, &str);
        let cases: [(&str, Key, Set); 5] = [
            ("AWS_BUCKET", Key::Bucket, |c, v| c.bucket = v.to_string()),
            ("AWS_REGION", Key::Region, |c, v| {
                c.region = Some(v.to_string());
            }),
            ("AWS_ENDPOINT", Key::Endpoint, |c, v| {
                c.endpoint = Some(v.to_string());
            }),
            ("AWS_ACCESS_KEY_ID", Key::AccessKeyId, |c, v| {
                c.access_key_id = Some(v.to_string());
            }),
            ("AWS_SECRET_ACCESS_KEY", Key::SecretAccessKey, |c, v| {
                c.secret_access_key = Some(SensitiveString::from(v));
            }),
        ];
        for (var, key, set) in cases {
            for (configured, want) in [
                ("", "from-env"),
                ("  ", "from-env"),
                ("from-config", "from-config"),
            ] {
                let mut config = S3Config::default();
                set(&mut config, configured);
                let got = temp_env::with_var(var, Some("from-env"), || {
                    s3_builder(&config).get_config_value(&key)
                });
                assert_eq!(
                    got.as_deref(),
                    Some(want),
                    "{var} with config {configured:?}"
                );
            }
        }
    }

    #[test]
    fn an_empty_gcs_setting_leaves_the_environment_value() {
        use object_store::gcp::GoogleConfigKey as Key;
        type Set = fn(&mut GcsConfig, &str);
        let cases: [(&str, Key, Set); 3] = [
            ("GOOGLE_BUCKET", Key::Bucket, |c, v| {
                c.bucket = v.to_string();
            }),
            (
                "GOOGLE_SERVICE_ACCOUNT_KEY",
                Key::ServiceAccountKey,
                |c, v| {
                    c.service_account_key = Some(SensitiveString::from(v));
                },
            ),
            ("GOOGLE_SERVICE_ACCOUNT", Key::ServiceAccount, |c, v| {
                c.credentials_path = Some(v.to_string());
            }),
        ];
        for (var, key, set) in cases {
            for (configured, want) in [
                ("", "from-env"),
                ("  ", "from-env"),
                ("from-config", "from-config"),
            ] {
                let mut config = GcsConfig::default();
                set(&mut config, configured);
                let got = temp_env::with_var(var, Some("from-env"), || {
                    gcs_builder(&config).get_config_value(&key)
                });
                assert_eq!(
                    got.as_deref(),
                    Some(want),
                    "{var} with config {configured:?}"
                );
            }
        }
    }

    /// An Azure account named only by `AZURE_STORAGE_ACCOUNT_NAME` is the
    /// deployment that sets no `archive.azure.account_name`.
    #[test]
    fn an_empty_azure_setting_leaves_the_environment_value() {
        use object_store::azure::AzureConfigKey as Key;
        type Set = fn(&mut AzureConfig, &str);
        let cases: [(&str, Key, Set); 4] = [
            ("AZURE_STORAGE_ACCOUNT_NAME", Key::AccountName, |c, v| {
                c.account_name = v.to_string();
            }),
            ("AZURE_CONTAINER_NAME", Key::ContainerName, |c, v| {
                c.container = v.to_string();
            }),
            ("AZURE_STORAGE_ACCOUNT_KEY", Key::AccessKey, |c, v| {
                c.account_key = Some(SensitiveString::from(v));
            }),
            ("AZURE_STORAGE_ENDPOINT", Key::Endpoint, |c, v| {
                c.endpoint = Some(v.to_string());
            }),
        ];
        for (var, key, set) in cases {
            for (configured, want) in [
                ("", "from-env"),
                ("  ", "from-env"),
                ("from-config", "from-config"),
            ] {
                let mut config = AzureConfig::default();
                set(&mut config, configured);
                let got = temp_env::with_var(var, Some("from-env"), || {
                    azure_builder(&config)
                        .expect("a config with no emulator builds")
                        .get_config_value(&key)
                });
                assert_eq!(
                    got.as_deref(),
                    Some(want),
                    "{var} with config {configured:?}"
                );
            }
        }
    }

    /// The documented way to supply the Azure key is the environment, so an
    /// emulator behind an explicit endpoint takes it from there when the config
    /// names none.
    #[test]
    fn test_azure_emulator_with_endpoint_takes_a_credential_from_the_environment() {
        let config = AzureConfig {
            account_name: "devstoreaccount1".to_string(),
            container: "archive-test".to_string(),
            use_emulator: true,
            endpoint: Some("http://127.0.0.1:32769/devstoreaccount1".to_string()),
            ..AzureConfig::default()
        };
        // Any base64 value is a key to the builder: this one is "testkey".
        let env_key = "dGVzdGtleQ==";
        let (_dir, staging) = staging();
        let backend = temp_env::with_var("AZURE_STORAGE_ACCOUNT_KEY", Some(env_key), || {
            ObjectStoreBackend::new_azure(
                &config,
                &StoreTransport::default(),
                String::new(),
                8 * 1024 * 1024,
                &staging,
            )
        })
        .expect("a key in the environment is a credential");
        assert_eq!(backend.name(), "azure");
    }

    /// A URL-shaped destination with an unsupported scheme must be rejected.
    /// Accepting it as a relative local path archives a mistyped
    /// `archive.destination` to pod-local disk, and neither startup, validation
    /// nor a metric says the cloud bucket went unused. Bare paths (no `://`)
    /// stay valid.
    #[test]
    fn test_create_backend_rejects_unknown_url_scheme() {
        let (_dir, staging) = staging();
        for dest in ["S3://upper-bucket", "blob://bucket/x", "http://host/path"] {
            let config = ArchiveConfig {
                destination: dest.to_string(),
                ..Default::default()
            };
            assert!(
                create_backend(&config, &staging).is_err(),
                "unsupported scheme '{dest}' must be rejected, not written to local disk"
            );
        }
    }

    /// A CA in a PEM file, and a leaf for 127.0.0.1 it signed, both on `alg`.
    struct TestChain {
        ca_file: tempfile::NamedTempFile,
        leaf: rustls::pki_types::CertificateDer<'static>,
        key: rustls::pki_types::PrivateKeyDer<'static>,
    }

    fn test_chain(alg: &'static rcgen::SignatureAlgorithm) -> TestChain {
        let ca_key = rcgen::KeyPair::generate_for(alg).unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = rcgen::Issuer::new(ca_params, ca_key);
        let leaf_key = rcgen::KeyPair::generate_for(alg).unwrap();
        let leaf = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()])
            .unwrap()
            .signed_by(&leaf_key, &issuer)
            .unwrap();
        let mut ca_file = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut ca_file, ca.pem().as_bytes()).unwrap();
        TestChain {
            ca_file,
            leaf: leaf.der().clone(),
            key: rustls::pki_types::PrivatePkcs8KeyDer::from(leaf_key.serialize_der()).into(),
        }
    }

    /// The servers the store client is tried against.
    #[derive(Debug, Clone, Copy)]
    enum Server {
        /// scalo's `cnsa2`, on a P-384 chain.
        Cnsa2,
        /// TLS 1.3 on X25519, P-256 and P-384, on a P-256 chain: the groups
        /// a public cloud store offers, on a chain `cnsa2` can't verify.
        PublicOnP256,
    }

    impl Server {
        /// The server's config, and the CA file a client trusts it by.
        fn config(self) -> (rustls::ServerConfig, TestChain) {
            let (provider, versions, chain) = match self {
                Self::Cnsa2 => {
                    let settings = scalo::tls::ProfileSettings::new(
                        scalo::tls::CryptoProfile::Cnsa2,
                        scalo::tls::KeyShare::default(),
                    );
                    let versions = settings.versions();
                    let chain = test_chain(&rcgen::PKCS_ECDSA_P384_SHA384);
                    (settings.provider(), versions, chain)
                }
                Self::PublicOnP256 => {
                    use rustls::crypto::aws_lc_rs::kx_group;
                    let provider = rustls::crypto::CryptoProvider {
                        kx_groups: vec![kx_group::X25519, kx_group::SECP256R1, kx_group::SECP384R1],
                        ..rustls::crypto::aws_lc_rs::default_provider()
                    };
                    let chain = test_chain(&rcgen::PKCS_ECDSA_P256_SHA256);
                    (Arc::new(provider), vec![&rustls::version::TLS13], chain)
                }
            };
            let config = rustls::ServerConfig::builder_with_provider(provider)
                .with_protocol_versions(&versions)
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![chain.leaf.clone()], chain.key.clone_key())
                .unwrap();
            (config, chain)
        }
    }

    /// An HTTPS server on `tls` that answers one request with 200, returning
    /// the group it agreed, or `None` when the handshake failed.
    fn tls_server(
        tls: rustls::ServerConfig,
    ) -> (
        std::net::SocketAddr,
        std::thread::JoinHandle<Option<rustls::NamedGroup>>,
    ) {
        let tls = Arc::new(tls);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut tcp, _) = listener.accept().unwrap();
            tcp.set_read_timeout(Some(std::time::Duration::from_secs(10)))
                .unwrap();
            let mut conn = rustls::ServerConnection::new(tls).unwrap();
            while conn.is_handshaking() {
                conn.complete_io(&mut tcp).ok()?;
            }
            let group = conn
                .negotiated_key_exchange_group()
                .map(rustls::crypto::SupportedKxGroup::name);
            let mut stream = rustls::Stream::new(&mut conn, &mut tcp);
            let mut request = Vec::new();
            let mut chunk = [0u8; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = std::io::Read::read(&mut stream, &mut chunk).ok()?;
                if n == 0 {
                    return None;
                }
                request.extend_from_slice(&chunk[..n]);
            }
            std::io::Write::write_all(
                &mut stream,
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .ok()?;
            group
        });
        (addr, server)
    }

    /// The store client runs `archive.tls`: `cnsa2` agrees ML-KEM-1024 with a
    /// `cnsa2` store, and reaches a store on a P-256 chain only through an
    /// exception taking `public_pki`.
    #[tokio::test]
    async fn the_store_client_handshakes_on_cnsa2_and_its_exception() {
        let (_dir, staging) = staging();
        let operator_exception =
            || public_pki("operator-ca", "the operator's store signs with P-256");
        let cases = [
            (Server::Cnsa2, None, Some(rustls::NamedGroup::MLKEM1024)),
            (
                Server::Cnsa2,
                Some(operator_exception()),
                Some(rustls::NamedGroup::MLKEM1024),
            ),
            (Server::PublicOnP256, None, None),
            (
                Server::PublicOnP256,
                Some(operator_exception()),
                Some(rustls::NamedGroup::secp384r1),
            ),
        ];
        for (server_kind, exception, agreed) in cases {
            let (config, chain) = server_kind.config();
            let (addr, server) = tls_server(config);
            let transport = StoreTransport {
                tls: ClientTlsConfig {
                    exception: exception.clone(),
                    trust: scalo::tls::TrustChoice::Bundle,
                    ca_paths: vec![chain.ca_file.path().to_path_buf()],
                    ..ClientTlsConfig::default()
                },
                allow_insecure_transport: false,
            };
            let s3 = S3Config {
                bucket: "archive".to_string(),
                region: Some("us-east-1".to_string()),
                endpoint: Some(format!("https://{addr}")),
                access_key_id: Some("test".to_string()),
                secret_access_key: Some(SensitiveString::from("test")),
                ..S3Config::default()
            };
            let backend = ObjectStoreBackend::new_s3(
                &s3,
                &transport,
                String::new(),
                DEFAULT_MULTIPART_CHUNK_SIZE,
                &staging,
            )
            .unwrap();

            // The answer has no object headers, so only the handshake is judged.
            let probe = ObjectPath::from("probe");
            let head = backend.store.head(&probe);
            let _ = tokio::time::timeout(std::time::Duration::from_secs(20), head).await;
            let server_saw = tokio::task::spawn_blocking(move || server.join().unwrap())
                .await
                .unwrap();

            assert_eq!(
                server_saw,
                agreed,
                "{server_kind:?}, exception {:?}",
                exception.as_ref().map(TlsException::name)
            );
        }
    }

    /// The public cloud exceptions reach a store on that cloud's own endpoint
    /// alone, and never one `archive.tls` already widens or holds to
    /// `cnsa2-strict`.
    #[test]
    fn a_public_cloud_exception_reaches_only_that_clouds_endpoint() {
        let name = |exception: Option<TlsException>| exception.map(|e| e.name().to_string());
        let s3 = [
            (None, Some("aws-s3")),
            (Some("https://s3.us-east-1.amazonaws.com"), Some("aws-s3")),
            (
                Some("https://bucket.vpce-0a1.s3.us-east-1.vpce.amazonaws.com"),
                Some("aws-s3"),
            ),
            (Some("https://minio.example.internal:9000"), None),
            (Some("https://notamazonaws.com"), None),
            (Some("https://amazonaws.com.example.internal"), None),
        ];
        for (endpoint, want) in s3 {
            assert_eq!(
                name(s3_public_cloud(endpoint)).as_deref(),
                want,
                "{endpoint:?}"
            );
        }
        let azure = [
            (None, false, Some("azure-blob")),
            (
                Some("https://account.blob.core.windows.net"),
                false,
                Some("azure-blob"),
            ),
            (None, true, None),
            (Some("http://azurite:10000/devstoreaccount1"), false, None),
            (Some("https://blob.example.internal"), false, None),
        ];
        for (endpoint, emulator, want) in azure {
            assert_eq!(
                name(azure_public_cloud(endpoint, emulator)).as_deref(),
                want,
                "{endpoint:?}, emulator {emulator}"
            );
        }

        let transport = |profile: &str, exception: Option<TlsException>| StoreTransport {
            tls: ClientTlsConfig {
                profile: profile.parse().unwrap(),
                exception,
                ..ClientTlsConfig::default()
            },
            allow_insecure_transport: false,
        };
        let operator = public_pki("operator-ca", "the operator's store signs with RSA");
        let cases = [
            ("cnsa2", None, Some(gcs_public_cloud()), Some("gcs")),
            ("cnsa2", None, None, None),
            (
                "cnsa2",
                Some(operator.clone()),
                Some(gcs_public_cloud()),
                Some("operator-ca"),
            ),
            ("cnsa2-strict", None, Some(gcs_public_cloud()), None),
            ("public-web", None, Some(gcs_public_cloud()), None),
        ];
        for (profile, configured, public_cloud, want) in cases {
            let tls = transport(profile, configured)
                .client_tls("gcs", public_cloud)
                .unwrap();
            scalo::tls::build_client_tls(&tls).expect(profile);
            assert_eq!(
                tls.exception.as_ref().map(TlsException::name),
                want,
                "{profile}"
            );
            assert_eq!(tls.connection.as_deref(), Some("gcs"));
        }
    }

    /// A plain `http://` endpoint off loopback is refused in production and
    /// allowed in development, on loopback, or with `allow_insecure_transport`.
    #[test]
    fn a_plaintext_endpoint_is_refused_off_loopback_in_production() {
        let refused = |opt_in, endpoint: Option<&str>, production| {
            let transport = StoreTransport {
                allow_insecure_transport: opt_in,
                ..StoreTransport::default()
            };
            let result = transport.check_endpoint("minio", "minio.endpoint", endpoint, production);
            if let Err(e) = &result {
                assert!(e.to_string().contains("allow_insecure_transport"), "{e}");
            }
            result.is_err()
        };
        let remote = Some("http://minio.internal:9000");

        assert!(refused(false, remote, true));
        assert!(!refused(false, remote, false));
        assert!(!refused(true, remote, true));
        assert!(!refused(false, Some("https://minio.internal:9000"), true));
        for loopback in [
            "http://127.0.0.1:9000",
            "http://localhost:9000",
            "http://[::1]:9000",
        ] {
            assert!(!refused(false, Some(loopback), true), "{loopback}");
        }
        assert!(refused(false, None, true));
        assert!(!refused(false, None, false));
        assert!(!refused(
            false,
            Some("http://[::ffff:127.0.0.1]:9000"),
            true
        ));
        // A host and port with no scheme reads as a URL of another scheme.
        assert!(refused(false, Some("minio.internal:9000"), true));
        assert!(refused(false, Some("minio.internal"), true));
    }

    /// The refusal reaches the backend: a `minio://` store on plain HTTP off loopback
    /// fails to build in production.
    #[test]
    fn a_plaintext_minio_fails_to_build_in_production() {
        let (_dir, staging) = staging();
        let minio = MinioConfig {
            endpoint: "minio.internal:9000".to_string(),
            access_key: "test".to_string(),
            secret_key: SensitiveString::from("test"),
            bucket: "archive".to_string(),
            use_ssl: false,
        };
        for (app_env, refused) in [(Some("production"), true), (None, false)] {
            let built = temp_env::with_vars(
                [("APP_ENV", app_env), ("ENVIRONMENT", None), ("ENV", None)],
                || {
                    ObjectStoreBackend::new_minio(
                        &minio,
                        &StoreTransport::default(),
                        String::new(),
                        DEFAULT_MULTIPART_CHUNK_SIZE,
                        &staging,
                    )
                },
            );
            assert_eq!(built.is_err(), refused, "APP_ENV={app_env:?}");
        }
    }

    #[test]
    fn an_endpoint_from_the_environment_is_held_to_the_same_rule() {
        let (_dir, staging) = staging();
        let s3 = |endpoint: Option<&str>| S3Config {
            bucket: "archive".to_string(),
            endpoint: endpoint.map(str::to_string),
            allow_http: true,
            region: Some("us-east-1".to_string()),
            ..S3Config::default()
        };
        let build_s3 = |config: &S3Config| {
            ObjectStoreBackend::new_s3(
                config,
                &StoreTransport::default(),
                String::new(),
                DEFAULT_MULTIPART_CHUNK_SIZE,
                &staging,
            )
            .map(|_| ())
        };
        let azure = AzureConfig {
            account_name: "account".to_string(),
            container: "archive".to_string(),
            ..AzureConfig::default()
        };
        let build_azure = || {
            ObjectStoreBackend::new_azure(
                &azure,
                &StoreTransport::default(),
                String::new(),
                DEFAULT_MULTIPART_CHUNK_SIZE,
                &staging,
            )
            .map(|_| ())
        };
        let plain = "http://store.internal:9000";
        let with = |key: &str, run: &dyn Fn() -> Result<()>| {
            temp_env::with_vars(
                [
                    ("APP_ENV", Some("production")),
                    ("ENVIRONMENT", None),
                    ("ENV", None),
                    ("AZURE_ALLOW_HTTP", Some("true")),
                    (key, Some(plain)),
                ],
                || run().map_err(|e| e.to_string()),
            )
        };

        let from_env = with("AWS_ENDPOINT_URL_S3", &|| build_s3(&s3(None)));
        assert!(from_env.unwrap_err().contains("AWS_ENDPOINT_URL_S3"));
        let configured = s3(Some("https://store.internal:9000"));
        assert_eq!(
            with("AWS_ENDPOINT_URL_S3", &|| build_s3(&configured)),
            Ok(())
        );
        let from_env = with("AZURE_STORAGE_ENDPOINT", &build_azure);
        assert!(from_env.unwrap_err().contains("AZURE_STORAGE_ENDPOINT"));
    }
}
