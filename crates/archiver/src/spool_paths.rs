// Project:   dfe-archiver
// File:      crates/archiver/src/spool_paths.rs
// Purpose:   Find records left in an intake spool this archiver does not use
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! Answered records left in an intake spool directory by a config change.
//!
//! Turning `grpc.spool` off, or moving `grpc.spool.path`, leaves what the old
//! directory queued with nothing to archive it. Each start looks in the
//! default directory, the configured one, and every other one recorded in a
//! file under `buffer.spool_dir`.

use dfe_archiver_core::config::{Config, INTAKE_SPOOL_DIR};
use dfe_archiver_io::{LeftIn, left_in};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use tracing::{debug, error, warn};

/// The file that names every spool directory used and not yet seen empty, one
/// a line.
const RECORD_FILE: &str = "intake-paths";

/// Log an error for each spool directory that holds records and that `config`
/// does not archive from, and record the one it does. Returns how many hold any.
///
/// A recorded directory is forgotten only once its queue was opened and found
/// empty, with nothing set aside.
pub async fn report_left_behind(config: &Config) -> usize {
    let config = config.clone();
    let runtime = tokio::runtime::Handle::current();
    let looked = tokio::task::spawn_blocking(move || runtime.block_on(look(&config))).await;
    looked.unwrap_or_else(|e| {
        error!(error = %e, "The check for records left in an unused intake spool failed");
        0
    })
}

async fn look(config: &Config) -> usize {
    let spool_dir = Path::new(&config.buffer.spool_dir);
    let record = spool_dir.join(RECORD_FILE);
    let recorded = match std::fs::read_to_string(&record) {
        Ok(lines) => Some(lines.lines().map(PathBuf::from).collect()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(BTreeSet::new()),
        Err(e) => {
            error!(
                file = %record.display(),
                error = %e,
                "Could not read which intake spools this archiver has used, so records left in one are not looked for; the file is left as it is"
            );
            None
        }
    };

    let configured = config.intake_spool_dir();
    let mut unused: BTreeSet<PathBuf> = recorded.clone().unwrap_or_default();
    unused.insert(spool_dir.join(INTAKE_SPOOL_DIR));
    unused.insert(configured.clone());
    let mut keep = BTreeSet::new();
    if config.spools_intake() {
        let real = |path: &Path| std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let in_use = real(&configured);
        unused.retain(|path| real(path) != in_use);
        keep.insert(configured);
    }

    let mut holding = 0;
    for path in unused {
        let was_used = recorded.as_ref().is_some_and(|paths| paths.contains(&path));
        let left = left_in(&path).await;
        match &left {
            LeftIn::Nothing => continue,
            LeftIn::Missing if !was_used => continue,
            LeftIn::Missing | LeftIn::InUse => {}
            LeftIn::Queued { .. } | LeftIn::Damaged { .. } | LeftIn::Unreadable { .. } => {
                holding += 1;
            }
        }
        report(&path, &record, left);
        keep.insert(path);
    }

    if recorded.is_some_and(|recorded| keep != recorded)
        && let Err(e) = write_record(&record, &keep)
    {
        warn!(
            file = %record.display(),
            error = %e,
            "Could not record the intake spool's path; records left there after its path changes are not looked for"
        );
    }
    holding
}

/// Log what `left` says of the unused directory `path`, listed in `record`.
fn report(path: &Path, record: &Path, left: LeftIn) {
    let path = path.display();
    match left {
        LeftIn::Nothing => {}
        LeftIn::Missing => warn!(
            %path,
            record = %record.display(),
            "An intake spool this archiver used has no queue there now; mount its volume if records were left in it, or take its line out of the record file"
        ),
        LeftIn::InUse => debug!(%path, "Another process has this intake spool open"),
        LeftIn::Queued { bytes } => error!(
            %path,
            bytes,
            "Answered records are queued in an intake spool this config does not use, and nothing archives them; run an archiver with transport: grpc, grpc.spool.enabled: true and grpc.spool.path set to this path until intake_spool_bytes reads 0, as docs/intake-spool.md describes"
        ),
        LeftIn::Damaged { set_aside } => error!(
            %path,
            set_aside,
            "Damaged parts are set aside in an intake spool this config does not use, and can hold answered records; docs/intake-spool.md says how to get them back"
        ),
        LeftIn::Unreadable { error } => error!(
            %path,
            error,
            "An intake spool this config does not use cannot be read, and it can hold answered records that nothing archives; docs/intake-spool.md says how to get them back"
        ),
    }
}

/// Write `paths` to `record`, whole or not at all.
fn write_record(record: &Path, paths: &BTreeSet<PathBuf>) -> std::io::Result<()> {
    let mut lines = String::new();
    for path in paths {
        lines.push_str(&path.to_string_lossy());
        lines.push('\n');
    }
    scalo::io::write_durable(record, lines.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dfe_archiver_core::config::TRANSPORT_GRPC;
    use dfe_archiver_io::SpoolSettings;
    use dfe_archiver_io::spool::BlockSpool;
    use scalo::memory::{MemoryGuard, MemoryGuardConfig};
    use scalo::transport::{PayloadFormat, Record, RecordMeta};
    use std::sync::Arc;

    /// Queue one record in `path`, as an archiver that stopped would leave it.
    async fn leave_a_record(path: &Path) {
        let settings = SpoolSettings {
            path: path.to_path_buf(),
            max_bytes: u64::MAX,
            min_free_bytes: 0,
            block_bytes: 1 << 20,
        };
        let guard = Arc::new(MemoryGuard::new(MemoryGuardConfig::default()));
        let mut spool = BlockSpool::open(settings, guard).await.expect("open");
        let record = Record {
            key: None,
            payload: bytes::Bytes::from_static(b"{}"),
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        };
        assert_eq!(spool.append(&[record]).await.1, 1);
        spool.close().await;
    }

    /// `spool_dir` with the spool `enabled`, at `path` or the default.
    fn config(spool_dir: &Path, enabled: bool, path: Option<&Path>) -> Config {
        let mut config = Config {
            transport: TRANSPORT_GRPC.to_string(),
            ..Config::default()
        };
        config.buffer.spool_dir = spool_dir.display().to_string();
        config.grpc.spool.enabled = enabled;
        config.grpc.spool.path = path.map(|path| path.display().to_string());
        config
    }

    /// Records in a directory the config moved away from are found at every
    /// start until they are gone, whichever way the config changed.
    #[tokio::test]
    async fn records_left_by_a_config_change_are_found_until_they_are_gone() {
        let dir = tempfile::tempdir().expect("a volume");
        let moved = dir.path().join("other").join("intake");
        let config = |enabled, path| config(dir.path(), enabled, path);

        // The first start records the path, which is what the later ones go by.
        assert_eq!(report_left_behind(&config(true, Some(&moved))).await, 0);
        leave_a_record(&moved).await;
        for (case, now, expected) in [
            ("still in use", config(true, Some(&moved)), 0),
            ("moved to the default", config(true, None), 1),
            ("off, the path still set", config(false, Some(&moved)), 1),
            ("off, the path unset", config(false, None), 1),
            ("and at the next start", config(false, None), 1),
        ] {
            assert_eq!(report_left_behind(&now).await, expected, "{case}");
        }

        std::fs::remove_dir_all(&moved).expect("its records are gone");
        assert_eq!(report_left_behind(&config(false, None)).await, 0);
        leave_a_record(&dir.path().join(INTAKE_SPOOL_DIR)).await;
        assert_eq!(
            report_left_behind(&config(false, None)).await,
            1,
            "the default directory needs no record"
        );
    }

    /// A recorded directory is named at every start while it is missing, holds
    /// only damaged parts or cannot be listed, and forgotten once found empty.
    #[tokio::test]
    async fn a_recorded_directory_is_forgotten_only_when_found_empty() {
        let dir = tempfile::tempdir().expect("a volume");
        let used = dir.path().join("other");
        let record = dir.path().join(RECORD_FILE);
        let is_recorded = || {
            let lines = std::fs::read_to_string(&record).expect("the record");
            lines.lines().any(|line| Path::new(line) == used)
        };
        let off = config(dir.path(), false, None);
        report_left_behind(&config(dir.path(), true, Some(&used))).await;

        for _ in 0..2 {
            assert_eq!(report_left_behind(&off).await, 0);
            assert!(is_recorded(), "missing");
        }
        std::fs::write(&used, b"").expect("a file where the directory goes");
        for _ in 0..2 {
            assert_eq!(report_left_behind(&off).await, 1);
            assert!(is_recorded(), "it cannot be listed");
        }
        std::fs::remove_file(&used).expect("clear the way");

        leave_a_record(&used).await;
        let segment = used.join("0.q");
        let mut bytes = std::fs::read(&segment).expect("the segment");
        bytes[0] ^= 0x04;
        std::fs::write(&segment, bytes).expect("damage it");
        for _ in 0..2 {
            assert_eq!(report_left_behind(&off).await, 1);
            assert!(is_recorded(), "part of it is set aside");
        }
        for entry in std::fs::read_dir(&used).expect("list") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                std::fs::remove_dir_all(path).expect("the operator removes it");
            }
        }
        assert_eq!(report_left_behind(&off).await, 0);
        assert!(!is_recorded(), "it was opened and is empty");
    }

    /// A record that cannot be read is left as it is.
    #[tokio::test]
    async fn an_unreadable_record_is_never_overwritten() {
        let dir = tempfile::tempdir().expect("a volume");
        let record = dir.path().join(RECORD_FILE);
        let damaged = b"/data/intake\n\xff\n";
        std::fs::write(&record, damaged).expect("write");
        report_left_behind(&config(dir.path(), true, None)).await;
        assert_eq!(std::fs::read(&record).expect("read"), damaged);
    }

    /// The spool in use is not reported under another spelling of its path.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_spool_in_use_is_known_through_a_symlink() {
        let dir = tempfile::tempdir().expect("a volume");
        let default = dir.path().join(INTAKE_SPOOL_DIR);
        leave_a_record(&default).await;
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&default, &link).expect("link");
        let through_link = config(dir.path(), true, Some(&link));
        assert_eq!(report_left_behind(&through_link).await, 0);
    }
}
