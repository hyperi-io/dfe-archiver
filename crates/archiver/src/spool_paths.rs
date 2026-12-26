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
pub async fn report_left_behind(config: &Config) -> usize {
    let spool_dir = Path::new(&config.buffer.spool_dir);
    let record = spool_dir.join(RECORD_FILE);
    let recorded: BTreeSet<PathBuf> = std::fs::read_to_string(&record)
        .unwrap_or_default()
        .lines()
        .map(PathBuf::from)
        .collect();

    let configured = config.intake_spool_dir();
    let mut unused = recorded.clone();
    unused.insert(spool_dir.join(INTAKE_SPOOL_DIR));
    unused.insert(configured.clone());
    let mut keep = BTreeSet::new();
    if config.spools_intake() {
        unused.remove(&configured);
        keep.insert(configured);
    }

    let mut holding = 0;
    for path in unused {
        let shown = path.display();
        match left_in(&path).await {
            LeftIn::Nothing => {
                if recorded.contains(&path) && !path.exists() {
                    warn!(
                        path = %shown,
                        "An intake spool this archiver used is gone; if its volume is not mounted, records queued there are not archived"
                    );
                }
                continue;
            }
            LeftIn::InUse => {
                debug!(path = %shown, "Another process has this intake spool open");
            }
            LeftIn::Queued { bytes } => {
                holding += 1;
                error!(
                    path = %shown,
                    bytes,
                    "Answered records are queued in an intake spool this config does not use, and nothing archives them; run an archiver with transport: grpc, grpc.spool.enabled: true and grpc.spool.path set to this path until intake_spool_bytes reads 0, as docs/intake-spool.md describes"
                );
            }
            LeftIn::Unreadable { error } => {
                holding += 1;
                error!(
                    path = %shown,
                    error,
                    "An intake spool this config does not use cannot be opened, and it can hold answered records that nothing archives; docs/intake-spool.md says how to get them back"
                );
            }
        }
        keep.insert(path);
    }

    if keep != recorded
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

/// Write `paths` to `record`, whole or not at all.
fn write_record(record: &Path, paths: &BTreeSet<PathBuf>) -> std::io::Result<()> {
    let mut lines = String::new();
    for path in paths {
        lines.push_str(&path.to_string_lossy());
        lines.push('\n');
    }
    let partial = record.with_extension("partial");
    std::fs::write(&partial, lines)?;
    std::fs::rename(&partial, record)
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

    /// Records in a directory the config moved away from are found at every
    /// start until they are gone, whichever way the config changed.
    #[tokio::test]
    async fn records_left_by_a_config_change_are_found_until_they_are_gone() {
        let dir = tempfile::tempdir().expect("a volume");
        let moved = dir.path().join("other").join("intake");
        let config = |enabled: bool, path: Option<&Path>| {
            let mut config = Config {
                transport: TRANSPORT_GRPC.to_string(),
                ..Config::default()
            };
            config.buffer.spool_dir = dir.path().display().to_string();
            config.grpc.spool.enabled = enabled;
            config.grpc.spool.path = path.map(|path| path.display().to_string());
            config
        };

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
}
