// Project:   dfe-archiver
// File:      crates/archiver/src/spool_limits.rs
// Purpose:   Byte limits on the spool volume, from config or the volume's size limit
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! The byte limits the spool volume carries: the staged bytes past which
//! intake pauses, the free space kept, the quarantine cap and, with
//! `grpc.spool` on, the intake spool's cap.
//!
//! Each is a config key. Unset, it is a share of the spool budget when the
//! deployment declares the volume's size limit, so a chart that resizes the
//! volume moves them all. With no declared limit each share of a budget of
//! nine gibibytes is the last resort.

use dfe_archiver_core::config::Config;
use scalo::tiered_sink::{TieredSinkConfig, WRITABLE_PATH_LIMITS_ENV};
use std::path::Path;

/// One ninth of the budget where no volume limit is declared, which is what
/// the contract's 10Gi volume gives too.
const DEFAULT_NINTH: u64 = 1024 * 1024 * 1024;

/// Shares of the spool budget, in ninths. scalo's budget is 90% of the
/// volume's size limit, so what is stored stays under the limit past which
/// kubelet evicts the pod, and the free-space share is the tenth left over.
const STAGED_NINTHS: u64 = 8;
const MIN_FREE_NINTHS: u64 = 1;
const QUARANTINE_NINTHS: u64 = 1;

/// The intake spool holds every record in a staged file and in the open files
/// and buffers beside it, so it gets the larger share of the same eight.
const INTAKE_NINTHS: u64 = 5;
const STAGED_NINTHS_BESIDE_INTAKE: u64 = STAGED_NINTHS - INTAKE_NINTHS;

/// What the spool volume may hold, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpoolLimits {
    /// Staged bytes past which intake pauses.
    pub staged_bytes_cap: u64,
    /// Free bytes needed at startup when there is no backlog.
    pub min_free_spool_bytes: u64,
    /// Bytes the quarantine directory may hold.
    pub quarantine_bytes_cap: u64,
    /// Bytes the intake spool may hold, with `grpc.spool` on.
    pub intake_bytes_cap: u64,
    /// Free bytes the intake spool keeps on its own volume.
    pub intake_min_free_bytes: u64,
}

impl SpoolLimits {
    /// The limits for `config`, reading the volume limits the chart declares
    /// from the environment.
    #[must_use]
    pub fn from_env(config: &Config) -> Self {
        let declared = std::env::var(WRITABLE_PATH_LIMITS_ENV).ok();
        Self::resolve(config, declared.as_deref())
    }

    /// Each key that is set, else its share of the spool budget `declared`
    /// gives for its directory, else the same share of the default budget.
    #[must_use]
    pub fn resolve(config: &Config, declared: Option<&str>) -> Self {
        let ninth = |dir: &Path| {
            declared
                .and_then(|limits| TieredSinkConfig::new(dir).volume_spool_cap(limits))
                .map_or(DEFAULT_NINTH, |budget| budget / 9)
        };
        let buffer = &config.buffer;
        let staging = ninth(Path::new(&buffer.spool_dir));
        let intake = ninth(&config.intake_spool_dir());
        let staged_ninths = if config.spools_intake() {
            STAGED_NINTHS_BESIDE_INTAKE
        } else {
            STAGED_NINTHS
        };
        let share = |set: Option<u64>, ninth: u64, ninths: u64| set.unwrap_or(ninth * ninths);
        let spool = &config.grpc.spool;
        // Beside the staged files the two share one volume, so one floor serves both.
        let intake_min_free = spool
            .min_free_bytes
            .or_else(|| buffer.min_free_spool_bytes.filter(|_| spool.path.is_none()));
        Self {
            staged_bytes_cap: share(buffer.staged_bytes_cap, staging, staged_ninths),
            min_free_spool_bytes: share(buffer.min_free_spool_bytes, staging, MIN_FREE_NINTHS),
            quarantine_bytes_cap: share(buffer.quarantine_bytes_cap, staging, QUARANTINE_NINTHS),
            intake_bytes_cap: share(spool.max_bytes, intake, INTAKE_NINTHS),
            intake_min_free_bytes: share(intake_min_free, intake, MIN_FREE_NINTHS),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dfe_archiver_core::config::{BufferConfig, TRANSPORT_GRPC};

    const GIB: u64 = 1024 * 1024 * 1024;

    const SPOOL: &str = "/var/spool/dfe/archiver";

    fn limits(buffer: &BufferConfig, declared: Option<&str>) -> SpoolLimits {
        let config = Config {
            buffer: buffer.clone(),
            ..Config::default()
        };
        SpoolLimits::resolve(&config, declared)
    }

    /// With the intake spool on, what the volume stores still adds up to its
    /// budget, and each key that is set wins alone.
    #[test]
    fn the_intake_spool_takes_its_share_from_the_staged_files() {
        let mut config = Config {
            transport: TRANSPORT_GRPC.to_string(),
            ..Config::default()
        };
        let off = SpoolLimits::resolve(&config, None);
        assert_eq!(off.staged_bytes_cap, 8 * GIB);

        config.grpc.spool.enabled = true;
        for (declared, ninth) in [
            (None, GIB),
            (Some(format!("{SPOOL}=10Gi")), GIB),
            (Some(format!("{SPOOL}=20Gi")), 2 * GIB),
        ] {
            let got = SpoolLimits::resolve(&config, declared.as_deref());
            assert_eq!(got.intake_bytes_cap, 5 * ninth, "{declared:?}");
            assert_eq!(got.staged_bytes_cap, 3 * ninth, "{declared:?}");
            assert_eq!(got.quarantine_bytes_cap, ninth, "{declared:?}");
            assert_eq!(got.min_free_spool_bytes, ninth, "{declared:?}");
        }

        config.grpc.spool.max_bytes = Some(7);
        let set = SpoolLimits::resolve(&config, None);
        assert_eq!(set.intake_bytes_cap, 7);
        assert_eq!(set.staged_bytes_cap, 3 * GIB);

        // A volume of its own gives the spool that volume's budget.
        config.grpc.spool.max_bytes = None;
        config.grpc.spool.path = Some("/data/intake".to_string());
        let declared = format!("{SPOOL}=10Gi,/data/intake=90Gi");
        let own = SpoolLimits::resolve(&config, Some(&declared));
        assert_eq!(own.intake_bytes_cap, 45 * GIB);
        assert_eq!(own.staged_bytes_cap, 3 * GIB);
    }

    /// The free space the intake spool keeps is a share of the volume it is
    /// on, and follows the staged files' key only when it shares theirs.
    #[test]
    fn the_intake_spool_keeps_free_space_on_its_own_volume() {
        let small = format!("{SPOOL}=90Gi,/data/intake=10Gi");
        for (path, staged_floor, set, expected) in [
            (None, None, None, 9 * GIB),
            (None, Some(7), None, 7),
            (Some("/data/intake"), None, None, GIB),
            (Some("/data/intake"), Some(7), None, GIB),
            (Some("/data/intake"), Some(7), Some(5), 5),
            (None, Some(7), Some(5), 5),
        ] {
            let mut config = Config {
                transport: TRANSPORT_GRPC.to_string(),
                ..Config::default()
            };
            config.buffer.min_free_spool_bytes = staged_floor;
            config.grpc.spool.enabled = true;
            config.grpc.spool.path = path.map(str::to_string);
            config.grpc.spool.min_free_bytes = set;
            let got = SpoolLimits::resolve(&config, Some(&small));
            assert_eq!(
                got.intake_min_free_bytes, expected,
                "path {path:?}, staged floor {staged_floor:?}, set {set:?}"
            );
        }
    }

    /// The contract's 10Gi volume gives the same 8 / 1 / 1 GiB the literals
    /// held, and a resized volume moves all three.
    #[test]
    fn a_declared_volume_limit_sets_all_three_as_shares_of_its_budget() {
        let cases = [
            ("10Gi", 8 * GIB, GIB, GIB),
            ("20Gi", 16 * GIB, 2 * GIB, 2 * GIB),
            ("90Gi", 72 * GIB, 9 * GIB, 9 * GIB),
        ];
        for (limit, staged, min_free, quarantine) in cases {
            let declared = format!("{SPOOL}={limit}");
            let got = limits(&BufferConfig::default(), Some(&declared));
            assert_eq!(got.staged_bytes_cap, staged, "{limit}");
            assert_eq!(got.min_free_spool_bytes, min_free, "{limit}");
            assert_eq!(got.quarantine_bytes_cap, quarantine, "{limit}");
        }
    }

    /// The deepest declared path holding the spool is the volume, and a limit
    /// declared for another path says nothing about it.
    #[test]
    fn only_the_volume_holding_the_spool_counts() {
        let other = limits(&BufferConfig::default(), Some("/var/spool/dfe/dlq=40Gi"));
        assert_eq!(other.staged_bytes_cap, 8 * GIB);
        let both = limits(
            &BufferConfig::default(),
            Some(&format!("/var/spool/dfe/dlq=40Gi,{SPOOL}=20Gi")),
        );
        assert_eq!(both.staged_bytes_cap, 16 * GIB);
    }

    /// Off Kubernetes nothing declares a limit, so the absolute defaults hold,
    /// and so they do for a value that is not a size.
    #[test]
    fn with_no_declared_limit_the_absolute_defaults_apply() {
        for declared in [
            None,
            Some(""),
            Some("no-equals-sign"),
            Some("/var/spool/dfe/archiver=lots"),
        ] {
            let got = limits(&BufferConfig::default(), declared);
            assert_eq!(
                got,
                SpoolLimits {
                    staged_bytes_cap: 8 * GIB,
                    min_free_spool_bytes: GIB,
                    quarantine_bytes_cap: GIB,
                    intake_bytes_cap: 5 * GIB,
                    intake_min_free_bytes: GIB,
                },
                "{declared:?}"
            );
        }
    }

    /// A key that is set wins over the declared volume and the default, one
    /// key at a time.
    #[test]
    fn a_set_key_overrides_its_own_limit_only() {
        let declared = format!("{SPOOL}=10Gi");
        let buffer = BufferConfig {
            staged_bytes_cap: Some(3 * GIB),
            ..BufferConfig::default()
        };
        let got = limits(&buffer, Some(&declared));
        assert_eq!(got.staged_bytes_cap, 3 * GIB);
        assert_eq!(got.min_free_spool_bytes, GIB);
        assert_eq!(got.quarantine_bytes_cap, GIB);

        let buffer = BufferConfig {
            min_free_spool_bytes: Some(0),
            quarantine_bytes_cap: Some(7),
            ..BufferConfig::default()
        };
        let got = limits(&buffer, None);
        assert_eq!(got.staged_bytes_cap, 8 * GIB);
        assert_eq!(got.min_free_spool_bytes, 0);
        assert_eq!(got.quarantine_bytes_cap, 7);
    }
}
