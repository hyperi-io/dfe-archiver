// Project:   dfe-archiver
// File:      crates/io/src/transport.rs
// Purpose:   One inbound transport surface over the bus and the direct forms
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

//! The archiver's inbound transport, whichever form a deployment runs.
//!
//! `bus` and `direct` are the product's two words for it; the config spells
//! them `kafka` and `grpc`, matching dfe-loader so both sinks read the same.
//! The pipeline holds this enum rather than a concrete adapter, so nothing
//! downstream of `recv` knows which form delivered the records.

use dfe_archiver_core::Result;
use dfe_archiver_core::config::Config;
use dfe_archiver_core::types::{KafkaMessage, KafkaOffset};
use scalo::SelfRegulationGovernor;
use scalo::transport::ack::{DeliveryGuarantee, GuaranteeReason};
use scalo::transport::filter::FilteredDlqEntry;
use scalo::transport::{DeliveryStatus, KafkaToken, SinkConfirmation};
use std::time::Duration;

use crate::grpc::{PushSpool, PushTransportAdapter};
use crate::kafka::TransportAdapter;
use crate::spool::SpoolStats;
use crate::storage::Redelivers;

/// A received block: the passing messages plus any inbound-filter DLQ entries.
///
/// The DLQ entries are surfaced (never silently dropped) so the orchestrator
/// can route them onward. The archiver configures no inbound scalo filters, so
/// `dlq_entries` and `filtered` are empty in practice -- but the no-silent-drop
/// contract is honoured regardless.
#[derive(Default)]
pub struct ReceivedBatch {
    /// Passing messages, each carrying its own commit token.
    pub messages: Vec<KafkaMessage>,
    /// Offsets of records an inbound filter removed, still to be released.
    pub filtered: Vec<KafkaOffset>,
    /// Inbound-filter DLQ entries carried forward from the transport.
    pub dlq_entries: Vec<FilteredDlqEntry>,
    /// Complete the files these records go into now, not at the next roll:
    /// the spool replays nothing more until they are released.
    pub complete_files: bool,
}

impl ReceivedBatch {
    /// Whether the block carries nothing to process, dead-letter or release.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.messages.is_empty() && self.filtered.is_empty() && self.dlq_entries.is_empty()
    }
}

/// The transport records arrive on.
// One transport lives for the whole process, so the larger variant's size is paid once.
#[allow(clippy::large_enum_variant)]
pub enum SourceTransport {
    /// A broker holds records between the previous stage and this one.
    Bus(TransportAdapter),
    /// The scalo Push listener: the previous stage sends point to point.
    Direct(PushTransportAdapter),
}

impl SourceTransport {
    /// Build the transport the config names.
    ///
    /// `governor` is the self-regulation brake: it pauses the Kafka consumer's
    /// partitions, and makes the Push listener shed pushes with `Unavailable`.
    /// `spool` keeps each pushed record on disk until it is released, and is
    /// not used on the bus.
    ///
    /// # Errors
    /// Returns an error when the consumer cannot connect, the listener cannot
    /// bind or the spool cannot be opened.
    pub async fn from_config(
        config: &Config,
        governor: Option<&SelfRegulationGovernor>,
        spool: Option<PushSpool>,
    ) -> Result<Self> {
        if config.is_direct() {
            Ok(Self::Direct(
                PushTransportAdapter::new(&config.grpc, governor, spool).await?,
            ))
        } else {
            Ok(Self::Bus(
                TransportAdapter::new(&config.kafka, governor).await?,
            ))
        }
    }

    /// Receive a batch.
    ///
    /// # Errors
    /// [`dfe_archiver_core::Error::Shutdown`] once the transport is closed and
    /// has nothing left to return, or an error when the receive fails otherwise.
    pub async fn recv(&self, max_messages: usize) -> Result<ReceivedBatch> {
        match self {
            Self::Bus(a) => a.recv(max_messages).await,
            Self::Direct(a) => a.recv(max_messages).await,
        }
    }

    /// Release the records `tokens` names with `status`.
    ///
    /// On the bus this is the offset commit, up to each partition's lowest
    /// offset not yet released. On the direct form it lets the spool drop
    /// them, and does nothing with the spool off.
    ///
    /// # Errors
    /// Returns an error when the broker commit fails.
    pub async fn release(&self, tokens: &[KafkaToken], status: DeliveryStatus) -> Result<()> {
        match self {
            Self::Bus(a) => a.release(tokens, status).await,
            Self::Direct(a) => {
                a.release(tokens, status);
                Ok(())
            }
        }
    }

    /// Whether a release reaches the source, so the caller has to hold each
    /// record's offset until the record is written. False on the direct form
    /// with its spool off and on a Kafka consumer that commits at receipt.
    #[must_use]
    pub fn holds_offsets(&self) -> bool {
        match self {
            Self::Bus(a) => a.holds_offsets(),
            Self::Direct(a) => a.holds_records(),
        }
    }

    /// Which records of the files an earlier process staged the source sends
    /// again, so a file of nothing else can be removed unsent.
    #[must_use]
    pub fn redelivers_staged(&self) -> Redelivers {
        match self {
            Self::Bus(a) if a.holds_offsets() => Redelivers::All,
            Self::Direct(a) if a.has_backlog() => Redelivers::Spooled,
            Self::Bus(_) | Self::Direct(_) => Redelivers::Nothing,
        }
    }

    /// Whether an earlier process left records in the spool, which only a
    /// running archiver can empty.
    #[must_use]
    pub fn has_backlog(&self) -> bool {
        match self {
            Self::Bus(_) => false,
            Self::Direct(a) => a.has_backlog(),
        }
    }

    /// What the spool holds and has done, or `None` without one.
    #[must_use]
    pub fn spool_stats(&self) -> Option<SpoolStats> {
        match self {
            Self::Bus(_) => None,
            Self::Direct(a) => a.spool_stats(),
        }
    }

    /// Records handed out and not yet released: zero unless offsets are held.
    #[must_use]
    pub fn held_records(&self) -> u64 {
        match self {
            Self::Bus(a) => a.held_records(),
            Self::Direct(a) => a.held_records(),
        }
    }

    /// The delivery guarantee of the pipeline from this source into a sink
    /// that confirms as `sink` does.
    #[must_use]
    pub fn guarantee(&self, sink: SinkConfirmation) -> (DeliveryGuarantee, GuaranteeReason) {
        match self {
            Self::Bus(a) => a.guarantee(sink),
            Self::Direct(a) => a.guarantee(),
        }
    }

    /// Whether the transport is serving.
    #[must_use]
    pub fn is_healthy(&self) -> bool {
        match self {
            Self::Bus(a) => a.is_healthy(),
            Self::Direct(a) => a.is_healthy(),
        }
    }

    /// Records past this pod's read position, or `None` on the direct form: a
    /// push source keeps no backlog this pod can read, so the KEDA composite
    /// falls back to its other components rather than reading a false zero.
    #[must_use]
    pub fn position_lag(&self) -> Option<i64> {
        match self {
            Self::Bus(a) => Some(a.position_lag()),
            Self::Direct(_) => None,
        }
    }

    /// Stop the transport. The Push listener stops accepting and keeps what it
    /// already answered for [`recv`](Self::recv). The Kafka consumer stops
    /// fetching and can still commit.
    ///
    /// # Errors
    /// Returns an error when the underlying close fails.
    pub async fn close(&self) -> Result<()> {
        match self {
            Self::Bus(a) => a.close().await,
            Self::Direct(a) => a.close().await,
        }
    }

    /// Pop what was released and close the spool, once nothing more will be
    /// released, giving up after `limit`. Does nothing on the bus.
    pub async fn finish(&self, limit: Duration) {
        if let Self::Direct(a) = self {
            a.finish(limit).await;
        }
    }
}
