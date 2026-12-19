// Copyright (C) 2025 M.R. Siavash Katebzadeh <mr@katebzadeh.xyz>
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

use crate::replication::RecoveryArtifact;
use crate::semantics::{ConfigurationEpoch, RecoveryFrontier};
use crate::types::NodeId;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicaLifecycle {
    Bootstrapping,
    Serving,
    Fenced,
    SelectingSources,
    Transferring,
    InstallingCheckpoint,
    InstallingProtocolSnapshot,
    RepairingProtocolState,
    RebuildingCache,
    Validating,
    Faulted,
}

impl ReplicaLifecycle {
    #[allow(non_upper_case_globals)]
    pub const Recovering: Self = Self::SelectingSources;

    pub const fn is_serving(self) -> bool {
        matches!(self, Self::Serving)
    }

    pub const fn is_recovery(self) -> bool {
        matches!(
            self,
            Self::Bootstrapping
                | Self::SelectingSources
                | Self::Transferring
                | Self::InstallingCheckpoint
                | Self::InstallingProtocolSnapshot
                | Self::RepairingProtocolState
                | Self::RebuildingCache
                | Self::Validating
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PersistenceOutcome {
    NotWritten,
    Durable,
    Indeterminate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ServiceToken {
    pub epoch: ConfigurationEpoch,
    pub lease_generation: u64,
}

impl ServiceToken {
    pub const fn new(epoch: ConfigurationEpoch, lease_generation: u64) -> Self {
        Self {
            epoch,
            lease_generation,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RecoverySessionId(pub u128);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryToken {
    pub session_id: RecoverySessionId,
    pub epoch: ConfigurationEpoch,
    pub lease_generation: u64,
}

impl RecoveryToken {
    pub const fn new(
        session_id: RecoverySessionId,
        epoch: ConfigurationEpoch,
        lease_generation: u64,
    ) -> Self {
        Self {
            session_id,
            epoch,
            lease_generation,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoverySourceGrant {
    pub session_id: RecoverySessionId,
    pub target: NodeId,
    pub source: NodeId,
    pub epoch: ConfigurationEpoch,
    pub lease_generation: u64,
    pub source_lease_generation: u64,
    pub configuration_digest: u32,
    pub selected_sources: BTreeSet<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoverySession {
    pub session_id: RecoverySessionId,
    pub target_epoch: ConfigurationEpoch,
    pub target_configuration_digest: u32,
    pub recovering_replica: NodeId,
    pub selected_sources: BTreeSet<NodeId>,
    pub per_shard_targets: Vec<RecoveryFrontier>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryCut {
    pub frontiers: Vec<RecoveryFrontier>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryProof {
    pub session_id: RecoverySessionId,
    pub configuration_digest: u32,
    pub checkpoint_digest: u32,
    pub recovery_cut_digest: u32,
    pub per_shard_installed_frontiers: Vec<RecoveryFrontier>,
    pub committed_suffix_digest: u32,
    pub protocol_snapshot_digest: u32,
    pub protocol_validation_certificate: Vec<u8>,
    pub cache_rebuild_digest: u32,
    pub recovery_pins_held: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveRecovery {
    pub session: RecoverySession,
    pub phase: ReplicaLifecycle,
    pub verified_chunks: BTreeMap<RecoveryArtifact, BTreeSet<u32>>,
    pub verified_chunk_bytes: BTreeMap<RecoveryArtifact, BTreeMap<u32, Vec<u8>>>,
    pub verified_chunk_checksums: BTreeMap<RecoveryArtifact, BTreeMap<u32, u32>>,
    pub cache_rebuild_bytes: Option<Vec<u8>>,
    pub cache_rebuild_checksum: Option<u32>,
    pub installed_frontiers: Option<Vec<RecoveryFrontier>>,
    pub validation_certificate: Option<Vec<u8>>,
    pub recovery_pins_held: bool,
    pub evidence_producer_attested: bool,
    pub proof: Option<RecoveryProof>,
    pub source_cursors: BTreeMap<RecoveryArtifact, usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FaultObservation {
    HeartbeatTimeout,
    TransportTimeout,
    TransportFailure(String),
    Unreachable,
}

impl FaultObservation {
    pub const fn heartbeat_timeout() -> Self {
        Self::HeartbeatTimeout
    }

    pub const fn transport_timeout() -> Self {
        Self::TransportTimeout
    }

    pub fn transport_failure(message: impl Into<String>) -> Self {
        Self::TransportFailure(message.into())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LocalFault {
    Persistence(PersistenceOutcome),
    Decode(String),
    Apply(String),
    Transport(String),
    Recovery(String),
    Other(String),
}

impl LocalFault {
    pub fn persistence(outcome: PersistenceOutcome) -> Self {
        Self::Persistence(outcome)
    }

    pub fn decode(message: impl Into<String>) -> Self {
        Self::Decode(message.into())
    }

    pub fn apply(message: impl Into<String>) -> Self {
        Self::Apply(message.into())
    }
}

impl fmt::Display for LocalFault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Persistence(outcome) => write!(formatter, "persistence outcome: {outcome:?}"),
            Self::Decode(message)
            | Self::Apply(message)
            | Self::Transport(message)
            | Self::Recovery(message)
            | Self::Other(message) => formatter.write_str(message),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryValidation {
    pub checkpoint_installed: bool,
    pub target_suffix_complete: bool,
    pub cache_rebuilt: bool,
    pub adapter_validated: bool,
    pub recovery_pins_held: bool,
}

impl RecoveryValidation {
    pub const fn new(
        checkpoint_installed: bool,
        target_suffix_complete: bool,
        cache_rebuilt: bool,
        adapter_validated: bool,
        recovery_pins_held: bool,
    ) -> Self {
        Self {
            checkpoint_installed,
            target_suffix_complete,
            cache_rebuilt,
            adapter_validated,
            recovery_pins_held,
        }
    }

    pub const fn adapter_only() -> Self {
        Self::new(false, false, false, true, false)
    }

    pub const fn is_complete(&self) -> bool {
        self.checkpoint_installed
            && self.target_suffix_complete
            && self.cache_rebuilt
            && self.adapter_validated
            && self.recovery_pins_held
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error, Serialize, Deserialize)]
pub enum FaultError {
    #[error("replica is unavailable")]
    Unavailable,
    #[error("replica is fenced")]
    Fenced,
    #[error("replica is faulted: {0}")]
    Faulted(String),
    #[error("service token is stale")]
    StaleToken,
    #[error("configuration epoch transition is in progress")]
    Transitioning,
    #[error("service token epoch {expected:?} does not match active epoch {active:?}")]
    StaleEpoch {
        expected: ConfigurationEpoch,
        active: ConfigurationEpoch,
    },
    #[error("replica lease has expired")]
    LeaseExpired,
    #[error("replica is not serving: {0:?}")]
    NotServing(ReplicaLifecycle),
    #[error("configuration activation failed: {0}")]
    Configuration(String),
    #[error("recovery admission failed: {0}")]
    Recovery(String),
    #[error("recovery session is stale")]
    StaleRecoverySession,
    #[error("recovery proof is incomplete")]
    IncompleteRecovery,
    #[error("recovery is pending: {0}")]
    RecoveryPending(String),
    #[error("local fault: {0}")]
    Local(String),
    #[error("persistence failed ({outcome:?}): {message}")]
    PersistenceOutcome {
        outcome: PersistenceOutcome,
        message: String,
    },
}

impl FaultError {
    pub const fn is_unavailable(&self) -> bool {
        matches!(
            self,
            Self::Unavailable
                | Self::Fenced
                | Self::Faulted(_)
                | Self::StaleToken
                | Self::Transitioning
                | Self::StaleEpoch { .. }
                | Self::LeaseExpired
                | Self::NotServing(_)
        )
    }

    pub const fn for_lifecycle(lifecycle: ReplicaLifecycle) -> Self {
        match lifecycle {
            ReplicaLifecycle::Fenced => Self::Fenced,
            ReplicaLifecycle::Faulted => Self::Unavailable,
            lifecycle => Self::NotServing(lifecycle),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub replica: NodeId,
    pub epoch: ConfigurationEpoch,
    pub generation: u64,
    pub expired: bool,
}
