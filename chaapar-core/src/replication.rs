/* replication.rs
 *
 * Author: M.R.Siavash Katebzadeh <mr@katebzadeh.xyz>
 * Keywords: Rust
 * Version: 0.0.1
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

use crate::semantics::{
    shard_for_key, ClientRequestId, CommitCertificate, CommittedOperation, ConfigurationEpoch,
    OperationDigest, ReadFence, RecoveryFrontier, RetentionAck,
};
use crate::transport::Transport;
use crate::types::{Key, NodeId, Value};
use crate::{
    ChaaparError, LocalFault, MaterializationProgress, PersistenceOutcome, RecoveryCut,
    RecoverySession, RecoverySessionId, RecoverySourceGrant, RecoveryToken, RecoveryValidation,
    ServiceToken,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiPaxosAcceptedEntry<const K: usize, const V: usize> {
    pub slot: u64,
    pub ballot: u64,
    pub request: Option<ClientRequestId>,
    #[serde(with = "crate::types::serde_byte_array")]
    pub key: Key<K>,
    #[serde(with = "crate::types::serde_byte_array")]
    pub value: Value<V>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CraqStateEntry<const K: usize, const V: usize> {
    #[serde(with = "crate::types::serde_byte_array")]
    pub key: Key<K>,
    pub version: u64,
    pub request_id: Option<u64>,
    pub request: Option<ClientRequestId>,
    pub operation: Option<CommittedOperation<K, V>>,
    #[serde(with = "crate::types::serde_byte_array")]
    pub value: Value<V>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiPaxosStateEntry<const K: usize, const V: usize> {
    pub slot: u64,
    pub ballot: u64,
    pub request: Option<ClientRequestId>,
    #[serde(with = "crate::types::serde_byte_array")]
    pub key: Key<K>,
    #[serde(with = "crate::types::serde_byte_array")]
    pub value: Value<V>,
    pub committed: Option<CommittedOperation<K, V>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ZabStateEntry<const K: usize, const V: usize> {
    pub zxid: u64,
    pub request: ClientRequestId,
    #[serde(with = "crate::types::serde_byte_array")]
    pub key: Key<K>,
    #[serde(with = "crate::types::serde_byte_array")]
    pub value: Value<V>,
    pub committed: bool,
    pub operation: Option<CommittedOperation<K, V>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HermesStateEntry<const K: usize, const V: usize> {
    pub operation: CommittedOperation<K, V>,
    pub timestamp: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConsensusMessage<const K: usize, const V: usize> {
    Heartbeat {
        from: NodeId,
        term: u64,
    },
    RequestVote {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    RequestVoteResponse {
        term: u64,
        vote_granted: bool,
        from: NodeId,
    },
    AppendEntries {
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<RaftEntry>,
        leader_commit: u64,
        read_id: u64,
    },
    AppendEntriesResponse {
        term: u64,
        success: bool,
        match_index: u64,
        from: NodeId,
        read_id: u64,
    },
    // Hermes-style per-key invalidation messages
    HermesInvalidate {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        version: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    HermesInvalidateAck {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        version: u64,
        from: NodeId,
    },
    HermesFinalize {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        version: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    // CRAQ (Chain Replication with Apportioned Queries)
    CraqWrite {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        version: u64,
        request_id: u64,
        from: NodeId,
    },
    CraqCommit {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        version: u64,
        request_id: u64,
        from: NodeId,
    },
    CraqRead {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        request_id: u64,
        from: NodeId,
    },
    CraqReadResp {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        version: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        request_id: u64,
        from: NodeId,
    },
    // ZAB (ZooKeeper Atomic Broadcast)
    ZabPropose {
        zxid: u64,
        request_id: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    ZabAck {
        zxid: u64,
        request_id: u64,
        from: NodeId,
    },
    ZabCommit {
        zxid: u64,
        request_id: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    // MultiPaxos (leader-based, multi-slot Paxos)
    MultiPaxosAccept {
        ballot: u64,
        slot: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    MultiPaxosAccepted {
        ballot: u64,
        slot: u64,
        from: NodeId,
    },
    MultiPaxosCommit {
        slot: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    // Overlay/membership management (Vertical Paxos)
    OverlayUpdate(crate::net::OverlayState),
    Configuration(crate::configuration::ConfigurationMessage),
    RetainCommitted {
        operation: CommittedOperation<K, V>,
        digest: OperationDigest,
    },
    Retained {
        acknowledgment: RetentionAck,
    },
    CraqCommitAck {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        version: u64,
        request_id: u64,
        from: NodeId,
    },
    HermesInvalidateOrdered {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        epoch: ConfigurationEpoch,
        timestamp: u64,
        request_id: u64,
        client_id: u64,
        version: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    HermesInvalidateAckOrdered {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        epoch: ConfigurationEpoch,
        timestamp: u64,
        request_id: u64,
        client_id: u64,
        version: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    HermesFinalizeOrdered {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        epoch: ConfigurationEpoch,
        timestamp: u64,
        request_id: u64,
        client_id: u64,
        version: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    CraqStateTransfer {
        entries: Vec<CraqStateEntry<K, V>>,
        from: NodeId,
    },
    CraqStateTransferRequest {
        from: NodeId,
    },
    CraqWriteOrdered {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        version: u64,
        request_id: u64,
        request: ClientRequestId,
        from: NodeId,
    },
    CraqCommitOrdered {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        version: u64,
        request_id: u64,
        request: ClientRequestId,
        from: NodeId,
    },
    CraqCommitAckOrdered {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        version: u64,
        request_id: u64,
        request: ClientRequestId,
        from: NodeId,
    },
    CraqDurableAck {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        version: u64,
        request_id: u64,
        from: NodeId,
    },
    ZabDiscover {
        last_zxid: u64,
        from: NodeId,
    },
    ZabSync {
        zxid: u64,
        request_id: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    ZabProposeOrdered {
        zxid: u64,
        request: ClientRequestId,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    ZabAckOrdered {
        zxid: u64,
        request: ClientRequestId,
        from: NodeId,
    },
    ZabCommitOrdered {
        zxid: u64,
        request: ClientRequestId,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    ZabSyncState {
        epoch: ConfigurationEpoch,
        zxid: u64,
        request: ClientRequestId,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        committed: bool,
        from: NodeId,
    },
    ZabRead {
        read_id: u64,
        zxid: u64,
        from: NodeId,
    },
    ZabReadAck {
        read_id: u64,
        zxid: u64,
        from: NodeId,
    },
    MultiPaxosPrepare {
        ballot: u64,
        from: NodeId,
    },
    MultiPaxosPromise {
        ballot: u64,
        accepted: Vec<MultiPaxosAcceptedEntry<K, V>>,
        from: NodeId,
    },
    MultiPaxosAcceptOrdered {
        ballot: u64,
        slot: u64,
        request: Option<ClientRequestId>,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    MultiPaxosAcceptedOrdered {
        ballot: u64,
        slot: u64,
        from: NodeId,
    },
    MultiPaxosCommitOrdered {
        slot: u64,
        request: Option<ClientRequestId>,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    MultiPaxosCommitAckOrdered {
        slot: u64,
        request: Option<ClientRequestId>,
        from: NodeId,
    },
    MultiPaxosRecoveryRequest {
        from: NodeId,
    },
    MultiPaxosRecoveryState {
        entries: Vec<MultiPaxosStateEntry<K, V>>,
        from: NodeId,
    },
    ZabRecoveryComplete {
        last_zxid: u64,
        from: NodeId,
    },
    ZabResolve {
        zxid: u64,
        request: ClientRequestId,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        committed: bool,
        from: NodeId,
    },
    ZabCommitAckOrdered {
        zxid: u64,
        request: ClientRequestId,
        from: NodeId,
    },
    HermesFinalizeAckOrdered {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        epoch: ConfigurationEpoch,
        timestamp: u64,
        request_id: u64,
        client_id: u64,
        version: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    HermesAbortOrdered {
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        epoch: ConfigurationEpoch,
        timestamp: u64,
        request_id: u64,
        client_id: u64,
        version: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
        from: NodeId,
    },
    ZabStateTransfer {
        entries: Vec<ZabStateEntry<K, V>>,
        from: NodeId,
    },
    HermesStateTransferRequest {
        from: NodeId,
    },
    HermesStateTransfer {
        entries: Vec<HermesStateEntry<K, V>>,
        from: NodeId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsensusEnvelope<const K: usize, const V: usize> {
    pub epoch: ConfigurationEpoch,
    pub message: ConsensusMessage<K, V>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryEnvelope {
    pub target: NodeId,
    pub epoch: ConfigurationEpoch,
    pub token: RecoveryToken,
    pub grant: RecoverySourceGrant,
    pub message: RecoveryMessage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ProtocolKind {
    Raft,
    MultiPaxos,
    Zab,
    Craq,
    Hermes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RecoveryArtifact {
    Checkpoint,
    HostProgress,
    CommittedSuffix,
    ProtocolSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtocolSnapshot {
    pub protocol: ProtocolKind,
    pub bytes: Vec<u8>,
    pub digest: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryChunk {
    pub session_id: RecoverySessionId,
    pub target_epoch: ConfigurationEpoch,
    pub source: NodeId,
    pub artifact: RecoveryArtifact,
    pub chunk_index: u32,
    pub bytes: Vec<u8>,
    pub checksum: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryBundleManifest {
    pub session: RecoverySession,
    pub cut: RecoveryCut,
    pub checkpoint_digest: u32,
    pub checkpoint_len: u64,
    pub host_progress_digest: u32,
    pub host_progress_len: u64,
    pub suffix_digest: u32,
    pub suffix_len: u64,
    pub protocol_snapshot_digest: u32,
    pub protocol_snapshot_len: u64,
    pub chunk_counts: BTreeMap<RecoveryArtifact, u32>,
    pub sources: BTreeMap<RecoveryArtifact, NodeId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecoveryMessage {
    Manifest(RecoveryBundleManifest),
    RequestChunk {
        session_id: RecoverySessionId,
        target_epoch: ConfigurationEpoch,
        artifact: RecoveryArtifact,
        chunk_index: u32,
    },
    Chunk(RecoveryChunk),
    Protocol {
        session_id: RecoverySessionId,
        target_epoch: ConfigurationEpoch,
        recovery_only: bool,
        payload: Vec<u8>,
    },
    Acknowledged {
        session_id: RecoverySessionId,
        target_epoch: ConfigurationEpoch,
        artifact: RecoveryArtifact,
        digest: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedWrite<const K: usize, const V: usize> {
    pub operation: CommittedOperation<K, V>,
    pub certificate: CommitCertificate,
}

#[derive(Debug, thiserror::Error)]
pub enum ProtocolError {
    #[error("protocol error: {0}")]
    Message(String),
    #[error("protocol epoch transition from {old:?} to {new:?} was rejected")]
    EpochTransition {
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    },
    #[error("persistence failed ({outcome:?}): {message}")]
    PersistenceOutcome {
        outcome: PersistenceOutcome,
        message: String,
    },
    #[error("local recovery fault: {0}")]
    LocalFault(LocalFault),
    #[error("recovery is pending: {0}")]
    RecoveryPending(String),
}

impl From<ChaaparError> for ProtocolError {
    fn from(error: ChaaparError) -> Self {
        match error {
            ChaaparError::PersistenceOutcome { outcome, message } => {
                Self::PersistenceOutcome { outcome, message }
            }
            error => Self::Message(error.to_string()),
        }
    }
}

impl From<ProtocolError> for ChaaparError {
    fn from(error: ProtocolError) -> Self {
        match error {
            ProtocolError::PersistenceOutcome { outcome, message } => {
                Self::PersistenceOutcome { outcome, message }
            }
            ProtocolError::LocalFault(fault) => Self::ConsensusFailure(fault.to_string()),
            error => Self::ConsensusFailure(error.to_string()),
        }
    }
}

#[async_trait]
pub trait ProtocolAdapter<const K: usize, const V: usize>: Send + Sync {
    fn export_snapshot(
        &self,
        _token: RecoveryToken,
        _cut: &RecoveryCut,
    ) -> Result<ProtocolSnapshot, ProtocolError> {
        Err(ProtocolError::Message(
            "recovery snapshot export is not implemented".into(),
        ))
    }

    fn install_snapshot(
        &self,
        _token: RecoveryToken,
        _snapshot: &ProtocolSnapshot,
    ) -> Result<(), ProtocolError> {
        Err(ProtocolError::Message(
            "recovery snapshot installation is not implemented".into(),
        ))
    }

    async fn repair_state(
        &self,
        _token: RecoveryToken,
        _session: &RecoverySession,
        _active_members: &BTreeSet<NodeId>,
    ) -> Result<(), ProtocolError> {
        Err(ProtocolError::Message(
            "recovery state repair is not implemented".into(),
        ))
    }

    async fn repair_state_with_context(
        &self,
        token: RecoveryToken,
        session: &RecoverySession,
        active_members: &BTreeSet<NodeId>,
        _context: &ReplicationContext<K, V>,
    ) -> Result<(), ProtocolError> {
        self.repair_state(token, session, active_members).await
    }

    fn validate_state(
        &self,
        _token: RecoveryToken,
        _target: &[RecoveryFrontier],
    ) -> Result<Vec<u8>, ProtocolError> {
        Err(ProtocolError::Message(
            "recovery state validation is not implemented".into(),
        ))
    }

    fn activate_recovered_epoch(
        &self,
        _token: RecoveryToken,
        _epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        Err(ProtocolError::Message(
            "recovered epoch activation is not implemented".into(),
        ))
    }

    fn supports_remote_retention(&self) -> bool {
        false
    }

    fn uses_exact_recovery_targets(&self) -> bool {
        false
    }

    fn configure_recovery_targets(
        &self,
        _target: &[MaterializationProgress],
    ) -> Result<(), ProtocolError> {
        Ok(())
    }

    async fn recover(&self, ctx: &ReplicationContext<K, V>) -> Result<(), ProtocolError> {
        self.repair_inflight_operations(ctx.epoch)
    }

    async fn commit_write(
        &self,
        ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError>;

    async fn read_fence(
        &self,
        ctx: &ReplicationContext<K, V>,
        key: Key<K>,
    ) -> Result<ReadFence, ProtocolError>;

    async fn on_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError>;

    async fn on_configuration_change(
        &self,
        old: ConfigurationEpoch,
        configuration: &crate::configuration::Configuration,
    ) -> Result<(), ProtocolError> {
        self.on_epoch_change(old, configuration.epoch).await
    }

    /// Restore adapter state after a committed epoch publication cannot finish.
    /// Stateful adapters must implement this as the inverse of `on_epoch_change`.
    async fn rollback_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError>;

    async fn validate_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if new <= old {
            return Err(ProtocolError::EpochTransition { old, new });
        }
        Ok(())
    }

    async fn validate_configuration_change(
        &self,
        old: ConfigurationEpoch,
        configuration: &crate::configuration::Configuration,
    ) -> Result<(), ProtocolError> {
        self.validate_epoch_change(old, configuration.epoch).await
    }

    fn recovery_target(&self, _epoch: ConfigurationEpoch) -> Result<u64, ProtocolError> {
        Ok(0)
    }

    fn recovery_targets(
        &self,
        epoch: ConfigurationEpoch,
    ) -> Result<Vec<MaterializationProgress>, ProtocolError> {
        let target = self.recovery_target(epoch)?;
        Ok((target > 0)
            .then_some(MaterializationProgress::new(epoch, 0, target))
            .into_iter()
            .collect())
    }

    fn repair_inflight_operations(&self, _epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        Err(ProtocolError::Message(
            "legacy recovery repair is not implemented".into(),
        ))
    }

    fn validate_recovered_state(&self, _epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        Err(ProtocolError::Message(
            "legacy recovery validation is not implemented".into(),
        ))
    }

    fn validate_recovered_state_for_target(
        &self,
        epoch: ConfigurationEpoch,
        _target: &[MaterializationProgress],
    ) -> Result<(), ProtocolError> {
        self.validate_recovered_state(epoch)
    }

    fn recovery_validation(
        &self,
        _epoch: ConfigurationEpoch,
        _target: &[MaterializationProgress],
    ) -> Result<RecoveryValidation, ProtocolError> {
        Err(ProtocolError::Message(
            "legacy recovery validation requires explicit adapter behavior".into(),
        ))
    }
}

#[async_trait]
impl<T, const K: usize, const V: usize> ProtocolAdapter<K, V> for std::sync::Arc<T>
where
    T: ProtocolAdapter<K, V> + ?Sized,
{
    fn export_snapshot(
        &self,
        token: RecoveryToken,
        cut: &RecoveryCut,
    ) -> Result<ProtocolSnapshot, ProtocolError> {
        self.as_ref().export_snapshot(token, cut)
    }

    fn install_snapshot(
        &self,
        token: RecoveryToken,
        snapshot: &ProtocolSnapshot,
    ) -> Result<(), ProtocolError> {
        self.as_ref().install_snapshot(token, snapshot)
    }

    async fn repair_state(
        &self,
        token: RecoveryToken,
        session: &RecoverySession,
        active_members: &BTreeSet<NodeId>,
    ) -> Result<(), ProtocolError> {
        self.as_ref()
            .repair_state(token, session, active_members)
            .await
    }

    async fn repair_state_with_context(
        &self,
        token: RecoveryToken,
        session: &RecoverySession,
        active_members: &BTreeSet<NodeId>,
        context: &ReplicationContext<K, V>,
    ) -> Result<(), ProtocolError> {
        self.as_ref()
            .repair_state_with_context(token, session, active_members, context)
            .await
    }

    fn validate_state(
        &self,
        token: RecoveryToken,
        target: &[RecoveryFrontier],
    ) -> Result<Vec<u8>, ProtocolError> {
        self.as_ref().validate_state(token, target)
    }

    fn activate_recovered_epoch(
        &self,
        token: RecoveryToken,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        self.as_ref().activate_recovered_epoch(token, epoch)
    }

    fn supports_remote_retention(&self) -> bool {
        self.as_ref().supports_remote_retention()
    }

    fn uses_exact_recovery_targets(&self) -> bool {
        self.as_ref().uses_exact_recovery_targets()
    }

    fn configure_recovery_targets(
        &self,
        target: &[MaterializationProgress],
    ) -> Result<(), ProtocolError> {
        self.as_ref().configure_recovery_targets(target)
    }

    async fn recover(&self, ctx: &ReplicationContext<K, V>) -> Result<(), ProtocolError> {
        self.as_ref().recover(ctx).await
    }

    async fn commit_write(
        &self,
        ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        self.as_ref().commit_write(ctx, request, key, value).await
    }

    async fn read_fence(
        &self,
        ctx: &ReplicationContext<K, V>,
        key: Key<K>,
    ) -> Result<ReadFence, ProtocolError> {
        self.as_ref().read_fence(ctx, key).await
    }

    async fn on_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        self.as_ref().on_epoch_change(old, new).await
    }

    async fn on_configuration_change(
        &self,
        old: ConfigurationEpoch,
        configuration: &crate::configuration::Configuration,
    ) -> Result<(), ProtocolError> {
        self.as_ref()
            .on_configuration_change(old, configuration)
            .await
    }

    async fn rollback_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        self.as_ref().rollback_epoch_change(old, new).await
    }

    async fn validate_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        self.as_ref().validate_epoch_change(old, new).await
    }

    async fn validate_configuration_change(
        &self,
        old: ConfigurationEpoch,
        configuration: &crate::configuration::Configuration,
    ) -> Result<(), ProtocolError> {
        self.as_ref()
            .validate_configuration_change(old, configuration)
            .await
    }

    fn recovery_target(&self, epoch: ConfigurationEpoch) -> Result<u64, ProtocolError> {
        self.as_ref().recovery_target(epoch)
    }

    fn recovery_targets(
        &self,
        epoch: ConfigurationEpoch,
    ) -> Result<Vec<MaterializationProgress>, ProtocolError> {
        self.as_ref().recovery_targets(epoch)
    }

    fn repair_inflight_operations(&self, epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        self.as_ref().repair_inflight_operations(epoch)
    }

    fn validate_recovered_state(&self, epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        self.as_ref().validate_recovered_state(epoch)
    }

    fn validate_recovered_state_for_target(
        &self,
        epoch: ConfigurationEpoch,
        target: &[MaterializationProgress],
    ) -> Result<(), ProtocolError> {
        self.as_ref()
            .validate_recovered_state_for_target(epoch, target)
    }

    fn recovery_validation(
        &self,
        epoch: ConfigurationEpoch,
        target: &[MaterializationProgress],
    ) -> Result<RecoveryValidation, ProtocolError> {
        self.as_ref().recovery_validation(epoch, target)
    }
}

impl<const K: usize, const V: usize> ConsensusEnvelope<K, V> {
    pub fn is_current(&self, active: ConfigurationEpoch) -> bool {
        self.epoch == active
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftEntry {
    pub term: u64,
    pub data: Vec<u8>,
}

#[async_trait]
pub trait ReplicationProtocol<const K: usize, const V: usize>: Send + Sync {
    async fn on_message(
        &self,
        msg: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError>;
    async fn on_message_with_token(
        &self,
        msg: ConsensusMessage<K, V>,
        token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError>;
    async fn handle_operation(
        &self,
        token: ServiceToken,
        msg: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.on_message_with_token(msg, token).await
    }
    async fn handle_recovery(
        &self,
        _token: RecoveryToken,
        _msg: RecoveryMessage,
    ) -> Result<Vec<RecoveryMessage>, ChaaparError> {
        Err(ChaaparError::ConsensusFailure(
            "recovery handler is required".into(),
        ))
    }
    async fn propose_put_ctx(
        &self,
        ctx: &ReplicationContext<K, V>,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<(), ChaaparError> {
        let _ = (ctx, key, value);
        Ok(())
    }
    async fn propose_get_ctx(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
    ) -> Result<(), ChaaparError> {
        Ok(())
    }
}

#[derive(Clone)]
pub struct ReplicationContext<const K: usize, const V: usize> {
    pub node_id: NodeId,
    pub epoch: ConfigurationEpoch,
    pub shard_count: usize,
    pub transport: std::sync::Arc<dyn Transport<K, V> + Send + Sync>,
    pub overlay: std::sync::Arc<crate::net::DigraphOverlay>,
}

impl<const K: usize, const V: usize> ReplicationContext<K, V> {
    pub fn shard_for(&self, key: &Key<K>) -> u32 {
        shard_for_key(key, self.shard_count)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CommittedWrite, ConsensusMessage, ProtocolAdapter, ProtocolError, RaftEntry,
        ReplicationContext, ReplicationProtocol,
    };
    use crate::net::{DigraphOverlay, OverlayState};
    use crate::transport::{Transport, TransportError};
    use crate::types::NodeId;
    use crate::{ConfigurationEpoch, ServiceToken};
    use async_trait::async_trait;
    use std::collections::HashMap;
    use std::sync::Arc;

    struct NoopTransport;

    use crate::params::{KEY_SIZE, VALUE_SIZE};

    const K: usize = KEY_SIZE;
    const V: usize = VALUE_SIZE;

    #[async_trait]
    impl Transport<K, V> for NoopTransport {
        async fn send(
            &self,
            _target: NodeId,
            _msg: crate::types::Message<K, V>,
        ) -> Result<(), TransportError> {
            Ok(())
        }

        async fn recv(&self) -> Result<crate::types::Message<K, V>, TransportError> {
            Err(TransportError::Network("no messages".to_string()))
        }
    }

    struct NoopProtocol;

    struct NoopAdapter;

    #[async_trait]
    impl ReplicationProtocol<K, V> for NoopProtocol {
        async fn on_message(
            &self,
            _msg: ConsensusMessage<K, V>,
        ) -> Result<Vec<ConsensusMessage<K, V>>, crate::ChaaparError> {
            Ok(Vec::new())
        }

        async fn on_message_with_token(
            &self,
            msg: ConsensusMessage<K, V>,
            _token: ServiceToken,
        ) -> Result<Vec<ConsensusMessage<K, V>>, crate::ChaaparError> {
            self.on_message(msg).await
        }
    }

    #[async_trait]
    impl ProtocolAdapter<K, V> for NoopAdapter {
        async fn commit_write(
            &self,
            _ctx: &ReplicationContext<K, V>,
            _request: crate::ClientRequestId,
            _key: crate::Key<K>,
            _value: crate::Value<V>,
        ) -> Result<CommittedWrite<K, V>, ProtocolError> {
            Err(ProtocolError::Message("unused".into()))
        }

        async fn read_fence(
            &self,
            _ctx: &ReplicationContext<K, V>,
            _key: crate::Key<K>,
        ) -> Result<crate::ReadFence, ProtocolError> {
            Err(ProtocolError::Message("unused".into()))
        }

        async fn on_epoch_change(
            &self,
            _old: crate::ConfigurationEpoch,
            _new: crate::ConfigurationEpoch,
        ) -> Result<(), ProtocolError> {
            Ok(())
        }

        async fn rollback_epoch_change(
            &self,
            _old: crate::ConfigurationEpoch,
            _new: crate::ConfigurationEpoch,
        ) -> Result<(), ProtocolError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn legacy_recovery_defaults_never_claim_success() {
        let ctx = ReplicationContext::<K, V> {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport: Arc::new(NoopTransport),
            overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
        };
        let adapter = NoopAdapter;

        assert!(adapter.recover(&ctx).await.is_err());
        assert!(adapter
            .repair_inflight_operations(ConfigurationEpoch::ZERO)
            .is_err());
        assert!(adapter
            .validate_recovered_state(ConfigurationEpoch::ZERO)
            .is_err());
        assert!(adapter
            .recovery_validation(ConfigurationEpoch::ZERO, &[])
            .is_err());
    }

    #[tokio::test]
    async fn default_propose_methods_are_noops() {
        let ctx = ReplicationContext::<K, V> {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport: Arc::new(NoopTransport),
            overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
        };
        let proto = NoopProtocol;
        proto
            .propose_put_ctx(&ctx, [0u8; K], [0u8; V])
            .await
            .expect("propose_put_ctx");
        proto
            .propose_get_ctx(&ctx, [0u8; K])
            .await
            .expect("propose_get_ctx");
    }

    #[test]
    fn consensus_message_bincode_roundtrip() {
        let msg: ConsensusMessage<K, V> = ConsensusMessage::AppendEntries {
            term: 2,
            leader_id: 1,
            prev_log_index: 9,
            prev_log_term: 1,
            entries: vec![
                RaftEntry {
                    term: 2,
                    data: b"a".to_vec(),
                },
                RaftEntry {
                    term: 2,
                    data: b"b".to_vec(),
                },
            ],
            leader_commit: 7,
            read_id: 0,
        };
        let buf = bincode::serialize(&msg).expect("serialize consensus message");
        let decoded: ConsensusMessage<K, V> =
            bincode::deserialize(&buf).expect("deserialize consensus message");
        match decoded {
            ConsensusMessage::AppendEntries {
                term,
                leader_id,
                leader_commit,
                ..
            } => {
                assert_eq!(term, 2);
                assert_eq!(leader_id, 1);
                assert_eq!(leader_commit, 7);
            }
            other => panic!("unexpected message: {other:?}"),
        }

        let mut edges = HashMap::new();
        edges.insert(1, vec![2, 3]);
        let overlay = OverlayState(edges);
        let msg: ConsensusMessage<K, V> = ConsensusMessage::OverlayUpdate(overlay.clone());
        let buf = bincode::serialize(&msg).expect("serialize overlay update");
        let decoded: ConsensusMessage<K, V> =
            bincode::deserialize(&buf).expect("deserialize overlay update");
        match decoded {
            ConsensusMessage::OverlayUpdate(state) => assert_eq!(state.0, overlay.0),
            other => panic!("unexpected message: {other:?}"),
        }
    }
}

/* replication.rs ends here */
