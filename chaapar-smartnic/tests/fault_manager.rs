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

use async_trait::async_trait;
use chaapar_core::checkpoint::{checksum, CheckpointManifest};
use chaapar_core::configuration::Configuration;
use chaapar_core::fault::{
    FaultError, FaultObservation, LocalFault, RecoveryValidation, ReplicaLifecycle,
};
use chaapar_core::net::DigraphOverlay;
use chaapar_core::replication::{
    CommittedWrite, ProtocolAdapter, ProtocolError, ProtocolKind, ProtocolSnapshot,
    ReplicationContext,
};
use chaapar_core::transport::{Transport, TransportError};
use chaapar_core::{
    ClientRequestId, CommitId, ConfigurationEpoch, Key, MaterializationProgress, Message, NodeId,
    ReadFence, RecoveryChunk, RecoveryCut, RecoveryFrontier, RecoveryProof, RecoverySequence,
    RecoverySession, RecoverySessionId, RecoveryToken, ServiceToken, Value, VersionedValue,
};
use chaapar_smartnic::cache::{VersionedCache, VersionedCacheHandle};
use chaapar_smartnic::fault_manager::FaultManager;
use chaapar_smartnic::recovery::RecoveryController;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

fn configuration(epoch: u64, members: &[NodeId]) -> Configuration {
    Configuration::new(
        ConfigurationEpoch(epoch),
        members.to_vec(),
        BTreeMap::new(),
        BTreeMap::new(),
    )
}

struct RecoveryAdapter;

struct HookRecordingAdapter {
    events: Arc<Mutex<Vec<&'static str>>>,
    recovery_target: u64,
    available_targets: Vec<MaterializationProgress>,
    replace_session: Option<Arc<FaultManager>>,
}

struct NoopTransport;

#[async_trait]
impl Transport<8, 47> for NoopTransport {
    async fn send(&self, _target: NodeId, _message: Message<8, 47>) -> Result<(), TransportError> {
        Ok(())
    }

    async fn recv(&self) -> Result<Message<8, 47>, TransportError> {
        Err(TransportError::Network("no messages".into()))
    }
}

#[async_trait]
impl ProtocolAdapter<8, 47> for RecoveryAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<8, 47>,
        _request: ClientRequestId,
        _key: Key<8>,
        _value: Value<47>,
    ) -> Result<CommittedWrite<8, 47>, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<8, 47>,
        _key: Key<8>,
    ) -> Result<ReadFence, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn on_epoch_change(
        &self,
        _old: ConfigurationEpoch,
        _new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        Ok(())
    }

    async fn rollback_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if new <= old {
            return Err(ProtocolError::EpochTransition { old, new });
        }
        Ok(())
    }

    fn repair_inflight_operations(&self, _epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        Ok(())
    }

    fn validate_recovered_state(&self, _epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        Ok(())
    }

    fn recovery_validation(
        &self,
        epoch: ConfigurationEpoch,
        target: &[chaapar_core::MaterializationProgress],
    ) -> Result<RecoveryValidation, ProtocolError> {
        self.validate_recovered_state_for_target(epoch, target)?;
        Ok(RecoveryValidation::new(true, true, true, true, true))
    }

    fn export_snapshot(
        &self,
        _token: RecoveryToken,
        _cut: &RecoveryCut,
    ) -> Result<ProtocolSnapshot, ProtocolError> {
        Ok(ProtocolSnapshot {
            protocol: ProtocolKind::Raft,
            bytes: Vec::new(),
            digest: checksum(&[]),
        })
    }

    fn install_snapshot(
        &self,
        _token: RecoveryToken,
        _snapshot: &ProtocolSnapshot,
    ) -> Result<(), ProtocolError> {
        Ok(())
    }

    async fn repair_state(
        &self,
        _token: RecoveryToken,
        _session: &RecoverySession,
        _active_members: &std::collections::BTreeSet<NodeId>,
    ) -> Result<(), ProtocolError> {
        Ok(())
    }

    fn validate_state(
        &self,
        _token: RecoveryToken,
        _target: &[chaapar_core::RecoveryFrontier],
    ) -> Result<Vec<u8>, ProtocolError> {
        Ok(vec![1])
    }

    fn activate_recovered_epoch(
        &self,
        _token: RecoveryToken,
        _epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        Ok(())
    }
}

#[async_trait]
impl ProtocolAdapter<8, 47> for HookRecordingAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<8, 47>,
        _request: ClientRequestId,
        _key: Key<8>,
        _value: Value<47>,
    ) -> Result<CommittedWrite<8, 47>, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<8, 47>,
        _key: Key<8>,
    ) -> Result<ReadFence, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn on_epoch_change(
        &self,
        _old: ConfigurationEpoch,
        _new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        Ok(())
    }

    async fn rollback_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if new <= old {
            return Err(ProtocolError::EpochTransition { old, new });
        }
        Ok(())
    }

    fn recovery_target(&self, _epoch: ConfigurationEpoch) -> Result<u64, ProtocolError> {
        Ok(self.recovery_target)
    }

    fn recovery_targets(
        &self,
        _epoch: ConfigurationEpoch,
    ) -> Result<Vec<MaterializationProgress>, ProtocolError> {
        Ok(self.available_targets.clone())
    }

    fn export_snapshot(
        &self,
        _token: RecoveryToken,
        _cut: &RecoveryCut,
    ) -> Result<ProtocolSnapshot, ProtocolError> {
        self.events.lock().push("export_snapshot");
        Ok(ProtocolSnapshot {
            protocol: ProtocolKind::Raft,
            bytes: Vec::new(),
            digest: checksum(&[]),
        })
    }

    fn install_snapshot(
        &self,
        _token: RecoveryToken,
        _snapshot: &ProtocolSnapshot,
    ) -> Result<(), ProtocolError> {
        self.events.lock().push("install_snapshot");
        Ok(())
    }

    async fn repair_state(
        &self,
        _token: RecoveryToken,
        _session: &RecoverySession,
        _active_members: &std::collections::BTreeSet<NodeId>,
    ) -> Result<(), ProtocolError> {
        self.events.lock().push("repair_state");
        Ok(())
    }

    fn validate_state(
        &self,
        _token: RecoveryToken,
        _target: &[chaapar_core::RecoveryFrontier],
    ) -> Result<Vec<u8>, ProtocolError> {
        self.events.lock().push("validate_state");
        Ok(vec![1])
    }

    fn activate_recovered_epoch(
        &self,
        _token: RecoveryToken,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        self.events.lock().push("activate_recovered_epoch");
        if let Some(manager) = &self.replace_session {
            manager.invalidate_recovery(epoch).unwrap();
            let successor = manager
                .begin_recovery(recovery_session(manager, 27, epoch.0, 1, [1]))
                .unwrap();
            manager.select_recovery_sources(successor).unwrap();
            advance_to_validation(manager, successor);
        }
        Ok(())
    }
}

fn admit_with_recovery(manager: Arc<FaultManager>, epoch: ConfigurationEpoch) {
    let mut recovery = RecoveryController::new_with_fault_manager(Vec::new(), manager)
        .with_adapter(Arc::new(RecoveryAdapter));
    let manifest = CheckpointManifest {
        epoch,
        per_shard_index: BTreeMap::new(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    let cache: VersionedCacheHandle<8, 47> = Arc::new(VersionedCache::default());
    recovery
        .install_checkpoint_with_cache(&manifest, &[], std::iter::empty(), &cache)
        .unwrap();
}

fn recovery_session(
    manager: &FaultManager,
    session_id: u128,
    epoch: u64,
    recovering_replica: NodeId,
    sources: impl IntoIterator<Item = NodeId>,
) -> RecoverySession {
    RecoverySession {
        session_id: RecoverySessionId(session_id),
        target_epoch: ConfigurationEpoch(epoch),
        target_configuration_digest: manager.configuration_digest(),
        recovering_replica,
        selected_sources: sources.into_iter().collect(),
        per_shard_targets: Vec::new(),
    }
}

fn stage_content_bound_recovery(
    manager: &FaultManager,
    token: RecoveryToken,
    frontiers: Vec<RecoveryFrontier>,
    certificate: Vec<u8>,
) {
    for (artifact, bytes) in [
        (
            chaapar_core::RecoveryArtifact::Checkpoint,
            b"checkpoint".to_vec(),
        ),
        (
            chaapar_core::RecoveryArtifact::HostProgress,
            b"host-progress".to_vec(),
        ),
        (
            chaapar_core::RecoveryArtifact::CommittedSuffix,
            b"suffix".to_vec(),
        ),
        (
            chaapar_core::RecoveryArtifact::ProtocolSnapshot,
            b"snapshot".to_vec(),
        ),
    ] {
        manager
            .record_recovery_chunk_with_bytes(token, artifact, 0, bytes)
            .unwrap();
    }
    manager
        .record_cache_rebuild_with_bytes(token, b"cache".to_vec())
        .unwrap();
    manager
        .record_recovery_validation(token, certificate, frontiers)
        .unwrap();
}

fn content_bound_proof(
    manager: &FaultManager,
    token: RecoveryToken,
    frontiers: Vec<RecoveryFrontier>,
    certificate: Vec<u8>,
) -> RecoveryProof {
    RecoveryProof {
        session_id: token.session_id,
        configuration_digest: manager.configuration_digest(),
        checkpoint_digest: checksum(b"checkpoint"),
        recovery_cut_digest: checksum(&bincode::serialize(&frontiers).unwrap()),
        per_shard_installed_frontiers: frontiers,
        committed_suffix_digest: checksum(b"suffix"),
        protocol_snapshot_digest: checksum(b"snapshot"),
        protocol_validation_certificate: certificate,
        cache_rebuild_digest: checksum(b"cache"),
        recovery_pins_held: true,
    }
}

fn advance_to_validation(manager: &FaultManager, token: RecoveryToken) {
    for phase in [
        ReplicaLifecycle::InstallingCheckpoint,
        ReplicaLifecycle::InstallingProtocolSnapshot,
        ReplicaLifecycle::RepairingProtocolState,
        ReplicaLifecycle::RebuildingCache,
        ReplicaLifecycle::Validating,
    ] {
        manager.advance_recovery(token, phase).unwrap();
    }
}

#[test]
fn stale_session_cannot_mutate_a_successor_session() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2, 3]);
    let first = manager
        .begin_recovery(recovery_session(&manager, 10, 3, 1, [2]))
        .unwrap();

    manager.invalidate_recovery(ConfigurationEpoch(4)).unwrap();
    manager
        .begin_recovery(recovery_session(&manager, 11, 4, 1, [3]))
        .unwrap();

    assert_eq!(
        manager.revalidate_recovery(first),
        Err(FaultError::StaleRecoverySession)
    );
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::SelectingSources);
}

#[test]
fn suspicion_does_not_change_membership() {
    let manager = serving_manager(3, &[1, 2, 3]);

    manager.suspect(2, FaultObservation::Unreachable);

    assert_eq!(manager.active_members(), [1, 2, 3].into_iter().collect());
}

#[test]
fn source_replacement_preserves_the_recovery_session() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2, 3]);
    let token = manager
        .begin_recovery(recovery_session(&manager, 12, 3, 1, [2, 3]))
        .unwrap();
    let selected = manager.select_recovery_sources(token).unwrap();

    let replacement = manager
        .advance_recovery(token, chaapar_core::RecoveryArtifact::Checkpoint)
        .unwrap();

    assert_eq!(replacement, Some(3));
    assert_eq!(manager.revalidate_recovery(token), Ok(()));
    assert_eq!(
        selected,
        manager.recovery_session().unwrap().selected_sources
    );
}

#[test]
fn source_exhaustion_invalidates_the_recovery_session() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = manager
        .begin_recovery(recovery_session(&manager, 19, 3, 1, [2]))
        .unwrap();
    manager.select_recovery_sources(token).unwrap();

    assert_eq!(
        manager
            .advance_recovery(token, chaapar_core::RecoveryArtifact::Checkpoint)
            .unwrap(),
        None
    );
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::SelectingSources);
    assert!(manager.active_recovery().is_none());
    assert_eq!(
        manager.revalidate_recovery(token),
        Err(FaultError::StaleRecoverySession)
    );
}

#[test]
fn recovery_phases_cannot_jump_directly_to_validation() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = manager
        .begin_recovery(recovery_session(&manager, 24, 3, 1, [2]))
        .unwrap();
    manager.select_recovery_sources(token).unwrap();

    assert!(matches!(
        manager.advance_recovery(token, ReplicaLifecycle::Validating),
        Err(FaultError::Recovery(_))
    ));
}

#[test]
fn caller_authored_source_grant_cannot_authorize_a_nonexistent_session() {
    let manager = FaultManager::with_members(2, ConfigurationEpoch::ZERO, [1, 2]);
    let target = FaultManager::with_members(1, ConfigurationEpoch::ZERO, [1, 2]);

    assert_eq!(
        manager.authorize_recovery_source(&target),
        Err(FaultError::StaleRecoverySession)
    );
}

#[test]
fn source_grant_is_bound_to_the_source_lease_generation() {
    let target = FaultManager::new_recovering_with_members(1, ConfigurationEpoch::ZERO, [1, 2]);
    let source = FaultManager::with_members(2, ConfigurationEpoch::ZERO, [1, 2]);
    source.authorize_recovery_source(&target).unwrap();
    let token = target.acquire_recovery_token().unwrap();
    let grant = target.recovery_source_grant(2).unwrap();

    source.renew_lease(2);

    assert!(source
        .validate_recovery_envelope(1, 1, token, grant)
        .is_err());
}

#[test]
fn caller_authored_content_bound_proof_cannot_publish() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = manager
        .begin_recovery(recovery_session(&manager, 25, 3, 1, [2]))
        .unwrap();
    manager.select_recovery_sources(token).unwrap();
    stage_content_bound_recovery(&manager, token, Vec::new(), vec![7]);
    advance_to_validation(&manager, token);

    let result = manager.admit_recovered(
        token,
        content_bound_proof(&manager, token, Vec::new(), vec![7]),
    );

    assert!(result.is_err());
    assert_ne!(manager.lifecycle(), ReplicaLifecycle::Serving);
}

#[test]
fn installed_frontiers_cannot_flatten_per_origin_holes() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2, 3]);
    let mut target = RecoveryFrontier::new(ConfigurationEpoch(3), 0, [2, 3]);
    target.observe(RecoverySequence::new(2, 2));
    target.observe(RecoverySequence::new(3, 1));
    let token = manager
        .begin_recovery(RecoverySession {
            session_id: RecoverySessionId(26),
            target_epoch: ConfigurationEpoch(3),
            target_configuration_digest: manager.configuration_digest(),
            recovering_replica: 1,
            selected_sources: [2, 3].into_iter().collect(),
            per_shard_targets: vec![target],
        })
        .unwrap();
    manager.select_recovery_sources(token).unwrap();
    let mut flattened = RecoveryFrontier::new(ConfigurationEpoch(3), 0, [2, 3]);
    flattened.contiguous_by_origin = [(2, 2), (3, 2)].into_iter().collect();
    assert_eq!(
        manager.record_recovery_validation(token, vec![7], vec![flattened.clone()]),
        Err(FaultError::IncompleteRecovery)
    );
}

#[test]
fn multi_origin_recovery_preserves_frontier_values_and_observed_sequences() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2, 3]);
    let mut target = RecoveryFrontier::new(ConfigurationEpoch(3), 0, [2, 3]);
    target.observe(RecoverySequence::new(2, 2));
    target.observe(RecoverySequence::new(3, 1));
    let token = manager
        .begin_recovery(RecoverySession {
            session_id: RecoverySessionId(27),
            target_epoch: ConfigurationEpoch(3),
            target_configuration_digest: manager.configuration_digest(),
            recovering_replica: 1,
            selected_sources: [2, 3].into_iter().collect(),
            per_shard_targets: vec![target.clone()],
        })
        .unwrap();
    manager.select_recovery_sources(token).unwrap();

    assert_eq!(
        manager.record_recovery_validation(token, vec![7], vec![target.clone()]),
        Ok(())
    );
    assert_eq!(
        manager.active_recovery().unwrap().installed_frontiers,
        Some(vec![target])
    );
}

#[test]
fn zero_frontier_cannot_accept_nonzero_or_missing_origin_progress() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2, 3]);
    let target = RecoveryFrontier::new(ConfigurationEpoch(3), 0, [2, 3]);
    let token = manager
        .begin_recovery(RecoverySession {
            session_id: RecoverySessionId(28),
            target_epoch: ConfigurationEpoch(3),
            target_configuration_digest: manager.configuration_digest(),
            recovering_replica: 1,
            selected_sources: [2, 3].into_iter().collect(),
            per_shard_targets: vec![target],
        })
        .unwrap();
    manager.select_recovery_sources(token).unwrap();
    let mut installed = RecoveryFrontier::new(ConfigurationEpoch(3), 0, [2]);
    installed.observe(RecoverySequence::new(2, 1));

    assert_eq!(
        manager.record_recovery_validation(token, vec![7], vec![installed]),
        Err(FaultError::IncompleteRecovery)
    );
}

#[test]
fn begin_recovery_issues_a_source_grant_without_manual_seeding() {
    let target = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = target
        .begin_recovery(recovery_session(&target, 29, 3, 1, [2]))
        .unwrap();
    let grant = target.recovery_source_grant(2).unwrap();

    assert_eq!(grant.session_id, token.session_id);
    assert_eq!(grant.target, 1);
    assert_eq!(grant.source, 2);
    assert_eq!(grant.epoch, token.epoch);
    assert_eq!(grant.lease_generation, token.lease_generation);
    assert_eq!(grant.selected_sources, [2].into_iter().collect());
}

#[test]
fn issued_grant_authenticates_target_and_source_traffic_without_manual_seeding() {
    let target = FaultManager::new_recovering_with_members(1, ConfigurationEpoch::ZERO, [1, 2]);
    let source = FaultManager::with_members(2, ConfigurationEpoch::ZERO, [1, 2]);
    let token = target.acquire_recovery_token().unwrap();
    let grant = target.recovery_source_grant(2).unwrap();

    assert_eq!(
        target.validate_recovery_envelope(2, 1, token, grant.clone()),
        Ok(())
    );
    assert_eq!(
        source.validate_recovery_envelope(1, 1, token, grant.clone()),
        Ok(())
    );

    source.renew_lease(2);
    assert!(source
        .validate_recovery_envelope(1, 1, token, grant)
        .is_err());
}

#[test]
fn target_ingress_rejects_a_grant_that_is_not_manager_owned() {
    let target = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = target
        .begin_recovery(recovery_session(&target, 31, 3, 1, [2]))
        .unwrap();
    let mut forged = target.recovery_source_grant(2).unwrap();
    forged.source_lease_generation = forged.source_lease_generation.saturating_add(1);

    assert!(target
        .validate_recovery_envelope(2, 1, token, forged)
        .is_err());
}

#[test]
fn proof_mismatch_cannot_admit_recovery() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = manager
        .begin_recovery(recovery_session(&manager, 13, 3, 1, [2]))
        .unwrap();
    manager.select_recovery_sources(token).unwrap();
    for artifact in [
        chaapar_core::RecoveryArtifact::Checkpoint,
        chaapar_core::RecoveryArtifact::HostProgress,
        chaapar_core::RecoveryArtifact::CommittedSuffix,
        chaapar_core::RecoveryArtifact::ProtocolSnapshot,
    ] {
        manager.record_recovery_chunk(token, artifact, 0).unwrap();
    }
    advance_to_validation(&manager, token);

    let proof = RecoveryProof {
        session_id: token.session_id,
        configuration_digest: manager.configuration_digest(),
        checkpoint_digest: 0,
        recovery_cut_digest: 0,
        per_shard_installed_frontiers: Vec::new(),
        committed_suffix_digest: 0,
        protocol_snapshot_digest: 0,
        protocol_validation_certificate: vec![1],
        cache_rebuild_digest: 0,
        recovery_pins_held: true,
    };

    assert_eq!(
        manager.admit_recovered(token, proof),
        Err(FaultError::IncompleteRecovery)
    );
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Validating);
}

#[test]
fn nonzero_proof_without_verified_stages_cannot_admit_recovery() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = manager
        .begin_recovery(recovery_session(&manager, 18, 3, 1, [2]))
        .unwrap();
    manager.select_recovery_sources(token).unwrap();
    advance_to_validation(&manager, token);

    assert_eq!(
        manager.admit_recovered(
            token,
            RecoveryProof {
                session_id: token.session_id,
                configuration_digest: manager.configuration_digest(),
                checkpoint_digest: checksum(b"checkpoint"),
                recovery_cut_digest: checksum(b"cut"),
                per_shard_installed_frontiers: Vec::new(),
                committed_suffix_digest: checksum(b"suffix"),
                protocol_snapshot_digest: checksum(b"snapshot"),
                protocol_validation_certificate: vec![1],
                cache_rebuild_digest: checksum(b"cache"),
                recovery_pins_held: true,
            },
        ),
        Err(FaultError::IncompleteRecovery)
    );
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Validating);
    assert!(manager
        .acquire_service_token(ConfigurationEpoch(3))
        .is_err());
}

#[test]
fn nonzero_proof_without_content_bound_chunks_cannot_admit_recovery() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = manager
        .begin_recovery(recovery_session(&manager, 22, 3, 1, [2]))
        .unwrap();
    manager.select_recovery_sources(token).unwrap();
    for artifact in [
        chaapar_core::RecoveryArtifact::Checkpoint,
        chaapar_core::RecoveryArtifact::HostProgress,
        chaapar_core::RecoveryArtifact::CommittedSuffix,
        chaapar_core::RecoveryArtifact::ProtocolSnapshot,
    ] {
        manager.record_recovery_chunk(token, artifact, 0).unwrap();
    }
    advance_to_validation(&manager, token);

    assert_eq!(
        manager.admit_recovered(
            token,
            RecoveryProof {
                session_id: token.session_id,
                configuration_digest: manager.configuration_digest(),
                checkpoint_digest: checksum(b"checkpoint"),
                recovery_cut_digest: checksum(b"cut"),
                per_shard_installed_frontiers: Vec::new(),
                committed_suffix_digest: checksum(b"suffix"),
                protocol_snapshot_digest: checksum(b"snapshot"),
                protocol_validation_certificate: vec![1],
                cache_rebuild_digest: checksum(b"cache"),
                recovery_pins_held: true,
            },
        ),
        Err(FaultError::IncompleteRecovery)
    );
}

#[test]
fn recovery_chunk_checksum_mismatch_is_rejected() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = manager
        .begin_recovery(recovery_session(&manager, 23, 3, 1, [2]))
        .unwrap();

    assert_eq!(
        manager.record_recovery_chunk_message(
            token,
            RecoveryChunk {
                session_id: token.session_id,
                target_epoch: token.epoch,
                source: 2,
                artifact: chaapar_core::RecoveryArtifact::Checkpoint,
                chunk_index: 0,
                bytes: b"actual".to_vec(),
                checksum: 0,
            },
        ),
        Err(FaultError::IncompleteRecovery)
    );
}

#[test]
fn recovery_proof_must_match_complete_frontier_state() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let mut frontier = RecoveryFrontier::new(ConfigurationEpoch(3), 0, [2]);
    frontier.observe(RecoverySequence::new(2, 2));
    let token = manager
        .begin_recovery(RecoverySession {
            session_id: RecoverySessionId(21),
            target_epoch: ConfigurationEpoch(3),
            target_configuration_digest: manager.configuration_digest(),
            recovering_replica: 1,
            selected_sources: [2].into_iter().collect(),
            per_shard_targets: vec![frontier.clone()],
        })
        .unwrap();
    manager.select_recovery_sources(token).unwrap();
    stage_content_bound_recovery(&manager, token, vec![frontier.clone()], vec![7]);
    advance_to_validation(&manager, token);
    let mut mismatched = frontier;
    mismatched.known_holes.clear();

    assert_eq!(
        manager.admit_recovered(
            token,
            content_bound_proof(&manager, token, vec![mismatched], vec![7]),
        ),
        Err(FaultError::IncompleteRecovery)
    );
}

#[test]
fn complete_proof_publishes_once_and_clears_the_session() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = manager
        .begin_recovery(recovery_session(&manager, 15, 3, 1, [2]))
        .unwrap();

    manager.select_recovery_sources(token).unwrap();
    stage_content_bound_recovery(&manager, token, Vec::new(), vec![7]);
    advance_to_validation(&manager, token);
    assert!(manager
        .admit_recovered(
            token,
            content_bound_proof(&manager, token, Vec::new(), vec![7]),
        )
        .is_err());

    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Validating);
    assert!(manager.active_recovery().is_some());
    assert!(manager
        .acquire_service_token(ConfigurationEpoch(3))
        .is_err());
}

#[test]
fn expired_lease_cannot_publish_a_recovery_proof() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = manager
        .begin_recovery(recovery_session(&manager, 20, 3, 1, [2]))
        .unwrap();

    manager.select_recovery_sources(token).unwrap();
    stage_content_bound_recovery(&manager, token, Vec::new(), vec![7]);
    advance_to_validation(&manager, token);
    manager.expire_lease(1);

    let result = manager.admit_recovered(
        token,
        content_bound_proof(&manager, token, Vec::new(), vec![7]),
    );

    assert_eq!(result, Err(FaultError::LeaseExpired));
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Validating);
}

#[test]
fn membership_only_configuration_fences_service_tokens() {
    let manager = FaultManager::new(1, ConfigurationEpoch(3));
    manager.set_members([2]);

    assert_eq!(
        manager.acquire_service_token(ConfigurationEpoch(3)),
        Err(FaultError::Fenced)
    );
}

#[test]
fn service_tokens_are_not_usable_during_recovery() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = ServiceToken::new(ConfigurationEpoch(3), manager.lease_generation());

    assert!(matches!(
        manager.revalidate(token),
        Err(FaultError::NotServing(_))
    ));
}

#[test]
fn lease_expiry_invalidates_recovery_tokens() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let token = manager
        .begin_recovery(recovery_session(&manager, 16, 3, 1, [2]))
        .unwrap();

    manager.expire_lease(1);

    assert!(matches!(
        manager.revalidate_recovery(token),
        Err(FaultError::LeaseExpired | FaultError::StaleToken)
    ));
    assert!(manager.acquire_recovery_token().is_err());
}

#[test]
fn membership_change_fences_an_active_recovery_session() {
    let manager = FaultManager::new(1, ConfigurationEpoch(3));
    manager.set_members([1, 2]);
    let token = manager
        .begin_recovery(recovery_session(&manager, 17, 3, 1, [2]))
        .unwrap();

    manager.set_members([1, 3]);

    assert!(manager.active_recovery().is_none());
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Fenced);
    assert_eq!(manager.revalidate_recovery(token), Err(FaultError::Fenced));
}

#[test]
fn recovery_tokens_are_scoped_to_the_active_session() {
    let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
    let session_token = manager
        .begin_recovery(recovery_session(&manager, 14, 3, 1, [2]))
        .unwrap();
    let token = manager.acquire_recovery_token().unwrap();

    assert_eq!(token.session_id, session_token.session_id);
    assert_eq!(manager.revalidate_recovery(token), Ok(()));
    assert!(matches!(
        manager.acquire_service_token(ConfigurationEpoch(3)),
        Err(FaultError::NotServing(_))
    ));
}

#[test]
fn recovery_admission_uses_only_session_scoped_hooks() {
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(4)));
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut recovery = RecoveryController::new_with_fault_manager(Vec::new(), manager.clone())
        .with_adapter(Arc::new(HookRecordingAdapter {
            events: events.clone(),
            recovery_target: 0,
            available_targets: Vec::new(),
            replace_session: None,
        }));
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(4),
        per_shard_index: BTreeMap::new(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    let cache: VersionedCacheHandle<8, 47> = Arc::new(VersionedCache::default());

    recovery
        .install_checkpoint_with_cache(&manifest, &[], std::iter::empty(), &cache)
        .unwrap();

    assert_eq!(
        events.lock().as_slice(),
        [
            "export_snapshot",
            "install_snapshot",
            "repair_state",
            "validate_state",
            "activate_recovered_epoch",
        ]
    );
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Serving);
}

#[test]
fn stale_hook_evidence_cannot_publish_under_a_successor_session() {
    let manager = Arc::new(FaultManager::new_recovering_with_members(
        1,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let mut recovery = RecoveryController::new_with_fault_manager(Vec::new(), manager.clone())
        .with_adapter(Arc::new(HookRecordingAdapter {
            events: Arc::new(Mutex::new(Vec::new())),
            recovery_target: 0,
            available_targets: Vec::new(),
            replace_session: Some(manager.clone()),
        }));
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch::ZERO,
        per_shard_index: BTreeMap::new(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    let cache: VersionedCacheHandle<8, 47> = Arc::new(VersionedCache::default());

    assert!(recovery
        .install_checkpoint_with_cache(&manifest, &[], std::iter::empty(), &cache)
        .is_err());
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Validating);
    assert!(manager.active_recovery().is_some());
}

#[test]
fn recovery_admission_does_not_activate_before_target_validation() {
    let epoch = ConfigurationEpoch(4);
    let target = MaterializationProgress::new(epoch, 0, 1);
    let manager = Arc::new(FaultManager::new_recovering(1, epoch));
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut recovery = RecoveryController::new_with_fault_manager(vec![target], manager)
        .with_adapter(Arc::new(HookRecordingAdapter {
            events: events.clone(),
            recovery_target: 0,
            available_targets: Vec::new(),
            replace_session: None,
        }));
    let manifest = CheckpointManifest {
        epoch,
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    let cache: VersionedCacheHandle<8, 47> = Arc::new(VersionedCache::default());

    let result = recovery.install_checkpoint_with_cache(
        &manifest,
        &[],
        [(
            [0; 8],
            VersionedValue::new(CommitId::new(epoch, 0, 1), [0; 47]),
        )],
        &cache,
    );

    assert!(result.is_ok());
    assert!(!events.lock().contains(&"activate_recovered_epoch"));
}

#[tokio::test]
async fn recovery_admission_rejects_missing_frontier_before_activation() {
    let epoch = ConfigurationEpoch(4);
    let target = MaterializationProgress::new(epoch, 0, 1);
    let manager = Arc::new(FaultManager::new_recovering(1, epoch));
    let events = Arc::new(Mutex::new(Vec::new()));
    let adapter = HookRecordingAdapter {
        events: events.clone(),
        recovery_target: 1,
        available_targets: Vec::new(),
        replace_session: None,
    };
    let context = ReplicationContext {
        node_id: 1,
        epoch,
        shard_count: 1,
        transport: Arc::new(NoopTransport),
        overlay: Arc::new(DigraphOverlay::with_ttl(Duration::from_secs(1))),
    };

    let result = manager
        .admit_recovered_with_context(
            &adapter,
            &context,
            &[target],
            RecoveryValidation::new(true, true, true, false, true),
        )
        .await;

    assert!(result.is_err());
    assert!(!events.lock().contains(&"activate_recovered_epoch"));
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Recovering);
}

#[tokio::test]
async fn recovery_hooks_only_return_evidence_until_proof_admission() {
    let epoch = ConfigurationEpoch::ZERO;
    let manager = Arc::new(FaultManager::new_recovering_with_members(1, epoch, [1, 2]));
    let context = ReplicationContext {
        node_id: 1,
        epoch,
        shard_count: 1,
        transport: Arc::new(NoopTransport),
        overlay: Arc::new(DigraphOverlay::with_ttl(Duration::from_secs(1))),
    };

    let evidence = manager
        .admit_recovered_with_context(
            &RecoveryAdapter,
            &context,
            &[],
            RecoveryValidation::new(true, true, true, false, true),
        )
        .await
        .unwrap();

    assert!(!evidence.protocol_validation_certificate.is_empty());
    assert_eq!(evidence.protocol_validation_certificate, vec![1]);
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Validating);
}

fn serving_manager(epoch: u64, members: &[NodeId]) -> Arc<FaultManager> {
    let manager = Arc::new(FaultManager::new(1, configuration(epoch, members)));
    admit_with_recovery(manager.clone(), ConfigurationEpoch(epoch));
    manager
}

#[test]
fn suspicion_and_lease_expiry_do_not_activate_a_successor_epoch() {
    let manager = serving_manager(1, &[1, 2, 3]);
    manager.suspect(2, FaultObservation::HeartbeatTimeout);
    assert!(manager.is_suspected(2));
    assert_eq!(manager.active_epoch(), ConfigurationEpoch(1));
    assert!(manager.members().contains(&2));

    manager.expire_lease(2);
    assert_eq!(manager.active_epoch(), ConfigurationEpoch(1));
    assert!(manager.members().contains(&2));
}

#[test]
fn heartbeat_timeout_records_suspicion_and_expires_the_peer_lease() {
    let manager = serving_manager(1, &[1, 2]);
    manager.heartbeat_timeout(2);
    assert!(manager.is_suspected(2));
    assert!(manager.lease_expired(2));
    assert_eq!(manager.active_epoch(), ConfigurationEpoch(1));
}

#[test]
fn successor_activation_requires_the_transition_barrier() {
    let old = configuration(1, &[1, 2, 3]);
    let next = configuration(2, &[1, 3]);
    let manager = Arc::new(FaultManager::new(1, old));
    admit_with_recovery(manager.clone(), ConfigurationEpoch(1));
    let old_token = manager
        .acquire_service_token(ConfigurationEpoch(1))
        .unwrap();
    manager.suspect(2, FaultObservation::TransportFailure("timeout".into()));
    manager.expire_lease(2);
    assert!(matches!(
        manager.validate_epoch_transition(ConfigurationEpoch(1), next.epoch),
        Ok(_)
    ));
    assert_eq!(manager.active_epoch(), ConfigurationEpoch(1));
    assert!(manager.members().contains(&2));
    assert_eq!(manager.revalidate(old_token), Ok(()));
}

#[tokio::test]
async fn faulted_is_sticky_and_wakes_waiters() {
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    let waiter = tokio::spawn({
        let manager = manager.clone();
        async move { manager.wait_for_service(ConfigurationEpoch(1)).await }
    });
    tokio::task::yield_now().await;
    assert_eq!(
        manager.report_local_fault(LocalFault::Decode("bad state".into())),
        FaultError::Faulted("bad state".into())
    );
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Faulted);
    assert_eq!(waiter.await.unwrap(), Err(FaultError::Unavailable));
    assert_eq!(
        manager.acquire_service_token(ConfigurationEpoch(1)),
        Err(FaultError::Unavailable)
    );
    assert_eq!(
        manager.report_local_fault(LocalFault::Apply("again".into())),
        FaultError::Unavailable
    );
}

#[test]
fn service_tokens_are_invalidated_by_renewal_fencing_fault_and_activation() {
    let manager = serving_manager(1, &[1]);
    let token = manager
        .acquire_service_token(ConfigurationEpoch(1))
        .unwrap();
    manager.renew_lease(1);
    assert_eq!(manager.revalidate(token), Err(FaultError::StaleToken));

    let token = manager
        .acquire_service_token(ConfigurationEpoch(1))
        .unwrap();
    manager.fence();
    assert_eq!(manager.revalidate(token), Err(FaultError::Fenced));

    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    let token = manager.acquire_service_token(ConfigurationEpoch(1));
    assert!(token.is_err());
    admit_with_recovery(manager.clone(), ConfigurationEpoch(1));
    let token = manager
        .acquire_service_token(ConfigurationEpoch(1))
        .unwrap();
    manager.report_local_fault(LocalFault::Persistence(
        chaapar_core::fault::PersistenceOutcome::Indeterminate,
    ));
    assert_eq!(manager.revalidate(token), Err(FaultError::Unavailable));
}

#[test]
fn token_transition_is_retryable_without_faulting_a_serving_replica() {
    let manager = serving_manager(1, &[1]);
    let token = manager
        .acquire_service_token(ConfigurationEpoch(1))
        .unwrap();

    manager.renew_lease(1);

    let error = manager.revalidate(token).unwrap_err();
    assert!(error.is_unavailable());
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Serving);
    assert!(manager
        .validate_epoch_transition(ConfigurationEpoch(1), ConfigurationEpoch(2))
        .is_ok());
}

#[test]
fn epoch_transition_validation_does_not_open_a_service_barrier() {
    let manager = serving_manager(1, &[1]);

    assert_eq!(manager.active_epoch(), ConfigurationEpoch(1));
    assert!(manager
        .validate_epoch_transition(ConfigurationEpoch(1), ConfigurationEpoch(2))
        .is_ok());
    assert!(manager.acquire_service_token(ConfigurationEpoch(1)).is_ok());
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Serving);
}

#[test]
fn healthy_peer_renews_before_expiry_but_not_after_expiry() {
    let manager = serving_manager(1, &[1, 2]);

    manager.renew_lease(2);
    assert!(!manager.lease_expired(2));

    manager.expire_lease(2);
    manager.renew_lease(2);
    assert!(manager.lease_expired(2));
}

#[test]
fn nonzero_epoch_compatibility_manager_is_not_serving() {
    let manager = FaultManager::from_epoch(ConfigurationEpoch(9));

    assert_ne!(manager.lifecycle(), ReplicaLifecycle::Serving);
    assert!(manager
        .acquire_service_token(ConfigurationEpoch(9))
        .is_err());
}

#[test]
fn nonzero_configuration_requires_recovery_admission_before_serving() {
    let manager = FaultManager::new(1, configuration(9, &[1, 2]));

    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Bootstrapping);
    assert!(matches!(
        manager.acquire_service_token(ConfigurationEpoch(9)),
        Err(FaultError::NotServing(_))
    ));
}

#[test]
fn recovery_admission_requires_complete_validation_and_restarts_faulted_replica() {
    let manager = FaultManager::new_recovering(1, ConfigurationEpoch(4));
    assert_eq!(
        manager.admit_recovered(ConfigurationEpoch(4), RecoveryValidation::default()),
        Err(FaultError::Recovery(
            "RecoveryController validation required".into()
        ))
    );
    let manager = Arc::new(manager);
    admit_with_recovery(manager.clone(), ConfigurationEpoch(4));
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Serving);

    manager.report_local_fault(LocalFault::Apply("corrupt".into()));
    assert_eq!(
        manager.admit_recovered(
            ConfigurationEpoch(4),
            RecoveryValidation::new(true, true, true, true, true),
        ),
        Err(FaultError::Recovery(
            "RecoveryController validation required".into()
        ))
    );
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(4)));
    admit_with_recovery(manager.clone(), ConfigurationEpoch(4));
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Serving);
}

#[test]
fn recovery_admission_rejects_a_removed_replica() {
    let manager = FaultManager::new(2, configuration(4, &[1, 3]));
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Fenced);
    assert!(matches!(
        manager.admit_recovered(
            ConfigurationEpoch(4),
            RecoveryValidation::new(true, true, true, true, true),
        ),
        Err(FaultError::Fenced | FaultError::Recovery(_))
    ));
}

#[tokio::test]
async fn service_waiter_returns_after_recovery_admission() {
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(7)));
    let waiter = tokio::spawn({
        let manager = manager.clone();
        async move { manager.wait_for_service(ConfigurationEpoch(7)).await }
    });
    tokio::time::sleep(Duration::from_millis(1)).await;
    admit_with_recovery(manager.clone(), ConfigurationEpoch(7));
    assert!(waiter.await.unwrap().is_ok());
}

#[tokio::test]
async fn token_waiter_observes_a_change_that_happened_before_waiting() {
    let manager = serving_manager(1, &[1]);
    let token = manager
        .acquire_service_token(ConfigurationEpoch(1))
        .unwrap();
    manager.renew_lease(1);

    let result = tokio::time::timeout(
        Duration::from_millis(20),
        manager.wait_for_token_change(token),
    )
    .await
    .expect("token waiter must not miss the prior invalidation");

    assert_eq!(result, Err(FaultError::StaleToken));
}
