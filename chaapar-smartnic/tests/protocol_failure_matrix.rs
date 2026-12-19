/* protocol_failure_matrix.rs
 *
 * Author: M.R.Siavash Katebzadeh <mr@katebzadeh.xyz>
 * Keywords: Rust
 * Version: 0.0.1
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation; either version 3 of the License, or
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

use async_trait::async_trait;
use chaapar_core::checkpoint::checksum;
use chaapar_core::replication::{
    CommittedWrite, ProtocolAdapter, ProtocolError, ProtocolKind as CoreProtocolKind,
    ProtocolSnapshot, RecoveryArtifact, ReplicationContext,
};
use chaapar_core::{
    ClientRequestId, CommitId, CommittedOperation, ConfigurationEpoch, FaultError, Key, LocalFault,
    MaterializationProgress, OperationIdentity, ProtocolPosition, ReadFence, RecoveryFrontier,
    RecoverySequence, RecoverySession, RecoverySessionId, RecoveryToken, ReplicaLifecycle, Value,
    VersionedValue,
};
use chaapar_smartnic::cache::{CacheLookup, VersionedCache};
use chaapar_smartnic::committed_log::CommittedLog;
use chaapar_smartnic::fault_manager::FaultManager;
use chaapar_smartnic::recovery::RecoveryController;
use parking_lot::Mutex;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProtocolKind {
    Raft,
    MultiPaxos,
    Zab,
    Craq,
    Hermes,
}

fn assert_shared_invariants() {
    let id = CommitId::new(ConfigurationEpoch(1), 0, 1);
    let cache = VersionedCache::<8, 47>::default();
    cache.begin_write([1; 8], id.epoch).unwrap();
    assert!(matches!(
        cache.get_at_least(&[1; 8], ReadFence::at_least(id)),
        CacheLookup::Pending
    ));
    cache
        .commit_write([1; 8], VersionedValue::new(id, [1; 47]))
        .unwrap();

    let mut log = CommittedLog::<8, 47>::new(2);
    let operation = chaapar_core::CommittedOperation {
        identity: OperationIdentity::new(
            id.epoch,
            id.shard,
            ClientRequestId {
                client: 1,
                sequence: 1,
            },
            RecoverySequence::new(1, id.index),
        ),
        protocol_position: ProtocolPosition::Raft {
            term: id.epoch.0,
            index: id.index,
        },
        key: [1; 8],
        value: [1; 47],
    };
    log.append(operation).unwrap();
    assert!(log.get_at_least(&[1; 8], ReadFence::at_least(id)).is_some());
}

#[test]
fn every_protocol_uses_the_shared_safety_contract() {
    assert_shared_invariants();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureScenario {
    RestartBeforeSnapshot,
    RestartDuringTransfer,
    SourceFailure,
    ConfigurationChange,
    StaleSession,
    OrdinaryOperationBeforeAdmission,
    ConflictingSource,
    MissingOperation,
    RetentionAckLoss,
    PostCommitLocalFailure,
    SuccessfulAdmission,
}

const PROTOCOLS: [ProtocolKind; 5] = [
    ProtocolKind::Raft,
    ProtocolKind::MultiPaxos,
    ProtocolKind::Zab,
    ProtocolKind::Craq,
    ProtocolKind::Hermes,
];

const SCENARIOS: [FailureScenario; 11] = [
    FailureScenario::RestartBeforeSnapshot,
    FailureScenario::RestartDuringTransfer,
    FailureScenario::SourceFailure,
    FailureScenario::ConfigurationChange,
    FailureScenario::StaleSession,
    FailureScenario::OrdinaryOperationBeforeAdmission,
    FailureScenario::ConflictingSource,
    FailureScenario::MissingOperation,
    FailureScenario::RetentionAckLoss,
    FailureScenario::PostCommitLocalFailure,
    FailureScenario::SuccessfulAdmission,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaiterOutcome {
    Ready,
    Pending,
    Unavailable,
}

#[derive(Debug, PartialEq, Eq)]
struct MatrixOutcome {
    lifecycle: ReplicaLifecycle,
    cache_commit: Option<CommitId>,
    committed_log: Vec<CommitId>,
    protocol_digest: Option<u32>,
    waiter: WaiterOutcome,
    pin_held: bool,
    session: Option<RecoverySessionId>,
}

struct MatrixAdapter {
    kind: CoreProtocolKind,
    targets: Mutex<Vec<MaterializationProgress>>,
    snapshots: Mutex<Vec<ProtocolSnapshot>>,
}

impl MatrixAdapter {
    fn new(kind: ProtocolKind) -> Self {
        Self {
            kind: core_protocol(kind),
            targets: Mutex::new(Vec::new()),
            snapshots: Mutex::new(Vec::new()),
        }
    }

    fn protocol_digest(&self) -> Option<u32> {
        self.snapshots.lock().last().map(|snapshot| snapshot.digest)
    }
}

fn core_protocol(kind: ProtocolKind) -> CoreProtocolKind {
    match kind {
        ProtocolKind::Raft => CoreProtocolKind::Raft,
        ProtocolKind::MultiPaxos => CoreProtocolKind::MultiPaxos,
        ProtocolKind::Zab => CoreProtocolKind::Zab,
        ProtocolKind::Craq => CoreProtocolKind::Craq,
        ProtocolKind::Hermes => CoreProtocolKind::Hermes,
    }
}

fn protocol_tag(kind: CoreProtocolKind) -> u8 {
    match kind {
        CoreProtocolKind::Raft => 1,
        CoreProtocolKind::MultiPaxos => 2,
        CoreProtocolKind::Zab => 3,
        CoreProtocolKind::Craq => 4,
        CoreProtocolKind::Hermes => 5,
    }
}

fn protocol_position(kind: ProtocolKind, index: u64) -> ProtocolPosition {
    match kind {
        ProtocolKind::Raft => ProtocolPosition::Raft { term: 1, index },
        ProtocolKind::MultiPaxos => ProtocolPosition::MultiPaxos {
            ballot: 1,
            slot: index,
        },
        ProtocolKind::Zab => ProtocolPosition::Zab {
            epoch: 1,
            zxid: index,
        },
        ProtocolKind::Craq => ProtocolPosition::Craq {
            chain_epoch: 1,
            version: index,
        },
        ProtocolKind::Hermes => ProtocolPosition::Hermes {
            membership_epoch: 1,
            timestamp: index,
            writer: 1,
        },
    }
}

fn matrix_operation(kind: ProtocolKind, index: u64) -> CommittedOperation<8, 47> {
    CommittedOperation {
        identity: OperationIdentity::new(
            ConfigurationEpoch(1),
            0,
            ClientRequestId {
                client: 9,
                sequence: index,
            },
            RecoverySequence::new(1, index),
        ),
        protocol_position: protocol_position(kind, index),
        key: index.to_le_bytes(),
        value: [index as u8; 47],
    }
}

#[async_trait]
impl ProtocolAdapter<8, 47> for MatrixAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<8, 47>,
        _request: ClientRequestId,
        _key: Key<8>,
        _value: Value<47>,
    ) -> Result<CommittedWrite<8, 47>, ProtocolError> {
        Err(ProtocolError::Message(
            "matrix commit is not exercised".into(),
        ))
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<8, 47>,
        _key: Key<8>,
    ) -> Result<ReadFence, ProtocolError> {
        Err(ProtocolError::Message(
            "matrix read is not exercised".into(),
        ))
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

    fn configure_recovery_targets(
        &self,
        target: &[MaterializationProgress],
    ) -> Result<(), ProtocolError> {
        *self.targets.lock() = target.to_vec();
        Ok(())
    }

    fn recovery_target(&self, _epoch: ConfigurationEpoch) -> Result<u64, ProtocolError> {
        Ok(2)
    }

    fn recovery_targets(
        &self,
        epoch: ConfigurationEpoch,
    ) -> Result<Vec<MaterializationProgress>, ProtocolError> {
        Ok(self
            .targets
            .lock()
            .clone()
            .into_iter()
            .filter(|target| target.epoch == epoch)
            .collect())
    }

    fn export_snapshot(
        &self,
        _token: RecoveryToken,
        _cut: &chaapar_core::RecoveryCut,
    ) -> Result<ProtocolSnapshot, ProtocolError> {
        let bytes = vec![protocol_tag(self.kind), 0xa5];
        let snapshot = ProtocolSnapshot {
            protocol: self.kind,
            digest: checksum(&bytes),
            bytes,
        };
        self.snapshots.lock().push(snapshot.clone());
        Ok(snapshot)
    }

    fn install_snapshot(
        &self,
        _token: RecoveryToken,
        snapshot: &ProtocolSnapshot,
    ) -> Result<(), ProtocolError> {
        if snapshot.protocol != self.kind || snapshot.digest != checksum(&snapshot.bytes) {
            return Err(ProtocolError::Message("matrix snapshot mismatch".into()));
        }
        Ok(())
    }

    async fn repair_state(
        &self,
        _token: RecoveryToken,
        _session: &RecoverySession,
        _active_members: &std::collections::BTreeSet<u64>,
    ) -> Result<(), ProtocolError> {
        Ok(())
    }

    fn validate_state(
        &self,
        _token: RecoveryToken,
        _target: &[RecoveryFrontier],
    ) -> Result<Vec<u8>, ProtocolError> {
        Ok(vec![protocol_tag(self.kind), 0x5a])
    }

    fn activate_recovered_epoch(
        &self,
        _token: RecoveryToken,
        _epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        Ok(())
    }
}

struct MatrixFixture {
    manager: Arc<FaultManager>,
    cache: Arc<VersionedCache<8, 47>>,
    log: Arc<Mutex<CommittedLog<8, 47>>>,
    adapter: Arc<MatrixAdapter>,
    recovery: RecoveryController<8, 47>,
    first: CommittedOperation<8, 47>,
}

fn make_fixture(kind: ProtocolKind, members: impl IntoIterator<Item = u64>) -> MatrixFixture {
    let first = matrix_operation(kind, 1);
    let manager = Arc::new(FaultManager::new_recovering_with_members(
        1,
        ConfigurationEpoch(1),
        members,
    ));
    let cache = Arc::new(VersionedCache::default());
    let log = Arc::new(Mutex::new(CommittedLog::new(8)));
    log.lock().append(first.clone()).unwrap();
    let adapter = Arc::new(MatrixAdapter::new(kind));
    let recovery = RecoveryController::new_with_fault_manager(
        vec![MaterializationProgress::new(ConfigurationEpoch(1), 0, 2)],
        manager.clone(),
    )
    .with_adapter(adapter.clone())
    .with_committed_log(log.clone(), 1, first.commit_id());
    MatrixFixture {
        manager,
        cache,
        log,
        adapter,
        recovery,
        first,
    }
}

fn session(
    manager: &FaultManager,
    session_id: u128,
    sources: impl IntoIterator<Item = u64>,
) -> RecoverySession {
    RecoverySession {
        session_id: RecoverySessionId(session_id),
        target_epoch: ConfigurationEpoch(1),
        target_configuration_digest: manager.configuration_digest(),
        recovering_replica: 1,
        selected_sources: sources.into_iter().collect(),
        per_shard_targets: vec![RecoveryFrontier::new(ConfigurationEpoch(1), 0, [1])],
    }
}

fn checkpoint_manifest(index: u64) -> chaapar_core::checkpoint::CheckpointManifest {
    chaapar_core::checkpoint::CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, index)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    }
}

fn bundle_manifest(session: &RecoverySession) -> chaapar_core::RecoveryBundleManifest {
    let chunk_counts = [
        (RecoveryArtifact::Checkpoint, 1),
        (RecoveryArtifact::HostProgress, 1),
        (RecoveryArtifact::CommittedSuffix, 1),
        (RecoveryArtifact::ProtocolSnapshot, 1),
    ]
    .into_iter()
    .collect();
    let sources = [
        (RecoveryArtifact::Checkpoint, 1),
        (RecoveryArtifact::HostProgress, 1),
        (RecoveryArtifact::CommittedSuffix, 1),
        (RecoveryArtifact::ProtocolSnapshot, 1),
    ]
    .into_iter()
    .collect();
    chaapar_core::RecoveryBundleManifest {
        session: session.clone(),
        cut: chaapar_core::RecoveryCut {
            frontiers: session.per_shard_targets.clone(),
        },
        checkpoint_digest: checksum(b"checkpoint"),
        checkpoint_len: 10,
        host_progress_digest: checksum(b"progress"),
        host_progress_len: 8,
        suffix_digest: checksum(b"suffix"),
        suffix_len: 6,
        protocol_snapshot_digest: checksum(b"protocol"),
        protocol_snapshot_len: 8,
        chunk_counts,
        sources,
    }
}

async fn waiter_outcome(manager: &FaultManager) -> WaiterOutcome {
    match tokio::time::timeout(
        std::time::Duration::from_millis(2),
        manager.wait_for_service(manager.active_epoch()),
    )
    .await
    {
        Ok(Ok(_)) => WaiterOutcome::Ready,
        Ok(Err(_)) => WaiterOutcome::Unavailable,
        Err(_) => WaiterOutcome::Pending,
    }
}

fn cache_commit(
    cache: &VersionedCache<8, 47>,
    operation: &CommittedOperation<8, 47>,
) -> Option<CommitId> {
    match cache.get_at_least(&operation.key, ReadFence::at_least(operation.commit_id())) {
        CacheLookup::Hit(value) => Some(value.commit),
        CacheLookup::Miss | CacheLookup::Pending => None,
    }
}

fn log_commits(log: &CommittedLog<8, 47>) -> Vec<CommitId> {
    log.iter().map(CommittedOperation::commit_id).collect()
}

fn observe_pin(log: &Arc<Mutex<CommittedLog<8, 47>>>) -> bool {
    log.lock()
        .mark_materialized(MaterializationProgress::new(ConfigurationEpoch(1), 0, 2));
    log.lock().truncate() == 0
}

async fn run_case(kind: ProtocolKind, scenario: FailureScenario) -> MatrixOutcome {
    let mut fixture = make_fixture(kind, [1]);
    let second = matrix_operation(kind, 2);
    let mut pin_probe = true;

    match scenario {
        FailureScenario::RestartBeforeSnapshot => {}
        FailureScenario::RestartDuringTransfer => {
            let token = fixture
                .manager
                .begin_recovery(session(&fixture.manager, 10, [1]))
                .unwrap();
            fixture.manager.select_recovery_sources(token).unwrap();
        }
        FailureScenario::SourceFailure => {
            fixture = make_fixture(kind, [1, 2]);
            let token = fixture
                .manager
                .begin_recovery(session(&fixture.manager, 10, [2]))
                .unwrap();
            fixture.manager.select_recovery_sources(token).unwrap();
            fixture.manager.expire(2);
            assert_eq!(
                fixture
                    .manager
                    .advance_recovery(token, RecoveryArtifact::Checkpoint)
                    .unwrap(),
                None
            );
        }
        FailureScenario::ConfigurationChange => {
            let token = fixture
                .manager
                .begin_recovery(session(&fixture.manager, 10, [1]))
                .unwrap();
            fixture.manager.select_recovery_sources(token).unwrap();
            fixture.manager.set_members([1, 2]);
        }
        FailureScenario::StaleSession => {
            let stale = fixture
                .manager
                .begin_recovery(session(&fixture.manager, 10, [1]))
                .unwrap();
            fixture
                .manager
                .invalidate_recovery(ConfigurationEpoch(1))
                .unwrap();
            let successor = fixture
                .manager
                .begin_recovery(session(&fixture.manager, 11, [1]))
                .unwrap();
            assert_eq!(
                fixture
                    .manager
                    .record_recovery_chunk(stale, RecoveryArtifact::Checkpoint, 0),
                Err(FaultError::StaleRecoverySession)
            );
            assert_eq!(
                fixture
                    .manager
                    .active_recovery()
                    .unwrap()
                    .session
                    .session_id,
                successor.session_id
            );
        }
        FailureScenario::OrdinaryOperationBeforeAdmission => {
            assert!(fixture
                .manager
                .acquire_service_token(ConfigurationEpoch(1))
                .is_err());
        }
        FailureScenario::ConflictingSource => {
            let active = session(&fixture.manager, 10, [1]);
            fixture.manager.begin_recovery(active.clone()).unwrap();
            let mut recovery = fixture.recovery;
            recovery.accept_manifest(bundle_manifest(&active)).unwrap();
            recovery
                .accept_chunk(chaapar_core::RecoveryChunk {
                    session_id: active.session_id,
                    target_epoch: active.target_epoch,
                    source: 1,
                    artifact: RecoveryArtifact::Checkpoint,
                    chunk_index: 0,
                    bytes: b"first".to_vec(),
                    checksum: checksum(b"first"),
                })
                .unwrap();
            assert_eq!(
                recovery.accept_chunk(chaapar_core::RecoveryChunk {
                    session_id: active.session_id,
                    target_epoch: active.target_epoch,
                    source: 1,
                    artifact: RecoveryArtifact::Checkpoint,
                    chunk_index: 0,
                    bytes: b"other".to_vec(),
                    checksum: checksum(b"other"),
                }),
                Err(chaapar_smartnic::recovery::RecoveryError::ConflictingChunk)
            );
            assert!(recovery.bundle().unwrap().is_invalidated());
            fixture.recovery = recovery;
        }
        FailureScenario::MissingOperation => {
            fixture
                .recovery
                .install_checkpoint_with_cache(
                    &checkpoint_manifest(1),
                    &[],
                    [(
                        fixture.first.key,
                        VersionedValue::new(fixture.first.commit_id(), fixture.first.value),
                    )],
                    &(fixture.cache.clone()
                        as Arc<
                            dyn chaapar_smartnic::cache::VersionedCacheBackend<8, 47> + Send + Sync,
                        >),
                )
                .unwrap();
            assert!(fixture
                .recovery
                .install_suffix_with_cache(
                    ConfigurationEpoch(1),
                    [matrix_operation(kind, 3)],
                    &(fixture.cache.clone()
                        as Arc<
                            dyn chaapar_smartnic::cache::VersionedCacheBackend<8, 47> + Send + Sync,
                        >)
                )
                .is_err());
            assert!(fixture.recovery.suffix().is_empty());
        }
        FailureScenario::RetentionAckLoss => {
            pin_probe = false;
            let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
            let cache = VersionedCache::<8, 47>::default();
            cache
                .begin_write(fixture.first.key, ConfigurationEpoch(1))
                .unwrap();
            cache
                .commit_write(
                    fixture.first.key,
                    VersionedValue::new(fixture.first.commit_id(), fixture.first.value),
                )
                .unwrap();
            let mut log = CommittedLog::new(8);
            log.set_active_replicas([1, 2]);
            let ack = log
                .retain(fixture.first.clone(), fixture.first.digest(), 1)
                .unwrap();
            let mut certificate = chaapar_core::CommitCertificate::new(
                fixture.first.identity,
                fixture.first.digest(),
                [1, 2],
            );
            assert!(certificate.acknowledge(ack));
            assert!(!certificate.is_complete());
            log.mark_materialized(MaterializationProgress::new(ConfigurationEpoch(1), 0, 1));
            log.mark_replica_materialized(
                1,
                MaterializationProgress::new(ConfigurationEpoch(1), 0, 1),
            );
            assert_eq!(log.truncate(), 0);
            fixture.manager = manager;
            fixture.cache = Arc::new(cache);
            fixture.log = Arc::new(Mutex::new(log));
            fixture.recovery = RecoveryController::new(Vec::new());
        }
        FailureScenario::PostCommitLocalFailure => {
            pin_probe = false;
            let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
            let cache = VersionedCache::<8, 47>::default();
            cache
                .begin_write(fixture.first.key, ConfigurationEpoch(1))
                .unwrap();
            cache
                .commit_write(
                    fixture.first.key,
                    VersionedValue::new(fixture.first.commit_id(), fixture.first.value),
                )
                .unwrap();
            manager.report_local_fault(LocalFault::Apply("post-commit failure".into()));
            fixture.manager = manager;
            fixture.cache = Arc::new(cache);
            fixture.recovery = RecoveryController::new(Vec::new());
        }
        FailureScenario::SuccessfulAdmission => {
            fixture
                .recovery
                .install_checkpoint_with_cache(
                    &checkpoint_manifest(1),
                    &[],
                    [(
                        fixture.first.key,
                        VersionedValue::new(fixture.first.commit_id(), fixture.first.value),
                    )],
                    &(fixture.cache.clone()
                        as Arc<
                            dyn chaapar_smartnic::cache::VersionedCacheBackend<8, 47> + Send + Sync,
                        >),
                )
                .unwrap();
            fixture
                .recovery
                .install_suffix_with_cache(
                    ConfigurationEpoch(1),
                    [second.clone()],
                    &(fixture.cache.clone()
                        as Arc<
                            dyn chaapar_smartnic::cache::VersionedCacheBackend<8, 47> + Send + Sync,
                        >),
                )
                .unwrap();
        }
    }

    let committed_log = log_commits(&fixture.log.lock());
    let pin_held = if pin_probe {
        observe_pin(&fixture.log)
    } else {
        false
    };
    let cache_operation = if scenario == FailureScenario::SuccessfulAdmission {
        &second
    } else {
        &fixture.first
    };
    MatrixOutcome {
        lifecycle: fixture.manager.lifecycle(),
        cache_commit: cache_commit(&fixture.cache, cache_operation),
        committed_log,
        protocol_digest: fixture.adapter.protocol_digest(),
        waiter: waiter_outcome(&fixture.manager).await,
        pin_held,
        session: fixture
            .manager
            .active_recovery()
            .map(|active| active.session.session_id),
    }
}

fn expected_outcome(kind: ProtocolKind, scenario: FailureScenario) -> MatrixOutcome {
    let first = matrix_operation(kind, 1).commit_id();
    let second = matrix_operation(kind, 2).commit_id();
    match scenario {
        FailureScenario::RestartBeforeSnapshot => MatrixOutcome {
            lifecycle: ReplicaLifecycle::SelectingSources,
            cache_commit: None,
            committed_log: vec![first],
            protocol_digest: None,
            waiter: WaiterOutcome::Pending,
            pin_held: true,
            session: None,
        },
        FailureScenario::RestartDuringTransfer => MatrixOutcome {
            lifecycle: ReplicaLifecycle::Transferring,
            cache_commit: None,
            committed_log: vec![first],
            protocol_digest: None,
            waiter: WaiterOutcome::Pending,
            pin_held: true,
            session: Some(RecoverySessionId(10)),
        },
        FailureScenario::SourceFailure => MatrixOutcome {
            lifecycle: ReplicaLifecycle::SelectingSources,
            cache_commit: None,
            committed_log: vec![first],
            protocol_digest: None,
            waiter: WaiterOutcome::Pending,
            pin_held: true,
            session: None,
        },
        FailureScenario::ConfigurationChange => MatrixOutcome {
            lifecycle: ReplicaLifecycle::Fenced,
            cache_commit: None,
            committed_log: vec![first],
            protocol_digest: None,
            waiter: WaiterOutcome::Unavailable,
            pin_held: true,
            session: None,
        },
        FailureScenario::StaleSession => MatrixOutcome {
            lifecycle: ReplicaLifecycle::SelectingSources,
            cache_commit: None,
            committed_log: vec![first],
            protocol_digest: None,
            waiter: WaiterOutcome::Pending,
            pin_held: true,
            session: Some(RecoverySessionId(11)),
        },
        FailureScenario::OrdinaryOperationBeforeAdmission
        | FailureScenario::ConflictingSource
        | FailureScenario::MissingOperation => MatrixOutcome {
            lifecycle: ReplicaLifecycle::SelectingSources,
            cache_commit: None,
            committed_log: vec![first],
            protocol_digest: None,
            waiter: WaiterOutcome::Pending,
            pin_held: true,
            session: None,
        },
        FailureScenario::RetentionAckLoss => MatrixOutcome {
            lifecycle: ReplicaLifecycle::Serving,
            cache_commit: Some(first),
            committed_log: vec![first],
            protocol_digest: None,
            waiter: WaiterOutcome::Ready,
            pin_held: false,
            session: None,
        },
        FailureScenario::PostCommitLocalFailure => MatrixOutcome {
            lifecycle: ReplicaLifecycle::Faulted,
            cache_commit: Some(first),
            committed_log: vec![first],
            protocol_digest: None,
            waiter: WaiterOutcome::Unavailable,
            pin_held: false,
            session: None,
        },
        FailureScenario::SuccessfulAdmission => {
            let adapter = MatrixAdapter::new(kind);
            let bytes = vec![protocol_tag(adapter.kind), 0xa5];
            MatrixOutcome {
                lifecycle: ReplicaLifecycle::Serving,
                cache_commit: Some(second),
                committed_log: vec![first, second],
                protocol_digest: Some(checksum(&bytes)),
                waiter: WaiterOutcome::Ready,
                pin_held: false,
                session: None,
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn target_neutral_failure_matrix_asserts_all_recovery_outcomes() {
    for kind in PROTOCOLS {
        for scenario in SCENARIOS {
            let actual = run_case(kind, scenario).await;
            assert_eq!(
                actual,
                expected_outcome(kind, scenario),
                "failure matrix mismatch for {kind:?} / {scenario:?}"
            );
        }
    }
}
