/* recovery.rs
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
use chaapar_core::checkpoint::{checksum, CheckpointManifest};
use chaapar_core::configuration::Configuration;
use chaapar_core::replication::{
    CommittedWrite, ProtocolAdapter, ProtocolError, ProtocolKind, ProtocolSnapshot,
    RecoveryArtifact, RecoveryBundleManifest, RecoveryChunk, ReplicationContext,
};
use chaapar_core::{
    ClientRequestId, CommitId, CommittedOperation, ConfigurationEpoch, Key,
    MaterializationProgress, NodeId, OperationIdentity, ProtocolPosition, ReadFence, RecoveryCut,
    RecoveryFrontier, RecoverySequence, RecoverySession, RecoverySessionId, RecoveryState,
    RecoveryToken, ReplicaLifecycle, VersionedValue,
};
use chaapar_smartnic::cache::{
    CacheError, CacheLookup, VersionedCache, VersionedCacheBackend, VersionedCacheHandle,
};
use chaapar_smartnic::fault_manager::FaultManager;
use chaapar_smartnic::recovery::{RecoveryBundleAssembler, RecoveryController, RecoveryError};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};

fn operation(index: u64) -> CommittedOperation<8, 47> {
    operation_from(1, index)
}

fn operation_from(origin: NodeId, index: u64) -> CommittedOperation<8, 47> {
    operation_at(ConfigurationEpoch(1), origin, index)
}

fn operation_at(
    epoch: ConfigurationEpoch,
    origin: NodeId,
    index: u64,
) -> CommittedOperation<8, 47> {
    CommittedOperation {
        identity: OperationIdentity::new(
            epoch,
            0,
            ClientRequestId {
                client: 1,
                sequence: index,
            },
            RecoverySequence::new(origin, index),
        ),
        protocol_position: ProtocolPosition::Raft { term: 1, index },
        key: index.to_le_bytes(),
        value: [index as u8; 47],
    }
}

fn cache() -> VersionedCacheHandle<8, 47> {
    Arc::new(VersionedCache::<8, 47>::default())
}

fn checkpoint_entries(end: u64) -> Vec<(Key<8>, VersionedValue<47>)> {
    (1..=end)
        .map(|index| {
            let operation = operation(index);
            (
                operation.key,
                VersionedValue::new(operation.commit_id(), operation.value),
            )
        })
        .collect()
}

struct NoopAdapter;

struct FailAfterOneCache {
    inner: VersionedCache<8, 47>,
    commits: AtomicUsize,
}

impl Default for FailAfterOneCache {
    fn default() -> Self {
        Self {
            inner: VersionedCache::default(),
            commits: AtomicUsize::new(0),
        }
    }
}

impl VersionedCacheBackend<8, 47> for FailAfterOneCache {
    fn begin_write(&self, key: Key<8>, epoch: ConfigurationEpoch) -> Result<(), CacheError> {
        self.inner.begin_write(key, epoch)
    }

    fn commit_write(&self, key: Key<8>, value: VersionedValue<47>) -> Result<(), CacheError> {
        if self.commits.fetch_add(1, Ordering::Relaxed) >= 1 {
            return Err(CacheError::ObjectTooLarge);
        }
        self.inner.commit_write(key, value)
    }

    fn abort_write(&self, key: &Key<8>, epoch: ConfigurationEpoch) {
        self.inner.abort_write(key, epoch)
    }

    fn get_at_least(&self, key: &Key<8>, fence: ReadFence) -> CacheLookup<47> {
        self.inner.get_at_least(key, fence)
    }

    fn install_snapshot(
        &self,
        _entries: &[(Key<8>, VersionedValue<47>)],
    ) -> Result<(), CacheError> {
        Err(CacheError::ObjectTooLarge)
    }
}

#[async_trait]
impl ProtocolAdapter<8, 47> for NoopAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<8, 47>,
        _request: ClientRequestId,
        _key: Key<8>,
        _value: [u8; 47],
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

    fn recovery_target(&self, _epoch: ConfigurationEpoch) -> Result<u64, ProtocolError> {
        Ok(u64::MAX)
    }

    fn recovery_validation(
        &self,
        epoch: ConfigurationEpoch,
        target: &[MaterializationProgress],
    ) -> Result<chaapar_core::RecoveryValidation, ProtocolError> {
        self.validate_recovered_state_for_target(epoch, target)?;
        Ok(chaapar_core::RecoveryValidation::new(
            true, true, true, true, true,
        ))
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
        _target: &[RecoveryFrontier],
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

struct RejectingAdapter {
    validations: Arc<AtomicUsize>,
    targets: Arc<AtomicUsize>,
    repairs: Arc<AtomicUsize>,
    indeterminate: bool,
    not_written: bool,
    apply_fault: bool,
    opaque_failure: bool,
}

struct BlockingValidationAdapter {
    started: Arc<Barrier>,
    release: Arc<Barrier>,
}

#[async_trait]
impl ProtocolAdapter<8, 47> for BlockingValidationAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<8, 47>,
        _request: ClientRequestId,
        _key: Key<8>,
        _value: [u8; 47],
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

    fn recovery_target(&self, _epoch: ConfigurationEpoch) -> Result<u64, ProtocolError> {
        Ok(u64::MAX)
    }

    fn recovery_validation(
        &self,
        _epoch: ConfigurationEpoch,
        _target: &[MaterializationProgress],
    ) -> Result<chaapar_core::RecoveryValidation, ProtocolError> {
        self.started.wait();
        self.release.wait();
        Ok(chaapar_core::RecoveryValidation::new(
            true, true, true, true, true,
        ))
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
        _target: &[RecoveryFrontier],
    ) -> Result<Vec<u8>, ProtocolError> {
        self.started.wait();
        self.release.wait();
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
impl ProtocolAdapter<8, 47> for RejectingAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<8, 47>,
        _request: ClientRequestId,
        _key: Key<8>,
        _value: [u8; 47],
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
        self.targets.fetch_add(1, Ordering::Relaxed);
        Ok(0)
    }

    fn repair_inflight_operations(&self, _epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        self.repairs.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn validate_recovered_state(&self, _epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        self.validations.fetch_add(1, Ordering::Relaxed);
        if self.apply_fault {
            Err(ProtocolError::LocalFault(chaapar_core::LocalFault::Apply(
                "recovery apply failed".into(),
            )))
        } else if self.indeterminate {
            Err(ProtocolError::PersistenceOutcome {
                outcome: chaapar_core::PersistenceOutcome::Indeterminate,
                message: "recovery persistence outcome is unknown".into(),
            })
        } else if self.not_written {
            Err(ProtocolError::LocalFault(
                chaapar_core::LocalFault::Persistence(chaapar_core::PersistenceOutcome::NotWritten),
            ))
        } else if self.opaque_failure {
            Err(ProtocolError::Message("recovery validation failed".into()))
        } else {
            Err(ProtocolError::RecoveryPending(
                "recovery state is not ready".into(),
            ))
        }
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
        token: RecoveryToken,
        _session: &RecoverySession,
        _active_members: &std::collections::BTreeSet<NodeId>,
    ) -> Result<(), ProtocolError> {
        self.repair_inflight_operations(token.epoch)
    }

    fn validate_state(
        &self,
        token: RecoveryToken,
        _target: &[RecoveryFrontier],
    ) -> Result<Vec<u8>, ProtocolError> {
        self.validate_recovered_state(token.epoch)?;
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

fn managed_recovery(target: MaterializationProgress) -> RecoveryController<8, 47> {
    let manager = Arc::new(FaultManager::new_recovering(1, target.epoch));
    RecoveryController::new_with_fault_manager(vec![target], manager)
        .with_adapter(Arc::new(NoopAdapter))
}

fn bundle_session(session_id: RecoverySessionId) -> RecoverySession {
    RecoverySession {
        session_id,
        target_epoch: ConfigurationEpoch(1),
        target_configuration_digest: 1,
        recovering_replica: 1,
        selected_sources: [2].into_iter().collect(),
        per_shard_targets: vec![RecoveryFrontier::new(ConfigurationEpoch(1), 0, [2])],
    }
}

fn bundle_manifest(session: &RecoverySession) -> RecoveryBundleManifest {
    let chunk_counts = [
        (RecoveryArtifact::Checkpoint, 1),
        (RecoveryArtifact::HostProgress, 1),
        (RecoveryArtifact::CommittedSuffix, 1),
        (RecoveryArtifact::ProtocolSnapshot, 1),
    ]
    .into_iter()
    .collect();
    let sources = [
        (RecoveryArtifact::Checkpoint, 2),
        (RecoveryArtifact::HostProgress, 2),
        (RecoveryArtifact::CommittedSuffix, 2),
        (RecoveryArtifact::ProtocolSnapshot, 2),
    ]
    .into_iter()
    .collect();
    RecoveryBundleManifest {
        session: session.clone(),
        cut: RecoveryCut {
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

#[test]
fn conflicting_duplicate_chunk_invalidates_without_live_publication() {
    let session = bundle_session(RecoverySessionId(31));
    let mut recovery = RecoveryBundleAssembler::<8, 47>::new(session.clone());
    recovery.accept_manifest(bundle_manifest(&session)).unwrap();
    recovery
        .accept_chunk(RecoveryChunk {
            session_id: session.session_id,
            target_epoch: session.target_epoch,
            source: 2,
            artifact: RecoveryArtifact::Checkpoint,
            chunk_index: 0,
            bytes: b"first".to_vec(),
            checksum: checksum(b"first"),
        })
        .unwrap();

    assert_eq!(
        recovery.accept_chunk(RecoveryChunk {
            session_id: session.session_id,
            target_epoch: session.target_epoch,
            source: 2,
            artifact: RecoveryArtifact::Checkpoint,
            chunk_index: 0,
            bytes: b"other".to_vec(),
            checksum: checksum(b"other"),
        }),
        Err(RecoveryError::ConflictingChunk)
    );
    assert!(!recovery.can_serve());
    assert!(recovery.live_checkpoint().is_none());
}

#[test]
fn recovering_replica_is_not_admitted_before_suffix_installation() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 8);
    let mut recovery = managed_recovery(target);
    let cache = cache();
    let mut per_shard_index = BTreeMap::new();
    per_shard_index.insert(0, 5);
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index,
        byte_len: 0,
        checksum: checksum(&[]),
    };
    recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(5), &cache)
        .unwrap();
    assert_eq!(recovery.state(), RecoveryState::Recovering);
    recovery
        .install_suffix_with_cache(ConfigurationEpoch(1), (6..=8).map(operation), &cache)
        .unwrap();
    assert!(recovery.can_serve());
}

#[test]
fn recovery_rejects_non_contiguous_suffixes() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 3);
    let mut recovery = managed_recovery(target);
    let cache = cache();
    let mut per_shard_index = BTreeMap::new();
    per_shard_index.insert(0, 1);
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index,
        byte_len: 0,
        checksum: checksum(&[]),
    };
    recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache)
        .unwrap();
    assert!(recovery
        .install_suffix_with_cache(ConfigurationEpoch(1), [operation(3)], &cache)
        .is_err());
}

#[test]
fn recovery_rejects_missing_or_bad_checkpoint_without_admitting() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let mut recovery = managed_recovery(target);
    assert!(!recovery.can_serve());

    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 0)].into_iter().collect(),
        byte_len: 1,
        checksum: checksum(&[9]),
    };
    assert_eq!(
        recovery.install_checkpoint(&manifest, &[]),
        Err(chaapar_smartnic::recovery::RecoveryError::Length)
    );
    assert!(!recovery.can_serve());
    assert_eq!(
        recovery.install_checkpoint(&manifest, &[8]),
        Err(chaapar_smartnic::recovery::RecoveryError::Checksum)
    );
    assert!(!recovery.can_serve());
}

#[test]
fn invalid_suffix_is_atomic_and_source_can_retry() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 3);
    let mut recovery = managed_recovery(target);
    let cache = cache();
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache)
        .unwrap();
    assert!(recovery
        .install_suffix_with_cache(ConfigurationEpoch(1), [operation(2), operation(4)], &cache)
        .is_err());
    assert!(recovery.suffix().is_empty());
    recovery
        .install_suffix_with_cache(ConfigurationEpoch(1), [operation(2), operation(3)], &cache)
        .unwrap();
    assert!(recovery.can_serve());
}

#[test]
fn recovery_source_failure_does_not_admit() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let mut recovery = managed_recovery(target);
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 0)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    let error = recovery
        .install_checkpoint_file("/definitely/missing/checkpoint", &manifest)
        .unwrap_err();
    assert!(matches!(
        error,
        chaapar_smartnic::recovery::RecoveryError::Io(_)
    ));
    assert!(!recovery.can_serve());
}

#[test]
fn checkpoint_and_suffix_rebuild_the_versioned_cache_before_serving() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 2);
    let mut recovery = managed_recovery(target);
    let cache: VersionedCacheHandle<8, 47> = Arc::new(VersionedCache::<8, 47>::default());
    let key: Key<8> = [7; 8];
    let checkpoint = VersionedValue::new(CommitId::new(ConfigurationEpoch(1), 0, 1), [1; 47]);
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    recovery
        .install_checkpoint_with_cache(&manifest, &[], [(key, checkpoint)], &cache)
        .unwrap();
    assert!(!recovery.can_serve());
    let mut suffix = operation(2);
    suffix.key = key;
    recovery
        .install_suffix_with_cache(ConfigurationEpoch(1), [suffix], &cache)
        .unwrap();
    assert!(recovery.can_serve());
    assert!(matches!(
        cache.get_at_least(&key, ReadFence::at_least(CommitId::new(ConfigurationEpoch(1), 0, 1))),
        CacheLookup::Hit(value) if value.commit.index == 2
    ));
}

#[test]
fn checkpoint_rejects_a_gap_inside_a_target_shard_prefix() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 5);
    let mut recovery = managed_recovery(target);
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 5)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    let entries = [1, 2, 4, 5].into_iter().map(|index| {
        let operation = operation(index);
        (
            operation.key,
            VersionedValue::new(operation.commit_id(), operation.value),
        )
    });

    assert_eq!(
        recovery.install_checkpoint_with_cache(&manifest, &[], entries, &cache()),
        Err(chaapar_smartnic::recovery::RecoveryError::CacheIncomplete)
    );
}

#[test]
fn invalid_atomic_checkpoint_does_not_replace_existing_file() {
    let dir = std::env::temp_dir().join(format!("chaapar-recovery-{}", std::process::id()));
    let path = dir.join("checkpoint");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(&path, b"old").unwrap();
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let mut recovery = managed_recovery(target);
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 2)].into_iter().collect(),
        byte_len: 3,
        checksum: checksum(b"new"),
    };
    assert!(recovery
        .install_checkpoint_atomic(&path, &manifest, b"new")
        .is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"old");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn cache_failure_does_not_replace_the_live_checkpoint_file() {
    let dir = std::env::temp_dir().join(format!("chaapar-cache-failure-{}", std::process::id()));
    let path = dir.join("checkpoint");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(&path, b"old").unwrap();
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let mut recovery = managed_recovery(target);
    let cache = cache();
    let key = operation(1).key;
    cache
        .begin_write_owned(
            key,
            ConfigurationEpoch(1),
            ClientRequestId {
                client: 0,
                sequence: 1,
            },
        )
        .unwrap();
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };

    assert!(matches!(
        recovery.install_checkpoint_atomic_with_cache(
            &path,
            &manifest,
            &[],
            checkpoint_entries(1),
            &cache
        ),
        Err(chaapar_smartnic::recovery::RecoveryError::Cache(_))
    ));
    assert_eq!(std::fs::read(&path).unwrap(), b"old");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn checkpoint_cache_installation_rolls_back_earlier_entries_on_failure() {
    let dir =
        std::env::temp_dir().join(format!("chaapar-cache-transaction-{}", std::process::id()));
    let path = dir.join("checkpoint");
    std::fs::create_dir_all(&dir).unwrap();
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 2);
    let mut recovery = managed_recovery(target);
    let cache = Arc::new(FailAfterOneCache::default());
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 2)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };

    assert!(matches!(
        recovery.install_checkpoint_atomic_with_cache(
            &path,
            &manifest,
            &[],
            checkpoint_entries(2),
            &(cache.clone() as VersionedCacheHandle<8, 47>)
        ),
        Err(chaapar_smartnic::recovery::RecoveryError::Cache(_))
    ));
    assert!(matches!(
        cache.get_at_least(
            &operation(1).key,
            ReadFence::at_least(CommitId::new(ConfigurationEpoch(1), 0, 1))
        ),
        CacheLookup::Miss
    ));
    assert!(!path.exists());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn cacheless_valid_install_entry_points_never_admit() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 0)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    let mut recovery = managed_recovery(target);
    assert_eq!(
        recovery.install_checkpoint(&manifest, &[]),
        Err(chaapar_smartnic::recovery::RecoveryError::CacheRequired)
    );
    assert_eq!(
        recovery.install_suffix(ConfigurationEpoch(1), [operation(1)]),
        Err(chaapar_smartnic::recovery::RecoveryError::CacheRequired)
    );
    let dir = std::env::temp_dir().join(format!("chaapar-cacheless-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("checkpoint");
    std::fs::write(&path, []).unwrap();
    assert_eq!(
        recovery.install_checkpoint_file(&path, &manifest),
        Err(chaapar_smartnic::recovery::RecoveryError::CacheRequired)
    );
    assert_eq!(
        recovery.install_checkpoint_atomic(&path, &manifest, &[]),
        Err(chaapar_smartnic::recovery::RecoveryError::CacheRequired)
    );
    assert!(!recovery.can_serve());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn empty_cache_entries_cannot_materialize_a_nonempty_checkpoint() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 2);
    let mut recovery = RecoveryController::<8, 47>::new(vec![target]);
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 2)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    assert_eq!(
        recovery.install_checkpoint_with_cache(&manifest, &[], std::iter::empty(), &cache()),
        Err(chaapar_smartnic::recovery::RecoveryError::CacheIncomplete)
    );
    let dir = std::env::temp_dir().join(format!("chaapar-incomplete-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("checkpoint");
    std::fs::write(&path, []).unwrap();
    assert_eq!(
        recovery.install_checkpoint_file_with_cache(&path, &manifest, std::iter::empty(), &cache()),
        Err(chaapar_smartnic::recovery::RecoveryError::CacheIncomplete)
    );
    assert_eq!(
        recovery.install_checkpoint_atomic_with_cache(
            &path,
            &manifest,
            &[],
            std::iter::empty(),
            &cache()
        ),
        Err(chaapar_smartnic::recovery::RecoveryError::CacheIncomplete)
    );
    assert_eq!(std::fs::read(&path).unwrap(), b"");
    let _ = std::fs::remove_dir_all(dir);
    assert!(!recovery.can_serve());
}

#[test]
fn unpublished_checkpoint_failure_does_not_fault_the_replica() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    let mut recovery = RecoveryController::new_with_fault_manager(vec![target], manager.clone())
        .with_adapter(Arc::new(NoopAdapter));
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    let path = std::env::temp_dir()
        .join(format!("chaapar-missing-checkpoint-{}", std::process::id()))
        .join("checkpoint");

    assert!(matches!(
        recovery.install_checkpoint_atomic_with_cache(
            &path,
            &manifest,
            &[],
            checkpoint_entries(1),
            &cache()
        ),
        Err(chaapar_smartnic::recovery::RecoveryError::Io(_))
    ));
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Recovering);
}

#[test]
fn recovery_without_fault_manager_never_enters_serving() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let mut recovery = RecoveryController::<8, 47>::new(vec![target]);
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };

    recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache())
        .unwrap();
    assert!(!recovery.can_serve());
}

#[test]
fn recovery_enters_serving_only_after_fault_manager_admission() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    let mut recovery = RecoveryController::new_with_fault_manager(vec![target], manager.clone())
        .with_adapter(Arc::new(NoopAdapter));
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache())
        .unwrap();
    assert!(recovery.can_serve());
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[test]
fn recovery_requires_adapter_validation_before_serving() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    let validations = Arc::new(AtomicUsize::new(0));
    let targets = Arc::new(AtomicUsize::new(0));
    let repairs = Arc::new(AtomicUsize::new(0));
    let mut recovery = RecoveryController::new_with_fault_manager(vec![target], manager)
        .with_adapter(Arc::new(RejectingAdapter {
            validations: validations.clone(),
            targets: targets.clone(),
            repairs: repairs.clone(),
            indeterminate: false,
            not_written: false,
            apply_fault: false,
            opaque_failure: false,
        }));
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };

    recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache())
        .unwrap();
    assert!(!recovery.can_serve());
    assert_eq!(validations.load(Ordering::Relaxed), 1);
    assert_eq!(targets.load(Ordering::Relaxed), 1);
    assert_eq!(repairs.load(Ordering::Relaxed), 1);
}

#[test]
fn synthetic_all_true_validation_cannot_admit_without_recovery_controller() {
    let manager = FaultManager::new_recovering(1, ConfigurationEpoch(1));

    assert!(matches!(
        manager.admit_recovered(
            ConfigurationEpoch(1),
            chaapar_core::RecoveryValidation::new(true, true, true, true, true),
        ),
        Err(chaapar_core::FaultError::Recovery(message))
            if message.contains("RecoveryController")
    ));
    assert_ne!(manager.lifecycle(), ReplicaLifecycle::Serving);
}

#[test]
fn indeterminate_recovery_hook_faults_and_quarantines_the_replica() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    let mut recovery = RecoveryController::new_with_fault_manager(vec![target], manager.clone())
        .with_adapter(Arc::new(RejectingAdapter {
            validations: Arc::new(AtomicUsize::new(0)),
            targets: Arc::new(AtomicUsize::new(0)),
            repairs: Arc::new(AtomicUsize::new(0)),
            indeterminate: true,
            not_written: false,
            apply_fault: false,
            opaque_failure: false,
        }));
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };

    let error = recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache())
        .unwrap_err();

    assert!(matches!(
        error,
        chaapar_smartnic::recovery::RecoveryError::Admission(_)
    ));
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Faulted);
    assert!(!recovery.can_serve());
}

#[test]
fn recovery_apply_failure_is_faulted_and_unavailable() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    let mut recovery = RecoveryController::new_with_fault_manager(vec![target], manager.clone())
        .with_adapter(Arc::new(RejectingAdapter {
            validations: Arc::new(AtomicUsize::new(0)),
            targets: Arc::new(AtomicUsize::new(0)),
            repairs: Arc::new(AtomicUsize::new(0)),
            indeterminate: false,
            not_written: false,
            apply_fault: true,
            opaque_failure: false,
        }));
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };

    let error = recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache())
        .unwrap_err();

    assert!(matches!(
        error,
        chaapar_smartnic::recovery::RecoveryError::Admission(_)
    ));
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Faulted);
    assert_eq!(
        manager.acquire_service_token(ConfigurationEpoch(1)),
        Err(chaapar_core::FaultError::Unavailable)
    );
}

#[test]
fn opaque_recovery_hook_errors_fault_instead_of_retrying() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    let mut recovery = RecoveryController::new_with_fault_manager(vec![target], manager.clone())
        .with_adapter(Arc::new(RejectingAdapter {
            validations: Arc::new(AtomicUsize::new(0)),
            targets: Arc::new(AtomicUsize::new(0)),
            repairs: Arc::new(AtomicUsize::new(0)),
            indeterminate: false,
            not_written: false,
            apply_fault: false,
            opaque_failure: true,
        }));
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };

    let error = recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache())
        .unwrap_err();

    assert!(matches!(
        error,
        chaapar_smartnic::recovery::RecoveryError::Admission(_)
    ));
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Faulted);
    assert!(!recovery.can_serve());
}

#[test]
fn definitive_not_written_recovery_hook_stays_retryable() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    let mut recovery = RecoveryController::new_with_fault_manager(vec![target], manager.clone())
        .with_adapter(Arc::new(RejectingAdapter {
            validations: Arc::new(AtomicUsize::new(0)),
            targets: Arc::new(AtomicUsize::new(0)),
            repairs: Arc::new(AtomicUsize::new(0)),
            indeterminate: false,
            not_written: true,
            apply_fault: false,
            opaque_failure: false,
        }));
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };

    recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache())
        .unwrap();

    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Recovering);
    assert!(!recovery.can_serve());
}

#[test]
fn configured_joiner_cannot_bypass_state_transfer_with_complete_flags() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![1],
        Default::default(),
        Default::default(),
    )
    .with_recovery_targets([(1, vec![target])]);
    let bypass = FaultManager::new(1, configuration.clone());
    assert!(matches!(
        bypass.admit_recovered(
            ConfigurationEpoch(1),
            chaapar_core::RecoveryValidation::new(true, true, true, true, true),
        ),
        Err(chaapar_core::FaultError::Recovery(_))
    ));
    assert_ne!(bypass.lifecycle(), ReplicaLifecycle::Serving);

    let manager = Arc::new(FaultManager::new(1, configuration));
    let mut recovery = RecoveryController::new_with_fault_manager(vec![target], manager.clone())
        .with_adapter(Arc::new(NoopAdapter));
    assert!(!recovery.can_serve());
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache())
        .unwrap();
    assert!(recovery.can_serve());
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Serving);
}

#[test]
fn successful_recovery_releases_its_committed_log_pin() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    let log = Arc::new(parking_lot::Mutex::new(
        chaapar_smartnic::committed_log::CommittedLog::<8, 47>::new(8),
    ));
    log.lock().append(operation(1)).unwrap();
    let mut recovery = RecoveryController::new_with_fault_manager(vec![target], manager)
        .with_adapter(Arc::new(NoopAdapter))
        .with_committed_log(log.clone(), 1, operation(1).commit_id());
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };

    recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache())
        .unwrap();
    log.lock()
        .mark_materialized(MaterializationProgress::new(ConfigurationEpoch(1), 0, 1));
    assert_eq!(log.lock().truncate(), 1);
}

#[test]
fn fenced_recovery_race_retains_its_committed_log_pin() {
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    let log = Arc::new(parking_lot::Mutex::new(
        chaapar_smartnic::committed_log::CommittedLog::<8, 47>::new(8),
    ));
    log.lock().append(operation(1)).unwrap();
    let started = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let recovery = RecoveryController::new_with_fault_manager(vec![target], manager.clone())
        .with_adapter(Arc::new(BlockingValidationAdapter {
            started: started.clone(),
            release: release.clone(),
        }))
        .with_committed_log(log.clone(), 1, operation(1).commit_id());
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };

    let worker = std::thread::spawn(move || {
        let mut recovery = recovery;
        recovery.install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache())
    });
    started.wait();
    manager.fence();
    release.wait();

    let result = worker.join().unwrap();
    assert!(
        matches!(
            result,
            Err(chaapar_smartnic::recovery::RecoveryError::Admission(_))
        ),
        "unexpected result: {result:?}"
    );
    log.lock()
        .mark_materialized(MaterializationProgress::new(ConfigurationEpoch(1), 0, 1));
    assert_eq!(log.lock().truncate(), 0);
}

#[test]
fn checkpoint_must_cover_every_target_shard_before_progress_can_admit() {
    let targets = vec![
        MaterializationProgress::new(ConfigurationEpoch(1), 0, 1),
        MaterializationProgress::new(ConfigurationEpoch(1), 1, 1),
    ];
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    let mut recovery = RecoveryController::new_with_fault_manager(targets, manager.clone())
        .with_adapter(Arc::new(NoopAdapter));
    let manifest = CheckpointManifest {
        epoch: ConfigurationEpoch(1),
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };

    assert_eq!(
        recovery.install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache()),
        Err(chaapar_smartnic::recovery::RecoveryError::Manifest)
    );
    assert_eq!(
        recovery.mark_progress(MaterializationProgress::new(ConfigurationEpoch(1), 1, 1)),
        Err(chaapar_smartnic::recovery::RecoveryError::CacheRequired)
    );
    assert!(!recovery.can_serve());
    assert_eq!(
        manager.lifecycle(),
        chaapar_core::ReplicaLifecycle::Recovering
    );
}

#[test]
fn recovery_progress_is_tracked_independently_for_each_shard() {
    let epoch = ConfigurationEpoch(1);
    let targets = vec![
        MaterializationProgress::new(epoch, 0, 2),
        MaterializationProgress::new(epoch, 1, 2),
    ];
    let manager = Arc::new(FaultManager::new_recovering(1, epoch));
    let mut recovery = RecoveryController::new_with_fault_manager(targets, manager)
        .with_adapter(Arc::new(NoopAdapter));
    let cache = cache();
    let shard0_checkpoint = operation(1);
    let mut shard1_checkpoint = operation(1);
    shard1_checkpoint.identity = OperationIdentity::new(
        epoch,
        1,
        shard1_checkpoint.identity.request,
        RecoverySequence::new(1, 1),
    );
    shard1_checkpoint.key = [101; 8];
    let manifest = CheckpointManifest {
        epoch,
        per_shard_index: [(0, 1), (1, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    recovery
        .install_checkpoint_with_cache(
            &manifest,
            &[],
            [
                (
                    shard0_checkpoint.key,
                    VersionedValue::new(shard0_checkpoint.commit_id(), shard0_checkpoint.value),
                ),
                (
                    shard1_checkpoint.key,
                    VersionedValue::new(shard1_checkpoint.commit_id(), shard1_checkpoint.value),
                ),
            ],
            &cache,
        )
        .unwrap();

    let mut shard0_suffix = operation(2);
    shard0_suffix.key = [102; 8];
    let mut shard1_suffix = operation(2);
    shard1_suffix.identity = OperationIdentity::new(
        epoch,
        1,
        shard1_suffix.identity.request,
        RecoverySequence::new(1, 2),
    );
    shard1_suffix.key = [103; 8];
    recovery
        .install_suffix_with_cache(epoch, [shard0_suffix], &cache)
        .unwrap();
    assert_eq!(recovery.state(), RecoveryState::Recovering);
    recovery
        .install_suffix_with_cache(epoch, [shard1_suffix], &cache)
        .unwrap();
    assert_eq!(recovery.state(), RecoveryState::Serving);
}

#[test]
fn controller_admits_actual_multi_origin_frontiers_without_flattening_sources() {
    let epoch = ConfigurationEpoch(3);
    let mut target = RecoveryFrontier::new(epoch, 0, [2, 3]);
    target.observe(RecoverySequence::new(2, 2));
    target.observe(RecoverySequence::new(3, 1));
    let manager = Arc::new(FaultManager::new_recovering_with_members(
        1,
        epoch,
        [1, 2, 3],
    ));
    manager
        .begin_recovery(RecoverySession {
            session_id: RecoverySessionId(32),
            target_epoch: epoch,
            target_configuration_digest: manager.configuration_digest(),
            recovering_replica: 1,
            selected_sources: [2, 3].into_iter().collect(),
            per_shard_targets: vec![target],
        })
        .unwrap();
    let mut recovery = RecoveryController::new_with_fault_manager(
        vec![MaterializationProgress::new(epoch, 0, 2)],
        manager.clone(),
    )
    .with_adapter(Arc::new(NoopAdapter));
    let cache = cache();
    let manifest = CheckpointManifest {
        epoch,
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    recovery
        .install_checkpoint_with_cache(
            &manifest,
            &[],
            [(
                operation_at(epoch, 3, 1).key,
                VersionedValue::new(
                    operation_at(epoch, 3, 1).commit_id(),
                    operation_at(epoch, 3, 1).value,
                ),
            )],
            &cache,
        )
        .unwrap();
    recovery
        .record_staged_frontiers([{
            let mut checkpoint = RecoveryFrontier::new(epoch, 0, [2, 3]);
            checkpoint.observe(RecoverySequence::new(3, 1));
            checkpoint
        }])
        .unwrap();
    recovery
        .install_suffix_with_cache(epoch, [operation_at(epoch, 2, 2)], &cache)
        .unwrap();

    assert!(recovery.can_serve());
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn admission_publishes_cache_log_and_protocol_state_before_releasing_pin() {
    let epoch = ConfigurationEpoch(1);
    let target = MaterializationProgress::new(epoch, 0, 2);
    let manager = Arc::new(FaultManager::new_recovering(1, epoch));
    let cache = cache();
    let log = Arc::new(parking_lot::Mutex::new(
        chaapar_smartnic::committed_log::CommittedLog::<8, 47>::new(8),
    ));
    log.lock().append(operation(1)).unwrap();
    let mut recovery = RecoveryController::new_with_fault_manager(vec![target], manager.clone())
        .with_adapter(Arc::new(NoopAdapter))
        .with_committed_log(log.clone(), 1, operation(1).commit_id());
    let manifest = CheckpointManifest {
        epoch,
        per_shard_index: [(0, 1)].into_iter().collect(),
        byte_len: 0,
        checksum: checksum(&[]),
    };

    recovery
        .install_checkpoint_with_cache(&manifest, &[], checkpoint_entries(1), &cache)
        .unwrap();
    recovery
        .install_suffix_with_cache(epoch, [operation(2)], &cache)
        .unwrap();

    assert_eq!(recovery.state(), RecoveryState::Serving);
    assert!(recovery.can_serve());
    assert_eq!(manager.lifecycle(), ReplicaLifecycle::Serving);
    assert!(manager.recovery_session().is_none());
    assert!(recovery.staged().is_none());
    assert!(matches!(
        cache.get_at_least(
            &operation(2).key,
            ReadFence::at_least(operation(2).commit_id())
        ),
        CacheLookup::Hit(value) if value.commit == operation(2).commit_id()
    ));
    assert_eq!(
        log.lock()
            .iter()
            .map(CommittedOperation::commit_id)
            .collect::<Vec<_>>(),
        vec![operation(1).commit_id(), operation(2).commit_id()]
    );
    assert!(manager.wait_for_service(epoch).await.is_ok());
    log.lock().mark_materialized(target);
    assert_eq!(log.lock().truncate(), 2);
}
