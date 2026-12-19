// Copyright (C) 2025 M. R. Siavash Katebzadeh <mr@katebzadeh.xyz>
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
use chaapar_core::replication::{
    CommittedWrite, ProtocolAdapter, ProtocolError, ProtocolKind, ProtocolSnapshot,
    ReplicationContext,
};
use chaapar_core::transport::TransportError;
use chaapar_core::{
    ClientRequestId, CommitCertificate, CommitId, CommittedOperation, ConfigurationEpoch,
    ConsensusMessage, FaultError, Key, MaterializationProgress, Message, NodeId, OperationIdentity,
    PersistenceOutcome, ProtocolPosition, ReadFence, RecoveryCut, RecoveryFrontier,
    RecoverySequence, RecoverySession, RecoveryToken, RetentionAck, Transport, Value,
    VersionedValue,
};
use chaapar_smartnic::cache::{CacheLookup, VersionedCache, VersionedCacheHandle};
use chaapar_smartnic::committed_log::CommittedLog;
use chaapar_smartnic::configuration::ConfigurationCoordinator;
use chaapar_smartnic::controller::{ConsistencyController, ControllerError};
use chaapar_smartnic::fault_manager::{FaultManager, FaultManagerConfig};
use chaapar_smartnic::log_manager::{LogManager, WriteSink};
use chaapar_smartnic::pending::PendingWrites;
use chaapar_smartnic::recovery::RecoveryController;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

const K: usize = 8;
const V: usize = 47;
const L: usize = 64;
const B: usize = 4;

fn key() -> Key<K> {
    *b"key00000"
}

fn value(byte: u8) -> Value<V> {
    [byte; V]
}

fn test_operation(
    id: CommitId,
    request: ClientRequestId,
    key: Key<K>,
    value: Value<V>,
) -> CommittedOperation<K, V> {
    CommittedOperation {
        identity: OperationIdentity::new(
            id.epoch,
            id.shard,
            request,
            RecoverySequence::new(0, id.index),
        ),
        protocol_position: ProtocolPosition::Raft {
            term: id.epoch.0,
            index: id.index,
        },
        key,
        value,
    }
}

fn test_certificate(
    operation: &CommittedOperation<K, V>,
    replicas: impl IntoIterator<Item = u64>,
) -> CommitCertificate {
    let digest = operation.digest();
    let replicas: Vec<_> = replicas.into_iter().collect();
    let mut certificate = CommitCertificate::new(operation.identity, digest, replicas.clone());
    for replica in replicas {
        certificate.acknowledge(RetentionAck {
            identity: operation.identity,
            digest,
            replica,
        });
    }
    certificate
}

struct RecordingTransport {
    events: Arc<Mutex<Vec<String>>>,
}

struct GateTransport {
    sends: Arc<AtomicUsize>,
    started: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
}

#[async_trait]
impl Transport<K, V> for GateTransport {
    async fn send(&self, _target: u64, _message: Message<K, V>) -> Result<(), TransportError> {
        if self.sends.fetch_add(1, Ordering::Relaxed) == 0 {
            if let Some(started) = self.started.lock().take() {
                let _ = started.send(());
            }
            let release = self.release.lock().take();
            if let Some(release) = release {
                let _ = release.await;
            }
        }
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

#[async_trait]
impl Transport<K, V> for RecordingTransport {
    async fn send(&self, _target: u64, message: Message<K, V>) -> Result<(), TransportError> {
        if matches!(
            message,
            Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
                message: ConsensusMessage::RetainCommitted { .. },
                ..
            })
        ) {
            self.events.lock().push("remote-retain".into());
        }
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

struct RecordingAdapter {
    events: Arc<Mutex<Vec<String>>>,
    retaining_replicas: Vec<u64>,
}

struct NoopSink;

struct RecoveryAdapter;

#[async_trait]
impl ProtocolAdapter<K, V> for RecoveryAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _request: ClientRequestId,
        _key: Key<K>,
        _value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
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

fn admit_empty_recovery(manager: Arc<FaultManager>, epoch: ConfigurationEpoch) {
    let mut recovery = RecoveryController::new_with_fault_manager(Vec::new(), manager)
        .with_adapter(Arc::new(RecoveryAdapter));
    let manifest = CheckpointManifest {
        epoch,
        per_shard_index: BTreeMap::new(),
        byte_len: 0,
        checksum: checksum(&[]),
    };
    let cache: VersionedCacheHandle<K, V> = Arc::new(VersionedCache::default());
    recovery
        .install_checkpoint_with_cache(&manifest, &[], std::iter::empty(), &cache)
        .unwrap();
}

#[async_trait]
impl WriteSink<K, V> for NoopSink {}

#[async_trait]
impl ProtocolAdapter<K, V> for RecordingAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        self.events.lock().push("protocol-commit".into());
        let id = CommitId::new(ConfigurationEpoch::ZERO, 0, 1);
        let operation = test_operation(id, request, key, value);
        Ok(CommittedWrite {
            certificate: test_certificate(&operation, self.retaining_replicas.clone()),
            operation,
        })
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
    ) -> Result<ReadFence, ProtocolError> {
        Ok(ReadFence::at_least(CommitId::new(
            ConfigurationEpoch::ZERO,
            0,
            1,
        )))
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
}

struct ErrorAdapter;

struct RetryableTransitionAdapter {
    indeterminate: bool,
    rollback_error: bool,
}

struct PersistenceErrorAdapter {
    outcome: PersistenceOutcome,
    fault_manager: Option<Arc<FaultManager>>,
}

#[async_trait]
impl ProtocolAdapter<K, V> for ErrorAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _request: ClientRequestId,
        _key: Key<K>,
        _value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        Err(ProtocolError::Message("abort".into()))
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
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
}

#[async_trait]
impl ProtocolAdapter<K, V> for RetryableTransitionAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _request: ClientRequestId,
        _key: Key<K>,
        _value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
    ) -> Result<ReadFence, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn on_epoch_change(
        &self,
        _old: ConfigurationEpoch,
        _new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if self.indeterminate {
            Err(ProtocolError::PersistenceOutcome {
                outcome: PersistenceOutcome::Indeterminate,
                message: "injected indeterminate transition failure".into(),
            })
        } else {
            Err(ProtocolError::Message("service token is stale".into()))
        }
    }

    async fn rollback_epoch_change(
        &self,
        _old: ConfigurationEpoch,
        _new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if self.rollback_error {
            Err(ProtocolError::Message("service token is stale".into()))
        } else {
            Ok(())
        }
    }
}

#[async_trait]
impl ProtocolAdapter<K, V> for PersistenceErrorAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _request: ClientRequestId,
        _key: Key<K>,
        _value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        if self.outcome == PersistenceOutcome::Indeterminate {
            if let Some(manager) = &self.fault_manager {
                let _ = manager.report_local_fault(chaapar_core::LocalFault::Persistence(
                    PersistenceOutcome::Indeterminate,
                ));
            }
        }
        Err(ProtocolError::PersistenceOutcome {
            outcome: self.outcome,
            message: "injected persistence failure".into(),
        })
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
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
}

struct NetworkErrorAdapter;

#[async_trait]
impl ProtocolAdapter<K, V> for NetworkErrorAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _request: ClientRequestId,
        _key: Key<K>,
        _value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        Err(ProtocolError::Message(
            "Network error: peer unavailable".into(),
        ))
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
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
}

struct ReadFenceAdapter;

#[async_trait]
impl ProtocolAdapter<K, V> for ReadFenceAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _request: ClientRequestId,
        _key: Key<K>,
        _value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
    ) -> Result<ReadFence, ProtocolError> {
        Ok(ReadFence::at_least(CommitId::new(
            ConfigurationEpoch::ZERO,
            0,
            7,
        )))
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
}

struct ContextAdapter {
    node: Arc<Mutex<Option<u64>>>,
    overlay: Arc<Mutex<Option<Arc<chaapar_core::net::DigraphOverlay>>>>,
    epochs: Arc<Mutex<Vec<(ConfigurationEpoch, ConfigurationEpoch)>>>,
}

#[async_trait]
impl ProtocolAdapter<K, V> for ContextAdapter {
    async fn commit_write(
        &self,
        ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        *self.node.lock() = Some(ctx.node_id);
        *self.overlay.lock() = Some(ctx.overlay.clone());
        let id = CommitId::new(ctx.epoch, 0, 1);
        let operation = test_operation(id, request, key, value);
        Ok(CommittedWrite {
            certificate: test_certificate(&operation, [ctx.node_id]),
            operation,
        })
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
    ) -> Result<ReadFence, ProtocolError> {
        Ok(ReadFence::at_least(CommitId::new(
            ConfigurationEpoch::ZERO,
            0,
            0,
        )))
    }

    async fn on_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        self.epochs.lock().push((old, new));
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
}

struct BlockingAdapter {
    started: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
}

#[async_trait]
impl ProtocolAdapter<K, V> for BlockingAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        if let Some(started) = self.started.lock().take() {
            let _ = started.send(());
        }
        let release = self.release.lock().take();
        if let Some(release) = release {
            let _ = release.await;
        }
        let id = CommitId::new(ConfigurationEpoch::ZERO, 0, 1);
        let operation = test_operation(id, request, key, value);
        Ok(CommittedWrite {
            certificate: test_certificate(&operation, [0]),
            operation,
        })
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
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
}

struct EpochRaceAdapter {
    started: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    return_error: bool,
}

struct BlockingEpochChangeAdapter {
    started: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    epochs: Arc<Mutex<Vec<(ConfigurationEpoch, ConfigurationEpoch)>>>,
}

struct BlockingEpochValidationAdapter {
    started: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    epochs: Arc<Mutex<Vec<(ConfigurationEpoch, ConfigurationEpoch)>>>,
}

struct PublishingErrorAdapter {
    epoch: Arc<Mutex<ConfigurationEpoch>>,
    rollbacks: Arc<AtomicUsize>,
}

#[async_trait]
impl ProtocolAdapter<K, V> for BlockingEpochValidationAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _request: ClientRequestId,
        _key: Key<K>,
        _value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
    ) -> Result<ReadFence, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn on_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        self.epochs.lock().push((old, new));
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

    async fn validate_epoch_change(
        &self,
        _old: ConfigurationEpoch,
        _new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if let Some(started) = self.started.lock().take() {
            let _ = started.send(());
        }
        let release = self.release.lock().take();
        if let Some(release) = release {
            let _ = release.await;
        }
        Ok(())
    }
}

#[async_trait]
impl ProtocolAdapter<K, V> for PublishingErrorAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _request: ClientRequestId,
        _key: Key<K>,
        _value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
    ) -> Result<ReadFence, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn on_epoch_change(
        &self,
        _old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        *self.epoch.lock() = new;
        Err(ProtocolError::EpochTransition {
            old: ConfigurationEpoch::ZERO,
            new,
        })
    }

    async fn rollback_epoch_change(
        &self,
        old: ConfigurationEpoch,
        _new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        *self.epoch.lock() = old;
        self.rollbacks.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[async_trait]
impl ProtocolAdapter<K, V> for EpochRaceAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        if let Some(started) = self.started.lock().take() {
            let _ = started.send(());
        }
        let release = self.release.lock().take();
        if let Some(release) = release {
            let _ = release.await;
        }
        if self.return_error {
            return Err(ProtocolError::Message("service token is stale".into()));
        }
        let id = CommitId::new(ConfigurationEpoch::ZERO, 0, 1);
        let operation = test_operation(id, request, key, value);
        Ok(CommittedWrite {
            certificate: test_certificate(&operation, [0]),
            operation,
        })
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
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
}

#[async_trait]
impl ProtocolAdapter<K, V> for BlockingEpochChangeAdapter {
    async fn commit_write(
        &self,
        _ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        let id = CommitId::new(ConfigurationEpoch::ZERO, 0, 1);
        let operation = test_operation(id, request, key, value);
        Ok(CommittedWrite {
            certificate: test_certificate(&operation, [0]),
            operation,
        })
    }

    async fn read_fence(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
    ) -> Result<ReadFence, ProtocolError> {
        Err(ProtocolError::Message("unused".into()))
    }

    async fn on_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        self.epochs.lock().push((old, new));
        if let Some(started) = self.started.lock().take() {
            let _ = started.send(());
        }
        let release = self.release.lock().take();
        if let Some(release) = release {
            let _ = release.await;
        }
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
}

#[tokio::test]
async fn adapter_write_retains_before_publishing_and_cleans_pending() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let adapter_events = Arc::new(Mutex::new(Vec::new()));
    let adapter = Arc::new(RecordingAdapter {
        events: adapter_events.clone(),
        retaining_replicas: vec![0],
    });
    let mut controller = ConsistencyController::<_, K, V, L, B>::new(
        adapter,
        Arc::new(VersionedCache::default()),
        Some(LogManager::new(
            1,
            8,
            1,
            Duration::from_millis(1),
            Arc::new(NoopSink),
            None,
        )),
    );
    controller.lifecycle = events.clone();
    let transport_events = Arc::new(Mutex::new(Vec::new()));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: transport_events.clone(),
    });
    controller.set_node_id(0);
    controller
        .handle_put(key(), value(7), &transport, &[])
        .await
        .unwrap();
    assert_eq!(
        events.lock().as_slice(),
        [
            "pending-begin",
            "protocol-commit",
            "local-retain",
            "cache-publish",
            "client-success",
            "host-wakeup"
        ]
    );
    assert_eq!(adapter_events.lock().as_slice(), ["protocol-commit"]);
    assert!(transport_events.lock().is_empty());
}

#[tokio::test]
async fn controller_uses_the_log_manager_for_active_membership_truncation() {
    let log = LogManager::new(1, 8, 1, Duration::from_millis(1), Arc::new(NoopSink), None);
    let controller = ConsistencyController::<_, K, V, L, B>::new(
        Arc::new(RecordingAdapter {
            events: Arc::new(Mutex::new(Vec::new())),
            retaining_replicas: vec![1],
        }),
        Arc::new(VersionedCache::default()),
        Some(log.clone()),
    );
    controller.set_node_id(1);
    controller.set_active_replicas([1, 2]);
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });
    controller
        .handle_put(key(), value(8), &transport, &[])
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(log.retained_len(0), 1);
}

#[tokio::test]
async fn configuration_activation_rejects_unpublished_state_before_adapter_publish() {
    let dir = std::env::temp_dir().join(format!("chaapar-activation-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("configuration.json");
    let mut coordinator = ConfigurationCoordinator::new([1]);
    coordinator = coordinator.with_storage(&path).unwrap();
    let configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![1],
        Default::default(),
        Default::default(),
    );
    coordinator.prepare(configuration.epoch).unwrap();
    coordinator.accept(configuration.clone()).unwrap();
    coordinator.acknowledge(1).unwrap();

    let epochs = Arc::new(Mutex::new(Vec::new()));
    let controller = ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
        Arc::new(ContextAdapter {
            node: Arc::new(Mutex::new(None)),
            overlay: Arc::new(Mutex::new(None)),
            epochs: epochs.clone(),
        }),
        Arc::new(VersionedCache::default()),
        None,
        Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO)),
    );
    controller.configure_epoch_activation(Arc::new(Mutex::new(coordinator)), configuration.clone());
    std::fs::remove_dir_all(&dir).unwrap();

    assert!(controller
        .activate_epoch(configuration.epoch)
        .await
        .is_err());
    assert_eq!(controller.active_epoch(), ConfigurationEpoch::ZERO);
    assert!(epochs.lock().is_empty());
    assert_eq!(
        controller.fault_manager().lifecycle(),
        chaapar_core::ReplicaLifecycle::Serving
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn controller_cannot_admit_from_protocol_flags_without_recovery_controller() {
    let configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![1],
        Default::default(),
        Default::default(),
    );
    let mut coordinator = ConfigurationCoordinator::new([1]);
    coordinator.prepare(configuration.epoch).unwrap();
    coordinator.accept(configuration.clone()).unwrap();
    coordinator.acknowledge(1).unwrap();
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
    let controller = ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
        Arc::new(ContextAdapter {
            node: Arc::new(Mutex::new(None)),
            overlay: Arc::new(Mutex::new(None)),
            epochs: Arc::new(Mutex::new(Vec::new())),
        }),
        Arc::new(VersionedCache::default()),
        None,
        manager.clone(),
    );
    controller.configure_epoch_activation(
        Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        )),
        configuration.clone(),
    );

    let _ = controller.activate_epoch(configuration.epoch).await;
    assert_ne!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn configured_nonzero_serving_lifecycle_cannot_bypass_recovery_admission() {
    let configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![1],
        Default::default(),
        Default::default(),
    );
    let manager = Arc::new(FaultManager::new(
        1,
        FaultManagerConfig {
            epoch: configuration.epoch,
            members: configuration.members.iter().copied().collect(),
            configuration: Some(configuration),
            lifecycle: chaapar_core::ReplicaLifecycle::Serving,
        },
    ));
    assert_eq!(
        manager.lifecycle(),
        chaapar_core::ReplicaLifecycle::Bootstrapping
    );
    assert_eq!(
        manager.acquire_service_token(ConfigurationEpoch(1)),
        Err(FaultError::NotServing(
            chaapar_core::ReplicaLifecycle::Bootstrapping
        ))
    );

    let epochs = Arc::new(Mutex::new(Vec::new()));
    let controller = ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
        Arc::new(ContextAdapter {
            node: Arc::new(Mutex::new(None)),
            overlay: Arc::new(Mutex::new(None)),
            epochs: epochs.clone(),
        }),
        Arc::new(VersionedCache::default()),
        None,
        manager,
    );
    assert!(matches!(
        controller.activate_epoch(ConfigurationEpoch(1)).await,
        Err(ControllerError::Fault(FaultError::RecoveryPending(_)))
    ));
    assert!(epochs.lock().is_empty());
}

#[tokio::test]
async fn joining_member_must_materialize_its_recovery_target_before_activation() {
    let old = Configuration::new(
        ConfigurationEpoch::ZERO,
        vec![1, 2],
        Default::default(),
        Default::default(),
    );
    let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
    let next = Configuration::new(
        ConfigurationEpoch(1),
        vec![1, 2, 3],
        Default::default(),
        Default::default(),
    )
    .with_recovery_targets([(3, vec![target])]);
    let manager = Arc::new(FaultManager::new(1, old));
    let controller = ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
        Arc::new(RecordingAdapter {
            events: Arc::new(Mutex::new(Vec::new())),
            retaining_replicas: vec![1],
        }),
        Arc::new(VersionedCache::default()),
        None,
        manager.clone(),
    );
    let mut coordinator = ConfigurationCoordinator::new([1, 2]);
    coordinator.prepare(next.epoch).unwrap();
    coordinator.accept(next.clone()).unwrap();
    coordinator.acknowledge(1).unwrap();
    coordinator.acknowledge(2).unwrap();
    let coordinator = Arc::new(Mutex::new(
        ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
    ));
    controller.configure_epoch_activation(coordinator, next.clone());

    assert!(controller.activate_epoch(next.epoch).await.is_err());
    assert_eq!(manager.active_epoch(), ConfigurationEpoch::ZERO);

    controller.mark_replica_materialized(3, target);
    assert!(controller.activate_epoch(next.epoch).await.is_err());
    admit_empty_recovery(manager.clone(), next.epoch);
    assert_eq!(manager.active_epoch(), next.epoch);
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn adapter_rollback_error_faults_the_replica_instead_of_retrying() {
    let configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![1],
        Default::default(),
        Default::default(),
    );
    let mut coordinator = ConfigurationCoordinator::new([1]);
    coordinator.prepare(configuration.epoch).unwrap();
    coordinator.accept(configuration.clone()).unwrap();
    coordinator.acknowledge(1).unwrap();
    let coordinator = Arc::new(Mutex::new(
        ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
    ));
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
    let controller = ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
        Arc::new(RetryableTransitionAdapter {
            indeterminate: false,
            rollback_error: true,
        }),
        Arc::new(VersionedCache::default()),
        None,
        manager.clone(),
    );
    controller.configure_epoch_activation(coordinator, configuration);

    assert!(matches!(
        controller.activate_epoch(ConfigurationEpoch(1)).await,
        Err(ControllerError::Fault(FaultError::Faulted(_)))
    ));
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Faulted);
    assert_eq!(
        manager.acquire_service_token(ConfigurationEpoch(1)),
        Err(FaultError::Unavailable)
    );
}

#[tokio::test]
async fn indeterminate_transition_error_faults_after_a_successful_rollback() {
    let configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![1],
        Default::default(),
        Default::default(),
    );
    let mut coordinator = ConfigurationCoordinator::new([1]);
    coordinator.prepare(configuration.epoch).unwrap();
    coordinator.accept(configuration.clone()).unwrap();
    coordinator.acknowledge(1).unwrap();
    let coordinator = Arc::new(Mutex::new(
        ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
    ));
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
    let controller = ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
        Arc::new(RetryableTransitionAdapter {
            indeterminate: true,
            rollback_error: false,
        }),
        Arc::new(VersionedCache::default()),
        None,
        manager.clone(),
    );
    controller.configure_epoch_activation(coordinator, configuration);

    assert!(matches!(
        controller.activate_epoch(ConfigurationEpoch(1)).await,
        Err(ControllerError::Fault(FaultError::Faulted(_)))
    ));
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Faulted);
}

#[tokio::test]
async fn remote_retention_is_rejected_before_success_without_ack_path() {
    let controller = ConsistencyController::<_, K, V, L, B>::new(
        Arc::new(RecordingAdapter {
            events: Arc::new(Mutex::new(Vec::new())),
            retaining_replicas: vec![1, 2],
        }),
        Arc::new(VersionedCache::default()),
        None,
    );
    controller.set_node_id(1);
    controller.overlay.set_out_edges(1, vec![2]);
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });

    let error = controller
        .handle_put(key(), value(9), &transport, &[])
        .await
        .unwrap_err();

    assert!(error.to_string().contains("remote retention"));
    assert!(!controller
        .lifecycle
        .lock()
        .contains(&"protocol-commit".into()));
    assert_eq!(controller.pending_len(), 0);
}

#[tokio::test]
async fn expiry_before_local_retention_blocks_the_old_operation() {
    let lifecycle = Arc::new(Mutex::new(Vec::new()));
    let mut controller = ConsistencyController::<_, K, V, L, B>::new(
        Arc::new(ErrorAdapter),
        Arc::new(VersionedCache::default()),
        None,
    );
    controller.lifecycle = lifecycle.clone();
    let request = ClientRequestId {
        client: 3,
        sequence: 1,
    };
    controller
        .begin_pending(key(), ConfigurationEpoch::ZERO, request)
        .unwrap();
    assert_eq!(
        controller.expire_pending(Instant::now() + Duration::from_secs(1), Duration::ZERO),
        1
    );
    let id = CommitId::new(ConfigurationEpoch::ZERO, 0, 1);
    let operation = test_operation(id, request, key(), value(12));
    let certificate = test_certificate(&operation, [0, 1]);
    assert!(controller
        .retain_required(&operation, &certificate)
        .await
        .is_err());
    assert!(!lifecycle.lock().contains(&"local-retain".into()));
}

#[tokio::test]
async fn expiry_during_remote_retention_stops_followup_sends() {
    let sends = Arc::new(AtomicUsize::new(0));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(GateTransport {
        sends: sends.clone(),
        started: Mutex::new(None),
        release: Mutex::new(None),
    });
    let controller = ConsistencyController::<_, K, V, L, B>::new(
        Arc::new(RecordingAdapter {
            events: Arc::new(Mutex::new(Vec::new())),
            retaining_replicas: vec![0, 1, 2],
        }),
        Arc::new(VersionedCache::default()),
        None,
    );
    assert!(controller
        .handle_put(key(), value(13), &transport, &[])
        .await
        .is_err());
    assert_eq!(sends.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn controller_rejects_an_incomplete_retention_certificate() {
    let controller = ConsistencyController::<_, K, V, L, B>::new(
        Arc::new(ReadFenceAdapter),
        Arc::new(VersionedCache::default()),
        None,
    );
    let request = ClientRequestId {
        client: 0,
        sequence: 1,
    };
    controller
        .begin_pending(key(), ConfigurationEpoch::ZERO, request)
        .unwrap();
    let operation = test_operation(
        CommitId::new(ConfigurationEpoch::ZERO, 0, 1),
        request,
        key(),
        value(12),
    );
    let certificate = CommitCertificate::new(operation.identity, operation.digest(), [0]);

    assert!(matches!(
        controller.retain_required(&operation, &certificate).await,
        Err(ControllerError::CertificateMismatch)
    ));
}

#[tokio::test]
async fn controller_does_not_ack_before_host_retention_succeeds() {
    let log = LogManager::new(1, 1, 1, Duration::from_millis(1), Arc::new(NoopSink), None);
    let id = CommitId::new(ConfigurationEpoch::ZERO, 0, 1);
    log.retain_committed(test_operation(
        id,
        ClientRequestId {
            client: 99,
            sequence: 1,
        },
        key(),
        value(99),
    ))
    .await
    .unwrap();
    let lifecycle = Arc::new(Mutex::new(Vec::new()));
    let mut controller = ConsistencyController::<_, K, V, L, B>::new(
        Arc::new(RecordingAdapter {
            events: Arc::new(Mutex::new(Vec::new())),
            retaining_replicas: vec![0, 1],
        }),
        Arc::new(VersionedCache::default()),
        Some(log),
    );
    controller.lifecycle = lifecycle.clone();
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });
    assert!(controller
        .handle_put(key(), value(7), &transport, &[])
        .await
        .is_err());
    assert!(!lifecycle.lock().contains(&"client-success".into()));
    assert!(!lifecycle.lock().contains(&"host-wakeup".into()));
}

#[tokio::test]
async fn controller_clears_pending_after_adapter_error() {
    let controller = ConsistencyController::<_, K, V, L, B>::new(
        Arc::new(ErrorAdapter),
        Arc::new(VersionedCache::default()),
        None,
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });
    assert!(controller
        .handle_put(key(), value(8), &transport, &[])
        .await
        .is_err());
    assert_eq!(controller.pending_len(), 0);
    assert!(matches!(
        controller.cache.get_at_least(
            &key(),
            ReadFence::at_least(CommitId::new(ConfigurationEpoch::ZERO, 0, 0))
        ),
        CacheLookup::Miss
    ));
}

#[tokio::test]
async fn not_written_persistence_error_is_retryable_without_faulting() {
    let manager = Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO));
    let controller = ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
        Arc::new(PersistenceErrorAdapter {
            outcome: PersistenceOutcome::NotWritten,
            fault_manager: None,
        }),
        Arc::new(VersionedCache::default()),
        None,
        manager.clone(),
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });

    assert!(controller
        .handle_put(key(), value(8), &transport, &[])
        .await
        .is_err());
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn indeterminate_persistence_error_faults_the_replica() {
    let manager = Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO));
    let controller = ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
        Arc::new(PersistenceErrorAdapter {
            outcome: PersistenceOutcome::Indeterminate,
            fault_manager: Some(manager.clone()),
        }),
        Arc::new(VersionedCache::default()),
        None,
        manager.clone(),
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });

    let error = controller
        .handle_put(key(), value(8), &transport, &[])
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<ControllerError>(),
        Some(ControllerError::Protocol(
            ProtocolError::PersistenceOutcome {
                outcome: PersistenceOutcome::Indeterminate,
                ..
            }
        ))
    ));
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Faulted);
}

#[tokio::test]
async fn network_adapter_error_does_not_fault_a_serving_replica() {
    let manager = Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO));
    let controller = ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
        Arc::new(NetworkErrorAdapter),
        Arc::new(VersionedCache::default()),
        None,
        manager.clone(),
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });

    assert!(controller
        .handle_put(key(), value(8), &transport, &[])
        .await
        .is_err());
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn dynamic_adapter_controller_applies_outer_configuration() {
    let node = Arc::new(Mutex::new(None));
    let overlay = Arc::new(Mutex::new(None));
    let adapter = Arc::new(ContextAdapter {
        node: node.clone(),
        overlay: overlay.clone(),
        epochs: Arc::new(Mutex::new(Vec::new())),
    });
    let mut controller =
        chaapar_smartnic::controller::ConsistencyControllerDyn::<K, V, L, B>::from_adapter(
            adapter,
            Arc::new(VersionedCache::default()),
            None,
        );
    controller.node_id = 7;
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });
    controller
        .handle_put(key(), value(11), &transport, &[])
        .await
        .unwrap();
    assert_eq!(*node.lock(), Some(7));
    assert!(Arc::ptr_eq(
        &overlay.lock().clone().unwrap(),
        &controller.overlay
    ));
    assert!(controller.uses_versioned_cache());
}

#[tokio::test]
async fn dynamic_adapter_controller_propagates_epoch_to_protocol() {
    let epochs = Arc::new(Mutex::new(Vec::new()));
    let adapter = Arc::new(ContextAdapter {
        node: Arc::new(Mutex::new(None)),
        overlay: Arc::new(Mutex::new(None)),
        epochs: epochs.clone(),
    });
    let controller =
        chaapar_smartnic::controller::ConsistencyControllerDyn::<K, V, L, B>::from_adapter(
            adapter,
            Arc::new(VersionedCache::default()),
            None,
        );
    assert!(controller
        .activate_epoch(ConfigurationEpoch(7))
        .await
        .is_err());
    let configuration = chaapar_core::configuration::Configuration::new(
        ConfigurationEpoch(7),
        vec![0],
        Default::default(),
        Default::default(),
    );
    let mut coordinator = ConfigurationCoordinator::new([0]);
    coordinator.prepare(ConfigurationEpoch(7)).unwrap();
    coordinator.accept(configuration.clone()).unwrap();
    coordinator.acknowledge(0).unwrap();
    let persisted = coordinator.persisted().unwrap();
    let coordinator = Arc::new(Mutex::new(
        ConfigurationCoordinator::from_persisted(&persisted).unwrap(),
    ));
    controller.configure_epoch_activation(coordinator, configuration);
    assert!(controller
        .activate_epoch(ConfigurationEpoch(7))
        .await
        .is_err());
    admit_empty_recovery(controller.fault_manager(), ConfigurationEpoch(7));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });
    controller
        .handle_put(key(), value(12), &transport, &[])
        .await
        .unwrap();
    assert_eq!(
        epochs.lock().as_slice(),
        &[(ConfigurationEpoch::ZERO, ConfigurationEpoch(7))]
    );
}

#[tokio::test]
async fn controller_requires_validated_configuration_for_epoch_activation() {
    let adapter = Arc::new(ContextAdapter {
        node: Arc::new(Mutex::new(None)),
        overlay: Arc::new(Mutex::new(None)),
        epochs: Arc::new(Mutex::new(Vec::new())),
    });
    let controller =
        chaapar_smartnic::controller::ConsistencyControllerDyn::<K, V, L, B>::from_adapter(
            adapter,
            Arc::new(VersionedCache::default()),
            None,
        );
    assert!(controller
        .activate_epoch(ConfigurationEpoch(1))
        .await
        .is_err());
}

#[tokio::test]
async fn controller_fenced_read_uses_retained_log_after_cache_miss() {
    let controller = ConsistencyController::<_, K, V, L, B>::new(
        Arc::new(ReadFenceAdapter),
        Arc::new(VersionedCache::default()),
        None,
    );
    let id6 = CommitId::new(ConfigurationEpoch::ZERO, 0, 6);
    let id7 = CommitId::new(ConfigurationEpoch::ZERO, 0, 7);
    let request = ClientRequestId {
        client: 1,
        sequence: 7,
    };
    controller
        .begin_pending(key(), ConfigurationEpoch::ZERO, request)
        .unwrap();
    controller
        .cache
        .commit_write_owned(key(), VersionedValue::new(id6, value(6)), request)
        .unwrap();
    controller
        .retain_required(
            &test_operation(id7, request, key(), value(7)),
            &test_certificate(&test_operation(id7, request, key(), value(7)), [0]),
        )
        .await
        .unwrap();
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });
    assert_eq!(
        controller.handle_get(key(), &transport, &[]).await.unwrap(),
        Some(value(7))
    );
}

#[tokio::test]
async fn controller_expiry_removes_a_blocked_request() {
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let controller = Arc::new(ConsistencyController::<_, K, V, L, B>::new(
        Arc::new(BlockingAdapter {
            started: Mutex::new(Some(started_tx)),
            release: Mutex::new(Some(release_rx)),
        }),
        Arc::new(VersionedCache::default()),
        None,
    ));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });
    let task = tokio::spawn({
        let controller = controller.clone();
        async move {
            controller
                .handle_put(key(), value(9), &transport, &[])
                .await
        }
    });
    started_rx.await.unwrap();
    assert_eq!(controller.pending_len(), 1);
    assert_eq!(
        controller.expire_pending(Instant::now() + Duration::from_secs(1), Duration::ZERO),
        1
    );
    assert_eq!(controller.pending_len(), 0);
    assert!(matches!(
        controller.cache.get_at_least(
            &key(),
            ReadFence::at_least(CommitId::new(ConfigurationEpoch::ZERO, 0, 0))
        ),
        CacheLookup::Miss
    ));
    release_tx.send(()).unwrap();
    let _ = task.await;
}

#[tokio::test]
async fn expired_result_cannot_publish_over_replacement_write() {
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let controller = Arc::new(ConsistencyController::<_, K, V, L, B>::new(
        Arc::new(BlockingAdapter {
            started: Mutex::new(Some(started_tx)),
            release: Mutex::new(Some(release_rx)),
        }),
        Arc::new(VersionedCache::default()),
        None,
    ));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });
    let old_task = tokio::spawn({
        let controller = controller.clone();
        let transport = transport.clone();
        async move {
            controller
                .handle_put(key(), value(9), &transport, &[])
                .await
        }
    });
    started_rx.await.unwrap();
    assert_eq!(
        controller.expire_pending(Instant::now() + Duration::from_secs(1), Duration::ZERO),
        1
    );

    controller
        .handle_put(key(), value(11), &transport, &[])
        .await
        .unwrap();
    release_tx.send(()).unwrap();
    assert!(old_task.await.unwrap().is_err());
    assert_eq!(controller.pending_len(), 0);
    match controller.cache.get_at_least(
        &key(),
        ReadFence::at_least(CommitId::new(ConfigurationEpoch::ZERO, 0, 1)),
    ) {
        CacheLookup::Hit(result) => assert_eq!(result.value, value(11)),
        other => panic!("unexpected cache result: {other:?}"),
    }
}

#[tokio::test]
async fn controller_rejects_commit_after_epoch_change() {
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let controller = Arc::new(ConsistencyController::<_, K, V, L, B>::new(
        Arc::new(EpochRaceAdapter {
            started: Mutex::new(Some(started_tx)),
            release: Mutex::new(Some(release_rx)),
            return_error: false,
        }),
        Arc::new(VersionedCache::default()),
        None,
    ));
    let configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![0],
        Default::default(),
        Default::default(),
    );
    let mut coordinator = ConfigurationCoordinator::new([0]);
    coordinator.prepare(configuration.epoch).unwrap();
    coordinator.accept(configuration.clone()).unwrap();
    coordinator.acknowledge(0).unwrap();
    controller.configure_epoch_activation(
        Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        )),
        configuration,
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });
    let task = tokio::spawn({
        let controller = controller.clone();
        async move {
            controller
                .handle_put(key(), value(10), &transport, &[])
                .await
        }
    });
    started_rx.await.unwrap();
    assert!(controller
        .activate_epoch(ConfigurationEpoch(1))
        .await
        .is_err());
    release_tx.send(()).unwrap();
    assert!(task.await.unwrap().is_err());
    assert_eq!(controller.pending_len(), 0);
    assert!(matches!(
        controller.cache.get_at_least(
            &key(),
            ReadFence::at_least(CommitId::new(ConfigurationEpoch(1), 0, 1))
        ),
        CacheLookup::Miss
    ));
}

#[tokio::test]
async fn token_invalidation_returns_retry_without_faulting_the_replica() {
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let manager = Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO));
    let controller = Arc::new(
        ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
            Arc::new(EpochRaceAdapter {
                started: Mutex::new(Some(started_tx)),
                release: Mutex::new(Some(release_rx)),
                return_error: true,
            }),
            Arc::new(VersionedCache::default()),
            None,
            manager.clone(),
        ),
    );
    let configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![0],
        Default::default(),
        Default::default(),
    );
    let mut coordinator = ConfigurationCoordinator::new([0]);
    coordinator.prepare(configuration.epoch).unwrap();
    coordinator.accept(configuration.clone()).unwrap();
    coordinator.acknowledge(0).unwrap();
    controller.configure_epoch_activation(
        Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        )),
        configuration,
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });
    let task = tokio::spawn({
        let controller = controller.clone();
        async move {
            controller
                .handle_put(key(), value(10), &transport, &[])
                .await
        }
    });
    started_rx.await.unwrap();
    assert!(controller
        .activate_epoch(ConfigurationEpoch(1))
        .await
        .is_err());
    release_tx.send(()).unwrap();

    assert!(task.await.unwrap().is_err());
    admit_empty_recovery(manager.clone(), ConfigurationEpoch(1));
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn activation_barrier_blocks_old_and_new_dispatch_until_adapter_is_ready() {
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let epochs = Arc::new(Mutex::new(Vec::new()));
    let manager = Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO));
    let old_token = manager
        .acquire_service_token(ConfigurationEpoch::ZERO)
        .unwrap();
    let controller = Arc::new(
        ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
            Arc::new(BlockingEpochChangeAdapter {
                started: Mutex::new(Some(started_tx)),
                release: Mutex::new(Some(release_rx)),
                epochs: epochs.clone(),
            }),
            Arc::new(VersionedCache::default()),
            None,
            manager.clone(),
        ),
    );
    let configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![0],
        Default::default(),
        Default::default(),
    );
    let mut coordinator = ConfigurationCoordinator::new([0]);
    coordinator.prepare(configuration.epoch).unwrap();
    coordinator.accept(configuration.clone()).unwrap();
    coordinator.acknowledge(0).unwrap();
    controller.configure_epoch_activation(
        Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        )),
        configuration,
    );

    let activation = tokio::spawn({
        let controller = controller.clone();
        async move { controller.activate_epoch(ConfigurationEpoch(1)).await }
    });
    started_rx.await.unwrap();

    assert_eq!(manager.active_epoch(), ConfigurationEpoch(1));
    assert_eq!(
        manager.revalidate(old_token),
        Err(FaultError::Transitioning)
    );
    assert_eq!(
        manager.acquire_service_token(ConfigurationEpoch::ZERO),
        Err(FaultError::Transitioning)
    );
    assert_eq!(
        manager.acquire_service_token(ConfigurationEpoch(1)),
        Err(FaultError::Transitioning)
    );
    assert_eq!(
        manager.lifecycle(),
        chaapar_core::ReplicaLifecycle::Recovering
    );

    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        events: Arc::new(Mutex::new(Vec::new())),
    });
    assert!(controller
        .handle_put(key(), value(17), &transport, &[])
        .await
        .is_err());
    assert_eq!(
        manager.lifecycle(),
        chaapar_core::ReplicaLifecycle::Recovering
    );

    release_tx.send(()).unwrap();
    assert!(activation.await.unwrap().is_err());
    admit_empty_recovery(manager.clone(), ConfigurationEpoch(1));
    assert_eq!(manager.active_epoch(), ConfigurationEpoch(1));
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
    assert_eq!(
        epochs.lock().as_slice(),
        &[(ConfigurationEpoch::ZERO, ConfigurationEpoch(1))]
    );
}

#[tokio::test]
async fn retryable_adapter_publication_failure_rolls_back_both_epochs() {
    let epoch = Arc::new(Mutex::new(ConfigurationEpoch::ZERO));
    let rollbacks = Arc::new(AtomicUsize::new(0));
    let manager = Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO));
    let old_token = manager
        .acquire_service_token(ConfigurationEpoch::ZERO)
        .unwrap();
    let controller = ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
        Arc::new(PublishingErrorAdapter {
            epoch: epoch.clone(),
            rollbacks: rollbacks.clone(),
        }),
        Arc::new(VersionedCache::default()),
        None,
        manager.clone(),
    );
    let configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![0],
        Default::default(),
        Default::default(),
    );
    let mut coordinator = ConfigurationCoordinator::new([0]);
    coordinator.prepare(configuration.epoch).unwrap();
    coordinator.accept(configuration.clone()).unwrap();
    coordinator.acknowledge(0).unwrap();
    controller.configure_epoch_activation(
        Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        )),
        configuration,
    );

    assert!(matches!(
        controller.activate_epoch(ConfigurationEpoch(1)).await,
        Err(ControllerError::Protocol(
            ProtocolError::EpochTransition { .. }
        ))
    ));
    assert_eq!(manager.active_epoch(), ConfigurationEpoch::ZERO);
    assert_eq!(*epoch.lock(), ConfigurationEpoch::ZERO);
    assert_eq!(rollbacks.load(Ordering::Relaxed), 1);
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
    assert_eq!(manager.revalidate(old_token), Err(FaultError::StaleToken));
}

#[tokio::test]
async fn concurrent_activation_rejects_a_stale_expected_epoch() {
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let manager = Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO));
    let blocked_epochs = Arc::new(Mutex::new(Vec::new()));
    let blocked = Arc::new(
        ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
            Arc::new(BlockingEpochValidationAdapter {
                started: Mutex::new(Some(started_tx)),
                release: Mutex::new(Some(release_rx)),
                epochs: blocked_epochs.clone(),
            }),
            Arc::new(VersionedCache::default()),
            None,
            manager.clone(),
        ),
    );
    let winner_epochs = Arc::new(Mutex::new(Vec::new()));
    let winner = ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
        Arc::new(ContextAdapter {
            node: Arc::new(Mutex::new(None)),
            overlay: Arc::new(Mutex::new(None)),
            epochs: winner_epochs.clone(),
        }),
        Arc::new(VersionedCache::default()),
        None,
        manager.clone(),
    );

    let blocked_configuration = Configuration::new(
        ConfigurationEpoch(2),
        vec![0],
        Default::default(),
        Default::default(),
    );
    let winner_configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![0],
        Default::default(),
        Default::default(),
    );
    let mut blocked_coordinator = ConfigurationCoordinator::new([0]);
    blocked_coordinator
        .prepare(blocked_configuration.epoch)
        .unwrap();
    blocked_coordinator
        .accept(blocked_configuration.clone())
        .unwrap();
    blocked_coordinator.acknowledge(0).unwrap();
    let mut winner_coordinator = ConfigurationCoordinator::new([0]);
    winner_coordinator
        .prepare(winner_configuration.epoch)
        .unwrap();
    winner_coordinator
        .accept(winner_configuration.clone())
        .unwrap();
    winner_coordinator.acknowledge(0).unwrap();
    blocked.configure_epoch_activation(
        Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&blocked_coordinator.persisted().unwrap())
                .unwrap(),
        )),
        blocked_configuration,
    );
    winner.configure_epoch_activation(
        Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&winner_coordinator.persisted().unwrap())
                .unwrap(),
        )),
        winner_configuration,
    );

    let blocked_task = tokio::spawn({
        let blocked = blocked.clone();
        async move { blocked.activate_epoch(ConfigurationEpoch(2)).await }
    });
    started_rx.await.unwrap();
    assert!(winner.activate_epoch(ConfigurationEpoch(1)).await.is_err());
    release_tx.send(()).unwrap();

    assert!(matches!(
        blocked_task.await.unwrap(),
        Err(ControllerError::Fault(FaultError::StaleEpoch {
            expected: ConfigurationEpoch::ZERO,
            active: ConfigurationEpoch(1),
        }))
    ));
    assert_eq!(manager.active_epoch(), ConfigurationEpoch(1));
    assert!(blocked_epochs.lock().is_empty());
    assert_eq!(
        winner_epochs.lock().as_slice(),
        &[(ConfigurationEpoch::ZERO, ConfigurationEpoch(1))]
    );
}

#[test]
fn fenced_read_prefers_retained_index_seven_over_stale_cache_index_six() {
    let cache = VersionedCache::<K, V>::default();
    let id6 = CommitId::new(ConfigurationEpoch::ZERO, 0, 6);
    let id7 = CommitId::new(ConfigurationEpoch::ZERO, 0, 7);
    cache.begin_write(key(), ConfigurationEpoch::ZERO).unwrap();
    cache
        .commit_write(key(), VersionedValue::new(id6, value(6)))
        .unwrap();
    assert!(matches!(
        cache.get_at_least(&key(), ReadFence::at_least(id7)),
        CacheLookup::Miss
    ));
    let mut log = CommittedLog::new(8);
    log.append(test_operation(
        id7,
        ClientRequestId {
            client: 1,
            sequence: 7,
        },
        key(),
        value(7),
    ))
    .unwrap();
    assert_eq!(
        log.get_at_least(&key(), ReadFence::at_least(id7))
            .unwrap()
            .value,
        value(7)
    );
}

#[test]
fn pending_markers_are_removed_on_abort_and_expiry() {
    let pending = PendingWrites::<Key<K>>::default();
    pending.begin(key(), ConfigurationEpoch::ZERO);
    assert!(pending.abort(&key(), ConfigurationEpoch::ZERO));
    assert!(pending.is_empty());
    pending.begin(key(), ConfigurationEpoch::ZERO);
    assert_eq!(
        pending.expire(Instant::now() + Duration::from_secs(1), Duration::ZERO),
        1
    );
    assert!(pending.is_empty());
}

#[test]
fn expiry_blocks_the_next_local_remote_cache_and_host_side_effect() {
    for boundary in ["local", "remote", "cache", "host"] {
        let pending = PendingWrites::<Key<K>>::default();
        let request = ClientRequestId {
            client: 4,
            sequence: boundary.as_bytes()[0] as u64,
        };
        let token = pending
            .begin_with_request_token(key(), ConfigurationEpoch::ZERO, request)
            .unwrap();
        let permit = token
            .side_effect()
            .unwrap_or_else(|| panic!("{boundary} side effect did not reserve"));
        assert_eq!(
            pending.expire(Instant::now() + Duration::from_secs(1), Duration::ZERO),
            1,
            "{boundary} expiry did not remove the request"
        );
        drop(permit);
        assert!(
            token.side_effect().is_none(),
            "{boundary} side effect started after expiry"
        );
    }
}
