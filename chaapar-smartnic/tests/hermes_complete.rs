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
use chaapar_core::net::DigraphOverlay;
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::replication::{ConsensusMessage, ProtocolAdapter, ReplicationContext};
use chaapar_core::transport::{Transport, TransportError};
use chaapar_core::{
    ClientRequestId, ConfigurationEpoch, MaterializationProgress, RecoverySession,
    RecoverySessionId,
};
use chaapar_core::{Key, Message, NodeId, Value};
use chaapar_smartnic::cache::{CacheBackendKind, CacheFactory, CacheHandle};
use chaapar_smartnic::{Hermes, ReplicationEngine};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::sync::Weak;

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;
const L: usize = 64;
const B: usize = 8;

struct FailingTransport;

struct HermesTransport {
    leader: Weak<Hermes<K, V, L, B>>,
    follower: Weak<Hermes<K, V, L, B>>,
    follower_cache: CacheHandle<Key<K>, Value<V>>,
    sent: Arc<parking_lot::Mutex<Vec<Message<K, V>>>>,
    published_before_finalize: Arc<parking_lot::Mutex<bool>>,
}

struct RemoveStateHermesTransport {
    parent: PathBuf,
    removed: AtomicBool,
}

struct FinalizeFailureHermesTransport {
    leader: Weak<Hermes<K, V, L, B>>,
    follower: Weak<Hermes<K, V, L, B>>,
}

struct MidFinalizationHermesTransport {
    leader: Weak<Hermes<K, V, L, B>>,
    follower_two: Weak<Hermes<K, V, L, B>>,
    follower_three: Weak<Hermes<K, V, L, B>>,
    failed: AtomicBool,
}

struct HermesRecoveryTransport {
    recovering: Weak<Hermes<K, V, L, B>>,
    source: Weak<Hermes<K, V, L, B>>,
}

#[async_trait]
impl Transport<K, V> for FailingTransport {
    async fn send(&self, _target: NodeId, _message: Message<K, V>) -> Result<(), TransportError> {
        Err(TransportError::Network("peer unavailable".into()))
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

fn cache() -> CacheHandle<Key<K>, Value<V>> {
    CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1)
}

#[async_trait]
impl Transport<K, V> for HermesTransport {
    async fn send(&self, target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        self.sent.lock().push(message.clone());
        if target != 2 {
            return Ok(());
        }
        let Some(follower) = self.follower.upgrade() else {
            return Ok(());
        };
        let Message::VersionedConsensus(envelope) = message else {
            return Ok(());
        };
        match envelope.message {
            ConsensusMessage::HermesInvalidateOrdered { .. } => {
                let replies = follower
                    .on_message(envelope.message)
                    .await
                    .map_err(|error| TransportError::Network(error.to_string()))?;
                *self.published_before_finalize.lock() = self.follower_cache.get(&[1; K]).is_some();
                let Some(leader) = self.leader.upgrade() else {
                    return Ok(());
                };
                for reply in replies {
                    leader
                        .on_message(reply)
                        .await
                        .map_err(|error| TransportError::Network(error.to_string()))?;
                }
            }
            ConsensusMessage::HermesFinalizeOrdered { .. } => {
                let replies = follower
                    .on_message(envelope.message)
                    .await
                    .map_err(|error| TransportError::Network(error.to_string()))?;
                let Some(leader) = self.leader.upgrade() else {
                    return Ok(());
                };
                for reply in replies {
                    leader
                        .on_message(reply)
                        .await
                        .map_err(|error| TransportError::Network(error.to_string()))?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

#[async_trait]
impl Transport<K, V> for RemoveStateHermesTransport {
    async fn send(&self, _target: NodeId, _message: Message<K, V>) -> Result<(), TransportError> {
        if !self.removed.fetch_or(true, Ordering::Relaxed) {
            std::fs::remove_dir_all(&self.parent).unwrap();
        }
        Err(TransportError::Network("peer unavailable".into()))
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

#[async_trait]
impl Transport<K, V> for FinalizeFailureHermesTransport {
    async fn send(&self, target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        if target != 2 {
            return Ok(());
        }
        let Message::VersionedConsensus(envelope) = message else {
            return Ok(());
        };
        match envelope.message {
            ConsensusMessage::HermesInvalidateOrdered { .. }
            | ConsensusMessage::HermesAbortOrdered { .. } => {
                let Some(follower) = self.follower.upgrade() else {
                    return Err(TransportError::Network("follower unavailable".into()));
                };
                let replies = follower
                    .on_message(envelope.message)
                    .await
                    .map_err(|error| TransportError::Network(error.to_string()))?;
                let Some(leader) = self.leader.upgrade() else {
                    return Err(TransportError::Network("leader unavailable".into()));
                };
                for reply in replies {
                    leader
                        .on_message(reply)
                        .await
                        .map_err(|error| TransportError::Network(error.to_string()))?;
                }
                Ok(())
            }
            ConsensusMessage::HermesFinalizeOrdered { .. } => {
                Err(TransportError::Network("crash during finalization".into()))
            }
            _ => Ok(()),
        }
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

#[async_trait]
impl Transport<K, V> for MidFinalizationHermesTransport {
    async fn send(&self, target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        let Message::VersionedConsensus(envelope) = message else {
            return Ok(());
        };
        let fail_finalize = target == 3
            && matches!(
                &envelope.message,
                ConsensusMessage::HermesFinalizeOrdered { .. }
            )
            && !self.failed.swap(true, Ordering::Relaxed);
        if fail_finalize {
            return Err(TransportError::Network("crash during finalization".into()));
        }
        let follower = match target {
            2 => self.follower_two.upgrade(),
            3 => self.follower_three.upgrade(),
            _ => None,
        };
        let Some(follower) = follower else {
            return Ok(());
        };
        let replies = follower
            .on_message(envelope.message)
            .await
            .map_err(|error| TransportError::Network(error.to_string()))?;
        let Some(leader) = self.leader.upgrade() else {
            return Ok(());
        };
        for reply in replies {
            leader
                .on_message(reply)
                .await
                .map_err(|error| TransportError::Network(error.to_string()))?;
        }
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

#[async_trait]
impl Transport<K, V> for HermesRecoveryTransport {
    async fn send(&self, _target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        let Message::VersionedRecovery(envelope) = message else {
            return Ok(());
        };
        let source = self
            .source
            .upgrade()
            .ok_or_else(|| TransportError::Network("source unavailable".into()))?;
        let replies = source
            .on_authenticated_recovery_message_with_token(
                1,
                envelope.epoch,
                envelope.token,
                envelope.message,
            )
            .await
            .map_err(|error| TransportError::Network(error.to_string()))?;
        let recovering = self
            .recovering
            .upgrade()
            .ok_or_else(|| TransportError::Network("recovering replica unavailable".into()))?;
        for reply in replies {
            recovering
                .on_authenticated_recovery_message_with_token(
                    2,
                    envelope.epoch,
                    envelope.token,
                    reply,
                )
                .await
                .map_err(|error| TransportError::Network(error.to_string()))?;
        }
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

#[tokio::test]
async fn failed_invalidation_does_not_leave_the_key_permanently_invalid() {
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(FailingTransport);
    let hermes = Hermes::<K, V, L, B>::new(1, cache());
    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2]);
    let context = ReplicationContext {
        node_id: 1,
        epoch: chaapar_core::ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport,
        overlay,
    };

    assert!(hermes
        .propose_put_ctx(&context, [1; K], [2; V])
        .await
        .is_err());
    tokio::time::timeout(
        std::time::Duration::from_millis(50),
        hermes.propose_get_ctx(&context, [1; K]),
    )
    .await
    .expect("a failed write must release its local read gate")
    .unwrap();
}

#[tokio::test]
async fn restart_preserves_finalized_invalidation_order_and_fence() {
    let path = std::env::temp_dir().join(format!(
        "chaapar-hermes-complete-{}-{}.state",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(FailingTransport);
    let first = Hermes::<K, V, L, B>::open(1, cache(), &path).unwrap();
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: transport.clone(),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let request = ClientRequestId {
        client: 4,
        sequence: 1,
    };
    let committed = first
        .commit_write(&context, request, [9; K], [10; V])
        .await
        .unwrap();
    drop(first);

    let restored = Hermes::<K, V, L, B>::open(1, cache(), &path).unwrap();
    let replay = restored
        .commit_write(&context, request, [9; K], [10; V])
        .await
        .unwrap();
    let fence = restored.read_fence(&context, [9; K]).await.unwrap();

    assert_eq!(
        replay.operation.commit_id(),
        committed.operation.commit_id()
    );
    assert_eq!(replay.certificate, committed.certificate);
    assert!(fence.minimum >= committed.operation.commit_id());
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn production_writes_use_ordered_messages_and_finalize_before_follower_publish() {
    let leader = Hermes::<K, V, L, B>::new(1, cache());
    let follower_cache = cache();
    let follower = Hermes::<K, V, L, B>::new(2, follower_cache.clone());
    let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let published_before_finalize = Arc::new(parking_lot::Mutex::new(false));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(HermesTransport {
        leader: Arc::downgrade(&leader),
        follower: Arc::downgrade(&follower),
        follower_cache,
        sent: sent.clone(),
        published_before_finalize: published_before_finalize.clone(),
    });
    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2]);
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport,
        overlay,
    };
    let request = ClientRequestId {
        client: 101,
        sequence: 8,
    };

    leader
        .commit_write(&context, request, [1; K], [2; V])
        .await
        .unwrap();

    assert!(*published_before_finalize.lock() == false);
    let sent = sent.lock();
    assert!(sent.iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: ConsensusMessage::HermesInvalidateOrdered {
                request_id: 8,
                client_id: 101,
                ..
            },
            ..
        })
    )));
    assert!(sent.iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: ConsensusMessage::HermesFinalizeOrdered { .. },
            ..
        })
    )));
    assert!(!sent.iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: ConsensusMessage::HermesInvalidate { .. }
                | ConsensusMessage::HermesFinalize { .. },
            ..
        })
    )));
}

#[tokio::test]
async fn follower_state_transfer_records_exact_multi_shard_progress_and_cache() {
    let source = Hermes::<K, V, L, B>::new(1, cache());
    let source_transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(FailingTransport);
    let source_context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 2,
        transport: source_transport,
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let first = source
        .commit_write(
            &source_context,
            ClientRequestId {
                client: 501,
                sequence: 1,
            },
            [121; K],
            [122; V],
        )
        .await
        .unwrap()
        .operation;
    let second_key = (122u8..=u8::MAX)
        .map(|byte| [byte; K])
        .find(|key| source_context.shard_for(key) != first.identity.shard)
        .expect("two shard keys");
    let second = source
        .commit_write(
            &source_context,
            ClientRequestId {
                client: 501,
                sequence: 2,
            },
            second_key,
            [124; V],
        )
        .await
        .unwrap()
        .operation;

    let destination_cache = cache();
    let destination = Hermes::<K, V, L, B>::new_with_fault_manager(
        2,
        destination_cache.clone(),
        Arc::new(chaapar_smartnic::FaultManager::with_members(
            2,
            ConfigurationEpoch::ZERO,
            [1, 2],
        )),
    );
    let mut target = vec![
        MaterializationProgress::new(
            first.identity.epoch,
            first.identity.shard,
            first.identity.recovery.sequence,
        ),
        MaterializationProgress::new(
            second.identity.epoch,
            second.identity.shard,
            second.identity.recovery.sequence,
        ),
    ];
    target.sort_by_key(|progress| progress.shard);
    ProtocolAdapter::configure_recovery_targets(&*destination, &target).unwrap();
    let reply = source
        .on_message(ConsensusMessage::HermesStateTransferRequest { from: 2 })
        .await
        .unwrap();
    assert!(matches!(
        reply.as_slice(),
        [ConsensusMessage::HermesStateTransfer { entries, from: 1 }]
            if entries.len() == 2
    ));
    destination
        .on_message(reply.into_iter().next().unwrap())
        .await
        .unwrap();

    assert_eq!(
        ProtocolAdapter::recovery_targets(&*destination, ConfigurationEpoch::ZERO).unwrap(),
        target
    );
    assert_eq!(destination_cache.get(&first.key), Some(first.value));
    assert_eq!(destination_cache.get(&second.key), Some(second.value));
}

#[tokio::test]
async fn rollback_persistence_failure_faults_without_publishing_live_state() {
    let parent = std::env::temp_dir().join(format!(
        "chaapar-hermes-rollback-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&parent).unwrap();
    let path = parent.join("state");
    let manager = Arc::new(chaapar_smartnic::FaultManager::new(
        1,
        ConfigurationEpoch::ZERO,
    ));
    let cache_handle = cache();
    let hermes = Hermes::<K, V, L, B>::open_with_fault_manager(
        1,
        cache_handle.clone(),
        manager.clone(),
        &path,
    )
    .unwrap();
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RemoveStateHermesTransport {
        parent: parent.clone(),
        removed: AtomicBool::new(false),
    });
    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2]);
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport,
        overlay,
    };

    assert!(hermes
        .commit_write(
            &context,
            ClientRequestId {
                client: 102,
                sequence: 1,
            },
            [3; K],
            [4; V],
        )
        .await
        .is_err());
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Faulted);
    assert_eq!(cache_handle.get(&[3; K]), None);
    let _ = std::fs::remove_dir_all(parent);
}

#[tokio::test]
async fn stale_invalidation_does_not_receive_an_acknowledgment() {
    let follower = Hermes::<K, V, L, B>::new(2, cache());
    let request = ClientRequestId {
        client: 8,
        sequence: 2,
    };
    let first = follower
        .on_message(ConsensusMessage::HermesInvalidateOrdered {
            key: [1; K],
            epoch: ConfigurationEpoch::ZERO,
            timestamp: 2,
            request_id: request.sequence,
            client_id: request.client,
            version: 2,
            value: [2; V],
            from: 1,
        })
        .await
        .unwrap();
    assert_eq!(first.len(), 1);

    let stale = follower
        .on_message(ConsensusMessage::HermesInvalidateOrdered {
            key: [1; K],
            epoch: ConfigurationEpoch::ZERO,
            timestamp: 1,
            request_id: 1,
            client_id: 8,
            version: 1,
            value: [1; V],
            from: 1,
        })
        .await
        .unwrap();
    assert!(stale.is_empty());
}

#[tokio::test]
async fn restart_aborts_a_persisted_invalid_write_before_admission() {
    let path = std::env::temp_dir().join(format!(
        "chaapar-hermes-invalid-recovery-{}-{}.state",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let manager = Arc::new(chaapar_smartnic::FaultManager::new(
        2,
        ConfigurationEpoch::ZERO,
    ));
    let first =
        Hermes::<K, V, L, B>::open_with_fault_manager(2, cache(), manager.clone(), &path).unwrap();
    first
        .on_message(ConsensusMessage::HermesInvalidateOrdered {
            key: [15; K],
            epoch: ConfigurationEpoch::ZERO,
            timestamp: 1,
            request_id: 1,
            client_id: 9,
            version: 1,
            value: [16; V],
            from: 1,
        })
        .await
        .unwrap();
    drop(first);

    let restored =
        Hermes::<K, V, L, B>::open_with_fault_manager(2, cache(), manager, &path).unwrap();
    ProtocolAdapter::repair_inflight_operations(&*restored, ConfigurationEpoch::ZERO).unwrap();
    ProtocolAdapter::validate_recovered_state(&*restored, ConfigurationEpoch::ZERO).unwrap();
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn commit_indices_are_allocated_per_shard() {
    let hermes = Hermes::<K, V, L, B>::new(1, cache());
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 2,
        transport: Arc::new(FailingTransport),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let first = [31; K];
    let second = (32u8..=u8::MAX)
        .map(|byte| [byte; K])
        .find(|key| context.shard_for(key) != context.shard_for(&first))
        .expect("two shard keys");
    let first_commit = hermes
        .commit_write(
            &context,
            ClientRequestId {
                client: 5,
                sequence: 1,
            },
            first,
            [1; V],
        )
        .await
        .unwrap();
    let second_commit = hermes
        .commit_write(
            &context,
            ClientRequestId {
                client: 5,
                sequence: 2,
            },
            second,
            [2; V],
        )
        .await
        .unwrap();
    assert_eq!(first_commit.operation.identity.recovery.sequence, 1);
    assert_eq!(second_commit.operation.identity.recovery.sequence, 1);
    assert_ne!(
        first_commit.operation.identity.shard,
        second_commit.operation.identity.shard
    );
}

#[tokio::test]
async fn failed_finalization_aborts_the_invalidated_peer_before_admission() {
    let leader = Hermes::<K, V, L, B>::new(1, cache());
    let follower = Hermes::<K, V, L, B>::new(2, cache());
    let transport: Arc<dyn Transport<K, V> + Send + Sync> =
        Arc::new(FinalizeFailureHermesTransport {
            leader: Arc::downgrade(&leader),
            follower: Arc::downgrade(&follower),
        });
    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2]);
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport,
        overlay,
    };

    assert!(leader
        .commit_write(
            &context,
            ClientRequestId {
                client: 207,
                sequence: 1,
            },
            [91; K],
            [92; V],
        )
        .await
        .is_err());
    ProtocolAdapter::validate_recovered_state(&*follower, ConfigurationEpoch::ZERO).unwrap();
}

#[tokio::test]
async fn crash_mid_finalization_leaves_no_invalid_peer_state() {
    let leader = Hermes::<K, V, L, B>::new(1, cache());
    let follower_two_cache = cache();
    let follower_two = Hermes::<K, V, L, B>::new(2, follower_two_cache.clone());
    let follower_three_cache = cache();
    let follower_three = Hermes::<K, V, L, B>::new(3, follower_three_cache.clone());
    let transport: Arc<dyn Transport<K, V> + Send + Sync> =
        Arc::new(MidFinalizationHermesTransport {
            leader: Arc::downgrade(&leader),
            follower_two: Arc::downgrade(&follower_two),
            follower_three: Arc::downgrade(&follower_three),
            failed: AtomicBool::new(false),
        });
    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2, 3]);
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport,
        overlay,
    };

    assert!(leader
        .commit_write(
            &context,
            ClientRequestId {
                client: 208,
                sequence: 1,
            },
            [93; K],
            [94; V],
        )
        .await
        .is_err());
    ProtocolAdapter::validate_recovered_state(&*leader, ConfigurationEpoch::ZERO).unwrap();
    ProtocolAdapter::validate_recovered_state(&*follower_two, ConfigurationEpoch::ZERO).unwrap();
    ProtocolAdapter::validate_recovered_state(&*follower_three, ConfigurationEpoch::ZERO).unwrap();
    assert_eq!(follower_two_cache.get(&[93; K]), Some([94; V]));
}

#[tokio::test]
async fn recovery_converges_without_a_replication_loop() {
    let epoch = ConfigurationEpoch::ZERO;
    let recovering_manager = Arc::new(chaapar_smartnic::FaultManager::with_members(
        1,
        epoch,
        [1, 2],
    ));
    let source_manager = Arc::new(chaapar_smartnic::FaultManager::with_members(
        2,
        epoch,
        [1, 2],
    ));
    let recovering_cache = cache();
    let source_cache = cache();
    let recovering = Hermes::<K, V, L, B>::new_with_fault_manager(
        1,
        recovering_cache.clone(),
        recovering_manager.clone(),
    );
    let source =
        Hermes::<K, V, L, B>::new_with_fault_manager(2, source_cache.clone(), source_manager);
    source
        .on_message(ConsensusMessage::HermesInvalidateOrdered {
            key: [97; K],
            epoch,
            timestamp: 11,
            request_id: 11,
            client_id: 2,
            version: 11,
            value: [110; V],
            from: 1,
        })
        .await
        .unwrap();
    source
        .on_message(ConsensusMessage::HermesFinalizeOrdered {
            key: [97; K],
            epoch,
            timestamp: 11,
            request_id: 11,
            client_id: 2,
            version: 11,
            value: [110; V],
            from: 1,
        })
        .await
        .unwrap();

    let session = RecoverySession {
        session_id: RecoverySessionId(97),
        target_epoch: epoch,
        target_configuration_digest: recovering_manager.configuration_digest(),
        recovering_replica: 1,
        selected_sources: BTreeSet::from([1, 2]),
        per_shard_targets: Vec::new(),
    };
    let token = recovering_manager.begin_recovery(session.clone()).unwrap();
    recovering_manager.select_recovery_sources(token).unwrap();
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(HermesRecoveryTransport {
        recovering: Arc::downgrade(&recovering),
        source: Arc::downgrade(&source),
    });
    let context = ReplicationContext {
        node_id: 1,
        epoch,
        shard_count: 1,
        transport,
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };

    ProtocolAdapter::repair_state_with_context(
        &*recovering,
        token,
        &session,
        &BTreeSet::from([1, 2]),
        &context,
    )
    .await
    .unwrap();
    let certificate = ProtocolAdapter::validate_state(&*recovering, token, &[]).unwrap();

    assert!(!certificate.is_empty());
    assert_eq!(recovering_cache.get(&[97; K]), Some([110; V]));
    assert_eq!(source_cache.get(&[97; K]), Some([110; V]));
}

#[tokio::test]
async fn greatest_invalidation_order_wins_during_replay() {
    let follower_cache = cache();
    let follower = Hermes::<K, V, L, B>::new(2, follower_cache.clone());

    for (timestamp, value) in [(4, [40; V]), (9, [90; V])] {
        follower
            .on_message(ConsensusMessage::HermesInvalidateOrdered {
                key: [95; K],
                epoch: ConfigurationEpoch::ZERO,
                timestamp,
                request_id: timestamp,
                client_id: 7,
                version: timestamp,
                value,
                from: 1,
            })
            .await
            .unwrap();
    }
    follower
        .on_message(ConsensusMessage::HermesFinalizeOrdered {
            key: [95; K],
            epoch: ConfigurationEpoch::ZERO,
            timestamp: 9,
            request_id: 9,
            client_id: 7,
            version: 9,
            value: [90; V],
            from: 1,
        })
        .await
        .unwrap();
    follower
        .on_message(ConsensusMessage::HermesFinalizeOrdered {
            key: [95; K],
            epoch: ConfigurationEpoch::ZERO,
            timestamp: 4,
            request_id: 4,
            client_id: 7,
            version: 4,
            value: [40; V],
            from: 1,
        })
        .await
        .unwrap();

    assert_eq!(follower_cache.get(&[95; K]), Some([90; V]));
}

#[tokio::test]
async fn finalized_recovery_value_is_not_reverted_by_abort_replay() {
    let follower_cache = cache();
    let follower = Hermes::<K, V, L, B>::new(2, follower_cache.clone());
    let invalidation = ConsensusMessage::HermesInvalidateOrdered {
        key: [96; K],
        epoch: ConfigurationEpoch::ZERO,
        timestamp: 6,
        request_id: 6,
        client_id: 8,
        version: 6,
        value: [60; V],
        from: 1,
    };
    let finalization = ConsensusMessage::HermesFinalizeOrdered {
        key: [96; K],
        epoch: ConfigurationEpoch::ZERO,
        timestamp: 6,
        request_id: 6,
        client_id: 8,
        version: 6,
        value: [60; V],
        from: 1,
    };
    follower.on_message(invalidation).await.unwrap();
    follower.on_message(finalization).await.unwrap();
    follower
        .on_message(ConsensusMessage::HermesAbortOrdered {
            key: [96; K],
            epoch: ConfigurationEpoch::ZERO,
            timestamp: 6,
            request_id: 6,
            client_id: 8,
            version: 6,
            value: [60; V],
            from: 1,
        })
        .await
        .unwrap();

    assert_eq!(follower_cache.get(&[96; K]), Some([60; V]));
}
