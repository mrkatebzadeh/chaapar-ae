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
use chaapar_core::replication::{
    ConsensusMessage, ProtocolAdapter, ReplicationContext, ZabStateEntry,
};
use chaapar_core::transport::{Transport, TransportError};
use chaapar_core::{
    ClientRequestId, CommittedOperation, ConfigurationEpoch, Key, MaterializationProgress, Message,
    NodeId, OperationIdentity, ProtocolPosition, RecoverySequence, Value,
};
use chaapar_smartnic::cache::{CacheBackendKind, CacheFactory};
use chaapar_smartnic::{FaultManager, ReplicationEngine, Zab, ZabConfig};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::Weak;

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;
const L: usize = 64;
const B: usize = 8;

#[tokio::test]
async fn follower_does_not_ack_a_zxid_that_skips_history() {
    let follower = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<[u8; K], [u8; V], L, B>(CacheBackendKind::CacheTable, 1),
    );

    let replies = follower
        .on_message(ConsensusMessage::ZabPropose {
            zxid: 2,
            request_id: 2,
            key: [1; K],
            value: [2; V],
            from: 1,
        })
        .await
        .unwrap();

    assert!(!replies
        .iter()
        .any(|reply| matches!(reply, ConsensusMessage::ZabAck { .. })));
}

struct NoopTransport;

struct RecordingTransport {
    sent: Arc<Mutex<Vec<Message<K, V>>>>,
}

struct DiscoveryTransport {
    target: Arc<Mutex<Option<Weak<Zab<K, V, L, B>>>>>,
    reply: Arc<Mutex<Option<Weak<Zab<K, V, L, B>>>>>,
    sent: Arc<Mutex<Vec<Message<K, V>>>>,
}

#[async_trait]
impl Transport<K, V> for DiscoveryTransport {
    async fn send(&self, _target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        self.sent.lock().push(message.clone());
        let Some(target) = self.target.lock().as_ref().and_then(Weak::upgrade) else {
            return Err(TransportError::Network(
                "discovery target unavailable".into(),
            ));
        };
        let Message::VersionedConsensus(envelope) = message else {
            return Ok(());
        };
        let replies = target
            .on_message(envelope.message)
            .await
            .map_err(|error| TransportError::Network(error.to_string()))?;
        let Some(reply) = self.reply.lock().as_ref().and_then(Weak::upgrade) else {
            return Ok(());
        };
        for message in replies {
            reply
                .on_message(message)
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
impl Transport<K, V> for NoopTransport {
    async fn send(&self, _target: NodeId, _message: Message<K, V>) -> Result<(), TransportError> {
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

#[async_trait]
impl Transport<K, V> for RecordingTransport {
    async fn send(&self, _target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        self.sent.lock().push(message);
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

#[tokio::test]
async fn restart_preserves_zxid_history_and_request_replay() {
    let path = std::env::temp_dir().join(format!(
        "chaapar-zab-complete-{}-{}.state",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let first_cache =
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1);
    let first = Zab::<K, V, L, B>::open(
        ZabConfig {
            node_id: 1,
            leader_id: 1,
        },
        first_cache,
        &path,
    )
    .unwrap();
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: Arc::new(NoopTransport),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let request = ClientRequestId {
        client: 2,
        sequence: 1,
    };
    let committed = first
        .commit_write(&context, request, [5; K], [6; V])
        .await
        .unwrap();
    drop(first);

    let restored = Zab::<K, V, L, B>::open(
        ZabConfig {
            node_id: 1,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        &path,
    )
    .unwrap();
    let replay = restored
        .commit_write(&context, request, [5; K], [6; V])
        .await
        .unwrap();
    let fence = restored.read_fence(&context, [5; K]).await.unwrap();

    assert_eq!(
        replay.operation.commit_id(),
        committed.operation.commit_id()
    );
    assert_eq!(replay.certificate, committed.certificate);
    assert!(fence.minimum >= committed.operation.commit_id());
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn fresh_quorum_read_is_bounded_when_a_lease_is_not_fresh() {
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
    let node = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 1,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        manager.clone(),
    );
    manager.expire(2);
    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2]);
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: Arc::new(NoopTransport),
        overlay,
    };

    assert!(tokio::time::timeout(
        std::time::Duration::from_secs(1),
        node.read_fence(&context, [13; K]),
    )
    .await
    .unwrap()
    .is_err());
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn synchronization_keeps_uncommitted_history_out_of_live_state() {
    let follower_cache =
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1);
    let follower = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        follower_cache.clone(),
    );
    let request = ClientRequestId {
        client: 91,
        sequence: 4,
    };

    follower
        .on_message(ConsensusMessage::ZabSyncState {
            epoch: ConfigurationEpoch::ZERO,
            zxid: 1,
            request,
            key: [1; K],
            value: [2; V],
            committed: false,
            from: 1,
        })
        .await
        .unwrap();
    assert_eq!(follower_cache.get(&[1; K]), None);

    follower
        .on_message(ConsensusMessage::ZabSyncState {
            epoch: ConfigurationEpoch::ZERO,
            zxid: 1,
            request,
            key: [1; K],
            value: [2; V],
            committed: true,
            from: 1,
        })
        .await
        .unwrap();
    assert_eq!(follower_cache.get(&[1; K]), Some([2; V]));
}

#[tokio::test]
async fn conflicting_synchronized_history_is_rejected_before_install() {
    let follower_cache =
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1);
    let follower = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        follower_cache.clone(),
    );
    let request = ClientRequestId {
        client: 92,
        sequence: 5,
    };
    follower
        .on_message(ConsensusMessage::ZabSyncState {
            epoch: ConfigurationEpoch::ZERO,
            zxid: 1,
            request,
            key: [3; K],
            value: [4; V],
            committed: false,
            from: 1,
        })
        .await
        .unwrap();

    assert!(follower
        .on_message(ConsensusMessage::ZabSyncState {
            epoch: ConfigurationEpoch::ZERO,
            zxid: 1,
            request,
            key: [3; K],
            value: [5; V],
            committed: true,
            from: 1,
        })
        .await
        .is_err());
    assert_eq!(follower_cache.get(&[3; K]), None);
}

#[tokio::test]
async fn ordered_zab_ack_preserves_the_original_request_id() {
    let follower = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
    );
    let request = ClientRequestId {
        client: 104,
        sequence: 12,
    };
    let replies = follower
        .on_message(ConsensusMessage::ZabProposeOrdered {
            zxid: 1,
            request,
            key: [7; K],
            value: [8; V],
            from: 1,
        })
        .await
        .unwrap();
    assert!(matches!(
        replies.as_slice(),
        [ConsensusMessage::ZabAckOrdered {
            zxid: 1,
            request: original,
            ..
        }] if *original == request
    ));
}

#[tokio::test]
async fn restart_does_not_admit_unresolved_zab_history() {
    let path = std::env::temp_dir().join(format!(
        "chaapar-zab-unresolved-{}-{}.state",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let follower = Zab::<K, V, L, B>::open(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        &path,
    )
    .unwrap();
    follower
        .on_message(ConsensusMessage::ZabProposeOrdered {
            zxid: 1,
            request: ClientRequestId {
                client: 7,
                sequence: 8,
            },
            key: [1; K],
            value: [2; V],
            from: 1,
        })
        .await
        .unwrap();
    drop(follower);

    let restored = Zab::<K, V, L, B>::open(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        &path,
    )
    .unwrap();
    ProtocolAdapter::repair_inflight_operations(&*restored, ConfigurationEpoch::ZERO).unwrap();
    assert!(
        ProtocolAdapter::validate_recovered_state(&*restored, ConfigurationEpoch::ZERO,).is_err()
    );
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn recovery_operation_discovers_before_serving_reads() {
    let leader = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 1,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
    );
    let manager = Arc::new(FaultManager::new_recovering_with_members(
        2,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let sent = Arc::new(Mutex::new(Vec::new()));
    let target = Arc::new(Mutex::new(Some(Arc::downgrade(&leader))));
    let reply = Arc::new(Mutex::new(None));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(DiscoveryTransport {
        target,
        reply: reply.clone(),
        sent: sent.clone(),
    });
    let follower = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        manager,
    );
    *reply.lock() = Some(Arc::downgrade(&follower));
    let context = ReplicationContext {
        node_id: 2,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport,
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };

    follower.recover(&context).await.unwrap();

    assert!(sent.lock().iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: ConsensusMessage::ZabDiscover { last_zxid: 0, .. },
            ..
        })
    )));
    ProtocolAdapter::validate_recovered_state(&*follower, ConfigurationEpoch::ZERO).unwrap();
}

#[tokio::test]
async fn out_of_order_zab_commit_is_retryable() {
    let manager = Arc::new(FaultManager::new(2, ConfigurationEpoch::ZERO));
    let follower = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        manager.clone(),
    );
    let result = follower
        .on_message(ConsensusMessage::ZabCommitOrdered {
            zxid: 2,
            request: ClientRequestId {
                client: 1,
                sequence: 2,
            },
            key: [3; K],
            value: [4; V],
            from: 1,
        })
        .await;
    assert!(result.is_ok());
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn first_missing_zxid_is_used_when_history_has_a_later_entry() {
    let follower = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
    );
    let request = ClientRequestId {
        client: 92,
        sequence: 3,
    };
    follower
        .on_message(ConsensusMessage::ZabPropose {
            zxid: 1,
            request_id: 1,
            key: [1; K],
            value: [2; V],
            from: 1,
        })
        .await
        .unwrap();
    follower
        .on_message(ConsensusMessage::ZabResolve {
            zxid: 3,
            request,
            key: [3; K],
            value: [4; V],
            committed: true,
            from: 1,
        })
        .await
        .unwrap();

    let replies = follower
        .on_message(ConsensusMessage::ZabPropose {
            zxid: 2,
            request_id: 2,
            key: [1; K],
            value: [2; V],
            from: 1,
        })
        .await
        .unwrap();

    assert!(replies
        .iter()
        .any(|reply| matches!(reply, ConsensusMessage::ZabAck { zxid: 2, .. })));
}

#[tokio::test]
async fn buffered_zab_commit_conflicts_are_rejected() {
    let follower = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
    );
    follower
        .on_message(ConsensusMessage::ZabCommitOrdered {
            zxid: 3,
            request: ClientRequestId {
                client: 1,
                sequence: 3,
            },
            key: [3; K],
            value: [4; V],
            from: 1,
        })
        .await
        .unwrap();

    assert!(follower
        .on_message(ConsensusMessage::ZabCommitOrdered {
            zxid: 3,
            request: ClientRequestId {
                client: 1,
                sequence: 3,
            },
            key: [3; K],
            value: [5; V],
            from: 1,
        })
        .await
        .is_err());
}

#[tokio::test]
async fn recovering_follower_does_not_ack_a_read_barrier() {
    let manager = Arc::new(FaultManager::new_recovering(2, ConfigurationEpoch::ZERO));
    let follower = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        manager,
    );

    let replies = follower
        .on_message(ConsensusMessage::ZabRead {
            read_id: 1,
            zxid: 0,
            from: 1,
        })
        .await
        .unwrap();
    assert!(!replies
        .iter()
        .any(|reply| matches!(reply, ConsensusMessage::ZabReadAck { .. })));
}

#[tokio::test]
async fn commit_indices_are_allocated_per_shard() {
    let leader = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 1,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
    );
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 2,
        transport: Arc::new(NoopTransport),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let first = [21; K];
    let second = (22u8..=u8::MAX)
        .map(|byte| [byte; K])
        .find(|key| context.shard_for(key) != context.shard_for(&first))
        .expect("two shard keys");
    let first_commit = leader
        .commit_write(
            &context,
            ClientRequestId {
                client: 4,
                sequence: 1,
            },
            first,
            [1; V],
        )
        .await
        .unwrap();
    let second_commit = leader
        .commit_write(
            &context,
            ClientRequestId {
                client: 4,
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
async fn persisted_restart_requires_zab_recovery_admission() {
    let path = std::env::temp_dir().join(format!(
        "chaapar-zab-recovery-required-{}-{}.state",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let first = Zab::<K, V, L, B>::open(
        ZabConfig {
            node_id: 1,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        &path,
    )
    .unwrap();
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: Arc::new(NoopTransport),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    first
        .commit_write(
            &context,
            ClientRequestId {
                client: 203,
                sequence: 1,
            },
            [51; K],
            [52; V],
        )
        .await
        .unwrap();
    drop(first);

    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
    let restored = Zab::<K, V, L, B>::open_with_fault_manager(
        ZabConfig {
            node_id: 1,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        manager.clone(),
        &path,
    )
    .unwrap();

    assert_eq!(
        manager.lifecycle(),
        chaapar_core::ReplicaLifecycle::Recovering
    );
    assert!(
        ProtocolAdapter::validate_recovered_state(&*restored, ConfigurationEpoch::ZERO).is_err()
    );
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn recovery_complete_requires_the_advertised_zxid_prefix() {
    let manager = Arc::new(FaultManager::new_recovering_with_members(
        2,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let follower = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        manager,
    );

    assert!(follower
        .on_message(ConsensusMessage::ZabRecoveryComplete {
            last_zxid: 2,
            from: 1,
        })
        .await
        .is_err());
}

#[tokio::test]
async fn authenticated_recovery_complete_is_gated_before_serving_admission() {
    let manager = Arc::new(FaultManager::new_recovering_with_members(
        2,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let follower = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        manager.clone(),
    );
    let token = manager.lease_generation();
    let token = chaapar_core::ServiceToken::new(ConfigurationEpoch::ZERO, token);

    assert!(follower
        .on_authenticated_message_with_token(
            1,
            ConfigurationEpoch::ZERO,
            token,
            ConsensusMessage::ZabRecoveryComplete {
                last_zxid: 0,
                from: 1,
            },
        )
        .await
        .is_err());
    assert_eq!(
        manager.lifecycle(),
        chaapar_core::ReplicaLifecycle::Recovering
    );
}

#[tokio::test]
async fn reordered_recovery_complete_is_stale_without_changing_lifecycle() {
    let manager = Arc::new(FaultManager::with_members(
        2,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let follower = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        manager.clone(),
    );
    follower
        .on_message(ConsensusMessage::ZabSyncState {
            epoch: ConfigurationEpoch::ZERO,
            zxid: 1,
            request: ClientRequestId {
                client: 402,
                sequence: 1,
            },
            key: [115; K],
            value: [116; V],
            committed: true,
            from: 1,
        })
        .await
        .unwrap();

    assert!(follower
        .on_message(ConsensusMessage::ZabRecoveryComplete {
            last_zxid: 0,
            from: 1,
        })
        .await
        .is_ok());
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn empty_new_leader_discovers_active_peers_before_admission() {
    let manager = Arc::new(FaultManager::new_recovering_with_members(
        1,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let sent = Arc::new(Mutex::new(Vec::new()));
    let leader = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 1,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        manager,
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> =
        Arc::new(RecordingTransport { sent: sent.clone() });
    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2]);
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport,
        overlay,
    };

    let result = tokio::time::timeout(std::time::Duration::from_secs(1), leader.recover(&context))
        .await
        .expect("leader discovery must be bounded");

    assert!(result.is_err());
    assert!(sent.lock().iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: ConsensusMessage::ZabDiscover { from: 1, .. },
            ..
        })
    )));
}

#[tokio::test]
async fn zab_rejects_sync_mutations_after_recovery_completion() {
    let manager = Arc::new(FaultManager::new_recovering_with_members(
        2,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let follower = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
        manager,
    );
    assert!(follower
        .on_message(ConsensusMessage::ZabRecoveryComplete {
            last_zxid: 0,
            from: 1,
        })
        .await
        .is_err());

    assert_eq!(
        follower.fault_manager().unwrap().lifecycle(),
        chaapar_core::ReplicaLifecycle::Recovering
    );
    follower
        .on_message(ConsensusMessage::ZabSyncState {
            epoch: ConfigurationEpoch::ZERO,
            zxid: 1,
            request: ClientRequestId {
                client: 204,
                sequence: 1,
            },
            key: [61; K],
            value: [62; V],
            committed: true,
            from: 1,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn follower_protocol_state_populates_each_zab_shard_progress() {
    let follower = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
    );
    let context = ReplicationContext {
        node_id: 2,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 2,
        transport: Arc::new(NoopTransport),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let first = [71; K];
    let second = (72u8..=u8::MAX)
        .map(|byte| [byte; K])
        .find(|key| context.shard_for(key) != context.shard_for(&first))
        .expect("two shard keys");
    let targets = [
        MaterializationProgress::new(ConfigurationEpoch::ZERO, 0, 1),
        MaterializationProgress::new(ConfigurationEpoch::ZERO, 1, 1),
    ];
    ProtocolAdapter::configure_recovery_targets(&*follower, &targets).unwrap();
    for (zxid, key, sequence) in [(1, first, 1), (2, second, 2)] {
        follower
            .on_message(ConsensusMessage::ZabSyncState {
                epoch: ConfigurationEpoch::ZERO,
                zxid,
                request: ClientRequestId {
                    client: 205,
                    sequence,
                },
                key,
                value: [72; V],
                committed: true,
                from: 1,
            })
            .await
            .unwrap();
    }

    assert_eq!(
        ProtocolAdapter::recovery_targets(&*follower, ConfigurationEpoch::ZERO).unwrap(),
        [
            MaterializationProgress::new(ConfigurationEpoch::ZERO, 0, 0),
            MaterializationProgress::new(ConfigurationEpoch::ZERO, 1, 0),
        ]
    );
}

#[tokio::test]
async fn follower_state_transfer_records_exact_multi_shard_progress() {
    let follower_cache =
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1);
    let follower = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        follower_cache.clone(),
        Arc::new(FaultManager::with_members(
            2,
            ConfigurationEpoch::ZERO,
            [1, 2],
        )),
    );
    let first = CommittedOperation {
        identity: OperationIdentity::new(
            ConfigurationEpoch::ZERO,
            0,
            ClientRequestId {
                client: 401,
                sequence: 1,
            },
            RecoverySequence::new(1, 1),
        ),
        protocol_position: ProtocolPosition::Zab { epoch: 0, zxid: 1 },
        key: [111; K],
        value: [112; V],
    };
    let second = CommittedOperation {
        identity: OperationIdentity::new(
            ConfigurationEpoch::ZERO,
            1,
            ClientRequestId {
                client: 401,
                sequence: 2,
            },
            RecoverySequence::new(1, 1),
        ),
        protocol_position: ProtocolPosition::Zab { epoch: 0, zxid: 2 },
        key: [113; K],
        value: [114; V],
    };
    let target = [
        MaterializationProgress::new(ConfigurationEpoch::ZERO, 0, 1),
        MaterializationProgress::new(ConfigurationEpoch::ZERO, 1, 1),
    ];
    ProtocolAdapter::configure_recovery_targets(&*follower, &target).unwrap();
    follower
        .on_message(ConsensusMessage::ZabStateTransfer {
            entries: vec![
                ZabStateEntry {
                    zxid: 1,
                    request: first.identity.request,
                    key: first.key,
                    value: first.value,
                    committed: true,
                    operation: Some(first.clone()),
                },
                ZabStateEntry {
                    zxid: 2,
                    request: second.identity.request,
                    key: second.key,
                    value: second.value,
                    committed: true,
                    operation: Some(second.clone()),
                },
            ],
            from: 1,
        })
        .await
        .unwrap();

    assert_eq!(
        ProtocolAdapter::recovery_targets(&*follower, ConfigurationEpoch::ZERO).unwrap(),
        target
    );
    assert_eq!(follower_cache.get(&first.key), Some(first.value));
    assert_eq!(follower_cache.get(&second.key), Some(second.value));
}

#[tokio::test]
async fn zab_reorders_buffered_proposals_and_wakes_commit_progress() {
    let follower = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
    );
    let second_request = ClientRequestId {
        client: 206,
        sequence: 2,
    };
    let early = follower
        .on_message(ConsensusMessage::ZabProposeOrdered {
            zxid: 2,
            request: second_request,
            key: [81; K],
            value: [82; V],
            from: 1,
        })
        .await
        .unwrap();
    assert!(!early
        .iter()
        .any(|reply| matches!(reply, ConsensusMessage::ZabAckOrdered { zxid: 2, .. })));

    let replies = follower
        .on_message(ConsensusMessage::ZabProposeOrdered {
            zxid: 1,
            request: ClientRequestId {
                client: 206,
                sequence: 1,
            },
            key: [83; K],
            value: [84; V],
            from: 1,
        })
        .await
        .unwrap();
    assert!(replies.iter().any(|reply| matches!(
        reply,
        ConsensusMessage::ZabAckOrdered { zxid: 2, request, .. }
            if *request == second_request
    )));
}

#[tokio::test]
async fn legacy_zab_proposal_reorders_and_wakes_the_waiter() {
    let follower = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1),
    );
    let early = follower
        .on_message(ConsensusMessage::ZabPropose {
            zxid: 2,
            request_id: 2,
            key: [85; K],
            value: [86; V],
            from: 1,
        })
        .await
        .unwrap();
    assert!(!early
        .iter()
        .any(|reply| matches!(reply, ConsensusMessage::ZabAck { zxid: 2, .. })));

    let replies = follower
        .on_message(ConsensusMessage::ZabPropose {
            zxid: 1,
            request_id: 1,
            key: [87; K],
            value: [88; V],
            from: 1,
        })
        .await
        .unwrap();
    assert!(replies
        .iter()
        .any(|reply| matches!(reply, ConsensusMessage::ZabAck { zxid: 2, .. })));
}
