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
use chaapar_core::configuration::Configuration;
use chaapar_core::net::DigraphOverlay;
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::replication::{
    ConsensusMessage, MultiPaxosAcceptedEntry, MultiPaxosStateEntry, ProtocolAdapter,
    RecoveryEnvelope, RecoveryMessage, ReplicationContext,
};
use chaapar_core::transport::{Transport, TransportError};
use chaapar_core::{
    ClientRequestId, CommittedOperation, ConfigurationEpoch, Key, MaterializationProgress, Message,
    NodeId, OperationIdentity, ProtocolPosition, RecoverySequence, Value,
};
use chaapar_smartnic::cache::{CacheBackendKind, CacheFactory, CacheHandle};
use chaapar_smartnic::recovery::RecoveryController;
use chaapar_smartnic::{MultiPaxos, MultiPaxosConfig, ReplicationEngine};
use parking_lot::Mutex;
use std::sync::{Arc, Weak};

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;
const L: usize = 64;
const B: usize = 8;

struct AckOneTransport {
    leader: Weak<MultiPaxos<K, V, L, B>>,
}

struct RecoveryTransport {
    leader: Weak<MultiPaxos<K, V, L, B>>,
    sent: Arc<Mutex<Vec<Message<K, V>>>>,
    request: ClientRequestId,
    ack_from: NodeId,
}

struct FollowerTransferTransport {
    leader: Weak<MultiPaxos<K, V, L, B>>,
    follower: Weak<MultiPaxos<K, V, L, B>>,
    sent: Arc<Mutex<Vec<Message<K, V>>>>,
}

#[async_trait]
impl Transport<K, V> for AckOneTransport {
    async fn send(&self, target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        if target == 2 {
            if let Some(Message::VersionedConsensus(envelope)) = Some(message) {
                if let Some(leader) = self.leader.upgrade() {
                    match envelope.message {
                        ConsensusMessage::MultiPaxosPrepare { ballot, .. } => {
                            leader
                                .on_message(ConsensusMessage::MultiPaxosPromise {
                                    ballot,
                                    accepted: vec![],
                                    from: 2,
                                })
                                .await
                                .map_err(|error| TransportError::Network(error.to_string()))?;
                        }
                        ConsensusMessage::MultiPaxosAccept { ballot, slot, .. }
                        | ConsensusMessage::MultiPaxosAcceptOrdered { ballot, slot, .. } => {
                            leader
                                .on_message(ConsensusMessage::MultiPaxosAcceptedOrdered {
                                    ballot,
                                    slot,
                                    from: 2,
                                })
                                .await
                                .map_err(|error| TransportError::Network(error.to_string()))?;
                        }
                        ConsensusMessage::MultiPaxosCommitOrdered { slot, request, .. } => {
                            leader
                                .on_message(ConsensusMessage::MultiPaxosCommitAckOrdered {
                                    slot,
                                    request,
                                    from: 2,
                                })
                                .await
                                .map_err(|error| TransportError::Network(error.to_string()))?;
                        }
                        _ => {}
                    }
                }
            }
        }
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

#[async_trait]
impl Transport<K, V> for RecoveryTransport {
    async fn send(&self, target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        self.sent.lock().push(message.clone());
        if target != 2 {
            return Ok(());
        }
        let Some(leader) = self.leader.upgrade() else {
            return Ok(());
        };
        if let Message::VersionedRecovery(envelope) = message {
            let RecoveryMessage::Protocol { payload, .. } = envelope.message else {
                return Ok(());
            };
            let request = bincode::deserialize::<ConsensusMessage<K, V>>(&payload)
                .map_err(|error| TransportError::Network(error.to_string()))?;
            let response = match request {
                ConsensusMessage::MultiPaxosPrepare { ballot, .. } => {
                    ConsensusMessage::MultiPaxosPromise {
                        ballot,
                        accepted: vec![MultiPaxosAcceptedEntry {
                            slot: 2,
                            ballot: ballot.saturating_sub(1),
                            key: [7; K],
                            value: [8; V],
                            request: Some(self.request),
                        }],
                        from: 2,
                    }
                }
                ConsensusMessage::MultiPaxosAcceptOrdered { ballot, slot, .. } => {
                    ConsensusMessage::MultiPaxosAcceptedOrdered {
                        ballot,
                        slot,
                        from: 2,
                    }
                }
                _ => return Ok(()),
            };
            let response = RecoveryMessage::Protocol {
                session_id: envelope.token.session_id,
                target_epoch: envelope.token.epoch,
                recovery_only: true,
                payload: bincode::serialize(&response)
                    .map_err(|error| TransportError::Network(error.to_string()))?,
            };
            leader
                .on_authenticated_recovery_message_with_token(
                    2,
                    envelope.epoch,
                    envelope.token,
                    response,
                )
                .await
                .map_err(|error| TransportError::Network(error.to_string()))?;
            return Ok(());
        }
        let Message::VersionedConsensus(envelope) = message else {
            return Ok(());
        };
        match envelope.message {
            ConsensusMessage::MultiPaxosPrepare { ballot, .. } => {
                leader
                    .on_message(ConsensusMessage::MultiPaxosPromise {
                        ballot,
                        accepted: vec![MultiPaxosAcceptedEntry {
                            slot: 2,
                            ballot: ballot.saturating_sub(1),
                            key: [7; K],
                            value: [8; V],
                            request: Some(self.request),
                        }],
                        from: 2,
                    })
                    .await
                    .map_err(|error| TransportError::Network(error.to_string()))?;
            }
            ConsensusMessage::MultiPaxosAcceptOrdered { ballot, slot, .. } => {
                leader
                    .on_message(ConsensusMessage::MultiPaxosAcceptedOrdered {
                        ballot,
                        slot,
                        from: self.ack_from,
                    })
                    .await
                    .map_err(|error| TransportError::Network(error.to_string()))?;
            }
            ConsensusMessage::MultiPaxosCommitOrdered { slot, request, .. } => {
                leader
                    .on_message(ConsensusMessage::MultiPaxosCommitAckOrdered {
                        slot,
                        request,
                        from: self.ack_from,
                    })
                    .await
                    .map_err(|error| TransportError::Network(error.to_string()))?;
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
impl Transport<K, V> for FollowerTransferTransport {
    async fn send(&self, target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        self.sent.lock().push(message.clone());
        if target != 1 {
            return Ok(());
        }
        let Some(leader) = self.leader.upgrade() else {
            return Ok(());
        };
        if let Message::VersionedRecovery(envelope) = message {
            let RecoveryMessage::Protocol { payload, .. } = envelope.message else {
                return Ok(());
            };
            let request: ConsensusMessage<K, V> = bincode::deserialize(&payload)
                .map_err(|error| TransportError::Network(error.to_string()))?;
            let replies = leader
                .on_message(request)
                .await
                .map_err(|error| TransportError::Network(error.to_string()))?;
            let Some(follower) = self.follower.upgrade() else {
                return Ok(());
            };
            for reply in replies {
                let response = RecoveryMessage::Protocol {
                    session_id: envelope.token.session_id,
                    target_epoch: envelope.token.epoch,
                    recovery_only: true,
                    payload: bincode::serialize(&reply)
                        .map_err(|error| TransportError::Network(error.to_string()))?,
                };
                follower
                    .on_authenticated_recovery_message_with_token(
                        1,
                        envelope.epoch,
                        envelope.token,
                        response,
                    )
                    .await
                    .map_err(|error| TransportError::Network(error.to_string()))?;
            }
            return Ok(());
        }
        let Message::VersionedConsensus(envelope) = message else {
            return Ok(());
        };
        if !matches!(
            envelope.message,
            ConsensusMessage::MultiPaxosRecoveryRequest { .. }
        ) {
            return Ok(());
        }
        let replies = leader
            .on_message(envelope.message)
            .await
            .map_err(|error| TransportError::Network(error.to_string()))?;
        let Some(follower) = self.follower.upgrade() else {
            return Ok(());
        };
        for reply in replies {
            follower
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

fn cache() -> CacheHandle<Key<K>, Value<V>> {
    CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 1)
}

#[tokio::test]
async fn certificate_lists_only_replicas_that_accepted_the_slot() {
    let manager = Arc::new(chaapar_smartnic::FaultManager::new(
        1,
        ConfigurationEpoch::ZERO,
    ));
    let leader = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        manager,
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(AckOneTransport {
        leader: Arc::downgrade(&leader),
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

    let committed = leader
        .commit_write(
            &context,
            ClientRequestId {
                client: 1,
                sequence: 1,
            },
            [1; K],
            [2; V],
        )
        .await
        .unwrap();

    assert_eq!(
        committed.certificate.required_replicas,
        std::collections::BTreeSet::from([1, 2])
    );
}

#[tokio::test]
async fn a_commit_with_a_hole_waits_for_the_missing_slot() {
    let follower_cache = cache();
    let follower = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 2,
            leader_id: 1,
            ballot: 1,
        },
        follower_cache.clone(),
    );

    follower
        .on_message(ConsensusMessage::MultiPaxosAccept {
            ballot: 1,
            slot: 2,
            key: [1; K],
            value: [2; V],
            from: 1,
        })
        .await
        .unwrap();
    follower
        .on_message(ConsensusMessage::MultiPaxosCommit {
            slot: 2,
            key: [1; K],
            value: [2; V],
            from: 1,
        })
        .await
        .unwrap();

    assert_eq!(follower_cache.get(&[1; K]), None);
}

#[tokio::test]
async fn restart_preserves_slots_certificates_and_replay_identity() {
    let path = std::env::temp_dir().join(format!(
        "chaapar-multipaxos-complete-{}-{}.state",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let manager = Arc::new(chaapar_smartnic::FaultManager::new(
        1,
        ConfigurationEpoch::ZERO,
    ));
    let first_cache = cache();
    let first = MultiPaxos::<K, V, L, B>::open_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 7,
        },
        first_cache,
        manager,
        &path,
    )
    .unwrap();
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: Arc::new(AckOneTransport {
            leader: Arc::downgrade(&first),
        }),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let request = ClientRequestId {
        client: 9,
        sequence: 1,
    };
    let committed = first
        .commit_write(&context, request, [3; K], [4; V])
        .await
        .unwrap();
    drop(first);

    let restored_cache = cache();
    let restored = MultiPaxos::<K, V, L, B>::open(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        restored_cache.clone(),
        &path,
    )
    .unwrap();
    let restored_context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: Arc::new(AckOneTransport {
            leader: Arc::downgrade(&restored),
        }),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let replay = restored
        .commit_write(&restored_context, request, [3; K], [4; V])
        .await
        .unwrap();

    assert_eq!(
        replay.operation.commit_id(),
        committed.operation.commit_id()
    );
    assert_eq!(replay.certificate, committed.certificate);
    assert_eq!(restored_cache.get(&[3; K]), Some([4; V]));
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn fault_manager_cancels_a_quorum_waiter_without_a_success() {
    let manager = Arc::new(chaapar_smartnic::FaultManager::new(
        1,
        ConfigurationEpoch::ZERO,
    ));
    let leader = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        manager.clone(),
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(AckOneTransport {
        leader: Arc::downgrade(&leader),
    });
    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2, 3, 4]);
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport,
        overlay,
    };
    let task = tokio::spawn({
        let leader = leader.clone();
        async move {
            leader
                .commit_write(
                    &context,
                    ClientRequestId {
                        client: 8,
                        sequence: 1,
                    },
                    [11; K],
                    [12; V],
                )
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    manager.report_local_fault(chaapar_core::LocalFault::Apply("injected".into()));
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
}

#[tokio::test]
async fn recovery_runs_prepare_adopts_requests_and_fills_holes() {
    let request = ClientRequestId {
        client: 77,
        sequence: 9,
    };
    let sent = Arc::new(Mutex::new(Vec::new()));
    let leader = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 10,
        },
        cache(),
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecoveryTransport {
        leader: Arc::downgrade(&leader),
        sent: sent.clone(),
        request,
        ack_from: 2,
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

    let committed = leader
        .commit_write(&context, request, [9; K], [10; V])
        .await
        .unwrap();

    assert_eq!(committed.operation.identity.request, request);
    let sent = sent.lock();
    assert!(sent.iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: ConsensusMessage::MultiPaxosPrepare { .. },
            ..
        })
    )));
    assert!(sent.iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: ConsensusMessage::MultiPaxosAcceptOrdered {
                slot: 1,
                request: None,
                ..
            },
            ..
        })
    )));
    assert!(sent.iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: ConsensusMessage::MultiPaxosAcceptOrdered {
                request: Some(original),
                ..
            },
            ..
        }) if *original == request
    )));
}

#[tokio::test]
async fn follower_recovery_does_not_run_leader_prepare_and_is_bounded() {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let follower = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 2,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        Arc::new(chaapar_smartnic::FaultManager::new_recovering_with_members(
            2,
            ConfigurationEpoch::ZERO,
            [1, 2],
        )),
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecoveryTransport {
        leader: Arc::downgrade(&follower),
        sent: sent.clone(),
        request: ClientRequestId {
            client: 1,
            sequence: 1,
        },
        ack_from: 1,
    });
    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(2, vec![1]);
    let context = ReplicationContext {
        node_id: 2,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport,
        overlay,
    };

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        follower.recover(&context),
    )
    .await
    .expect("follower recovery must not wait forever");

    assert!(result.is_err());
    assert!(!sent.lock().iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: ConsensusMessage::MultiPaxosPrepare { .. },
            ..
        })
    )));
}

#[tokio::test]
async fn follower_recovery_installs_a_leader_state_snapshot_before_validation() {
    let leader_manager = Arc::new(chaapar_smartnic::FaultManager::with_members(
        1,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let leader = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        leader_manager,
    );
    let leader_transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(AckOneTransport {
        leader: Arc::downgrade(&leader),
    });
    let leader_context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: leader_transport,
        overlay: {
            let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
            overlay.set_out_edges(1, vec![2]);
            overlay
        },
    };
    let operation = leader
        .commit_write(
            &leader_context,
            ClientRequestId {
                client: 302,
                sequence: 1,
            },
            [105; K],
            [106; V],
        )
        .await
        .unwrap()
        .operation;

    let follower_manager = Arc::new(chaapar_smartnic::FaultManager::new_recovering_with_members(
        2,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let follower = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 2,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        follower_manager,
    );
    let sent = Arc::new(Mutex::new(Vec::new()));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(FollowerTransferTransport {
        leader: Arc::downgrade(&leader),
        follower: Arc::downgrade(&follower),
        sent: sent.clone(),
    });
    let context = ReplicationContext {
        node_id: 2,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport,
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    ProtocolAdapter::configure_recovery_targets(
        &*follower,
        &[MaterializationProgress::new(
            ConfigurationEpoch::ZERO,
            operation.identity.shard,
            operation.identity.recovery.sequence,
        )],
    )
    .unwrap();

    follower.recover(&context).await.unwrap();
    ProtocolAdapter::validate_recovered_state(&*follower, ConfigurationEpoch::ZERO).unwrap();
    assert!(!sent.lock().iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: ConsensusMessage::MultiPaxosPrepare { .. },
            ..
        })
    )));
}

#[test]
fn old_epoch_recovery_targets_are_rejected() {
    let follower = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 2,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
    );

    assert!(ProtocolAdapter::configure_recovery_targets(
        &*follower,
        &[MaterializationProgress::new(ConfigurationEpoch(1), 0, 1)],
    )
    .is_err());
}

#[tokio::test]
async fn non_member_accept_ack_cannot_form_a_durable_quorum() {
    let manager = Arc::new(chaapar_smartnic::FaultManager::with_members(
        1,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let leader = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        manager.clone(),
    );
    let sent = Arc::new(Mutex::new(Vec::new()));
    let request = ClientRequestId {
        client: 103,
        sequence: 1,
    };
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecoveryTransport {
        leader: Arc::downgrade(&leader),
        sent,
        request,
        ack_from: 3,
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
    let task = tokio::spawn({
        let leader = leader.clone();
        async move {
            leader
                .commit_write(&context, request, [13; K], [14; V])
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    manager.report_local_fault(chaapar_core::LocalFault::Apply("cancel quorum".into()));
    assert!(task.await.unwrap().is_err());
}

#[tokio::test]
async fn local_removal_is_validated_before_fault_manager_fences_the_replica() {
    let manager = Arc::new(chaapar_smartnic::FaultManager::new(
        1,
        ConfigurationEpoch::ZERO,
    ));
    let leader = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        manager.clone(),
    );
    let configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![2],
        Default::default(),
        Default::default(),
    );

    ProtocolAdapter::validate_configuration_change(
        &*leader,
        ConfigurationEpoch::ZERO,
        &configuration,
    )
    .await
    .unwrap();
    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn recovery_read_fence_performs_prepare_before_serving_reads() {
    let leader = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 4,
        },
        cache(),
    );
    let sent = Arc::new(Mutex::new(Vec::new()));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecoveryTransport {
        leader: Arc::downgrade(&leader),
        sent: sent.clone(),
        request: ClientRequestId {
            client: 1,
            sequence: 1,
        },
        ack_from: 2,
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

    ProtocolAdapter::repair_inflight_operations(&*leader, ConfigurationEpoch::ZERO).unwrap();
    leader
        .read_fence(&context, [9; K])
        .await
        .expect("recovery prepare should establish a read fence");
    assert!(sent.lock().iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: ConsensusMessage::MultiPaxosPrepare { .. },
            ..
        })
    )));
}

#[tokio::test]
async fn commit_indices_are_allocated_per_shard() {
    let leader = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(AckOneTransport {
        leader: Arc::downgrade(&leader),
    });
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 2,
        transport,
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let first = [1; K];
    let second = (2u8..=u8::MAX)
        .map(|byte| [byte; K])
        .find(|key| context.shard_for(key) != context.shard_for(&first))
        .expect("two shard keys");

    let first_commit = leader
        .commit_write(
            &context,
            ClientRequestId {
                client: 1,
                sequence: 1,
            },
            first,
            [3; V],
        )
        .await
        .unwrap();
    let second_commit = leader
        .commit_write(
            &context,
            ClientRequestId {
                client: 1,
                sequence: 2,
            },
            second,
            [4; V],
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
async fn recovered_state_rejects_a_target_from_an_uncommitted_shard() {
    let leader = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
    );
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 2,
        transport: Arc::new(AckOneTransport {
            leader: Arc::downgrade(&leader),
        }),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let first = [11; K];
    let other = (12u8..=u8::MAX)
        .map(|byte| [byte; K])
        .find(|key| context.shard_for(key) != context.shard_for(&first))
        .expect("two shard keys");
    leader
        .commit_write(
            &context,
            ClientRequestId {
                client: 2,
                sequence: 1,
            },
            first,
            [5; V],
        )
        .await
        .unwrap();

    let missing_shard = context.shard_for(&other);
    assert!(ProtocolAdapter::validate_recovered_state_for_target(
        &*leader,
        ConfigurationEpoch::ZERO,
        &[chaapar_core::MaterializationProgress::new(
            ConfigurationEpoch::ZERO,
            missing_shard,
            1,
        )],
    )
    .is_err());
}

#[tokio::test]
async fn recovery_operation_runs_prepare_before_admission_traffic() {
    let request = ClientRequestId {
        client: 77,
        sequence: 9,
    };
    let sent = Arc::new(Mutex::new(Vec::new()));
    let manager = Arc::new(chaapar_smartnic::FaultManager::new_recovering_with_members(
        1,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let leader = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 10,
        },
        cache(),
        manager,
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecoveryTransport {
        leader: Arc::downgrade(&leader),
        sent: sent.clone(),
        request,
        ack_from: 2,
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

    leader.recover(&context).await.unwrap();

    assert!(sent.lock().iter().any(|message| match message {
        Message::VersionedRecovery(RecoveryEnvelope {
            message: RecoveryMessage::Protocol { payload, .. },
            ..
        }) => matches!(
            bincode::deserialize::<ConsensusMessage<K, V>>(payload),
            Ok(ConsensusMessage::MultiPaxosPrepare { .. })
        ),
        _ => false,
    }));
    ProtocolAdapter::validate_recovered_state(&*leader, ConfigurationEpoch::ZERO).unwrap();
}

#[tokio::test]
async fn buffered_multipaxos_commit_conflicts_are_rejected() {
    let follower = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 2,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
    );
    follower
        .on_message(ConsensusMessage::MultiPaxosCommitOrdered {
            slot: 3,
            request: None,
            key: [1; K],
            value: [2; V],
            from: 1,
        })
        .await
        .unwrap();

    assert!(follower
        .on_message(ConsensusMessage::MultiPaxosCommitOrdered {
            slot: 3,
            request: None,
            key: [1; K],
            value: [3; V],
            from: 1,
        })
        .await
        .is_err());
}

#[tokio::test]
async fn configured_zero_progress_shards_are_reported_by_recovery() {
    let leader = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
    );
    let target = chaapar_core::MaterializationProgress::new(ConfigurationEpoch::ZERO, 3, 0);
    ProtocolAdapter::configure_recovery_targets(&*leader, &[target]).unwrap();

    assert_eq!(
        ProtocolAdapter::recovery_targets(&*leader, ConfigurationEpoch::ZERO).unwrap(),
        vec![target]
    );
}

#[tokio::test]
async fn exact_recovery_rejects_an_unconfigured_empty_target() {
    let manager = Arc::new(chaapar_smartnic::FaultManager::new_recovering_with_members(
        1,
        ConfigurationEpoch::ZERO,
        [1],
    ));
    let leader = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        manager.clone(),
    );
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: Arc::new(AckOneTransport {
            leader: Arc::downgrade(&leader),
        }),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };

    assert!(manager
        .admit_recovered_with_context(
            &*leader,
            &context,
            &[],
            chaapar_core::RecoveryValidation::new(true, true, true, false, true),
        )
        .await
        .is_err());
    assert_eq!(
        manager.lifecycle(),
        chaapar_core::ReplicaLifecycle::Recovering
    );
}

#[tokio::test]
async fn multipaxos_ordinary_messages_fail_closed_during_recovery() {
    let manager = Arc::new(chaapar_smartnic::FaultManager::new_recovering_with_members(
        1,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let leader = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        manager,
    );

    assert!(leader
        .on_message(ConsensusMessage::MultiPaxosPrepare { ballot: 1, from: 2 })
        .await
        .is_err());
}

#[tokio::test]
async fn fault_manager_admission_runs_multipaxos_recovery_before_serving() {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let manager = Arc::new(chaapar_smartnic::FaultManager::new_recovering_with_members(
        1,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let leader = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 11,
        },
        cache(),
        manager.clone(),
    );
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecoveryTransport {
        leader: Arc::downgrade(&leader),
        sent: sent.clone(),
        request: ClientRequestId {
            client: 88,
            sequence: 1,
        },
        ack_from: 2,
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

    let mut recovery = RecoveryController::new_protocol(
        vec![MaterializationProgress::new(ConfigurationEpoch::ZERO, 0, 0)],
        manager.clone(),
        leader.clone(),
    );
    recovery.admit_with_context(&context).await.unwrap();

    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
    assert!(sent.lock().iter().any(|message| match message {
        Message::VersionedRecovery(RecoveryEnvelope {
            message: RecoveryMessage::Protocol { payload, .. },
            ..
        }) => matches!(
            bincode::deserialize::<ConsensusMessage<K, V>>(payload),
            Ok(ConsensusMessage::MultiPaxosPrepare { .. })
        ),
        _ => false,
    }));
}

#[tokio::test]
async fn persisted_restart_requires_multipaxos_recovery_admission() {
    let path = std::env::temp_dir().join(format!(
        "chaapar-multipaxos-recovery-required-{}-{}.state",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let first = MultiPaxos::<K, V, L, B>::open(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        &path,
    )
    .unwrap();
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: Arc::new(AckOneTransport {
            leader: Arc::downgrade(&first),
        }),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    first
        .commit_write(
            &context,
            ClientRequestId {
                client: 200,
                sequence: 1,
            },
            [21; K],
            [22; V],
        )
        .await
        .unwrap();
    drop(first);

    let manager = Arc::new(chaapar_smartnic::FaultManager::new(
        1,
        ConfigurationEpoch::ZERO,
    ));
    let restored = MultiPaxos::<K, V, L, B>::open_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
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
async fn follower_protocol_state_populates_each_multipaxos_shard_progress() {
    let follower = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 2,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
    );
    let context = ReplicationContext {
        node_id: 2,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 2,
        transport: Arc::new(AckOneTransport {
            leader: Arc::downgrade(&follower),
        }),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let first = [31; K];
    let second = (32u8..=u8::MAX)
        .map(|byte| [byte; K])
        .find(|key| context.shard_for(key) != context.shard_for(&first))
        .expect("two shard keys");
    let targets = [
        MaterializationProgress::new(ConfigurationEpoch::ZERO, 0, 1),
        MaterializationProgress::new(ConfigurationEpoch::ZERO, 1, 1),
    ];
    ProtocolAdapter::configure_recovery_targets(&*follower, &targets).unwrap();

    for (slot, key, request) in [
        (
            1,
            first,
            Some(ClientRequestId {
                client: 201,
                sequence: 1,
            }),
        ),
        (
            2,
            second,
            Some(ClientRequestId {
                client: 201,
                sequence: 2,
            }),
        ),
    ] {
        follower
            .on_message(ConsensusMessage::MultiPaxosAcceptOrdered {
                ballot: 1,
                slot,
                request,
                key,
                value: [32; V],
                from: 1,
            })
            .await
            .unwrap();
        follower
            .on_message(ConsensusMessage::MultiPaxosCommitOrdered {
                slot,
                request,
                key,
                value: [32; V],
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
    let follower_cache = cache();
    let follower = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 2,
            leader_id: 1,
            ballot: 1,
        },
        follower_cache.clone(),
        Arc::new(chaapar_smartnic::FaultManager::with_members(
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
                client: 301,
                sequence: 1,
            },
            RecoverySequence::new(1, 1),
        ),
        protocol_position: ProtocolPosition::MultiPaxos { ballot: 1, slot: 1 },
        key: [101; K],
        value: [102; V],
    };
    let second = CommittedOperation {
        identity: OperationIdentity::new(
            ConfigurationEpoch::ZERO,
            1,
            ClientRequestId {
                client: 301,
                sequence: 2,
            },
            RecoverySequence::new(1, 1),
        ),
        protocol_position: ProtocolPosition::MultiPaxos { ballot: 1, slot: 2 },
        key: [103; K],
        value: [104; V],
    };
    let target = [
        MaterializationProgress::new(ConfigurationEpoch::ZERO, 0, 1),
        MaterializationProgress::new(ConfigurationEpoch::ZERO, 1, 1),
    ];
    ProtocolAdapter::configure_recovery_targets(&*follower, &target).unwrap();
    follower
        .on_message(ConsensusMessage::MultiPaxosRecoveryState {
            entries: vec![
                MultiPaxosStateEntry {
                    slot: 1,
                    ballot: 1,
                    request: Some(first.identity.request),
                    key: first.key,
                    value: first.value,
                    committed: Some(first.clone()),
                },
                MultiPaxosStateEntry {
                    slot: 2,
                    ballot: 1,
                    request: Some(second.identity.request),
                    key: second.key,
                    value: second.value,
                    committed: Some(second.clone()),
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
async fn multipaxos_reorders_buffered_commit_until_earlier_slot_arrives() {
    let follower_cache = cache();
    let follower = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 2,
            leader_id: 1,
            ballot: 1,
        },
        follower_cache.clone(),
    );
    let request = Some(ClientRequestId {
        client: 202,
        sequence: 2,
    });
    follower
        .on_message(ConsensusMessage::MultiPaxosAcceptOrdered {
            ballot: 1,
            slot: 2,
            request,
            key: [41; K],
            value: [42; V],
            from: 1,
        })
        .await
        .unwrap();
    let early = follower
        .on_message(ConsensusMessage::MultiPaxosCommitOrdered {
            slot: 2,
            request,
            key: [41; K],
            value: [42; V],
            from: 1,
        })
        .await
        .unwrap();
    assert!(!early.iter().any(|reply| matches!(
        reply,
        ConsensusMessage::MultiPaxosCommitAckOrdered { slot: 2, .. }
    )));

    follower
        .on_message(ConsensusMessage::MultiPaxosAcceptOrdered {
            ballot: 1,
            slot: 1,
            request: None,
            key: [0; K],
            value: [0; V],
            from: 1,
        })
        .await
        .unwrap();
    let replies = follower
        .on_message(ConsensusMessage::MultiPaxosCommitOrdered {
            slot: 1,
            request: None,
            key: [0; K],
            value: [0; V],
            from: 1,
        })
        .await
        .unwrap();
    assert!(replies.iter().any(|reply| matches!(
        reply,
        ConsensusMessage::MultiPaxosCommitAckOrdered { slot: 2, .. }
    )));
    assert_eq!(follower_cache.get(&[41; K]), Some([42; V]));
}

#[tokio::test]
async fn legacy_multipaxos_commit_reorders_and_wakes_the_waiter() {
    let follower_cache = cache();
    let follower = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 2,
            leader_id: 1,
            ballot: 1,
        },
        follower_cache.clone(),
    );
    follower
        .on_message(ConsensusMessage::MultiPaxosAccept {
            ballot: 1,
            slot: 2,
            key: [51; K],
            value: [52; V],
            from: 1,
        })
        .await
        .unwrap();
    let early = follower
        .on_message(ConsensusMessage::MultiPaxosCommit {
            slot: 2,
            key: [51; K],
            value: [52; V],
            from: 1,
        })
        .await
        .unwrap();
    assert!(!early.iter().any(|reply| matches!(
        reply,
        ConsensusMessage::MultiPaxosCommitAckOrdered { slot: 2, .. }
    )));

    follower
        .on_message(ConsensusMessage::MultiPaxosAccept {
            ballot: 1,
            slot: 1,
            key: [0; K],
            value: [0; V],
            from: 1,
        })
        .await
        .unwrap();
    let replies = follower
        .on_message(ConsensusMessage::MultiPaxosCommit {
            slot: 1,
            key: [0; K],
            value: [0; V],
            from: 1,
        })
        .await
        .unwrap();
    assert!(replies.iter().any(|reply| matches!(
        reply,
        ConsensusMessage::MultiPaxosCommitAckOrdered { slot: 2, .. }
    )));
    assert_eq!(follower_cache.get(&[51; K]), Some([52; V]));
}
