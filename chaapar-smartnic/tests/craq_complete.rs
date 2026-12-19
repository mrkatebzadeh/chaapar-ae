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
use chaapar_core::checkpoint::checksum;
use chaapar_core::configuration::Configuration;
use chaapar_core::net::DigraphOverlay;
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::replication::{
    ConsensusMessage, ProtocolAdapter, ProtocolKind, ProtocolSnapshot, ReplicationContext,
};
use chaapar_core::transport::{Transport, TransportError};
use chaapar_core::{
    ClientRequestId, CommitIndexAllocator, ConfigurationEpoch, MaterializationProgress,
    RecoveryToken,
};
use chaapar_core::{Key, Message, NodeId, Value};
use chaapar_smartnic::cache::{CacheBackendKind, CacheFactory, CacheHandle};
use chaapar_smartnic::consensus::craq::{
    CraqRecoveryIdentityFence, CraqRecoverySnapshot, CraqRecoveryValue,
};
use chaapar_smartnic::{Craq, CraqConfig, ReplicationEngine};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::sync::Weak;

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;
const L: usize = 64;
const B: usize = 8;

struct RecordingTransport {
    sent: Arc<Mutex<Vec<Message<K, V>>>>,
}

struct RemoveStateTransport {
    sent: Arc<Mutex<Vec<Message<K, V>>>>,
    parent: PathBuf,
    removed: AtomicBool,
}

struct GatedChainTransport {
    peer: Arc<Mutex<Option<Weak<Craq<K, V, L, B>>>>>,
    held: Arc<Mutex<Vec<Message<K, V>>>>,
}

#[async_trait]
impl Transport<K, V> for GatedChainTransport {
    async fn send(&self, _target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        if matches!(
            &message,
            Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
                message: ConsensusMessage::CraqDurableAck { .. },
                ..
            })
        ) {
            self.held.lock().push(message);
            return Ok(());
        }
        let Some(peer) = self.peer.lock().as_ref().and_then(Weak::upgrade) else {
            return Err(TransportError::Network("chain peer unavailable".into()));
        };
        let Message::VersionedConsensus(envelope) = message else {
            return Ok(());
        };
        for reply in peer
            .on_message(envelope.message)
            .await
            .map_err(|error| TransportError::Network(error.to_string()))?
        {
            let _ = reply;
        }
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

#[async_trait]
impl Transport<K, V> for RemoveStateTransport {
    async fn send(&self, _target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        self.sent.lock().push(message.clone());
        if self.removed.fetch_or(true, Ordering::Relaxed) == false {
            std::fs::remove_dir_all(&self.parent).unwrap();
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
async fn non_tail_reads_are_redirected_to_the_tail() {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> =
        Arc::new(RecordingTransport { sent: sent.clone() });
    let craq = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 2,
            head_id: 1,
            tail_id: 3,
            predecessor_id: Some(1),
            successor_id: Some(3),
        },
        transport.clone(),
        cache(),
    );
    let context = ReplicationContext {
        node_id: 2,
        epoch: chaapar_core::ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport,
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };

    assert!(craq.handle_get(&context, &cache(), [1; K]).await.is_err());
    assert!(sent.lock().iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: chaapar_core::ConsensusMessage::CraqRead { .. },
            ..
        })
    )));
}

#[tokio::test]
async fn restart_preserves_the_chain_version_and_read_fence() {
    let path = std::env::temp_dir().join(format!(
        "chaapar-craq-complete-{}-{}.state",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        sent: Arc::new(Mutex::new(Vec::new())),
    });
    let first = Craq::<K, V, L, B>::open(
        CraqConfig {
            node_id: 1,
            head_id: 1,
            tail_id: 1,
            predecessor_id: None,
            successor_id: None,
        },
        transport.clone(),
        cache(),
        &path,
    )
    .unwrap();
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: transport.clone(),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let request = ClientRequestId {
        client: 3,
        sequence: 1,
    };
    let committed = first
        .commit_write(&context, request, [7; K], [8; V])
        .await
        .unwrap();
    drop(first);

    let restored = Craq::<K, V, L, B>::open(
        CraqConfig {
            node_id: 1,
            head_id: 1,
            tail_id: 1,
            predecessor_id: None,
            successor_id: None,
        },
        transport,
        cache(),
        &path,
    )
    .unwrap();
    let replay = restored
        .commit_write(&context, request, [7; K], [8; V])
        .await
        .unwrap();
    let fence = restored.read_fence(&context, [7; K]).await.unwrap();

    assert_eq!(
        replay.operation.commit_id(),
        committed.operation.commit_id()
    );
    assert_eq!(replay.certificate, committed.certificate);
    assert!(fence.minimum >= committed.operation.commit_id());
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn state_transfer_is_requested_and_installed_before_reads_use_the_tail_state() {
    let source_transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        sent: Arc::new(Mutex::new(Vec::new())),
    });
    let source = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 1,
            head_id: 1,
            tail_id: 1,
            predecessor_id: None,
            successor_id: None,
        },
        source_transport.clone(),
        cache(),
    );
    let source_context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: source_transport,
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let request = ClientRequestId {
        client: 105,
        sequence: 1,
    };
    source
        .commit_write(&source_context, request, [4; K], [5; V])
        .await
        .unwrap();

    let transfer = source
        .on_message(ConsensusMessage::CraqStateTransferRequest { from: 2 })
        .await
        .unwrap();
    assert!(matches!(
        transfer.as_slice(),
        [ConsensusMessage::CraqStateTransfer { entries, from: 1 }]
            if entries.iter().any(|entry| entry.key == [4; K] && entry.value == [5; V] && entry.request == Some(request))
    ));

    let destination_cache = cache();
    let destination = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 2,
            head_id: 1,
            tail_id: 2,
            predecessor_id: Some(1),
            successor_id: None,
        },
        Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        }),
        destination_cache.clone(),
    );
    destination
        .on_message(transfer.into_iter().next().unwrap())
        .await
        .unwrap();
    assert_eq!(destination_cache.get(&[4; K]), Some([5; V]));
}

#[tokio::test]
async fn follower_state_transfer_records_exact_multi_shard_progress_and_cache() {
    let source_transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
        sent: Arc::new(Mutex::new(Vec::new())),
    });
    let source = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 1,
            head_id: 1,
            tail_id: 1,
            predecessor_id: None,
            successor_id: None,
        },
        source_transport.clone(),
        cache(),
    );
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
                client: 601,
                sequence: 1,
            },
            [131; K],
            [132; V],
        )
        .await
        .unwrap()
        .operation;
    let second_key = (132u8..=u8::MAX)
        .map(|byte| [byte; K])
        .find(|key| source_context.shard_for(key) != first.identity.shard)
        .expect("two shard keys");
    let second = source
        .commit_write(
            &source_context,
            ClientRequestId {
                client: 601,
                sequence: 2,
            },
            second_key,
            [134; V],
        )
        .await
        .unwrap()
        .operation;

    let destination_cache = cache();
    let destination = Craq::<K, V, L, B>::new_with_fault_manager(
        CraqConfig {
            node_id: 2,
            head_id: 1,
            tail_id: 2,
            predecessor_id: Some(1),
            successor_id: None,
        },
        Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        }),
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
    let transfer = source
        .on_message(ConsensusMessage::CraqStateTransferRequest { from: 2 })
        .await
        .unwrap();
    destination
        .on_message(transfer.into_iter().next().unwrap())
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
async fn not_written_commit_is_not_eligible_for_a_later_acknowledgment() {
    let parent = std::env::temp_dir().join(format!(
        "chaapar-craq-not-written-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&parent).unwrap();
    let path = parent.join("state");
    let sent = Arc::new(Mutex::new(Vec::new()));
    let manager = Arc::new(chaapar_smartnic::FaultManager::new(
        1,
        ConfigurationEpoch::ZERO,
    ));
    let cache_handle = cache();
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RemoveStateTransport {
        sent: sent.clone(),
        parent: parent.clone(),
        removed: AtomicBool::new(false),
    });
    let craq = Craq::<K, V, L, B>::open_with_fault_manager(
        CraqConfig {
            node_id: 1,
            head_id: 1,
            tail_id: 2,
            predecessor_id: None,
            successor_id: Some(2),
        },
        transport.clone(),
        cache_handle.clone(),
        manager.clone(),
        &path,
    )
    .unwrap();
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport,
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };

    assert!(craq
        .handle_put(&context, &cache_handle, None, [6; K], [7; V])
        .await
        .is_err());
    let token = manager
        .acquire_service_token(ConfigurationEpoch::ZERO)
        .unwrap();
    assert!(craq
        .on_message_with_token(
            chaapar_core::ConsensusMessage::CraqCommit {
                key: [6; K],
                version: 1,
                request_id: 1,
                from: 2,
            },
            token,
        )
        .await
        .is_err());
    assert_eq!(cache_handle.get(&[6; K]), None);
    assert!(!sent.lock().iter().any(|message| matches!(
        message,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: chaapar_core::ConsensusMessage::CraqCommitAck { .. },
            ..
        })
    )));
    let _ = std::fs::remove_dir_all(parent);
}

#[tokio::test]
async fn head_waits_for_remote_durable_ack_before_client_success() {
    let held = Arc::new(Mutex::new(Vec::new()));
    let head_peer = Arc::new(Mutex::new(None));
    let tail_peer = Arc::new(Mutex::new(None));
    let head_transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(GatedChainTransport {
        peer: tail_peer.clone(),
        held: held.clone(),
    });
    let tail_transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(GatedChainTransport {
        peer: head_peer.clone(),
        held: held.clone(),
    });
    let head = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 1,
            head_id: 1,
            tail_id: 2,
            predecessor_id: None,
            successor_id: Some(2),
        },
        head_transport.clone(),
        cache(),
    );
    let tail = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 2,
            head_id: 1,
            tail_id: 2,
            predecessor_id: Some(1),
            successor_id: None,
        },
        tail_transport,
        cache(),
    );
    *head_peer.lock() = Some(Arc::downgrade(&head));
    *tail_peer.lock() = Some(Arc::downgrade(&tail));
    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2]);
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: head_transport,
        overlay,
    };
    let task = tokio::spawn({
        let head = head.clone();
        async move {
            head.commit_write(
                &context,
                ClientRequestId {
                    client: 7,
                    sequence: 1,
                },
                [17; K],
                [18; V],
            )
            .await
        }
    });

    for _ in 0..100 {
        if !held.lock().is_empty() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(!held.lock().is_empty());
    assert!(!task.is_finished());
    let Message::VersionedConsensus(envelope) = held.lock().pop().unwrap() else {
        panic!("durable acknowledgement must be versioned");
    };
    head.on_message(envelope.message).await.unwrap();
    let committed = tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        committed.certificate.required_replicas,
        std::collections::BTreeSet::from([1, 2])
    );
}

#[tokio::test]
async fn recovery_sends_state_transfer_requests_before_admission() {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let manager = Arc::new(chaapar_smartnic::FaultManager::new(
        2,
        ConfigurationEpoch::ZERO,
    ));
    let transport: Arc<dyn Transport<K, V> + Send + Sync> =
        Arc::new(RecordingTransport { sent: sent.clone() });
    let craq = Craq::<K, V, L, B>::new_with_fault_manager(
        CraqConfig {
            node_id: 2,
            head_id: 1,
            tail_id: 3,
            predecessor_id: Some(1),
            successor_id: Some(3),
        },
        transport,
        cache(),
        manager,
    );

    ProtocolAdapter::repair_inflight_operations(&*craq, ConfigurationEpoch::ZERO).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(
        sent.lock()
            .iter()
            .filter(|message| matches!(
                message,
                Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
                    message: ConsensusMessage::CraqStateTransferRequest { .. },
                    ..
                })
            ))
            .count(),
        2
    );
    assert!(ProtocolAdapter::validate_recovered_state(&*craq, ConfigurationEpoch::ZERO).is_err());
}

#[tokio::test]
async fn authenticated_state_transfer_accepts_the_configured_tail_source() {
    let manager = Arc::new(chaapar_smartnic::FaultManager::new(
        2,
        ConfigurationEpoch::ZERO,
    ));
    let craq = Craq::<K, V, L, B>::new_with_fault_manager(
        CraqConfig {
            node_id: 2,
            head_id: 1,
            tail_id: 3,
            predecessor_id: Some(1),
            successor_id: Some(3),
        },
        Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        }),
        cache(),
        manager,
    );
    craq.on_authenticated_message(
        3,
        ConsensusMessage::CraqStateTransfer {
            entries: Vec::new(),
            from: 3,
        },
    )
    .await
    .expect("tail is a valid state-transfer source");
}

#[tokio::test]
async fn authenticated_tail_read_accepts_the_configured_head_source() {
    let manager = Arc::new(chaapar_smartnic::FaultManager::new(
        3,
        ConfigurationEpoch::ZERO,
    ));
    let craq = Craq::<K, V, L, B>::new_with_fault_manager(
        CraqConfig {
            node_id: 3,
            head_id: 1,
            tail_id: 3,
            predecessor_id: Some(2),
            successor_id: None,
        },
        Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        }),
        cache(),
        manager,
    );
    craq.on_authenticated_message(
        1,
        ConsensusMessage::CraqRead {
            key: [1; K],
            request_id: 1,
            from: 1,
        },
    )
    .await
    .expect("head is a valid tail-read source");
}

#[tokio::test]
async fn authenticated_tail_accepts_state_transfer_from_its_predecessor() {
    let manager = Arc::new(chaapar_smartnic::FaultManager::new(
        3,
        ConfigurationEpoch::ZERO,
    ));
    let tail = Craq::<K, V, L, B>::new_with_fault_manager(
        CraqConfig {
            node_id: 3,
            head_id: 1,
            tail_id: 3,
            predecessor_id: Some(2),
            successor_id: None,
        },
        Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        }),
        cache(),
        manager,
    );

    tail.on_authenticated_message(2, ConsensusMessage::CraqStateTransferRequest { from: 2 })
        .await
        .expect("configured predecessor is a valid tail transfer source");
}

#[tokio::test]
async fn craq_versions_map_to_per_shard_commit_indices() {
    let craq = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 1,
            head_id: 1,
            tail_id: 1,
            predecessor_id: None,
            successor_id: None,
        },
        Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        }),
        cache(),
    );
    let context = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 1,
        transport: Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        }),
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    };
    let first = [41; K];
    let second = [42; K];
    let first_commit = craq
        .commit_write(
            &context,
            ClientRequestId {
                client: 6,
                sequence: 1,
            },
            first,
            [1; V],
        )
        .await
        .unwrap();
    let second_commit = craq
        .commit_write(
            &context,
            ClientRequestId {
                client: 6,
                sequence: 2,
            },
            second,
            [2; V],
        )
        .await
        .unwrap();
    assert_eq!(
        first_commit.operation.identity.recovery.sequence + 1,
        second_commit.operation.identity.recovery.sequence
    );
}

#[tokio::test]
async fn successor_configuration_controls_craq_recovery_sources() {
    let mut edges = BTreeMap::new();
    edges.insert(1, vec![2]);
    edges.insert(2, vec![3]);
    let manager = Arc::new(chaapar_smartnic::FaultManager::with_configuration(
        2,
        Configuration::new(
            ConfigurationEpoch::ZERO,
            vec![1, 2, 3],
            edges,
            BTreeMap::new(),
        ),
    ));
    let craq = Craq::<K, V, L, B>::new_with_fault_manager(
        CraqConfig {
            node_id: 2,
            head_id: 9,
            tail_id: 10,
            predecessor_id: Some(9),
            successor_id: Some(10),
        },
        Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        }),
        cache(),
        manager,
    );

    craq.on_authenticated_message(
        1,
        ConsensusMessage::CraqStateTransfer {
            entries: Vec::new(),
            from: 1,
        },
    )
    .await
    .unwrap();
    craq.on_authenticated_message(
        3,
        ConsensusMessage::CraqStateTransfer {
            entries: Vec::new(),
            from: 3,
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn craq_acknowledgments_reject_non_predecessor_sources() {
    let manager = Arc::new(chaapar_smartnic::FaultManager::with_members(
        2,
        ConfigurationEpoch::ZERO,
        [1, 2, 3],
    ));
    let craq = Craq::<K, V, L, B>::new_with_fault_manager(
        CraqConfig {
            node_id: 2,
            head_id: 1,
            tail_id: 3,
            predecessor_id: Some(1),
            successor_id: Some(3),
        },
        Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        }),
        cache(),
        manager.clone(),
    );
    let token = manager
        .acquire_service_token(ConfigurationEpoch::ZERO)
        .unwrap();

    assert!(craq
        .on_message_with_token(
            ConsensusMessage::CraqCommitAck {
                key: [1; K],
                version: 1,
                request_id: 1,
                from: 3,
            },
            token,
        )
        .await
        .is_err());
}

#[test]
fn craq_recovery_snapshot_requires_tail_evidence_for_committed_values() {
    let manager = Arc::new(chaapar_smartnic::FaultManager::new_recovering_with_members(
        2,
        ConfigurationEpoch::ZERO,
        [1, 2, 3],
    ));
    let craq = Craq::<K, V, L, B>::new_with_fault_manager(
        CraqConfig {
            node_id: 2,
            head_id: 1,
            tail_id: 3,
            predecessor_id: Some(1),
            successor_id: Some(3),
        },
        Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        }),
        cache(),
        manager.clone(),
    );
    let token: RecoveryToken = manager.acquire_recovery_token().unwrap();
    let state = CraqRecoverySnapshot {
        chain_epoch: ConfigurationEpoch::ZERO,
        chain_position: 1,
        committed: vec![CraqRecoveryValue {
            key: [4; K],
            version: 1,
            request_id: Some(7),
            request: Some(ClientRequestId {
                client: 1,
                sequence: 1,
            }),
            value: [5; V],
        }],
        dirty: Vec::new(),
        reverse_acknowledgments: Vec::new(),
        identity_fences: vec![CraqRecoveryIdentityFence {
            key: [4; K],
            version: 1,
            request_id: 7,
            value_digest: checksum(&[5; V]),
        }],
        frontiers: Vec::new(),
        tail_evidence_source: None,
        predecessor_evidence_source: None,
        next_request: 1,
        request_origins: Vec::new(),
        requests: Vec::new(),
        commit_indices: CommitIndexAllocator::default(),
    };
    let bytes = bincode::serialize(&state).unwrap();
    let snapshot = ProtocolSnapshot {
        protocol: ProtocolKind::Craq,
        digest: checksum(&bytes),
        bytes,
    };

    assert!(ProtocolAdapter::install_snapshot(&*craq, token, &snapshot).is_err());
}
