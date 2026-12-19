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
use chaapar_core::replication::{ConsensusMessage, ProtocolAdapter, ReplicationContext};
use chaapar_core::transport::{Transport, TransportError};
use chaapar_core::{ClientRequestId, ConfigurationEpoch, Key, Message, NodeId, Value};
use chaapar_smartnic::cache::{CacheBackendKind, CacheFactory};
use chaapar_smartnic::consensus::engine::ReplicationEngine;
use chaapar_smartnic::{FaultManager, Raft};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Duration;

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;
const L: usize = 1024;
const B: usize = 64;

struct NoopTransport;

struct RecordingTransport {
    sent: Arc<Mutex<Vec<Message<K, V>>>>,
}

#[async_trait]
impl Transport<K, V> for RecordingTransport {
    async fn send(&self, _target: NodeId, msg: Message<K, V>) -> Result<(), TransportError> {
        self.sent.lock().push(msg);
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("no messages".into()))
    }
}

#[async_trait]
impl Transport<K, V> for NoopTransport {
    async fn send(&self, _target: NodeId, _msg: Message<K, V>) -> Result<(), TransportError> {
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("no messages".into()))
    }
}

fn raft(id: NodeId) -> Arc<Raft<K, V, L, B>> {
    Raft::new(
        id,
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 4),
    )
}

fn context(
    node_id: NodeId,
    epoch: ConfigurationEpoch,
    overlay: Arc<DigraphOverlay>,
) -> ReplicationContext<K, V> {
    ReplicationContext {
        node_id,
        epoch,
        shard_count: 4,
        transport: Arc::new(NoopTransport),
        overlay,
    }
}

async fn elected_single_node() -> (Arc<Raft<K, V, L, B>>, ReplicationContext<K, V>) {
    let node = raft(1);
    let overlay = Arc::new(DigraphOverlay::with_ttl(Duration::from_secs(1)));
    let ctx = context(1, ConfigurationEpoch::ZERO, overlay);
    node.start(&ctx);
    tokio::time::sleep(Duration::from_millis(350)).await;
    (node, ctx)
}

#[tokio::test]
async fn restart_restores_durable_term_vote_and_log_before_participation() {
    let path = std::env::temp_dir().join(format!(
        "chaapar-raft-complete-{}-{}.state",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let node = Raft::<K, V, L, B>::open(
        2,
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 4),
        &path,
    )
    .unwrap();
    node.on_message(ConsensusMessage::RequestVote {
        term: 4,
        candidate_id: 1,
        last_log_index: 0,
        last_log_term: 0,
    })
    .await
    .unwrap();
    node.on_message(ConsensusMessage::AppendEntries {
        term: 4,
        leader_id: 1,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![chaapar_core::replication::RaftEntry {
            term: 4,
            data: vec![1, 2, 3],
        }],
        leader_commit: 0,
        read_id: 0,
    })
    .await
    .unwrap();
    drop(node);

    let restored = Raft::<K, V, L, B>::open(
        2,
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 4),
        &path,
    )
    .unwrap();
    let response = restored
        .on_message(ConsensusMessage::RequestVote {
            term: 4,
            candidate_id: 3,
            last_log_index: 0,
            last_log_term: 0,
        })
        .await
        .unwrap();
    assert!(matches!(
        response.first(),
        Some(ConsensusMessage::RequestVoteResponse {
            vote_granted: false,
            ..
        })
    ));
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn follower_cannot_serve_a_linearizable_read_fence() {
    let follower = raft(2);
    let overlay = Arc::new(DigraphOverlay::with_ttl(Duration::from_secs(1)));
    let result = follower
        .read_fence(&context(2, ConfigurationEpoch::ZERO, overlay), [0; K])
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn stale_leader_is_rejected_after_a_higher_term_heartbeat() {
    let (node, ctx) = elected_single_node().await;
    node.on_message(ConsensusMessage::Heartbeat { from: 9, term: 9 })
        .await
        .unwrap();
    assert!(node.read_fence(&ctx, [0; K]).await.is_err());
}

#[tokio::test]
async fn committed_operation_certificate_retains_the_exact_operation() {
    let (node, ctx) = elected_single_node().await;
    let committed = node
        .commit_write(
            &ctx,
            ClientRequestId {
                client: 1,
                sequence: 1,
            },
            [1; K],
            [2; V],
        )
        .await
        .unwrap();
    assert_eq!(committed.certificate.identity, committed.operation.identity);
    assert_eq!(
        committed.certificate.required_replicas,
        std::collections::BTreeSet::from([1])
    );
}

#[tokio::test]
async fn fresh_read_fence_covers_the_committed_operation() {
    let (node, ctx) = elected_single_node().await;
    let committed = node
        .commit_write(
            &ctx,
            ClientRequestId {
                client: 1,
                sequence: 1,
            },
            [3; K],
            [4; V],
        )
        .await
        .unwrap();
    let fence = node.read_fence(&ctx, [3; K]).await.unwrap();
    assert!(fence.minimum >= committed.operation.commit_id());
}

#[tokio::test]
async fn conflict_hint_changes_the_next_replicated_append() {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let node = raft(1);
    let overlay = Arc::new(DigraphOverlay::with_ttl(Duration::from_secs(1)));
    let transport = Arc::new(RecordingTransport { sent: sent.clone() });
    let ctx = ReplicationContext {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: 4,
        transport,
        overlay: overlay.clone(),
    };
    node.start(&ctx);
    tokio::time::sleep(Duration::from_millis(350)).await;
    let committed = node
        .commit_write(
            &ctx,
            ClientRequestId {
                client: 1,
                sequence: 1,
            },
            [5; K],
            [6; V],
        )
        .await
        .unwrap();
    overlay.set_out_edges(1, vec![2]);
    node.on_message(ConsensusMessage::AppendEntriesResponse {
        term: 1,
        success: true,
        match_index: committed.operation.identity.recovery.sequence,
        from: 2,
        read_id: 0,
    })
    .await
    .unwrap();
    node.on_message(ConsensusMessage::AppendEntriesResponse {
        term: 1,
        success: false,
        match_index: 0,
        from: 2,
        read_id: 0,
    })
    .await
    .unwrap();
    sent.lock().clear();
    assert!(node.read_fence(&ctx, [5; K]).await.is_err());
    assert!(sent.lock().iter().any(|msg| matches!(
        msg,
        Message::VersionedConsensus(chaapar_core::ConsensusEnvelope {
            message: ConsensusMessage::AppendEntries {
                prev_log_index: 0,
                read_id,
                ..
            },
            ..
        }) if *read_id != 0
    )));
}

#[tokio::test]
async fn old_epoch_is_rejected_by_the_adapter() {
    let manager = Arc::new(FaultManager::new(
        1,
        Configuration::new(
            ConfigurationEpoch(7),
            vec![1],
            Default::default(),
            Default::default(),
        ),
    ));
    let node = Raft::<K, V, L, B>::new_with_fault_manager(
        1,
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 4),
        manager,
    );
    let overlay = Arc::new(DigraphOverlay::with_ttl(Duration::from_secs(1)));
    let result = node
        .commit_write(
            &context(1, ConfigurationEpoch::ZERO, overlay),
            ClientRequestId {
                client: 1,
                sequence: 1,
            },
            [0; K],
            [0; V],
        )
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn engine_routes_raft_replies_to_the_sender() {
    let response = ConsensusMessage::<K, V>::AppendEntriesResponse {
        term: 3,
        success: false,
        match_index: 2,
        from: 9,
        read_id: 0,
    };
    assert_eq!(
        chaapar_smartnic::consensus::consensus_origin(&response),
        Some(9)
    );
}

#[tokio::test]
async fn follower_returns_a_conflict_hint_for_retry() {
    let follower = raft(2);
    follower
        .on_message(ConsensusMessage::AppendEntries {
            term: 1,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![chaapar_core::replication::RaftEntry {
                term: 1,
                data: vec![0],
            }],
            leader_commit: 0,
            read_id: 0,
        })
        .await
        .unwrap();
    let response = follower
        .on_message(ConsensusMessage::AppendEntries {
            term: 1,
            leader_id: 1,
            prev_log_index: 2,
            prev_log_term: 1,
            entries: vec![],
            leader_commit: 0,
            read_id: 0,
        })
        .await
        .unwrap();
    assert!(matches!(
        response.first(),
        Some(ConsensusMessage::AppendEntriesResponse {
            success: false,
            match_index: 1,
            ..
        })
    ));
}

#[tokio::test]
async fn faulted_raft_rejects_every_consensus_and_adapter_path() {
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
    let node = Raft::<K, V, L, B>::new_with_fault_manager(
        1,
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 4),
        manager.clone(),
    );
    let token = manager
        .acquire_service_token(ConfigurationEpoch::ZERO)
        .unwrap();
    manager.report_local_fault(chaapar_core::LocalFault::Other("injected fault".into()));
    let overlay = Arc::new(DigraphOverlay::with_ttl(Duration::from_secs(1)));
    let ctx = context(1, ConfigurationEpoch::ZERO, overlay);

    for message in [
        ConsensusMessage::Heartbeat { from: 2, term: 1 },
        ConsensusMessage::RequestVote {
            term: 1,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        },
        ConsensusMessage::AppendEntries {
            term: 1,
            leader_id: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
            read_id: 0,
        },
    ] {
        assert!(node.on_message(message).await.is_err());
    }
    assert!(node
        .on_message_with_token(ConsensusMessage::Heartbeat { from: 2, term: 1 }, token)
        .await
        .is_err());
    assert!(node
        .commit_write(
            &ctx,
            ClientRequestId {
                client: 1,
                sequence: 1,
            },
            [0; K],
            [0; V],
        )
        .await
        .is_err());
    assert!(node.read_fence(&ctx, [0; K]).await.is_err());
}

#[tokio::test]
async fn fault_wakes_waiting_write_and_read_index_rounds() {
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
    let node = Raft::<K, V, L, B>::new_with_fault_manager(
        1,
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, 4),
        manager.clone(),
    );
    let overlay = Arc::new(DigraphOverlay::with_ttl(Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2]);
    let ctx = context(1, ConfigurationEpoch::ZERO, overlay);
    node.start(&ctx);
    tokio::time::sleep(Duration::from_millis(350)).await;

    let write = tokio::spawn({
        let node = node.clone();
        let ctx = ReplicationContext {
            node_id: ctx.node_id,
            epoch: ctx.epoch,
            shard_count: ctx.shard_count,
            transport: ctx.transport.clone(),
            overlay: ctx.overlay.clone(),
        };
        async move {
            node.commit_write(
                &ctx,
                ClientRequestId {
                    client: 1,
                    sequence: 1,
                },
                [1; K],
                [2; V],
            )
            .await
        }
    });
    let read = tokio::spawn({
        let node = node.clone();
        let ctx = ReplicationContext {
            node_id: ctx.node_id,
            epoch: ctx.epoch,
            shard_count: ctx.shard_count,
            transport: ctx.transport.clone(),
            overlay: ctx.overlay.clone(),
        };
        async move { node.read_fence(&ctx, [1; K]).await }
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    manager.report_local_fault(chaapar_core::LocalFault::Other("injected fault".into()));

    assert!(tokio::time::timeout(Duration::from_secs(1), write)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    assert!(tokio::time::timeout(Duration::from_secs(1), read)
        .await
        .unwrap()
        .unwrap()
        .is_err());
}
