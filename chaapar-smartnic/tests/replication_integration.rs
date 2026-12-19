/* replication_integration.rs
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

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use chaapar_core::checkpoint::{checksum, CheckpointManifest};
use chaapar_core::configuration::Configuration;
use chaapar_core::net::DigraphOverlay;
use chaapar_core::replication::{
    CommittedWrite, ConsensusEnvelope, ConsensusMessage, ProtocolAdapter, ProtocolError,
    ProtocolKind, ProtocolSnapshot, RecoveryEnvelope, RecoveryMessage, ReplicationContext,
    ReplicationProtocol,
};
use chaapar_core::transport::{ReceivedMessage, Transport, TransportError};
use chaapar_core::types::Message;
use chaapar_core::{
    ChaaparError, ClientRequestId, CommitId, ConfigurationEpoch, FaultObservation, Key, NodeId,
    ReadFence, RecoveryCut, RecoveryFrontier, RecoverySession, RecoverySessionId,
    RecoverySourceGrant, RecoveryToken, ServiceToken, Value,
};
use chaapar_smartnic::cache::{VersionedCache, VersionedCacheHandle};
use chaapar_smartnic::consensus::consensus_origin;
use chaapar_smartnic::log_manager::LogManager;
use chaapar_smartnic::recovery::RecoveryController;
use chaapar_smartnic::{
    run_replication_loop, run_replication_loop_with_fault_manager, CacheBackendKind, CacheFactory,
    CacheHandle, Craq, CraqConfig, FaultManager, Hermes, MultiPaxos, MultiPaxosConfig, Raft,
    ReplicationEngine, Zab, ZabConfig,
};
use dashmap::DashMap;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::mpsc;

use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;
const L: usize = 1024;
const B: usize = 64;
const SHARDS: usize = 8;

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
        target: &[chaapar_core::MaterializationProgress],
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

fn cache() -> CacheHandle<Key<K>, Value<V>> {
    CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, SHARDS)
}

fn key_from_str(s: &str) -> Key<K> {
    let mut key = [0u8; K];
    let bytes = s.as_bytes();
    let len = bytes.len().min(K);
    key[..len].copy_from_slice(&bytes[..len]);
    key
}

fn value_from_str(s: &str) -> Value<V> {
    let mut value = [0u8; V];
    let bytes = s.as_bytes();
    let len = bytes.len().min(V);
    value[..len].copy_from_slice(&bytes[..len]);
    value
}

// Simple in-memory transport for integration tests
struct InMemTransport {
    id: NodeId,
    txs: Arc<DashMap<NodeId, mpsc::Sender<(NodeId, Message<K, V>)>>>,
    rx: tokio::sync::Mutex<mpsc::Receiver<(NodeId, Message<K, V>)>>,
}

#[async_trait]
impl Transport<K, V> for InMemTransport {
    async fn send(&self, target: NodeId, msg: Message<K, V>) -> Result<(), TransportError> {
        let tx = self
            .txs
            .get(&target)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| TransportError::Network(format!("target {target} missing")))?;
        tx.send((self.id, msg))
            .await
            .map_err(|e| TransportError::Network(format!("send failed: {e}")))
    }
    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        let mut rx = self.rx.lock().await;
        rx.recv()
            .await
            .map(|(_, message)| message)
            .ok_or_else(|| TransportError::Network(format!("rx closed for {}", self.id)))
    }

    async fn recv_authenticated(&self) -> Result<ReceivedMessage<K, V>, TransportError> {
        let mut rx = self.rx.lock().await;
        let (source, message) = rx
            .recv()
            .await
            .ok_or_else(|| TransportError::Network(format!("rx closed for {}", self.id)))?;
        Ok(ReceivedMessage { source, message })
    }
}

fn make_cluster(ids: &[NodeId]) -> HashMap<NodeId, Arc<InMemTransport>> {
    let mut out = HashMap::new();
    let txs: Arc<DashMap<NodeId, mpsc::Sender<(NodeId, Message<K, V>)>>> = Arc::new(DashMap::new());
    let mut rxs: HashMap<NodeId, mpsc::Receiver<(NodeId, Message<K, V>)>> = HashMap::new();
    for &id in ids {
        let (tx, rx) = mpsc::channel::<(NodeId, Message<K, V>)>(128);
        txs.insert(id, tx);
        rxs.insert(id, rx);
    }
    for &id in ids {
        let rx = rxs.remove(&id).unwrap();
        out.insert(
            id,
            Arc::new(InMemTransport {
                id,
                txs: txs.clone(),
                rx: tokio::sync::Mutex::new(rx),
            }),
        );
    }
    out
}

struct SingleMessageTransport {
    source: NodeId,
    incoming: Mutex<Option<Message<K, V>>>,
    sent: Arc<Mutex<Vec<Message<K, V>>>>,
}

#[async_trait]
impl Transport<K, V> for SingleMessageTransport {
    async fn send(&self, _target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        self.sent.lock().push(message);
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        self.incoming
            .lock()
            .take()
            .ok_or_else(|| TransportError::Network("input exhausted".into()))
    }

    async fn recv_authenticated(&self) -> Result<ReceivedMessage<K, V>, TransportError> {
        Ok(ReceivedMessage {
            source: self.source,
            message: self.recv().await?,
        })
    }
}

struct RecordingProtocol {
    received: Arc<AtomicUsize>,
}

struct TokenInvalidatingProtocol {
    manager: Arc<FaultManager>,
}

struct RetryableTokenProtocol;

struct LocalFaultProtocol;

struct NetworkFailureProtocol;

struct AbortedTransitionProtocol;

struct NoopSink;

#[async_trait]
impl chaapar_smartnic::log_manager::WriteSink<K, V> for NoopSink {}

#[async_trait]
impl ReplicationProtocol<K, V> for RecordingProtocol {
    async fn on_message(
        &self,
        message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.received.fetch_add(1, Ordering::Relaxed);
        Ok(vec![message])
    }

    async fn on_message_with_token(
        &self,
        message: ConsensusMessage<K, V>,
        _token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        ReplicationProtocol::on_message(self, message).await
    }
}

#[async_trait]
impl ReplicationProtocol<K, V> for TokenInvalidatingProtocol {
    async fn on_message(
        &self,
        _message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.manager.renew_lease(1);
        Err(ChaaparError::ConsensusFailure(
            "service token is stale".into(),
        ))
    }

    async fn on_message_with_token(
        &self,
        _message: ConsensusMessage<K, V>,
        _token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.manager.renew_lease(1);
        Err(ChaaparError::ConsensusFailure(
            "service token is stale".into(),
        ))
    }
}

#[async_trait]
impl ReplicationProtocol<K, V> for RetryableTokenProtocol {
    async fn on_message(
        &self,
        _message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        Err(ChaaparError::ConsensusFailure(
            "replica unavailable: service token is stale".into(),
        ))
    }

    async fn on_message_with_token(
        &self,
        _message: ConsensusMessage<K, V>,
        _token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        Err(ChaaparError::ConsensusFailure(
            "replica unavailable: service token is stale".into(),
        ))
    }
}

#[async_trait]
impl ReplicationProtocol<K, V> for LocalFaultProtocol {
    async fn on_message(
        &self,
        _message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        Err(ChaaparError::ConsensusFailure("apply failed".into()))
    }

    async fn on_message_with_token(
        &self,
        _message: ConsensusMessage<K, V>,
        _token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        Err(ChaaparError::ConsensusFailure("apply failed".into()))
    }
}

#[async_trait]
impl ReplicationProtocol<K, V> for NetworkFailureProtocol {
    async fn on_message(
        &self,
        _message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        Err(ChaaparError::Network("peer is unavailable".into()))
    }

    async fn on_message_with_token(
        &self,
        _message: ConsensusMessage<K, V>,
        _token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        Err(ChaaparError::Network("peer is unavailable".into()))
    }
}

#[async_trait]
impl ReplicationProtocol<K, V> for AbortedTransitionProtocol {
    async fn on_message(
        &self,
        _message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        Err(ChaaparError::ConsensusFailure(
            "configuration epoch transition is in progress".into(),
        ))
    }

    async fn on_message_with_token(
        &self,
        _message: ConsensusMessage<K, V>,
        _token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        Err(ChaaparError::ConsensusFailure(
            "configuration epoch transition is in progress".into(),
        ))
    }
}

struct TokenAwareProtocol {
    guarded: Arc<AtomicUsize>,
    unguarded: Arc<AtomicUsize>,
}

struct RecoveryDispatchProtocol {
    manager: Arc<FaultManager>,
    received: Arc<AtomicUsize>,
}

#[async_trait]
impl ReplicationProtocol<K, V> for TokenAwareProtocol {
    async fn on_message(
        &self,
        _message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.unguarded.fetch_add(1, Ordering::Relaxed);
        Ok(Vec::new())
    }

    async fn on_message_with_token(
        &self,
        _message: ConsensusMessage<K, V>,
        _token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.guarded.fetch_add(1, Ordering::Relaxed);
        Ok(Vec::new())
    }
}

#[async_trait]
impl ReplicationEngine<K, V, L, B> for RecoveryDispatchProtocol {
    fn fault_manager(&self) -> Option<Arc<FaultManager>> {
        Some(self.manager.clone())
    }

    async fn on_message(
        &self,
        _message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        Err(ChaaparError::ConsensusFailure(
            "ordinary dispatch is not part of this test".into(),
        ))
    }

    async fn on_authenticated_recovery_message_with_token(
        &self,
        _source: NodeId,
        _epoch: ConfigurationEpoch,
        _token: RecoveryToken,
        _message: RecoveryMessage,
    ) -> Result<Vec<RecoveryMessage>, ChaaparError> {
        self.received.fetch_add(1, Ordering::Relaxed);
        Ok(Vec::new())
    }

    async fn handle_put(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _cache: &dyn chaapar_smartnic::cache::CacheBackend<Key<K>, Value<V>>,
        _log: Option<&chaapar_smartnic::log_manager::LogManager<K, V>>,
        _key: Key<K>,
        _value: Value<V>,
    ) -> Result<(), ChaaparError> {
        Ok(())
    }

    async fn handle_get(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _cache: &dyn chaapar_smartnic::cache::CacheBackend<Key<K>, Value<V>>,
        _key: Key<K>,
    ) -> Result<Option<Value<V>>, ChaaparError> {
        Ok(None)
    }
}

fn ctx(node_id: NodeId, t: Arc<dyn Transport<K, V> + Send + Sync>) -> ReplicationContext<K, V> {
    ReplicationContext::<K, V> {
        node_id,
        epoch: chaapar_core::ConfigurationEpoch::ZERO,
        shard_count: SHARDS,
        transport: t,
        overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
    }
}

fn fault_manager(node_id: NodeId) -> Arc<FaultManager> {
    Arc::new(FaultManager::new(node_id, ConfigurationEpoch::ZERO))
}

fn serving_manager(node_id: NodeId, epoch: ConfigurationEpoch) -> Arc<FaultManager> {
    serving_manager_with_members(node_id, epoch, vec![node_id])
}

fn serving_manager_with_members(
    node_id: NodeId,
    epoch: ConfigurationEpoch,
    members: Vec<NodeId>,
) -> Arc<FaultManager> {
    let manager = Arc::new(FaultManager::new(
        node_id,
        Configuration::new(epoch, members, Default::default(), Default::default()),
    ));
    admit_empty_recovery(manager.clone(), epoch);
    manager
}

#[test]
fn transport_source_is_separate_from_self_asserted_message_identity() {
    let received = ReceivedMessage::<K, V> {
        source: 2,
        message: Message::VersionedConsensus(ConsensusEnvelope::<K, V> {
            epoch: ConfigurationEpoch::ZERO,
            message: ConsensusMessage::<K, V>::ZabAck {
                zxid: 1,
                request_id: 1,
                from: 9,
            },
        }),
    };
    let Message::VersionedConsensus(envelope) = received.message else {
        panic!("expected versioned consensus message");
    };
    assert_eq!(received.source, 2);
    assert_eq!(consensus_origin(&envelope.message), Some(9));
}

#[tokio::test]
async fn hermes_all_live_invalidate_ack() {
    let ids = vec![1, 2, 3];
    let t = make_cluster(&ids);
    let h1 = Hermes::<K, V, L, B>::new(1, cache());
    let h2 = Hermes::<K, V, L, B>::new(2, cache());
    let h3 = Hermes::<K, V, L, B>::new(3, cache());

    // Spawn follower loops that process invalidates and send acks via the loop
    for rid in [2u64, 3u64] {
        let engine = if rid == 2 { h2.clone() } else { h3.clone() };
        let tr = t.get(&rid).unwrap().clone();
        tokio::spawn(run_replication_loop::<K, V, L, B>(
            engine,
            tr,
            fault_manager(rid),
        ));
    }
    tokio::spawn(run_replication_loop::<K, V, L, B>(
        h1.clone(),
        t.get(&1).unwrap().clone(),
        fault_manager(1),
    ));

    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2, 3]);
    let leader_ctx = ReplicationContext::<K, V> {
        node_id: 1,
        epoch: chaapar_core::ConfigurationEpoch::ZERO,
        shard_count: SHARDS,
        transport: t.get(&1).unwrap().clone(),
        overlay,
    };
    // Should complete after receiving all live acks
    h1.propose_put_ctx(&leader_ctx, key_from_str("k"), value_from_str("v"))
        .await
        .unwrap();
}

#[tokio::test]
async fn multipaxos_token_handler_rejects_a_stale_envelope_token() {
    let manager = fault_manager(1);
    let token = manager
        .acquire_service_token(ConfigurationEpoch::ZERO)
        .unwrap();
    manager.renew_lease(1);
    let node = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 2,
            ballot: 1,
        },
        cache(),
        manager,
    );

    assert!(node
        .on_message_with_token(
            ConsensusMessage::MultiPaxosAccept {
                ballot: 1,
                slot: 1,
                key: key_from_str("k"),
                value: value_from_str("v"),
                from: 2,
            },
            token,
        )
        .await
        .is_err());
}

#[tokio::test]
async fn zab_token_handler_rejects_a_stale_envelope_token() {
    let manager = fault_manager(1);
    let token = manager
        .acquire_service_token(ConfigurationEpoch::ZERO)
        .unwrap();
    manager.renew_lease(1);
    let node = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 1,
            leader_id: 2,
        },
        cache(),
        manager,
    );

    assert!(node
        .on_message_with_token(
            ConsensusMessage::ZabPropose {
                zxid: 1,
                request_id: 1,
                key: key_from_str("k"),
                value: value_from_str("v"),
                from: 2,
            },
            token,
        )
        .await
        .is_err());
}

#[tokio::test]
async fn hermes_token_handler_rejects_a_stale_envelope_token() {
    let manager = fault_manager(1);
    let token = manager
        .acquire_service_token(ConfigurationEpoch::ZERO)
        .unwrap();
    manager.renew_lease(1);
    let node = Hermes::<K, V, L, B>::new_with_fault_manager(1, cache(), manager);

    assert!(node
        .on_message_with_token(
            ConsensusMessage::HermesInvalidate {
                key: key_from_str("k"),
                version: 1,
                value: value_from_str("v"),
                from: 2,
            },
            token,
        )
        .await
        .is_err());
}

#[tokio::test]
async fn hermes_concurrent_writes_do_not_steal_each_others_acknowledgements() {
    let ids = vec![1, 2, 3];
    let t = make_cluster(&ids);
    let h1 = Hermes::<K, V, L, B>::new(1, cache());
    let h2 = Hermes::<K, V, L, B>::new(2, cache());
    let h3 = Hermes::<K, V, L, B>::new(3, cache());

    for rid in [2u64, 3u64] {
        let engine = if rid == 2 { h2.clone() } else { h3.clone() };
        let tr = t.get(&rid).unwrap().clone();
        tokio::spawn(run_replication_loop::<K, V, L, B>(
            engine,
            tr,
            fault_manager(rid),
        ));
    }
    tokio::spawn(run_replication_loop::<K, V, L, B>(
        h1.clone(),
        t.get(&1).unwrap().clone(),
        fault_manager(1),
    ));

    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2, 3]);
    let leader_ctx = ReplicationContext::<K, V> {
        node_id: 1,
        epoch: ConfigurationEpoch::ZERO,
        shard_count: SHARDS,
        transport: t.get(&1).unwrap().clone(),
        overlay,
    };
    let first = h1.propose_put_ctx(&leader_ctx, key_from_str("one"), value_from_str("1"));
    let second = h1.propose_put_ctx(&leader_ctx, key_from_str("two"), value_from_str("2"));

    tokio::time::timeout(std::time::Duration::from_millis(100), async {
        let (first, second) = tokio::join!(first, second);
        first.unwrap();
        second.unwrap();
    })
    .await
    .expect("concurrent Hermes writes must complete");
}

#[tokio::test]
async fn protocol_apply_does_not_write_the_committed_log() {
    let transport = make_cluster(&[1]).remove(&1).unwrap();
    let log = LogManager::new(
        1,
        8,
        1,
        std::time::Duration::from_millis(1),
        Arc::new(NoopSink),
        None,
    );
    let manager = fault_manager(1);
    let node = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        manager,
    );
    node.set_log_manager(Some(log.clone()));
    let context = ctx(1, transport);

    node.handle_put(
        &context,
        &cache(),
        Some(&log),
        key_from_str("k"),
        value_from_str("v"),
    )
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    assert_eq!(log.retained_len(0), 0);
}

#[tokio::test]
async fn fault_managed_loop_rejects_unversioned_consensus() {
    let received = Arc::new(AtomicUsize::new(0));
    let sent = Arc::new(Mutex::new(Vec::new()));
    let transport = Arc::new(SingleMessageTransport {
        source: 2,
        incoming: Mutex::new(Some(Message::Consensus(ConsensusMessage::Heartbeat {
            from: 2,
            term: 1,
        }))),
        sent: sent.clone(),
    });
    let manager = serving_manager_with_members(1, ConfigurationEpoch(1), vec![1, 2]);

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(RecordingProtocol {
            received: received.clone(),
        }),
        transport,
        manager,
    )
    .await;

    assert_eq!(received.load(Ordering::Relaxed), 0);
    assert!(sent.lock().is_empty());
}

#[tokio::test]
async fn fault_managed_loop_dispatches_recovery_envelopes_with_recovery_tokens() {
    let received = Arc::new(AtomicUsize::new(0));
    let manager = Arc::new(FaultManager::new_recovering_with_members(
        1,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let token = manager.acquire_recovery_token().unwrap();
    let grant = manager.recovery_source_grant(2).unwrap();
    let transport = Arc::new(SingleMessageTransport {
        source: 2,
        incoming: Mutex::new(Some(Message::VersionedRecovery(RecoveryEnvelope {
            target: 1,
            epoch: ConfigurationEpoch::ZERO,
            token,
            grant,
            message: RecoveryMessage::Protocol {
                session_id: token.session_id,
                target_epoch: token.epoch,
                recovery_only: true,
                payload: Vec::new(),
            },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(RecoveryDispatchProtocol {
            manager: manager.clone(),
            received: received.clone(),
        }),
        transport,
        manager,
    )
    .await;

    assert_eq!(received.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn recovery_dispatch_accepts_an_authorized_serving_source() {
    let received = Arc::new(AtomicUsize::new(0));
    let target_manager = Arc::new(FaultManager::new_recovering_with_members(
        1,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let manager = Arc::new(FaultManager::with_members(
        2,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    manager.authorize_recovery_source(&target_manager).unwrap();
    let token = target_manager.acquire_recovery_token().unwrap();
    let grant = target_manager.recovery_source_grant(2).unwrap();
    let transport = Arc::new(SingleMessageTransport {
        source: 1,
        incoming: Mutex::new(Some(Message::VersionedRecovery(RecoveryEnvelope {
            target: 1,
            epoch: token.epoch,
            token,
            grant,
            message: RecoveryMessage::Protocol {
                session_id: token.session_id,
                target_epoch: token.epoch,
                recovery_only: true,
                payload: Vec::new(),
            },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(RecoveryDispatchProtocol {
            manager: manager.clone(),
            received: received.clone(),
        }),
        transport,
        manager,
    )
    .await;

    assert_eq!(received.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn recovery_dispatch_rejects_a_non_recovery_protocol_payload() {
    let received = Arc::new(AtomicUsize::new(0));
    let manager = Arc::new(FaultManager::new_recovering_with_members(
        1,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let token = manager.acquire_recovery_token().unwrap();
    let grant = manager.recovery_source_grant(2).unwrap();
    let transport = Arc::new(SingleMessageTransport {
        source: 2,
        incoming: Mutex::new(Some(Message::VersionedRecovery(RecoveryEnvelope {
            target: 1,
            epoch: token.epoch,
            token,
            grant,
            message: RecoveryMessage::Protocol {
                session_id: token.session_id,
                target_epoch: token.epoch,
                recovery_only: false,
                payload: Vec::new(),
            },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(RecoveryDispatchProtocol {
            manager: manager.clone(),
            received: received.clone(),
        }),
        transport,
        manager.clone(),
    )
    .await;

    assert_eq!(received.load(Ordering::Relaxed), 0);
    assert!(manager.active_recovery().is_some());
}

#[tokio::test]
async fn recovery_dispatch_rejects_a_sender_that_is_not_the_granted_target() {
    let received = Arc::new(AtomicUsize::new(0));
    let target_manager = Arc::new(FaultManager::new_recovering_with_members(
        1,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let manager = Arc::new(FaultManager::with_members(
        2,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    manager.authorize_recovery_source(&target_manager).unwrap();
    let token = target_manager.acquire_recovery_token().unwrap();
    let grant = target_manager.recovery_source_grant(2).unwrap();
    let transport = Arc::new(SingleMessageTransport {
        source: 3,
        incoming: Mutex::new(Some(Message::VersionedRecovery(RecoveryEnvelope {
            target: 1,
            epoch: token.epoch,
            token,
            grant,
            message: RecoveryMessage::Protocol {
                session_id: token.session_id,
                target_epoch: token.epoch,
                recovery_only: true,
                payload: Vec::new(),
            },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(RecoveryDispatchProtocol {
            manager: manager.clone(),
            received: received.clone(),
        }),
        transport,
        manager,
    )
    .await;

    assert_eq!(received.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn recovery_dispatch_drops_an_unauthorized_session() {
    let received = Arc::new(AtomicUsize::new(0));
    let manager = Arc::new(FaultManager::with_members(
        2,
        ConfigurationEpoch::ZERO,
        [1, 2],
    ));
    let token = RecoveryToken::new(RecoverySessionId(43), ConfigurationEpoch::ZERO, 17);
    let grant = RecoverySourceGrant {
        session_id: token.session_id,
        target: 1,
        source: 3,
        epoch: token.epoch,
        lease_generation: token.lease_generation,
        source_lease_generation: manager.lease_generation(),
        configuration_digest: manager.configuration_digest(),
        selected_sources: [3].into_iter().collect(),
    };
    let transport = Arc::new(SingleMessageTransport {
        source: 1,
        incoming: Mutex::new(Some(Message::VersionedRecovery(RecoveryEnvelope {
            target: 1,
            epoch: token.epoch,
            token,
            grant,
            message: RecoveryMessage::Protocol {
                session_id: token.session_id,
                target_epoch: token.epoch,
                recovery_only: true,
                payload: Vec::new(),
            },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(RecoveryDispatchProtocol {
            manager: manager.clone(),
            received: received.clone(),
        }),
        transport,
        manager,
    )
    .await;

    assert_eq!(received.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn fault_managed_loop_preserves_the_epoch_on_replies() {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let transport = Arc::new(SingleMessageTransport {
        source: 2,
        incoming: Mutex::new(Some(Message::VersionedConsensus(ConsensusEnvelope {
            epoch: ConfigurationEpoch(1),
            message: ConsensusMessage::Heartbeat { from: 2, term: 1 },
        }))),
        sent: sent.clone(),
    });
    let manager = serving_manager_with_members(1, ConfigurationEpoch(1), vec![1, 2]);

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(RecordingProtocol {
            received: Arc::new(AtomicUsize::new(0)),
        }),
        transport,
        manager,
    )
    .await;

    assert!(matches!(
        sent.lock().first(),
        Some(Message::VersionedConsensus(ConsensusEnvelope {
            epoch: ConfigurationEpoch(1),
            message: ConsensusMessage::Heartbeat { .. },
        }))
    ));
}

#[tokio::test]
async fn authenticated_dispatch_cannot_bypass_the_token_aware_handler() {
    let guarded = Arc::new(AtomicUsize::new(0));
    let unguarded = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(SingleMessageTransport {
        source: 1,
        incoming: Mutex::new(Some(Message::VersionedConsensus(ConsensusEnvelope {
            epoch: ConfigurationEpoch::ZERO,
            message: ConsensusMessage::Heartbeat { from: 1, term: 1 },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(TokenAwareProtocol {
            guarded: guarded.clone(),
            unguarded: unguarded.clone(),
        }),
        transport,
        manager,
    )
    .await;

    assert_eq!(guarded.load(Ordering::Relaxed), 1);
    assert_eq!(unguarded.load(Ordering::Relaxed), 0);
}

#[test]
fn quorum_responses_expose_their_sender_identity() {
    assert_eq!(
        consensus_origin::<K, V>(&ConsensusMessage::ZabAck {
            zxid: 1,
            request_id: 1,
            from: 2,
        }),
        Some(2)
    );
    assert_eq!(
        consensus_origin::<K, V>(&ConsensusMessage::MultiPaxosAccepted {
            ballot: 1,
            slot: 1,
            from: 3,
        }),
        Some(3)
    );
}

#[tokio::test]
async fn fault_managed_loop_rejects_unknown_quorum_sender() {
    let received = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(SingleMessageTransport {
        source: 99,
        incoming: Mutex::new(Some(Message::VersionedConsensus(ConsensusEnvelope {
            epoch: ConfigurationEpoch(1),
            message: ConsensusMessage::ZabAck {
                zxid: 1,
                request_id: 1,
                from: 99,
            },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });
    let manager = serving_manager_with_members(1, ConfigurationEpoch(1), vec![1, 2, 3]);

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(RecordingProtocol {
            received: received.clone(),
        }),
        transport,
        manager,
    )
    .await;

    assert_eq!(received.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn fault_managed_loop_rejects_transport_origin_mismatch() {
    let received = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(SingleMessageTransport {
        source: 2,
        incoming: Mutex::new(Some(Message::VersionedConsensus(ConsensusEnvelope {
            epoch: ConfigurationEpoch(1),
            message: ConsensusMessage::Heartbeat { from: 9, term: 1 },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });
    let manager = serving_manager_with_members(1, ConfigurationEpoch(1), vec![1, 2, 3]);

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(RecordingProtocol {
            received: received.clone(),
        }),
        transport,
        manager,
    )
    .await;

    assert_eq!(received.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn consensus_adapters_reject_unauthorized_edges() {
    let configuration = Configuration::new(
        ConfigurationEpoch(1),
        vec![1, 2],
        BTreeMap::from([(1, vec![1])]),
        BTreeMap::new(),
    );
    let message = ConsensusMessage::Heartbeat { from: 2, term: 1 };

    let multipaxos_manager = Arc::new(FaultManager::new(1, configuration.clone()));
    let multipaxos = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        multipaxos_manager,
    );
    assert!(matches!(
        multipaxos
            .on_authenticated_message(2, message.clone())
            .await,
        Err(ChaaparError::SenderRejected(_))
    ));

    let zab_manager = Arc::new(FaultManager::new(1, configuration.clone()));
    let zab = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 1,
            leader_id: 1,
        },
        cache(),
        zab_manager,
    );
    assert!(matches!(
        zab.on_authenticated_message(2, message.clone()).await,
        Err(ChaaparError::SenderRejected(_))
    ));

    let raft_manager = Arc::new(FaultManager::new(1, configuration));
    let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, cache(), raft_manager);
    assert!(matches!(
        raft.on_authenticated_message(2, message).await,
        Err(ChaaparError::SenderRejected(_))
    ));
}

#[tokio::test]
async fn recovering_replication_loop_drops_ordinary_messages_before_admission() {
    let received = Arc::new(AtomicUsize::new(0));
    let sent = Arc::new(Mutex::new(Vec::new()));
    let transport = Arc::new(SingleMessageTransport {
        source: 1,
        incoming: Mutex::new(Some(Message::VersionedConsensus(ConsensusEnvelope {
            epoch: ConfigurationEpoch(1),
            message: ConsensusMessage::Heartbeat { from: 1, term: 1 },
        }))),
        sent: sent.clone(),
    });
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch(1)));
    manager.require_recovery().unwrap();
    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(RecordingProtocol {
            received: received.clone(),
        }),
        transport,
        manager.clone(),
    )
    .await;

    assert_eq!(received.load(Ordering::Relaxed), 0);
    assert!(manager.active_recovery().is_some());
    assert!(sent.lock().is_empty());
}

#[tokio::test]
async fn token_invalidation_during_message_does_not_fault_a_healthy_replica() {
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
    let transport = Arc::new(SingleMessageTransport {
        source: 2,
        incoming: Mutex::new(Some(Message::VersionedConsensus(ConsensusEnvelope {
            epoch: ConfigurationEpoch::ZERO,
            message: ConsensusMessage::Heartbeat { from: 2, term: 1 },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });
    let protocol = Arc::new(TokenInvalidatingProtocol {
        manager: manager.clone(),
    });

    run_replication_loop_with_fault_manager::<K, V, L, B>(protocol, transport, manager.clone())
        .await;

    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn retryable_token_error_does_not_fault_a_healthy_replica() {
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
    let transport = Arc::new(SingleMessageTransport {
        source: 2,
        incoming: Mutex::new(Some(Message::VersionedConsensus(ConsensusEnvelope {
            epoch: ConfigurationEpoch::ZERO,
            message: ConsensusMessage::Heartbeat { from: 2, term: 1 },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(RetryableTokenProtocol),
        transport,
        manager.clone(),
    )
    .await;

    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn local_apply_error_still_faults_the_replica() {
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
    let transport = Arc::new(SingleMessageTransport {
        source: 2,
        incoming: Mutex::new(Some(Message::VersionedConsensus(ConsensusEnvelope {
            epoch: ConfigurationEpoch::ZERO,
            message: ConsensusMessage::Heartbeat { from: 2, term: 1 },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(LocalFaultProtocol),
        transport,
        manager.clone(),
    )
    .await;

    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Faulted);
}

#[tokio::test]
async fn network_protocol_error_is_advisory_and_retryable() {
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
    let transport = Arc::new(SingleMessageTransport {
        source: 2,
        incoming: Mutex::new(Some(Message::VersionedConsensus(ConsensusEnvelope {
            epoch: ConfigurationEpoch::ZERO,
            message: ConsensusMessage::Heartbeat { from: 2, term: 1 },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(NetworkFailureProtocol),
        transport,
        manager.clone(),
    )
    .await;

    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
    assert!(matches!(
        manager.suspicion(2),
        Some(FaultObservation::TransportFailure(_))
    ));
}

#[tokio::test]
async fn aborted_transition_error_does_not_fault_a_healthy_replica() {
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
    let transport = Arc::new(SingleMessageTransport {
        source: 2,
        incoming: Mutex::new(Some(Message::VersionedConsensus(ConsensusEnvelope {
            epoch: ConfigurationEpoch::ZERO,
            message: ConsensusMessage::Heartbeat { from: 2, term: 1 },
        }))),
        sent: Arc::new(Mutex::new(Vec::new())),
    });

    run_replication_loop_with_fault_manager::<K, V, L, B>(
        Arc::new(AbortedTransitionProtocol),
        transport,
        manager.clone(),
    )
    .await;

    assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
}

#[tokio::test]
async fn non_raft_epoch_callbacks_require_fault_manager_activation() {
    let transport = make_cluster(&[1]).remove(&1).unwrap();
    let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));

    let craq = Craq::<K, V, L, B>::new_with_fault_manager(
        CraqConfig {
            node_id: 1,
            head_id: 1,
            tail_id: 1,
            predecessor_id: None,
            successor_id: None,
        },
        transport.clone(),
        cache(),
        manager.clone(),
    );
    let hermes = Hermes::<K, V, L, B>::new_with_fault_manager(1, cache(), manager.clone());
    let multipaxos = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        manager.clone(),
    );
    let zab = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 1,
            leader_id: 1,
        },
        cache(),
        manager,
    );

    for result in [
        ProtocolAdapter::on_epoch_change(&*craq, ConfigurationEpoch::ZERO, ConfigurationEpoch(1))
            .await,
        ProtocolAdapter::on_epoch_change(&*hermes, ConfigurationEpoch::ZERO, ConfigurationEpoch(1))
            .await,
        ProtocolAdapter::on_epoch_change(
            &*multipaxos,
            ConfigurationEpoch::ZERO,
            ConfigurationEpoch(1),
        )
        .await,
        ProtocolAdapter::on_epoch_change(&*zab, ConfigurationEpoch::ZERO, ConfigurationEpoch(1))
            .await,
    ] {
        assert!(result.is_err());
    }
}

#[tokio::test]
async fn multipaxos_rejects_writes_after_a_local_fault() {
    let transport = make_cluster(&[1]).remove(&1).unwrap();
    let manager = fault_manager(1);
    let node = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        manager.clone(),
    );
    manager.report_local_fault(chaapar_core::LocalFault::Apply("broken".into()));
    let context = ctx(1, transport);

    assert!(node
        .handle_put(
            &context,
            &cache(),
            None,
            key_from_str("k"),
            value_from_str("v")
        )
        .await
        .is_err());
}

#[tokio::test]
async fn adapters_return_epoch_stable_commit_ids() {
    let transport = make_cluster(&[1]).remove(&1).unwrap();
    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    let context = ReplicationContext::<K, V> {
        node_id: 1,
        epoch: ConfigurationEpoch(4),
        shard_count: SHARDS,
        transport,
        overlay,
    };
    let manager = serving_manager(1, ConfigurationEpoch(4));
    let node = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        manager,
    );
    let write = ProtocolAdapter::commit_write(
        &*node,
        &context,
        ClientRequestId {
            client: 1,
            sequence: 99,
        },
        key_from_str("k"),
        value_from_str("v"),
    )
    .await
    .unwrap();

    assert_eq!(
        write.operation.commit_id(),
        CommitId::new(
            ConfigurationEpoch(4),
            chaapar_core::shard_for_key(&key_from_str("k"), SHARDS),
            1,
        )
    );
    assert_eq!(write.certificate.identity, write.operation.identity);
    assert!(write.certificate.required_replicas.contains(&1));
    let first_key = key_from_str("k");
    let second_key = (0u8..=u8::MAX)
        .map(|byte| [byte; K])
        .find(|candidate| {
            chaapar_core::shard_for_key(&first_key, SHARDS)
                != chaapar_core::shard_for_key(candidate, SHARDS)
        })
        .unwrap();
    let second = ProtocolAdapter::commit_write(
        &*node,
        &context,
        ClientRequestId {
            client: 1,
            sequence: 100,
        },
        second_key,
        value_from_str("w"),
    )
    .await
    .unwrap();
    assert_ne!(
        write.operation.identity.shard,
        second.operation.identity.shard
    );
    assert_eq!(
        second.operation.identity.shard,
        chaapar_core::shard_for_key(&second_key, SHARDS)
    );
    let fence = ProtocolAdapter::read_fence(&*node, &context, second_key)
        .await
        .unwrap();
    assert_eq!(fence.minimum.epoch, ConfigurationEpoch(4));
    assert_eq!(fence.minimum.shard, second.operation.identity.shard);
}

#[tokio::test]
async fn every_non_raft_adapter_rejects_faulted_client_paths() {
    let transports = make_cluster(&[1, 2, 3, 4]);

    let multipaxos_manager = fault_manager(1);
    let multipaxos = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        multipaxos_manager.clone(),
    );
    multipaxos_manager.report_local_fault(chaapar_core::LocalFault::Apply("fault".into()));
    assert!(multipaxos
        .handle_put(
            &ctx(1, transports.get(&1).unwrap().clone()),
            &cache(),
            None,
            key_from_str("m"),
            value_from_str("v"),
        )
        .await
        .is_err());

    let zab_manager = fault_manager(2);
    let zab = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 2,
            leader_id: 2,
        },
        cache(),
        zab_manager.clone(),
    );
    zab_manager.report_local_fault(chaapar_core::LocalFault::Apply("fault".into()));
    assert!(zab
        .handle_get(
            &ctx(2, transports.get(&2).unwrap().clone()),
            &cache(),
            key_from_str("z"),
        )
        .await
        .is_err());

    let craq_manager = fault_manager(3);
    let craq = Craq::<K, V, L, B>::new_with_fault_manager(
        CraqConfig {
            node_id: 3,
            head_id: 3,
            tail_id: 3,
            predecessor_id: None,
            successor_id: None,
        },
        transports.get(&3).unwrap().clone(),
        cache(),
        craq_manager.clone(),
    );
    craq_manager.report_local_fault(chaapar_core::LocalFault::Apply("fault".into()));
    assert!(craq
        .handle_get(
            &ctx(3, transports.get(&3).unwrap().clone()),
            &cache(),
            key_from_str("c"),
        )
        .await
        .is_err());

    let hermes_manager = fault_manager(4);
    let hermes = Hermes::<K, V, L, B>::new_with_fault_manager(4, cache(), hermes_manager.clone());
    hermes_manager.report_local_fault(chaapar_core::LocalFault::Apply("fault".into()));
    assert!(hermes
        .propose_get_ctx(
            &ctx(4, transports.get(&4).unwrap().clone()),
            key_from_str("h")
        )
        .await
        .is_err());
}

#[tokio::test]
async fn non_raft_message_handlers_gate_faulted_replicas() {
    let transports = make_cluster(&[1, 2, 3]);

    let multipaxos_manager = fault_manager(2);
    let multipaxos = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 2,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        multipaxos_manager.clone(),
    );
    multipaxos_manager.report_local_fault(chaapar_core::LocalFault::Apply("fault".into()));
    assert!(ReplicationEngine::on_message(
        &*multipaxos,
        ConsensusMessage::MultiPaxosAccept {
            ballot: 1,
            slot: 1,
            key: key_from_str("m"),
            value: value_from_str("v"),
            from: 1,
        },
    )
    .await
    .is_err());

    let zab_manager = fault_manager(2);
    let zab = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        cache(),
        zab_manager.clone(),
    );
    zab_manager.report_local_fault(chaapar_core::LocalFault::Apply("fault".into()));
    assert!(ReplicationEngine::on_message(
        &*zab,
        ConsensusMessage::ZabPropose {
            zxid: 1,
            request_id: 1,
            key: key_from_str("z"),
            value: value_from_str("v"),
            from: 1,
        },
    )
    .await
    .is_err());

    let craq_manager = fault_manager(2);
    let craq = Craq::<K, V, L, B>::new_with_fault_manager(
        CraqConfig {
            node_id: 2,
            head_id: 1,
            tail_id: 3,
            predecessor_id: Some(1),
            successor_id: Some(3),
        },
        transports.get(&2).unwrap().clone(),
        cache(),
        craq_manager.clone(),
    );
    craq_manager.report_local_fault(chaapar_core::LocalFault::Apply("fault".into()));
    assert!(ReplicationEngine::on_message(
        &*craq,
        ConsensusMessage::CraqWrite {
            key: key_from_str("c"),
            value: value_from_str("v"),
            version: 1,
            request_id: 1,
            from: 1,
        },
    )
    .await
    .is_err());
}

#[tokio::test]
async fn non_raft_adapters_publish_the_active_epoch_in_commit_ids() {
    let transports = make_cluster(&[1, 2, 3, 4]);
    let epoch = ConfigurationEpoch(4);

    let multipaxos = MultiPaxos::<K, V, L, B>::new_with_fault_manager(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache(),
        serving_manager(1, epoch),
    );
    let multipaxos_write = ProtocolAdapter::commit_write(
        &*multipaxos,
        &ReplicationContext {
            node_id: 1,
            epoch,
            shard_count: SHARDS,
            transport: transports.get(&1).unwrap().clone(),
            overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
        },
        ClientRequestId {
            client: 1,
            sequence: 1,
        },
        key_from_str("m"),
        value_from_str("v"),
    )
    .await
    .unwrap();
    assert_eq!(multipaxos_write.operation.identity.epoch, epoch);

    let zab = Zab::<K, V, L, B>::new_with_fault_manager(
        ZabConfig {
            node_id: 2,
            leader_id: 2,
        },
        cache(),
        serving_manager(2, epoch),
    );
    let zab_write = ProtocolAdapter::commit_write(
        &*zab,
        &ReplicationContext {
            node_id: 2,
            epoch,
            shard_count: SHARDS,
            transport: transports.get(&2).unwrap().clone(),
            overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
        },
        ClientRequestId {
            client: 2,
            sequence: 1,
        },
        key_from_str("z"),
        value_from_str("v"),
    )
    .await
    .unwrap();
    assert_eq!(zab_write.operation.identity.epoch, epoch);

    let craq = Craq::<K, V, L, B>::new_with_fault_manager(
        CraqConfig {
            node_id: 3,
            head_id: 3,
            tail_id: 3,
            predecessor_id: None,
            successor_id: None,
        },
        transports.get(&3).unwrap().clone(),
        cache(),
        serving_manager(3, epoch),
    );
    let craq_write = ProtocolAdapter::commit_write(
        &*craq,
        &ReplicationContext {
            node_id: 3,
            epoch,
            shard_count: SHARDS,
            transport: transports.get(&3).unwrap().clone(),
            overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
        },
        ClientRequestId {
            client: 3,
            sequence: 1,
        },
        key_from_str("c"),
        value_from_str("v"),
    )
    .await
    .unwrap();
    assert_eq!(craq_write.operation.identity.epoch, epoch);

    let hermes =
        Hermes::<K, V, L, B>::new_with_fault_manager(4, cache(), serving_manager(4, epoch));
    let hermes_write = ProtocolAdapter::commit_write(
        &*hermes,
        &ReplicationContext {
            node_id: 4,
            epoch,
            shard_count: SHARDS,
            transport: transports.get(&4).unwrap().clone(),
            overlay: Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1))),
        },
        ClientRequestId {
            client: 4,
            sequence: 1,
        },
        key_from_str("h"),
        value_from_str("v"),
    )
    .await
    .unwrap();
    assert_eq!(hermes_write.operation.identity.epoch, epoch);
}

#[tokio::test]
async fn craq_two_node_commit_and_read() {
    let ids = vec![1, 2];
    let transports = make_cluster(&ids);
    let t1 = transports.get(&1).unwrap().clone();
    let t2 = transports.get(&2).unwrap().clone();

    let cache1 = cache();
    let cache2 = cache();

    let c1 = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 1,
            head_id: 1,
            tail_id: 2,
            predecessor_id: None,
            successor_id: Some(2),
        },
        t1.clone(),
        cache1.clone(),
    );
    let c2 = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 2,
            head_id: 1,
            tail_id: 2,
            predecessor_id: Some(1),
            successor_id: None,
        },
        t2.clone(),
        cache2.clone(),
    );

    tokio::spawn(run_replication_loop(
        c1.clone(),
        t1.clone(),
        fault_manager(1),
    ));
    tokio::spawn(run_replication_loop(
        c2.clone(),
        t2.clone(),
        fault_manager(2),
    ));

    let ctx1 = ctx(1, t1.clone());
    let ctx2 = ctx(2, t2.clone());

    c1.handle_put(&ctx1, &cache1, None, key_from_str("k"), value_from_str("v"))
        .await
        .unwrap();
    let v1 = c1
        .handle_get(&ctx1, &cache1, key_from_str("k"))
        .await
        .unwrap();
    let v2 = c2
        .handle_get(&ctx2, &cache2, key_from_str("k"))
        .await
        .unwrap();
    assert_eq!(v1.unwrap()[..1], *b"v");
    assert_eq!(v2.unwrap()[..1], *b"v");
}

#[tokio::test]
async fn raft_request_vote_response_roundtrip() {
    let ids = vec![1, 2];
    let transports = make_cluster(&ids);
    let follower = Raft::<K, V, L, B>::new(2, cache());
    let tf = transports.get(&2).unwrap().clone();
    let tl = transports.get(&1).unwrap().clone();
    // Run follower loop
    tokio::spawn(run_replication_loop(follower, tf.clone(), fault_manager(2)));

    // Leader sends RequestVote to follower; should get a RequestVoteResponse back
    tl.send(
        2,
        Message::VersionedConsensus(ConsensusEnvelope {
            epoch: ConfigurationEpoch::ZERO,
            message: ConsensusMessage::RequestVote {
                term: 5,
                candidate_id: 1,
                last_log_index: 0,
                last_log_term: 0,
            },
        }),
    )
    .await
    .unwrap();

    // Receive response on leader side
    if let Message::VersionedConsensus(ConsensusEnvelope {
        message:
            ConsensusMessage::RequestVoteResponse {
                term, vote_granted, ..
            },
        ..
    }) = tl.recv().await.unwrap()
    {
        assert_eq!(term, 5);
        // first vote at higher term should be granted
        assert!(vote_granted);
    } else {
        panic!("expected RequestVoteResponse");
    }
}

#[tokio::test]
async fn zab_three_node_commit_and_read() {
    let ids = vec![1, 2, 3];
    let transports = make_cluster(&ids);
    let t1 = transports.get(&1).unwrap().clone();
    let t2 = transports.get(&2).unwrap().clone();
    let t3 = transports.get(&3).unwrap().clone();

    let cache1 = cache();
    let cache2 = cache();
    let cache3 = cache();

    let z1 = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 1,
            leader_id: 1,
        },
        cache1.clone(),
    );
    let z2 = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        cache2.clone(),
    );
    let z3 = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 3,
            leader_id: 1,
        },
        cache3.clone(),
    );

    tokio::spawn(run_replication_loop(
        z1.clone(),
        t1.clone(),
        fault_manager(1),
    ));
    tokio::spawn(run_replication_loop(
        z2.clone(),
        t2.clone(),
        fault_manager(2),
    ));
    tokio::spawn(run_replication_loop(
        z3.clone(),
        t3.clone(),
        fault_manager(3),
    ));

    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2, 3]);
    let ctx1 = ReplicationContext::<K, V> {
        node_id: 1,
        epoch: chaapar_core::ConfigurationEpoch::ZERO,
        shard_count: SHARDS,
        transport: t1.clone(),
        overlay,
    };

    z1.handle_put(&ctx1, &cache1, None, key_from_str("k"), value_from_str("v"))
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    assert_eq!(cache2.get(&key_from_str("k")).unwrap()[..1], *b"v");
    assert_eq!(cache3.get(&key_from_str("k")).unwrap()[..1], *b"v");
}

/* replication_integration.rs ends here */

#[tokio::test]
async fn multipaxos_three_node_commit_and_read() {
    let ids = vec![1, 2, 3];
    let transports = make_cluster(&ids);
    let t1 = transports.get(&1).unwrap().clone();
    let t2 = transports.get(&2).unwrap().clone();
    let t3 = transports.get(&3).unwrap().clone();

    let cache1 = cache();
    let cache2 = cache();
    let cache3 = cache();

    let m1 = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache1.clone(),
    );
    let m2 = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 2,
            leader_id: 1,
            ballot: 1,
        },
        cache2.clone(),
    );
    let m3 = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 3,
            leader_id: 1,
            ballot: 1,
        },
        cache3.clone(),
    );

    tokio::spawn(run_replication_loop(
        m1.clone(),
        t1.clone(),
        fault_manager(1),
    ));
    tokio::spawn(run_replication_loop(
        m2.clone(),
        t2.clone(),
        fault_manager(2),
    ));
    tokio::spawn(run_replication_loop(
        m3.clone(),
        t3.clone(),
        fault_manager(3),
    ));

    let overlay = Arc::new(DigraphOverlay::with_ttl(std::time::Duration::from_secs(1)));
    overlay.set_out_edges(1, vec![2, 3]);
    let ctx1 = ReplicationContext::<K, V> {
        node_id: 1,
        epoch: chaapar_core::ConfigurationEpoch::ZERO,
        shard_count: SHARDS,
        transport: t1.clone(),
        overlay,
    };

    m1.handle_put(&ctx1, &cache1, None, key_from_str("k"), value_from_str("v"))
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    assert_eq!(cache2.get(&key_from_str("k")).unwrap()[..1], *b"v");
    assert_eq!(cache3.get(&key_from_str("k")).unwrap()[..1], *b"v");
}
