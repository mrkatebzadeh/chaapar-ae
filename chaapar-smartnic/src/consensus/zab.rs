/* zab.rs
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

use crate::cache::{CacheBackend, CacheHandle};
use crate::consensus::engine::{
    load_serialized, persist_serialized, validate_authenticated_source, versioned_consensus,
    ReplicationEngine,
};
use crate::fault_manager::FaultManager;
use crate::log_manager::LogManager;
use async_trait::async_trait;
use chaapar_core::checkpoint::checksum;
use chaapar_core::configuration::Configuration;
use chaapar_core::replication::{
    CommittedWrite, ConsensusMessage, ProtocolAdapter, ProtocolError, ProtocolKind,
    ProtocolSnapshot, RecoveryMessage, ReplicationContext, ZabStateEntry,
};
use chaapar_core::{
    exact_materialization_progress, ChaaparError, ClientRequestId, CommitCertificate, CommitId,
    CommitIndexAllocator, CommittedOperation, ConfigurationEpoch, Key, LocalFault,
    MaterializationProgress, NodeId, OperationIdentity, PersistenceOutcome, ProtocolPosition,
    ReadFence, RecoveryCut, RecoveryFrontier, RecoverySequence, RecoverySession, RecoveryToken,
    RecoveryValidation, RetentionAck, ServiceToken, Value,
};
use dashmap::DashMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, Notify};

const ZAB_READ_TIMEOUT: Duration = Duration::from_millis(100);
const ZAB_RECOVERY_TIMEOUT: Duration = Duration::from_millis(100);

#[derive(Debug, Clone, Copy)]
pub struct ZabConfig {
    pub node_id: NodeId,
    pub leader_id: NodeId,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
struct Proposal<const K: usize, const V: usize> {
    zxid: u64,
    request: ClientRequestId,
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    key: Key<K>,
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    value: Value<V>,
}

#[derive(Serialize, Deserialize)]
struct PersistedZabState<const K: usize, const V: usize> {
    next_zxid: u64,
    active_epoch: ConfigurationEpoch,
    #[serde(default = "zero_epoch")]
    accepted_epoch: ConfigurationEpoch,
    #[serde(default)]
    accepted_leader: NodeId,
    history: Vec<Proposal<K, V>>,
    committed: Vec<Proposal<K, V>>,
    requests: Vec<(ClientRequestId, CommittedOperation<K, V>, Vec<NodeId>)>,
    #[serde(default)]
    commit_indices: CommitIndexAllocator,
    #[serde(default)]
    resolved: Vec<u64>,
}

fn zero_epoch() -> ConfigurationEpoch {
    ConfigurationEpoch::ZERO
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ZabRecoverySnapshot<const K: usize, const V: usize> {
    pub current_epoch: ConfigurationEpoch,
    pub accepted_epoch: ConfigurationEpoch,
    pub leader: NodeId,
    pub committed_prefix: Vec<ZabStateEntry<K, V>>,
    pub proposed_entries: Vec<ZabStateEntry<K, V>>,
    pub frontiers: Vec<RecoveryFrontier>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ZabRecoveryCertificate {
    session_id: chaapar_core::RecoverySessionId,
    quorum_ids: BTreeSet<NodeId>,
    per_zxid_quorum: BTreeMap<u64, BTreeSet<NodeId>>,
    snapshot_digest: u32,
    committed_prefix_digest: u32,
    frontiers: Vec<RecoveryFrontier>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ZabRecoveryDiscovery<const K: usize, const V: usize> {
    source: NodeId,
    snapshot: ZabRecoverySnapshot<K, V>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum ZabRecoveryMessage<const K: usize, const V: usize> {
    Discover {
        from: NodeId,
    },
    Discovery(ZabRecoveryDiscovery<K, V>),
    Complete {
        from: NodeId,
        last_zxid: u64,
        certificate: ZabRecoveryCertificate,
    },
    CompleteAck {
        from: NodeId,
    },
}

pub struct Zab<const K: usize, const V: usize, const L: usize, const B: usize> {
    cfg: ZabConfig,
    cache: CacheHandle<Key<K>, Value<V>>,
    next_zxid: AtomicU64,
    next_read_id: AtomicU64,
    active_epoch: Mutex<ConfigurationEpoch>,
    accepted_epoch: Mutex<ConfigurationEpoch>,
    accepted_leader: Mutex<NodeId>,
    fault_manager: Arc<FaultManager>,
    storage: Mutex<Option<PathBuf>>,

    history: Mutex<BTreeMap<u64, Proposal<K, V>>>,
    committed: Mutex<BTreeMap<u64, Proposal<K, V>>>,
    requests: Mutex<HashMap<ClientRequestId, (CommittedOperation<K, V>, Vec<NodeId>)>>,
    commit_indices: Mutex<CommitIndexAllocator>,
    pending_proposals: Mutex<BTreeMap<u64, Proposal<K, V>>>,
    pending_commits: Mutex<BTreeMap<u64, Proposal<K, V>>>,
    resolved: Mutex<HashSet<u64>>,
    commit_acks: DashMap<u64, HashSet<NodeId>>,
    commit_expected: DashMap<u64, HashSet<NodeId>>,
    commit_notify: DashMap<u64, Arc<Notify>>,
    recovery_required: std::sync::atomic::AtomicBool,
    recovery_admitted: std::sync::atomic::AtomicBool,

    leader_pending: DashMap<u64, Proposal<K, V>>,
    leader_acks: DashMap<u64, HashSet<NodeId>>,
    leader_expected: DashMap<u64, HashSet<NodeId>>,
    leader_notify: DashMap<u64, Arc<Notify>>,
    read_acks: DashMap<u64, HashMap<NodeId, u64>>,
    read_expected: DashMap<u64, HashSet<NodeId>>,
    read_requirements: DashMap<u64, (ConfigurationEpoch, u64)>,
    read_notify: DashMap<u64, Arc<Notify>>,
    recovery_followers: DashMap<NodeId, ()>,
    recovery_notify: Arc<Notify>,
    recovery_state_received: std::sync::atomic::AtomicBool,
    recovery_sync_complete: std::sync::atomic::AtomicBool,
    recovery_snapshot_digest: Mutex<Option<u32>>,
    recovery_committed_prefix_digest: Mutex<Option<u32>>,
    recovery_frontiers: Mutex<Vec<RecoveryFrontier>>,
    recovery_quorum: Mutex<BTreeSet<NodeId>>,
    recovery_quorum_evidence: Mutex<BTreeMap<u64, BTreeSet<NodeId>>>,
    recovery_discoveries: Mutex<BTreeMap<NodeId, ZabRecoverySnapshot<K, V>>>,
    write_lock: AsyncMutex<()>,
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> Zab<K, V, L, B> {
    pub fn new(cfg: ZabConfig, cache: CacheHandle<Key<K>, Value<V>>) -> Arc<Self> {
        let node_id = cfg.node_id;
        Self::new_with_fault_manager(
            cfg,
            cache,
            Arc::new(FaultManager::new(node_id, ConfigurationEpoch::ZERO)),
        )
    }

    pub fn new_with_fault_manager(
        cfg: ZabConfig,
        cache: CacheHandle<Key<K>, Value<V>>,
        fault_manager: Arc<FaultManager>,
    ) -> Arc<Self> {
        let recovery_required = !fault_manager.is_serving();
        Arc::new(Self {
            cfg,
            cache,
            next_zxid: AtomicU64::new(1),
            next_read_id: AtomicU64::new(1),
            active_epoch: Mutex::new(fault_manager.active_epoch()),
            accepted_epoch: Mutex::new(fault_manager.active_epoch()),
            accepted_leader: Mutex::new(cfg.leader_id),
            fault_manager,
            storage: Mutex::new(None),
            history: Mutex::new(BTreeMap::new()),
            committed: Mutex::new(BTreeMap::new()),
            requests: Mutex::new(HashMap::new()),
            commit_indices: Mutex::new(CommitIndexAllocator::default()),
            pending_proposals: Mutex::new(BTreeMap::new()),
            pending_commits: Mutex::new(BTreeMap::new()),
            resolved: Mutex::new(HashSet::new()),
            commit_acks: DashMap::new(),
            commit_expected: DashMap::new(),
            commit_notify: DashMap::new(),
            recovery_required: std::sync::atomic::AtomicBool::new(recovery_required),
            recovery_admitted: std::sync::atomic::AtomicBool::new(false),
            leader_pending: DashMap::new(),
            leader_acks: DashMap::new(),
            leader_expected: DashMap::new(),
            leader_notify: DashMap::new(),
            read_acks: DashMap::new(),
            read_expected: DashMap::new(),
            read_requirements: DashMap::new(),
            read_notify: DashMap::new(),
            recovery_followers: DashMap::new(),
            recovery_notify: Arc::new(Notify::new()),
            recovery_state_received: std::sync::atomic::AtomicBool::new(false),
            recovery_sync_complete: std::sync::atomic::AtomicBool::new(false),
            recovery_snapshot_digest: Mutex::new(None),
            recovery_committed_prefix_digest: Mutex::new(None),
            recovery_frontiers: Mutex::new(Vec::new()),
            recovery_quorum: Mutex::new(BTreeSet::new()),
            recovery_quorum_evidence: Mutex::new(BTreeMap::new()),
            recovery_discoveries: Mutex::new(BTreeMap::new()),
            write_lock: AsyncMutex::new(()),
        })
    }

    pub fn open(
        cfg: ZabConfig,
        cache: CacheHandle<Key<K>, Value<V>>,
        path: impl AsRef<Path>,
    ) -> Result<Arc<Self>, ChaaparError> {
        Self::new(cfg, cache).with_storage(path)
    }

    pub fn open_with_fault_manager(
        cfg: ZabConfig,
        cache: CacheHandle<Key<K>, Value<V>>,
        fault_manager: Arc<FaultManager>,
        path: impl AsRef<Path>,
    ) -> Result<Arc<Self>, ChaaparError> {
        Self::new_with_fault_manager(cfg, cache, fault_manager).with_storage(path)
    }

    pub fn with_storage(
        self: Arc<Self>,
        path: impl AsRef<Path>,
    ) -> Result<Arc<Self>, ChaaparError> {
        *self.storage.lock() = Some(path.as_ref().to_path_buf());
        self.restore_state()?;
        Ok(self)
    }

    fn manager(&self) -> Arc<FaultManager> {
        self.fault_manager.clone()
    }

    fn service_token(&self, epoch: ConfigurationEpoch) -> Result<ServiceToken, ChaaparError> {
        self.manager()
            .acquire_service_token(epoch)
            .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))
    }

    fn revalidate(&self, token: ServiceToken) -> Result<(), ChaaparError> {
        self.manager()
            .revalidate(token)
            .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))
    }

    fn is_leader(&self) -> bool {
        self.cfg.node_id == self.cfg.leader_id
    }

    fn quorum_size(followers: usize) -> usize {
        (followers + 1) / 2 + 1
    }

    fn persistence_error(&self, outcome: PersistenceOutcome, message: String) -> ChaaparError {
        if outcome == PersistenceOutcome::Indeterminate {
            let _ = self
                .manager()
                .report_local_fault(LocalFault::Persistence(outcome));
        }
        ChaaparError::PersistenceOutcome { outcome, message }
    }

    fn snapshot(&self, active_epoch: ConfigurationEpoch) -> PersistedZabState<K, V> {
        PersistedZabState {
            next_zxid: self.next_zxid.load(Ordering::Acquire),
            active_epoch,
            accepted_epoch: *self.accepted_epoch.lock(),
            accepted_leader: *self.accepted_leader.lock(),
            history: self.history.lock().values().copied().collect(),
            committed: self.committed.lock().values().copied().collect(),
            requests: self
                .requests
                .lock()
                .iter()
                .map(|(request, (operation, replicas))| {
                    (*request, operation.clone(), replicas.clone())
                })
                .collect(),
            commit_indices: self.commit_indices.lock().clone(),
            resolved: self.resolved.lock().iter().copied().collect(),
        }
    }

    fn persist_snapshot(&self, epoch: ConfigurationEpoch) -> Result<(), ChaaparError> {
        persist_serialized(self.storage.lock().as_deref(), &self.snapshot(epoch))
            .map_err(|(outcome, message)| self.persistence_error(outcome, message))
    }

    fn restore_state(&self) -> Result<(), ChaaparError> {
        let Some(path) = self.storage.lock().clone() else {
            return Ok(());
        };
        let Some(state) = load_serialized::<PersistedZabState<K, V>>(&path).map_err(|message| {
            ChaaparError::PersistenceOutcome {
                outcome: PersistenceOutcome::NotWritten,
                message,
            }
        })?
        else {
            return Ok(());
        };
        if state.active_epoch != self.manager().active_epoch() {
            return Err(ChaaparError::ConsensusFailure(
                "zab persisted epoch is not active".into(),
            ));
        }
        if state.accepted_epoch > state.active_epoch {
            return Err(ChaaparError::ConsensusFailure(
                "zab persisted accepted epoch is newer than current epoch".into(),
            ));
        }
        self.manager()
            .require_recovery()
            .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
        self.recovery_required.store(true, Ordering::Release);
        self.next_zxid
            .store(state.next_zxid.max(1), Ordering::Release);
        *self.active_epoch.lock() = state.active_epoch;
        *self.accepted_epoch.lock() = state.accepted_epoch;
        *self.accepted_leader.lock() = state.accepted_leader;
        *self.history.lock() = state
            .history
            .into_iter()
            .map(|proposal| (proposal.zxid, proposal))
            .collect();
        *self.committed.lock() = state
            .committed
            .into_iter()
            .map(|proposal| (proposal.zxid, proposal))
            .collect();
        *self.requests.lock() = state
            .requests
            .into_iter()
            .map(|(request, operation, replicas)| (request, (operation, replicas)))
            .collect();
        *self.commit_indices.lock() = state.commit_indices;
        if self
            .commit_indices
            .lock()
            .targets(state.active_epoch)
            .is_empty()
        {
            for (operation, _) in self.requests.lock().values() {
                self.commit_indices.lock().observe(operation.commit_id());
            }
        }
        *self.resolved.lock() = state.resolved.into_iter().collect();
        self.recovery_sync_complete.store(false, Ordering::Release);
        self.apply_committed();
        Ok(())
    }

    fn apply_committed(&self) {
        let committed = self.committed.lock().clone();
        let mut zxid = 1;
        while let Some(proposal) = committed.get(&zxid) {
            self.cache.put(proposal.key, proposal.value);
            zxid = zxid.saturating_add(1);
        }
    }

    fn committed_index_for_key(&self, key: &Key<K>) -> u64 {
        self.requests
            .lock()
            .values()
            .filter(|(operation, _)| &operation.key == key)
            .map(|(operation, _)| operation.identity.recovery.sequence)
            .max()
            .unwrap_or(0)
    }

    fn allocate_commit_id(&self, epoch: ConfigurationEpoch, shard: u32) -> CommitId {
        self.commit_indices.lock().allocate(epoch, shard)
    }

    fn clear_waiter(&self, zxid: u64) {
        self.leader_pending.remove(&zxid);
        self.leader_acks.remove(&zxid);
        self.leader_expected.remove(&zxid);
        self.leader_notify.remove(&zxid);
    }

    fn clear_read(&self, read_id: u64) {
        self.read_acks.remove(&read_id);
        self.read_expected.remove(&read_id);
        self.read_requirements.remove(&read_id);
        self.read_notify.remove(&read_id);
    }

    fn active_followers(&self, ctx: &ReplicationContext<K, V>) -> Vec<NodeId> {
        let members = self.manager().members();
        let mut followers: Vec<_> = ctx
            .overlay
            .out_edges(ctx.node_id)
            .into_iter()
            .filter(|node| {
                *node != self.cfg.node_id
                    && (members.is_empty() || members.contains(node))
                    && self.manager().edge_allowed(ctx.node_id, *node)
                    && !self.recovery_followers.contains_key(node)
            })
            .collect();
        followers.sort_unstable();
        followers.dedup();
        followers
    }

    async fn commit_slot(
        &self,
        ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ChaaparError> {
        let token = self.service_token(ctx.epoch)?;
        if self.manager().active_epoch() != ctx.epoch || *self.active_epoch.lock() != ctx.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "zab: stale configuration epoch".into(),
            ));
        }
        if !self.is_leader() {
            return Err(ChaaparError::ConsensusFailure("zab: not leader".into()));
        }
        if self.recovery_required.load(Ordering::Acquire) {
            self.ensure_recovered(ctx, token).await?;
        }

        self.commit_slot_inner(ctx, request, key, value).await
    }

    async fn commit_slot_inner(
        &self,
        ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ChaaparError> {
        let token = self.service_token(ctx.epoch)?;
        let followers = self.active_followers(ctx);
        if let Some(expired) = followers
            .iter()
            .copied()
            .find(|follower| self.manager().lease_expired(*follower))
        {
            self.manager()
                .suspect(expired, chaapar_core::FaultObservation::HeartbeatTimeout);
            return Err(ChaaparError::ConsensusFailure(
                "zab: active follower lease is expired".into(),
            ));
        }
        let existing = self
            .history
            .lock()
            .values()
            .find(|proposal| {
                proposal.request == request && proposal.key == key && proposal.value == value
            })
            .copied();
        let zxid = existing
            .map(|proposal| proposal.zxid)
            .unwrap_or_else(|| self.next_zxid.fetch_add(1, Ordering::AcqRel));
        let proposal = existing.unwrap_or(Proposal {
            zxid,
            request,
            key,
            value,
        });
        self.leader_pending.insert(zxid, proposal);
        self.leader_acks
            .entry(zxid)
            .or_default()
            .insert(self.cfg.node_id);
        self.leader_expected
            .insert(zxid, followers.iter().copied().collect());
        let notify = Arc::new(Notify::new());
        self.leader_notify.insert(zxid, notify.clone());

        let previous = self.history.lock().clone();
        self.history.lock().insert(zxid, proposal);
        if let Err(error) = self.persist_snapshot(ctx.epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.history.lock() = previous;
            }
            self.clear_waiter(zxid);
            return Err(error);
        }

        for follower in followers.iter().copied() {
            if let Err(error) = self.revalidate(token) {
                self.clear_waiter(zxid);
                return Err(error);
            }
            if let Err(error) = ctx
                .transport
                .send(
                    follower,
                    versioned_consensus(
                        ctx.epoch,
                        ConsensusMessage::ZabProposeOrdered {
                            zxid,
                            request,
                            key,
                            value,
                            from: ctx.node_id,
                        },
                    ),
                )
                .await
            {
                self.manager().suspect(
                    follower,
                    chaapar_core::FaultObservation::transport_failure(error.to_string()),
                );
                self.clear_waiter(zxid);
                return Err(ChaaparError::Network(error.to_string()));
            }
        }

        let quorum = Self::quorum_size(followers.len());
        loop {
            if let Err(error) = self.revalidate(token) {
                self.clear_waiter(zxid);
                return Err(error);
            }
            let acknowledgements = self
                .leader_acks
                .get(&zxid)
                .map(|acks| acks.value().len())
                .unwrap_or(0);
            if acknowledgements >= quorum {
                break;
            }
            let manager = self.manager();
            let wait_for_fault = manager.wait_for_token_change(token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = notify.notified() => {}
                result = &mut wait_for_fault => {
                    let _ = result;
                    self.clear_waiter(zxid);
                    return Err(ChaaparError::ConsensusFailure("zab: service unavailable".into()));
                }
            }
        }

        let replicas = {
            let mut replicas = self
                .leader_acks
                .get(&zxid)
                .map(|acks| acks.iter().copied().collect::<Vec<_>>())
                .unwrap_or_default();
            replicas.sort_unstable();
            replicas.dedup();
            replicas
        };
        let allocator_before = self.commit_indices.lock().clone();
        let commit_id = self.allocate_commit_id(ctx.epoch, ctx.shard_for(&key));
        let operation = CommittedOperation {
            identity: OperationIdentity::new(
                ctx.epoch,
                ctx.shard_for(&key),
                request,
                RecoverySequence::new(self.cfg.node_id, commit_id.index),
            ),
            protocol_position: ProtocolPosition::Zab {
                epoch: ctx.epoch.0,
                zxid,
            },
            key,
            value,
        };
        let committed_before = self.committed.lock().clone();
        let requests_before = self.requests.lock().clone();
        self.committed.lock().insert(zxid, proposal);
        self.requests
            .lock()
            .insert(request, (operation.clone(), replicas.clone()));
        if let Err(error) = self.persist_snapshot(ctx.epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.committed.lock() = committed_before;
                *self.requests.lock() = requests_before;
                *self.commit_indices.lock() = allocator_before;
            }
            self.clear_waiter(zxid);
            return Err(error);
        }
        self.apply_committed();

        self.commit_acks
            .insert(zxid, HashSet::from([self.cfg.node_id]));
        self.commit_expected
            .insert(zxid, followers.iter().copied().collect());
        let commit_notify = Arc::new(Notify::new());
        self.commit_notify.insert(zxid, commit_notify.clone());

        for follower in followers {
            if let Err(error) = self.revalidate(token) {
                self.clear_waiter(zxid);
                return Err(error);
            }
            if let Err(error) = ctx
                .transport
                .send(
                    follower,
                    versioned_consensus(
                        ctx.epoch,
                        ConsensusMessage::ZabCommitOrdered {
                            zxid,
                            request,
                            key,
                            value,
                            from: ctx.node_id,
                        },
                    ),
                )
                .await
            {
                self.manager().suspect(
                    follower,
                    chaapar_core::FaultObservation::transport_failure(error.to_string()),
                );
                self.clear_waiter(zxid);
                return Err(ChaaparError::Network(error.to_string()));
            }
        }
        let quorum = Self::quorum_size(self.active_followers(ctx).len());
        let deadline = tokio::time::sleep(ZAB_READ_TIMEOUT);
        tokio::pin!(deadline);
        loop {
            if let Err(error) = self.revalidate(token) {
                self.clear_waiter(zxid);
                self.clear_commit_waiter(zxid);
                return Err(error);
            }
            let count = self
                .commit_acks
                .get(&zxid)
                .map(|acks| acks.value().len())
                .unwrap_or(0);
            if count >= quorum {
                break;
            }
            let manager = self.manager();
            let wait_for_fault = manager.wait_for_token_change(token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = commit_notify.notified() => {}
                _ = &mut deadline => {
                    self.clear_waiter(zxid);
                    self.clear_commit_waiter(zxid);
                    return Err(ChaaparError::Network("zab commit durability acknowledgement timed out".into()));
                }
                result = &mut wait_for_fault => {
                    self.clear_waiter(zxid);
                    self.clear_commit_waiter(zxid);
                    return Err(ChaaparError::ConsensusFailure(
                        result.err().map(|error| error.to_string()).unwrap_or_else(|| "zab: service unavailable".into())
                    ));
                }
            }
        }
        let replicas = {
            let mut replicas = self
                .commit_acks
                .get(&zxid)
                .map(|acks| acks.iter().copied().collect::<Vec<_>>())
                .unwrap_or_default();
            replicas.sort_unstable();
            replicas.dedup();
            replicas
        };
        if let Some((_, retained)) = self.requests.lock().get_mut(&request) {
            *retained = replicas.clone();
        }
        self.persist_snapshot(ctx.epoch)?;
        self.clear_waiter(zxid);
        self.clear_commit_waiter(zxid);
        let digest = operation.digest();
        let mut certificate = CommitCertificate::new(operation.identity, digest, replicas.clone());
        for replica in replicas {
            certificate.acknowledge(RetentionAck {
                identity: operation.identity,
                digest,
                replica,
            });
        }
        Ok(CommittedWrite {
            operation,
            certificate,
        })
    }

    fn first_missing_in(history: &BTreeMap<u64, Proposal<K, V>>) -> u64 {
        let upper = history
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
            .saturating_add(1);
        (1..=upper)
            .find(|zxid| !history.contains_key(zxid))
            .unwrap_or(upper)
    }

    fn first_missing_zxid(&self) -> u64 {
        Self::first_missing_in(&self.history.lock())
    }

    fn first_missing_committed_zxid(&self) -> u64 {
        Self::first_missing_in(&self.committed.lock())
    }

    fn expected_next_zxid(&self) -> u64 {
        self.first_missing_zxid()
    }

    fn state_transfer_entries(&self, last_zxid: u64) -> Vec<ZabStateEntry<K, V>> {
        let history = self.history.lock();
        let committed = self.committed.lock();
        let requests = self.requests.lock();
        history
            .range(last_zxid.saturating_add(1)..)
            .map(|(_, proposal)| ZabStateEntry {
                zxid: proposal.zxid,
                request: proposal.request,
                key: proposal.key,
                value: proposal.value,
                committed: committed.contains_key(&proposal.zxid),
                operation: committed
                    .contains_key(&proposal.zxid)
                    .then(|| {
                        requests
                            .get(&proposal.request)
                            .map(|(operation, _)| operation.clone())
                    })
                    .flatten(),
            })
            .collect()
    }

    fn install_state_transfer(
        &self,
        epoch: ConfigurationEpoch,
        from: NodeId,
        entries: Vec<ZabStateEntry<K, V>>,
    ) -> Result<(), ChaaparError> {
        let previous_history = self.history.lock().clone();
        let previous_committed = self.committed.lock().clone();
        let previous_requests = self.requests.lock().clone();
        let previous_indices = self.commit_indices.lock().clone();
        let expected = self.expected_next_zxid();
        let mut next = expected;
        for entry in entries {
            if entry.zxid > next {
                return Err(ChaaparError::ConsensusFailure(
                    "zab state transfer contains a history gap".into(),
                ));
            }
            let proposal = Proposal {
                zxid: entry.zxid,
                request: entry.request,
                key: entry.key,
                value: entry.value,
            };
            if self.history.lock().get(&entry.zxid).is_some_and(|current| {
                current.request != proposal.request
                    || current.key != proposal.key
                    || current.value != proposal.value
            }) {
                return Err(ChaaparError::ConsensusFailure(
                    "zab state transfer conflicts with history".into(),
                ));
            }
            if entry.committed {
                let Some(operation) = entry.operation else {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab committed state lacks operation evidence".into(),
                    ));
                };
                if operation.identity.epoch != epoch
                    || operation.identity.request != entry.request
                    || operation.key != entry.key
                    || operation.value != entry.value
                {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab state transfer contains invalid operation evidence".into(),
                    ));
                }
                self.committed.lock().insert(entry.zxid, proposal);
                let mut replicas = vec![self.cfg.node_id, from];
                replicas.sort_unstable();
                replicas.dedup();
                self.requests
                    .lock()
                    .insert(operation.identity.request, (operation.clone(), replicas));
                self.commit_indices.lock().observe(operation.commit_id());
            }
            self.history.lock().insert(entry.zxid, proposal);
            self.next_zxid
                .fetch_max(entry.zxid.saturating_add(1), Ordering::AcqRel);
            next = next.max(entry.zxid.saturating_add(1));
        }
        if let Err(error) = self.persist_snapshot(epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.history.lock() = previous_history;
                *self.committed.lock() = previous_committed;
                *self.requests.lock() = previous_requests;
                *self.commit_indices.lock() = previous_indices;
            }
            return Err(error);
        }
        self.apply_committed();
        self.recovery_state_received.store(true, Ordering::Release);
        self.recovery_notify.notify_waiters();
        Ok(())
    }

    fn recovery_quorum_size(&self, active_members: &BTreeSet<NodeId>) -> usize {
        if active_members.is_empty() {
            return 1;
        }
        Self::quorum_size(active_members.len().saturating_sub(1))
    }

    fn recovery_origins(&self, active_members: &BTreeSet<NodeId>) -> BTreeSet<NodeId> {
        if active_members.is_empty() {
            [self.cfg.node_id].into_iter().collect()
        } else {
            active_members.clone()
        }
    }

    fn local_recovery_frontiers(
        &self,
        epoch: ConfigurationEpoch,
        active_members: &BTreeSet<NodeId>,
    ) -> Vec<RecoveryFrontier> {
        let origins = self.recovery_origins(active_members);
        let mut frontiers = BTreeMap::new();
        for target in self.commit_indices.lock().targets(epoch) {
            frontiers
                .entry(target.shard)
                .or_insert_with(|| RecoveryFrontier::new(epoch, target.shard, origins.clone()));
        }
        for (operation, _) in self.requests.lock().values() {
            if operation.identity.epoch != epoch {
                continue;
            }
            frontiers
                .entry(operation.identity.shard)
                .or_insert_with(|| {
                    RecoveryFrontier::new(epoch, operation.identity.shard, origins.clone())
                })
                .observe(operation.identity.recovery);
        }
        frontiers.into_values().collect()
    }

    fn state_entry(&self, proposal: Proposal<K, V>, committed: bool) -> ZabStateEntry<K, V> {
        ZabStateEntry {
            zxid: proposal.zxid,
            request: proposal.request,
            key: proposal.key,
            value: proposal.value,
            committed,
            operation: committed
                .then(|| {
                    self.requests
                        .lock()
                        .get(&proposal.request)
                        .map(|(operation, _)| operation.clone())
                })
                .flatten(),
        }
    }

    fn recovery_snapshot(
        &self,
        epoch: ConfigurationEpoch,
        frontiers: Vec<RecoveryFrontier>,
    ) -> Result<ZabRecoverySnapshot<K, V>, ProtocolError> {
        let history = self.history.lock().clone();
        let committed = self.committed.lock().clone();
        let committed_max = committed.keys().next_back().copied().unwrap_or(0);
        if committed_max > 0 && (1..=committed_max).any(|zxid| !committed.contains_key(&zxid)) {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery snapshot has a missing committed zxid".into(),
            ));
        }
        let committed_prefix = (1..=committed_max)
            .map(|zxid| self.state_entry(committed[&zxid], true))
            .collect::<Vec<_>>();
        let proposed_entries = history
            .values()
            .copied()
            .map(|proposal| self.state_entry(proposal, committed.contains_key(&proposal.zxid)))
            .collect::<Vec<_>>();
        let snapshot = ZabRecoverySnapshot {
            current_epoch: epoch,
            accepted_epoch: (*self.accepted_epoch.lock()).min(epoch),
            leader: *self.accepted_leader.lock(),
            committed_prefix,
            proposed_entries,
            frontiers,
        };
        Self::validate_recovery_snapshot(&snapshot, epoch)?;
        Ok(snapshot)
    }

    fn validate_recovery_snapshot(
        snapshot: &ZabRecoverySnapshot<K, V>,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if snapshot.current_epoch != epoch || snapshot.accepted_epoch > snapshot.current_epoch {
            return Err(ProtocolError::EpochTransition {
                old: snapshot.current_epoch,
                new: epoch,
            });
        }
        for (index, entry) in snapshot.committed_prefix.iter().enumerate() {
            let expected = index as u64 + 1;
            if entry.zxid != expected || !entry.committed {
                return Err(ProtocolError::RecoveryPending(
                    "zab recovery snapshot committed prefix is not contiguous".into(),
                ));
            }
            let Some(operation) = entry.operation.as_ref() else {
                return Err(ProtocolError::RecoveryPending(
                    "zab recovery snapshot lacks committed operation evidence".into(),
                ));
            };
            if operation.identity.epoch != epoch
                || operation.identity.request != entry.request
                || operation.key != entry.key
                || operation.value != entry.value
                || !matches!(
                    operation.protocol_position,
                    ProtocolPosition::Zab {
                        epoch: operation_epoch,
                        zxid
                    } if operation_epoch == epoch.0 && zxid == entry.zxid
                )
            {
                return Err(ProtocolError::Message(
                    "zab recovery snapshot contains invalid operation evidence".into(),
                ));
            }
        }
        let mut proposed = BTreeSet::new();
        for entry in &snapshot.proposed_entries {
            if entry.zxid == 0 || !proposed.insert(entry.zxid) {
                return Err(ProtocolError::RecoveryPending(
                    "zab recovery snapshot contains duplicate proposal zxids".into(),
                ));
            }
            if entry.committed
                && !snapshot
                    .committed_prefix
                    .iter()
                    .any(|committed| committed.zxid == entry.zxid && committed == entry)
            {
                return Err(ProtocolError::RecoveryPending(
                    "zab recovery snapshot proposal conflicts with its committed prefix".into(),
                ));
            }
        }
        if let Some(last) = proposed.iter().next_back().copied() {
            if (1..=last).any(|zxid| !proposed.contains(&zxid)) {
                return Err(ProtocolError::RecoveryPending(
                    "zab recovery snapshot proposal history has a gap".into(),
                ));
            }
        }
        let mut shards = BTreeSet::new();
        if snapshot
            .frontiers
            .iter()
            .any(|frontier| frontier.epoch != epoch || !shards.insert(frontier.shard))
        {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery snapshot has invalid frontier metadata".into(),
            ));
        }
        Ok(())
    }

    fn committed_prefix_digest(entries: &[ZabStateEntry<K, V>]) -> u32 {
        bincode::serialize(entries)
            .map(|bytes| checksum(&bytes))
            .unwrap_or_default()
    }

    fn frontier_covers(actual: &RecoveryFrontier, required: &RecoveryFrontier) -> bool {
        actual.epoch == required.epoch
            && actual.shard == required.shard
            && required
                .contiguous_by_origin
                .iter()
                .all(|(origin, sequence)| actual.contiguous(*origin) >= *sequence)
            && required
                .known_holes
                .iter()
                .all(|sequence| !actual.known_holes.contains(sequence))
    }

    fn frontiers_from_committed(
        epoch: ConfigurationEpoch,
        committed: &[ZabStateEntry<K, V>],
        required: &[RecoveryFrontier],
        origins: &BTreeSet<NodeId>,
    ) -> Vec<RecoveryFrontier> {
        let mut frontiers: BTreeMap<u32, RecoveryFrontier> = required
            .iter()
            .filter(|frontier| frontier.epoch == epoch)
            .map(|frontier| {
                (
                    frontier.shard,
                    RecoveryFrontier::new(epoch, frontier.shard, origins.clone()),
                )
            })
            .collect();
        for entry in committed {
            if let Some(operation) = &entry.operation {
                frontiers
                    .entry(operation.identity.shard)
                    .or_insert_with(|| {
                        RecoveryFrontier::new(epoch, operation.identity.shard, origins.clone())
                    })
                    .observe(operation.identity.recovery);
            }
        }
        frontiers.into_values().collect()
    }

    fn choose_recovery_history(
        &self,
        epoch: ConfigurationEpoch,
        active_members: &BTreeSet<NodeId>,
        required: &[RecoveryFrontier],
    ) -> Result<ZabRecoverySnapshot<K, V>, ProtocolError> {
        let discoveries = self.recovery_discoveries.lock().clone();
        let quorum = self.recovery_quorum_size(active_members);
        if discoveries.len() < quorum {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery discovery lacks a quorum".into(),
            ));
        }
        for snapshot in discoveries.values() {
            Self::validate_recovery_snapshot(snapshot, epoch)?;
        }
        let mut committed_by_zxid: BTreeMap<u64, ZabStateEntry<K, V>> = BTreeMap::new();
        for snapshot in discoveries.values() {
            for entry in &snapshot.committed_prefix {
                if let Some(existing) = committed_by_zxid.get(&entry.zxid) {
                    if existing != entry {
                        return Err(ProtocolError::Message(
                            "zab recovery discovery contains conflicting committed history".into(),
                        ));
                    }
                } else {
                    committed_by_zxid.insert(entry.zxid, entry.clone());
                }
            }
        }
        let selected_source = discoveries
            .iter()
            .max_by_key(|(source, snapshot)| {
                (
                    snapshot.current_epoch,
                    snapshot.accepted_epoch,
                    snapshot.committed_prefix.len(),
                    snapshot.leader,
                    **source,
                )
            })
            .map(|(source, _)| *source)
            .ok_or_else(|| ProtocolError::RecoveryPending("zab discovery was empty".into()))?;
        let selected = discoveries
            .get(&selected_source)
            .cloned()
            .expect("selected ZAB discovery exists");
        let max_zxid = committed_by_zxid.keys().next_back().copied().unwrap_or(0);
        let mut committed_prefix = Vec::new();
        let mut evidence = BTreeMap::new();
        for zxid in 1..=max_zxid {
            let Some(entry) = committed_by_zxid.get(&zxid).cloned() else {
                return Err(ProtocolError::RecoveryPending(
                    "zab recovery discovery has a missing committed zxid".into(),
                ));
            };
            let supporters: BTreeSet<_> = discoveries
                .iter()
                .filter_map(|(source, snapshot)| {
                    snapshot
                        .committed_prefix
                        .iter()
                        .find(|candidate| candidate.zxid == zxid && *candidate == &entry)
                        .map(|_| *source)
                })
                .collect();
            if supporters.len() < quorum {
                break;
            }
            evidence.insert(zxid, supporters);
            committed_prefix.push(entry);
        }
        let origins = self.recovery_origins(active_members);
        let frontiers =
            Self::frontiers_from_committed(epoch, &committed_prefix, required, &origins);
        if required.iter().any(|target| {
            frontiers
                .iter()
                .find(|actual| actual.shard == target.shard)
                .is_none_or(|actual| !Self::frontier_covers(actual, target))
        }) {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery frontiers are not covered by the committed prefix".into(),
            ));
        }
        let quorum_ids = discoveries.keys().copied().collect();
        let snapshot = ZabRecoverySnapshot {
            current_epoch: selected.current_epoch,
            accepted_epoch: selected.accepted_epoch,
            leader: selected.leader,
            committed_prefix,
            proposed_entries: selected.proposed_entries,
            frontiers,
        };
        Self::validate_recovery_snapshot(&snapshot, epoch)?;
        *self.recovery_quorum.lock() = quorum_ids;
        *self.recovery_quorum_evidence.lock() = evidence;
        Ok(snapshot)
    }

    fn install_recovery_snapshot(
        &self,
        epoch: ConfigurationEpoch,
        snapshot: &ZabRecoverySnapshot<K, V>,
    ) -> Result<(), ProtocolError> {
        Self::validate_recovery_snapshot(snapshot, epoch)?;
        let previous_history = self.history.lock().clone();
        let previous_committed = self.committed.lock().clone();
        let previous_requests = self.requests.lock().clone();
        let previous_indices = self.commit_indices.lock().clone();
        let previous_epoch = *self.active_epoch.lock();
        let previous_accepted_epoch = *self.accepted_epoch.lock();
        let previous_leader = *self.accepted_leader.lock();
        let history: BTreeMap<_, _> = snapshot
            .committed_prefix
            .iter()
            .map(|entry| {
                (
                    entry.zxid,
                    Proposal {
                        zxid: entry.zxid,
                        request: entry.request,
                        key: entry.key,
                        value: entry.value,
                    },
                )
            })
            .collect();
        let mut requests = HashMap::new();
        for entry in &snapshot.committed_prefix {
            let operation = entry
                .operation
                .clone()
                .ok_or_else(|| ProtocolError::RecoveryPending("missing ZAB operation".into()))?;
            requests.insert(
                operation.identity.request,
                (
                    operation,
                    self.recovery_quorum.lock().iter().copied().collect(),
                ),
            );
        }
        *self.history.lock() = history.clone();
        *self.committed.lock() = history;
        *self.requests.lock() = requests;
        *self.active_epoch.lock() = snapshot.current_epoch;
        *self.accepted_epoch.lock() = snapshot.accepted_epoch;
        *self.accepted_leader.lock() = snapshot.leader;
        self.next_zxid.store(
            snapshot
                .committed_prefix
                .last()
                .map(|entry| entry.zxid.saturating_add(1))
                .unwrap_or(1),
            Ordering::Release,
        );
        for entry in &snapshot.committed_prefix {
            if let Some(operation) = &entry.operation {
                self.commit_indices.lock().observe(operation.commit_id());
            }
        }
        if let Err(error) = self.persist_snapshot(epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.history.lock() = previous_history;
                *self.committed.lock() = previous_committed;
                *self.requests.lock() = previous_requests;
                *self.commit_indices.lock() = previous_indices;
                *self.active_epoch.lock() = previous_epoch;
                *self.accepted_epoch.lock() = previous_accepted_epoch;
                *self.accepted_leader.lock() = previous_leader;
            }
            return Err(error.into());
        }
        *self.recovery_frontiers.lock() = snapshot.frontiers.clone();
        *self.recovery_snapshot_digest.lock() = bincode::serialize(snapshot)
            .ok()
            .map(|bytes| checksum(&bytes));
        *self.recovery_committed_prefix_digest.lock() =
            Some(Self::committed_prefix_digest(&snapshot.committed_prefix));
        self.resolved.lock().clear();
        self.apply_committed();
        self.recovery_sync_complete.store(true, Ordering::Release);
        self.recovery_state_received.store(true, Ordering::Release);
        self.recovery_notify.notify_waiters();
        Ok(())
    }

    fn recovery_protocol_message(
        token: RecoveryToken,
        target: NodeId,
        grant: chaapar_core::RecoverySourceGrant,
        message: ZabRecoveryMessage<K, V>,
    ) -> Result<chaapar_core::Message<K, V>, ChaaparError> {
        Ok(chaapar_core::Message::VersionedRecovery(
            chaapar_core::RecoveryEnvelope {
                target,
                epoch: token.epoch,
                token,
                grant,
                message: RecoveryMessage::Protocol {
                    session_id: token.session_id,
                    target_epoch: token.epoch,
                    recovery_only: true,
                    payload: bincode::serialize(&message)
                        .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?,
                },
            },
        ))
    }

    fn validate_recovery_certificate(
        &self,
        token: RecoveryToken,
        last_zxid: u64,
        certificate: &ZabRecoveryCertificate,
    ) -> Result<(), ProtocolError> {
        if certificate.session_id != token.session_id {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery completion has a stale session".into(),
            ));
        }
        let members = self.manager().members();
        let quorum = self.recovery_quorum_size(&members);
        if certificate.quorum_ids.len() < quorum
            || certificate
                .quorum_ids
                .iter()
                .any(|member| !members.is_empty() && !members.contains(member))
            || certificate.snapshot_digest == 0 && last_zxid > 0
            || certificate.committed_prefix_digest == 0 && last_zxid > 0
        {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery completion lacks quorum proof".into(),
            ));
        }
        if certificate.frontiers.iter().any(|frontier| {
            frontier.epoch != token.epoch
                || certificate
                    .frontiers
                    .iter()
                    .filter(|candidate| candidate.shard == frontier.shard)
                    .count()
                    != 1
        }) {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery completion has invalid frontiers".into(),
            ));
        }
        for zxid in 1..=last_zxid {
            let Some(supporters) = certificate.per_zxid_quorum.get(&zxid) else {
                return Err(ProtocolError::RecoveryPending(
                    "zab recovery completion is missing zxid evidence".into(),
                ));
            };
            if supporters.len() < quorum || !supporters.is_subset(&certificate.quorum_ids) {
                return Err(ProtocolError::RecoveryPending(
                    "zab recovery completion has insufficient zxid evidence".into(),
                ));
            }
        }
        if certificate
            .per_zxid_quorum
            .keys()
            .any(|zxid| *zxid > last_zxid)
        {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery completion contains a stale zxid".into(),
            ));
        }
        let committed = self.committed.lock();
        if last_zxid > 0 {
            let entries: Vec<_> = (1..=last_zxid)
                .filter_map(|zxid| committed.get(&zxid).copied())
                .map(|proposal| self.state_entry(proposal, true))
                .collect();
            if entries.len() as u64 != last_zxid
                || Self::committed_prefix_digest(&entries) != certificate.committed_prefix_digest
            {
                return Err(ProtocolError::RecoveryPending(
                    "zab recovery completion digest does not match the committed prefix".into(),
                ));
            }
        }
        Ok(())
    }

    async fn on_recovery_message_with_token(
        &self,
        source: NodeId,
        token: RecoveryToken,
        message: RecoveryMessage,
    ) -> Result<Vec<RecoveryMessage>, ChaaparError> {
        if self.manager().is_serving() {
            if token.epoch != self.manager().active_epoch() {
                return Err(ChaaparError::ConsensusFailure(
                    "zab recovery message has a stale epoch".into(),
                ));
            }
        } else {
            self.manager()
                .revalidate_recovery(token)
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
        }
        let RecoveryMessage::Protocol {
            session_id,
            target_epoch,
            recovery_only,
            payload,
        } = message
        else {
            return Err(ChaaparError::ConsensusFailure(
                "zab: unsupported recovery message".into(),
            ));
        };
        if !recovery_only || session_id != token.session_id || target_epoch != token.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "zab: invalid recovery envelope".into(),
            ));
        }
        if let Ok(message) = bincode::deserialize::<ZabRecoveryMessage<K, V>>(&payload) {
            let replies = match message {
                ZabRecoveryMessage::Discover { from } => {
                    if from != source || !self.valid_active_follower(from) {
                        return Ok(Vec::new());
                    }
                    let members = self.manager().active_members();
                    let snapshot = self
                        .recovery_snapshot(
                            token.epoch,
                            self.local_recovery_frontiers(token.epoch, &members),
                        )
                        .map_err(ChaaparError::from)?;
                    vec![ZabRecoveryMessage::Discovery(ZabRecoveryDiscovery {
                        source: self.cfg.node_id,
                        snapshot,
                    })]
                }
                ZabRecoveryMessage::Discovery(discovery) => {
                    if self.is_leader() && self.manager().is_serving() {
                        return Ok(Vec::new());
                    }
                    if discovery.source != source || !self.valid_active_follower(source) {
                        return Ok(Vec::new());
                    }
                    Self::validate_recovery_snapshot(&discovery.snapshot, token.epoch)
                        .map_err(ChaaparError::from)?;
                    self.recovery_discoveries
                        .lock()
                        .insert(discovery.source, discovery.snapshot);
                    self.recovery_notify.notify_waiters();
                    Vec::new()
                }
                ZabRecoveryMessage::Complete {
                    from,
                    last_zxid,
                    certificate,
                } => {
                    if from != source || !self.valid_active_follower(source) {
                        return Ok(Vec::new());
                    }
                    self.validate_recovery_certificate(token, last_zxid, &certificate)
                        .map_err(ChaaparError::from)?;
                    let current = self.history.lock().keys().next_back().copied().unwrap_or(0);
                    if current != last_zxid
                        || (1..=last_zxid).any(|zxid| !self.history.lock().contains_key(&zxid))
                    {
                        return Err(ChaaparError::ConsensusFailure(
                            "zab recovery completion advertises a missing zxid".into(),
                        ));
                    }
                    vec![ZabRecoveryMessage::CompleteAck {
                        from: self.cfg.node_id,
                    }]
                }
                ZabRecoveryMessage::CompleteAck { from } => {
                    if from != source || !self.valid_active_follower(source) {
                        return Ok(Vec::new());
                    }
                    self.recovery_quorum.lock().insert(source);
                    self.recovery_notify.notify_waiters();
                    Vec::new()
                }
            };
            return replies
                .into_iter()
                .map(|message| {
                    Ok(RecoveryMessage::Protocol {
                        session_id: token.session_id,
                        target_epoch: token.epoch,
                        recovery_only: true,
                        payload: bincode::serialize(&message)
                            .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?,
                    })
                })
                .collect();
        }
        let consensus: ConsensusMessage<K, V> = bincode::deserialize(&payload)
            .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
        validate_authenticated_source(Some(&self.manager()), source, &consensus)?;
        let replies = match consensus {
            ConsensusMessage::ZabDiscover { last_zxid, from } => {
                if from != source || !self.valid_active_follower(from) {
                    Vec::new()
                } else {
                    vec![ConsensusMessage::ZabStateTransfer {
                        entries: self.state_transfer_entries(last_zxid),
                        from: self.cfg.node_id,
                    }]
                }
            }
            ConsensusMessage::ZabStateTransfer { entries, from } => {
                if from != source || !self.valid_active_follower(from) {
                    Vec::new()
                } else {
                    let committed_max = entries
                        .iter()
                        .filter(|entry| entry.committed)
                        .map(|entry| entry.zxid)
                        .max()
                        .unwrap_or(0);
                    let committed_prefix: Vec<_> = (1..=committed_max)
                        .map(|zxid| {
                            entries
                                .iter()
                                .find(|entry| entry.zxid == zxid && entry.committed)
                                .cloned()
                                .ok_or_else(|| {
                                    ProtocolError::RecoveryPending(
                                        "zab recovery state transfer has a missing zxid".into(),
                                    )
                                })
                        })
                        .collect::<Result<_, _>>()?;
                    let active_members = self.manager().active_members();
                    let snapshot = ZabRecoverySnapshot {
                        current_epoch: token.epoch,
                        accepted_epoch: token.epoch,
                        leader: self.cfg.leader_id,
                        committed_prefix: committed_prefix.clone(),
                        proposed_entries: entries,
                        frontiers: Self::frontiers_from_committed(
                            token.epoch,
                            &committed_prefix,
                            &[],
                            &self.recovery_origins(&active_members),
                        ),
                    };
                    Self::validate_recovery_snapshot(&snapshot, token.epoch)
                        .map_err(ChaaparError::from)?;
                    self.recovery_discoveries.lock().insert(from, snapshot);
                    self.recovery_notify.notify_waiters();
                    Vec::new()
                }
            }
            ConsensusMessage::ZabRecoveryComplete { last_zxid, from } => {
                if from != source || !self.valid_active_follower(from) {
                    Vec::new()
                } else if self.recovery_required.load(Ordering::Acquire)
                    || !self.recovery_sync_complete.load(Ordering::Acquire)
                    || self.first_missing_zxid() <= last_zxid
                    || self.history.lock().keys().next_back().copied().unwrap_or(0) != last_zxid
                {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab recovery completion is not proof-gated".into(),
                    ));
                } else {
                    Vec::new()
                }
            }
            _ => Vec::new(),
        };
        replies
            .into_iter()
            .map(|message| {
                Ok(RecoveryMessage::Protocol {
                    session_id: token.session_id,
                    target_epoch: token.epoch,
                    recovery_only: true,
                    payload: bincode::serialize(&message)
                        .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?,
                })
            })
            .collect()
    }

    fn validate_sender(&self, from: NodeId) -> bool {
        from == self.cfg.leader_id
            && (self.manager().members().is_empty() || self.manager().members().contains(&from))
    }

    fn valid_active_follower(&self, from: NodeId) -> bool {
        from != self.cfg.node_id
            && (self.manager().members().is_empty() || self.manager().members().contains(&from))
            && !self.manager().lease_expired(from)
    }

    fn buffer_pending_commit(&self, proposal: Proposal<K, V>) -> Result<(), ChaaparError> {
        let mut pending = self.pending_commits.lock();
        if let Some(existing) = pending.get(&proposal.zxid) {
            if existing.request != proposal.request
                || existing.key != proposal.key
                || existing.value != proposal.value
            {
                return Err(ChaaparError::ConsensusFailure(
                    "zab: conflicting buffered commit".into(),
                ));
            }
            return Ok(());
        }
        pending.insert(proposal.zxid, proposal);
        Ok(())
    }

    fn buffer_pending_proposal(&self, proposal: Proposal<K, V>) -> Result<(), ChaaparError> {
        let mut pending = self.pending_proposals.lock();
        if let Some(existing) = pending.get(&proposal.zxid) {
            if existing.request != proposal.request
                || existing.key != proposal.key
                || existing.value != proposal.value
            {
                return Err(ChaaparError::ConsensusFailure(
                    "zab: conflicting buffered proposal".into(),
                ));
            }
            return Ok(());
        }
        pending.insert(proposal.zxid, proposal);
        Ok(())
    }

    fn commit_predecessors_complete(&self, zxid: u64) -> bool {
        (1..zxid).all(|prefix| self.committed.lock().contains_key(&prefix))
    }

    fn drain_pending_proposals(
        &self,
        epoch: ConfigurationEpoch,
    ) -> Result<Vec<Proposal<K, V>>, ChaaparError> {
        let mut drained = Vec::new();
        loop {
            let expected = self.expected_next_zxid();
            let Some(proposal) = self.pending_proposals.lock().remove(&expected) else {
                break;
            };
            let previous = self.history.lock().clone();
            self.history.lock().insert(proposal.zxid, proposal);
            if let Err(error) = self.persist_snapshot(epoch) {
                if matches!(
                    error,
                    ChaaparError::PersistenceOutcome {
                        outcome: PersistenceOutcome::NotWritten,
                        ..
                    }
                ) {
                    *self.history.lock() = previous;
                }
                self.pending_proposals
                    .lock()
                    .insert(proposal.zxid, proposal);
                return Err(error);
            }
            self.next_zxid
                .fetch_max(proposal.zxid.saturating_add(1), Ordering::AcqRel);
            drained.push(proposal);
        }
        Ok(drained)
    }

    fn drain_pending_commits(
        &self,
        epoch: ConfigurationEpoch,
    ) -> Result<Vec<Proposal<K, V>>, ChaaparError> {
        let slots: Vec<_> = self.pending_commits.lock().keys().copied().collect();
        let mut drained = Vec::new();
        for zxid in slots {
            if !self.commit_predecessors_complete(zxid) {
                break;
            }
            let Some(proposal) = self.pending_commits.lock().remove(&zxid) else {
                continue;
            };
            if !self.history.lock().contains_key(&zxid) {
                self.pending_commits.lock().insert(zxid, proposal);
                break;
            }
            if let Err(error) = self.apply_follower_commit(proposal, epoch) {
                self.pending_commits.lock().insert(zxid, proposal);
                return Err(error);
            }
            drained.push(proposal);
        }
        Ok(drained)
    }

    fn apply_follower_commit(
        &self,
        proposal: Proposal<K, V>,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ChaaparError> {
        if let Some(existing) = self.history.lock().get(&proposal.zxid).copied() {
            if existing.request != proposal.request
                || existing.key != proposal.key
                || existing.value != proposal.value
            {
                return Err(ChaaparError::ConsensusFailure(
                    "zab: commit conflicts with persisted proposal".into(),
                ));
            }
        } else {
            self.buffer_pending_commit(proposal)?;
            return Ok(());
        }
        if let Some(existing) = self.committed.lock().get(&proposal.zxid).copied() {
            if existing.request != proposal.request
                || existing.key != proposal.key
                || existing.value != proposal.value
            {
                return Err(ChaaparError::ConsensusFailure(
                    "zab: conflicting committed proposal".into(),
                ));
            }
            return Ok(());
        }
        let previous = self.committed.lock().clone();
        self.committed.lock().insert(proposal.zxid, proposal);
        if let Err(error) = self.persist_snapshot(epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.committed.lock() = previous;
            }
            return Err(error);
        }
        self.apply_committed();
        Ok(())
    }

    fn clear_commit_waiter(&self, zxid: u64) {
        self.commit_acks.remove(&zxid);
        self.commit_expected.remove(&zxid);
        self.commit_notify.remove(&zxid);
    }

    async fn fresh_read(
        &self,
        ctx: &ReplicationContext<K, V>,
        key: Key<K>,
    ) -> Result<ReadFence, ProtocolError> {
        let token = self.service_token(ctx.epoch).map_err(ProtocolError::from)?;
        self.ensure_recovered(ctx, token).await?;
        if !self.is_leader() || *self.active_epoch.lock() != ctx.epoch {
            return Err(ProtocolError::Message(
                "zab read requires the active leader".into(),
            ));
        }
        let followers = self.active_followers(ctx);
        let quorum = Self::quorum_size(followers.len());
        let required_zxid = self
            .committed
            .lock()
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0);
        let read_id = self.next_read_id.fetch_add(1, Ordering::AcqRel);
        let notify = Arc::new(Notify::new());
        self.read_notify.insert(read_id, notify.clone());
        let mut acknowledgements = HashMap::new();
        acknowledgements.insert(self.cfg.node_id, required_zxid);
        self.read_acks.insert(read_id, acknowledgements);
        self.read_expected
            .insert(read_id, followers.iter().copied().collect());
        self.read_requirements
            .insert(read_id, (ctx.epoch, required_zxid));

        for follower in followers.iter().copied() {
            if let Err(error) = self.revalidate(token) {
                self.clear_read(read_id);
                return Err(ProtocolError::from(error));
            }
            if self.manager().lease_expired(follower) {
                self.manager()
                    .suspect(follower, chaapar_core::FaultObservation::HeartbeatTimeout);
                self.clear_read(read_id);
                return Err(ProtocolError::Message(
                    "zab fresh-quorum peer lease is expired".into(),
                ));
            }
            if let Err(error) = ctx
                .transport
                .send(
                    follower,
                    versioned_consensus(
                        ctx.epoch,
                        ConsensusMessage::ZabRead {
                            read_id,
                            zxid: required_zxid,
                            from: ctx.node_id,
                        },
                    ),
                )
                .await
            {
                self.manager().suspect(
                    follower,
                    chaapar_core::FaultObservation::transport_failure(error.to_string()),
                );
                self.clear_read(read_id);
                return Err(ProtocolError::Message(error.to_string()));
            }
        }
        let deadline = tokio::time::sleep(ZAB_READ_TIMEOUT);
        tokio::pin!(deadline);
        loop {
            if let Err(error) = self.revalidate(token) {
                self.clear_read(read_id);
                return Err(ProtocolError::from(error));
            }
            let count = self
                .read_acks
                .get(&read_id)
                .map(|acks| acks.len())
                .unwrap_or(0);
            if count >= quorum {
                break;
            }
            tokio::select! {
                _ = notify.notified() => {}
                _ = &mut deadline => {
                    for follower in followers.iter().copied() {
                        self.manager()
                            .suspect(follower, chaapar_core::FaultObservation::HeartbeatTimeout);
                    }
                    self.clear_read(read_id);
                    return Err(ProtocolError::Message("zab fresh-quorum read timed out".into()));
                }
            }
        }
        self.clear_read(read_id);
        self.revalidate(token).map_err(ProtocolError::from)?;
        Ok(ReadFence::at_least(CommitId::new(
            ctx.epoch,
            ctx.shard_for(&key),
            self.committed_index_for_key(&key),
        )))
    }

    async fn ensure_recovered(
        &self,
        ctx: &ReplicationContext<K, V>,
        _token: ServiceToken,
    ) -> Result<(), ProtocolError> {
        if !self.recovery_required.load(Ordering::Acquire) {
            return Ok(());
        }
        self.recover(ctx).await
    }
}

#[async_trait]
impl<const K: usize, const V: usize, const L: usize, const B: usize> ReplicationEngine<K, V, L, B>
    for Zab<K, V, L, B>
{
    fn fault_manager(&self) -> Option<Arc<FaultManager>> {
        Some(self.fault_manager.clone())
    }

    async fn on_authenticated_message(
        &self,
        source: NodeId,
        message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        let manager = self.manager();
        validate_authenticated_source(Some(&manager), source, &message)?;
        if !manager.is_serving() && matches!(&message, ConsensusMessage::ZabRecoveryComplete { .. })
        {
            return Err(ChaaparError::ConsensusFailure(
                "recovery completion requires FaultManager Serving admission".into(),
            ));
        }
        if !manager.edge_allowed(source, self.cfg.node_id) {
            return Err(ChaaparError::SenderRejected(format!(
                "ZAB sender {source} is not an active edge"
            )));
        }
        let token = self.service_token(manager.active_epoch())?;
        self.on_message_with_token(message, token).await
    }

    async fn on_authenticated_message_with_token(
        &self,
        source: NodeId,
        epoch: ConfigurationEpoch,
        token: ServiceToken,
        message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        if token.epoch != epoch {
            return Err(ChaaparError::ConsensusFailure(
                "authenticated envelope epoch does not match its service token".into(),
            ));
        }
        self.revalidate(token)?;
        let manager = self.manager();
        validate_authenticated_source(Some(&manager), source, &message)?;
        if !manager.is_serving() && matches!(&message, ConsensusMessage::ZabRecoveryComplete { .. })
        {
            return Err(ChaaparError::ConsensusFailure(
                "recovery completion requires FaultManager Serving admission".into(),
            ));
        }
        if !manager.edge_allowed(source, self.cfg.node_id) {
            return Err(ChaaparError::SenderRejected(format!(
                "ZAB sender {source} is not an active edge"
            )));
        }
        self.on_message_with_token(message, token).await
    }

    async fn on_authenticated_recovery_message_with_token(
        &self,
        source: NodeId,
        epoch: ConfigurationEpoch,
        token: RecoveryToken,
        message: RecoveryMessage,
    ) -> Result<Vec<RecoveryMessage>, ChaaparError> {
        if epoch != token.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "zab recovery envelope epoch does not match its token".into(),
            ));
        }
        let manager = self.manager();
        if !manager.is_serving() {
            manager
                .revalidate_recovery(token)
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
        }
        if source == self.cfg.node_id
            || (!manager.members().is_empty() && !manager.members().contains(&source))
            || manager.lease_expired(source)
        {
            return Err(ChaaparError::SenderRejected(format!(
                "ZAB recovery sender {source} is not an active member"
            )));
        }
        self.on_recovery_message_with_token(source, token, message)
            .await
    }

    fn set_log_manager(&self, _log: Option<Arc<LogManager<K, V>>>) {}

    fn requires_background_loop(&self) -> bool {
        true
    }

    async fn on_message(
        &self,
        message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        let token = self.service_token(self.manager().active_epoch())?;
        self.on_message_with_token(message, token).await
    }

    async fn on_message_with_token(
        &self,
        message: ConsensusMessage<K, V>,
        token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.revalidate(token)?;
        match message {
            ConsensusMessage::ZabDiscover { last_zxid, from } => {
                if self.is_leader() {
                    if !self.valid_active_follower(from) {
                        return Ok(Vec::new());
                    }
                    let read_ids: Vec<_> = self
                        .read_expected
                        .iter_mut()
                        .filter_map(|mut entry| {
                            entry.value_mut().remove(&from).then_some(*entry.key())
                        })
                        .collect();
                    for read_id in read_ids {
                        if let Some(notify) = self
                            .read_notify
                            .get(&read_id)
                            .map(|notify| Arc::clone(notify.value()))
                        {
                            notify.notify_waiters();
                        }
                    }
                } else if !self.validate_sender(from) {
                    return Ok(Vec::new());
                }
                Ok(vec![ConsensusMessage::ZabStateTransfer {
                    entries: self.state_transfer_entries(last_zxid),
                    from: self.cfg.node_id,
                }])
            }
            ConsensusMessage::ZabRecoveryComplete { last_zxid, from } => {
                if !self.manager().is_serving() {
                    return Err(ChaaparError::ConsensusFailure(
                        "recovery completion requires FaultManager Serving admission".into(),
                    ));
                }
                if self.is_leader() {
                    if self.valid_active_follower(from) {
                        self.recovery_followers.remove(&from);
                        self.recovery_notify.notify_waiters();
                    }
                    return Ok(Vec::new());
                }
                if !self.validate_sender(from) {
                    return Ok(Vec::new());
                }
                if self.recovery_required.load(Ordering::Acquire) {
                    return Err(ChaaparError::ConsensusFailure(
                        "recovery completion arrived before protocol recovery".into(),
                    ));
                }
                let current = self.history.lock().keys().next_back().copied().unwrap_or(0);
                if last_zxid < current
                    || (1..=last_zxid).any(|zxid| !self.history.lock().contains_key(&zxid))
                {
                    return Ok(Vec::new());
                }
                if last_zxid > current {
                    return Ok(vec![ConsensusMessage::ZabDiscover {
                        last_zxid: self.first_missing_zxid().saturating_sub(1),
                        from: self.cfg.node_id,
                    }]);
                }
                Ok(Vec::new())
            }
            ConsensusMessage::ZabStateTransfer { entries, from } => {
                if self.is_leader() {
                    if !self.valid_active_follower(from) {
                        return Ok(Vec::new());
                    }
                    self.install_state_transfer(token.epoch, from, entries)?;
                    self.recovery_followers.remove(&from);
                    self.recovery_notify.notify_waiters();
                } else {
                    if !self.validate_sender(from) {
                        return Ok(Vec::new());
                    }
                    if self.recovery_admitted.load(Ordering::Acquire) {
                        return Err(ChaaparError::ConsensusFailure(
                            "zab synchronization arrived after admission".into(),
                        ));
                    }
                    self.install_state_transfer(token.epoch, from, entries)?;
                }
                Ok(Vec::new())
            }
            ConsensusMessage::ZabResolve {
                zxid,
                request,
                key,
                value,
                committed,
                from,
            } => {
                if self.is_leader() || !self.validate_sender(from) {
                    return Ok(Vec::new());
                }
                if self.recovery_admitted.load(Ordering::Acquire) {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab resolution arrived after admission".into(),
                    ));
                }
                let proposal = Proposal {
                    zxid,
                    request,
                    key,
                    value,
                };
                if let Some(existing) = self.history.lock().get(&zxid).copied() {
                    if existing.request != request || existing.key != key || existing.value != value
                    {
                        return Err(ChaaparError::ConsensusFailure(
                            "zab: conflicting resolution".into(),
                        ));
                    }
                }
                if !committed && self.committed.lock().contains_key(&zxid) {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab: committed proposal cannot be resolved as uncommitted".into(),
                    ));
                }
                if committed {
                    self.history.lock().insert(zxid, proposal);
                    self.apply_follower_commit(proposal, token.epoch)?;
                } else if self.committed.lock().contains_key(&zxid) {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab: committed proposal cannot be discarded".into(),
                    ));
                } else {
                    self.history.lock().remove(&zxid);
                }
                self.resolved.lock().insert(zxid);
                self.next_zxid
                    .fetch_max(zxid.saturating_add(1), Ordering::AcqRel);
                self.persist_snapshot(token.epoch)?;
                Ok(Vec::new())
            }
            ConsensusMessage::ZabSyncState {
                epoch,
                zxid,
                request,
                key,
                value,
                committed,
                from,
            } => {
                if self.is_leader() || !self.validate_sender(from) {
                    return Ok(Vec::new());
                }
                if self.recovery_admitted.load(Ordering::Acquire) {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab synchronization arrived after admission".into(),
                    ));
                }
                if epoch != token.epoch {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab synchronization epoch is stale".into(),
                    ));
                }
                let expected = self.expected_next_zxid();
                if zxid > expected {
                    return Ok(vec![ConsensusMessage::ZabDiscover {
                        last_zxid: expected.saturating_sub(1),
                        from: self.cfg.node_id,
                    }]);
                }
                if zxid < expected && !self.history.lock().contains_key(&zxid) {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab: synchronized history has a gap".into(),
                    ));
                }
                let history_before = self.history.lock().clone();
                let committed_before = self.committed.lock().clone();
                let proposal = Proposal {
                    zxid,
                    request,
                    key,
                    value,
                };
                if !committed && self.committed.lock().contains_key(&zxid) {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab: synchronized committed status conflicts".into(),
                    ));
                }
                let existing = self.history.lock().get(&zxid).copied();
                if let Some(existing) = existing {
                    if existing.request != request || existing.key != key || existing.value != value
                    {
                        return Err(ChaaparError::ConsensusFailure(
                            "zab: conflicting synchronized history".into(),
                        ));
                    }
                } else {
                    self.history.lock().insert(zxid, proposal);
                }
                if committed {
                    self.committed.lock().insert(zxid, proposal);
                }
                self.resolved.lock().insert(zxid);
                self.next_zxid
                    .fetch_max(zxid.saturating_add(1), Ordering::AcqRel);
                if let Err(error) = self.persist_snapshot(token.epoch) {
                    if matches!(
                        error,
                        ChaaparError::PersistenceOutcome {
                            outcome: PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        *self.history.lock() = history_before;
                        *self.committed.lock() = committed_before;
                    }
                    return Err(error);
                }
                self.apply_committed();
                Ok(Vec::new())
            }
            ConsensusMessage::ZabSync {
                zxid,
                request_id,
                key,
                value,
                from,
                ..
            } => {
                if self.is_leader() || !self.validate_sender(from) {
                    return Ok(Vec::new());
                }
                if self.recovery_admitted.load(Ordering::Acquire) {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab synchronization arrived after admission".into(),
                    ));
                }
                let expected = self.expected_next_zxid();
                if zxid > expected {
                    return Ok(vec![ConsensusMessage::ZabDiscover {
                        last_zxid: expected.saturating_sub(1),
                        from: self.cfg.node_id,
                    }]);
                }
                if zxid < expected && !self.history.lock().contains_key(&zxid) {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab: synchronized history has a gap".into(),
                    ));
                }
                let proposal = Proposal {
                    zxid,
                    request: ClientRequestId {
                        client: from,
                        sequence: request_id,
                    },
                    key,
                    value,
                };
                if self
                    .pending_commits
                    .lock()
                    .get(&zxid)
                    .is_some_and(|pending| {
                        pending.request != proposal.request
                            || pending.key != proposal.key
                            || pending.value != proposal.value
                    })
                {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab: conflicting buffered commit".into(),
                    ));
                }
                let existing = self.history.lock().get(&zxid).copied();
                if let Some(existing) = existing {
                    if existing.key != key
                        || existing.value != value
                        || existing.request != proposal.request
                    {
                        return Err(ChaaparError::ConsensusFailure(
                            "zab: conflicting synchronized history".into(),
                        ));
                    }
                } else {
                    self.history.lock().insert(zxid, proposal);
                }
                self.next_zxid
                    .fetch_max(zxid.saturating_add(1), Ordering::AcqRel);
                self.persist_snapshot(token.epoch)?;
                Ok(Vec::new())
            }
            ConsensusMessage::ZabPropose {
                zxid,
                request_id,
                key,
                value,
                from,
            } => {
                if self.is_leader() || !self.validate_sender(from) {
                    return Ok(Vec::new());
                }
                let proposal = Proposal {
                    zxid,
                    request: ClientRequestId {
                        client: from,
                        sequence: request_id,
                    },
                    key,
                    value,
                };
                let expected = self.expected_next_zxid();
                if zxid > expected {
                    self.buffer_pending_proposal(proposal)?;
                    return Ok(vec![ConsensusMessage::ZabDiscover {
                        last_zxid: expected.saturating_sub(1),
                        from: self.cfg.node_id,
                    }]);
                }
                let existing = self.history.lock().get(&zxid).copied();
                if let Some(existing) = existing {
                    if existing.key != key || existing.value != value {
                        return Err(ChaaparError::ConsensusFailure(
                            "zab: conflicting zxid history".into(),
                        ));
                    }
                    return Ok(vec![ConsensusMessage::ZabAck {
                        zxid,
                        request_id: zxid,
                        from: self.cfg.node_id,
                    }]);
                }
                self.history.lock().insert(zxid, proposal);
                if let Err(error) = self.persist_snapshot(token.epoch) {
                    if matches!(
                        error,
                        ChaaparError::PersistenceOutcome {
                            outcome: PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        self.history.lock().remove(&zxid);
                    }
                    return Err(error);
                }
                self.next_zxid
                    .fetch_max(zxid.saturating_add(1), Ordering::AcqRel);
                let mut replies = vec![ConsensusMessage::ZabAck {
                    zxid,
                    request_id,
                    from: self.cfg.node_id,
                }];
                for proposal in self.drain_pending_proposals(token.epoch)? {
                    replies.push(ConsensusMessage::ZabAck {
                        zxid: proposal.zxid,
                        request_id: proposal.request.sequence,
                        from: self.cfg.node_id,
                    });
                }
                for proposal in self.drain_pending_commits(token.epoch)? {
                    replies.push(ConsensusMessage::ZabCommitAckOrdered {
                        zxid: proposal.zxid,
                        request: proposal.request,
                        from: self.cfg.node_id,
                    });
                }
                Ok(replies)
            }
            ConsensusMessage::ZabProposeOrdered {
                zxid,
                request,
                key,
                value,
                from,
            } => {
                if self.is_leader() || !self.validate_sender(from) {
                    return Ok(Vec::new());
                }
                let expected = self.expected_next_zxid();
                let proposal = Proposal {
                    zxid,
                    request,
                    key,
                    value,
                };
                if self
                    .pending_commits
                    .lock()
                    .get(&zxid)
                    .is_some_and(|pending| {
                        pending.request != proposal.request
                            || pending.key != proposal.key
                            || pending.value != proposal.value
                    })
                {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab: conflicting buffered commit".into(),
                    ));
                }
                if zxid > expected {
                    self.buffer_pending_proposal(proposal)?;
                    return Ok(vec![ConsensusMessage::ZabDiscover {
                        last_zxid: expected.saturating_sub(1),
                        from: self.cfg.node_id,
                    }]);
                }
                let existing = self.history.lock().get(&zxid).copied();
                if let Some(existing) = existing {
                    if existing.request != request || existing.key != key || existing.value != value
                    {
                        return Err(ChaaparError::ConsensusFailure(
                            "zab: conflicting zxid history".into(),
                        ));
                    }
                    return Ok(vec![ConsensusMessage::ZabAckOrdered {
                        zxid,
                        request,
                        from: self.cfg.node_id,
                    }]);
                }
                if zxid < expected {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab: missing history before proposal".into(),
                    ));
                }
                let previous = self.history.lock().clone();
                self.history.lock().insert(zxid, proposal);
                if let Err(error) = self.persist_snapshot(token.epoch) {
                    if matches!(
                        error,
                        ChaaparError::PersistenceOutcome {
                            outcome: PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        *self.history.lock() = previous;
                    }
                    return Err(error);
                }
                self.next_zxid
                    .fetch_max(zxid.saturating_add(1), Ordering::AcqRel);
                let mut proposals = vec![proposal];
                proposals.extend(self.drain_pending_proposals(token.epoch)?);
                let mut replies: Vec<_> = proposals
                    .iter()
                    .map(|proposal| ConsensusMessage::ZabAckOrdered {
                        zxid: proposal.zxid,
                        request: proposal.request,
                        from: self.cfg.node_id,
                    })
                    .collect();
                for proposal in self.drain_pending_commits(token.epoch)? {
                    replies.push(ConsensusMessage::ZabCommitAckOrdered {
                        zxid: proposal.zxid,
                        request: proposal.request,
                        from: self.cfg.node_id,
                    });
                }
                Ok(replies)
            }
            ConsensusMessage::ZabAck { zxid, from, .. } => {
                if !self.is_leader()
                    || !self.valid_active_follower(from)
                    || !self
                        .leader_expected
                        .get(&zxid)
                        .is_some_and(|expected| expected.contains(&from))
                {
                    return Ok(Vec::new());
                }
                if let Some(mut acks) = self.leader_acks.get_mut(&zxid) {
                    if acks.insert(from) {
                        if let Some(notify) = self
                            .leader_notify
                            .get(&zxid)
                            .map(|notify| Arc::clone(notify.value()))
                        {
                            notify.notify_waiters();
                        }
                    }
                }
                Ok(Vec::new())
            }
            ConsensusMessage::ZabAckOrdered {
                zxid,
                request,
                from,
            } => {
                if !self.is_leader()
                    || !self.valid_active_follower(from)
                    || !self
                        .leader_expected
                        .get(&zxid)
                        .is_some_and(|expected| expected.contains(&from))
                    || !self
                        .leader_pending
                        .get(&zxid)
                        .is_some_and(|proposal| proposal.request == request)
                {
                    return Ok(Vec::new());
                }
                if let Some(mut acks) = self.leader_acks.get_mut(&zxid) {
                    if acks.insert(from) {
                        if let Some(notify) = self
                            .leader_notify
                            .get(&zxid)
                            .map(|notify| Arc::clone(notify.value()))
                        {
                            notify.notify_waiters();
                        }
                    }
                }
                Ok(Vec::new())
            }
            ConsensusMessage::ZabCommit {
                zxid,
                request_id,
                key,
                value,
                from,
            } => {
                if self.is_leader() || !self.validate_sender(from) {
                    return Ok(Vec::new());
                }
                let proposal = self.history.lock().get(&zxid).copied().unwrap_or(Proposal {
                    zxid,
                    request: ClientRequestId {
                        client: from,
                        sequence: request_id,
                    },
                    key,
                    value,
                });
                if proposal.key != key || proposal.value != value {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab: commit does not match proposal".into(),
                    ));
                }
                if !self.history.lock().contains_key(&zxid)
                    || !self.commit_predecessors_complete(zxid)
                {
                    self.buffer_pending_commit(proposal)?;
                    return Ok(Vec::new());
                }
                self.apply_follower_commit(proposal, token.epoch)?;
                let mut replies = vec![ConsensusMessage::ZabCommitAckOrdered {
                    zxid,
                    request: proposal.request,
                    from: self.cfg.node_id,
                }];
                for proposal in self.drain_pending_commits(token.epoch)? {
                    replies.push(ConsensusMessage::ZabCommitAckOrdered {
                        zxid: proposal.zxid,
                        request: proposal.request,
                        from: self.cfg.node_id,
                    });
                }
                Ok(replies)
            }
            ConsensusMessage::ZabCommitOrdered {
                zxid,
                request,
                key,
                value,
                from,
            } => {
                if self.is_leader() || !self.validate_sender(from) {
                    return Ok(Vec::new());
                }
                let proposal = Proposal {
                    zxid,
                    request,
                    key,
                    value,
                };
                if self.history.lock().get(&zxid).is_some_and(|existing| {
                    existing.request != request || existing.key != key || existing.value != value
                }) {
                    return Err(ChaaparError::ConsensusFailure(
                        "zab: commit does not match proposal".into(),
                    ));
                }
                if !self.history.lock().contains_key(&zxid)
                    || !self.commit_predecessors_complete(zxid)
                {
                    self.buffer_pending_commit(proposal)?;
                    return Ok(Vec::new());
                }
                self.apply_follower_commit(proposal, token.epoch)?;
                let mut replies = vec![ConsensusMessage::ZabCommitAckOrdered {
                    zxid,
                    request,
                    from: self.cfg.node_id,
                }];
                for proposal in self.drain_pending_commits(token.epoch)? {
                    replies.push(ConsensusMessage::ZabCommitAckOrdered {
                        zxid: proposal.zxid,
                        request: proposal.request,
                        from: self.cfg.node_id,
                    });
                }
                Ok(replies)
            }
            ConsensusMessage::ZabCommitAckOrdered {
                zxid,
                request,
                from,
            } => {
                if !self.is_leader()
                    || !self.valid_active_follower(from)
                    || !self
                        .commit_expected
                        .get(&zxid)
                        .is_some_and(|expected| expected.contains(&from))
                    || !self
                        .leader_pending
                        .get(&zxid)
                        .is_some_and(|proposal| proposal.request == request)
                {
                    return Ok(Vec::new());
                }
                if let Some(mut acks) = self.commit_acks.get_mut(&zxid) {
                    if acks.insert(from) {
                        if let Some(notify) = self
                            .commit_notify
                            .get(&zxid)
                            .map(|notify| Arc::clone(notify.value()))
                        {
                            notify.notify_waiters();
                        }
                    }
                }
                Ok(Vec::new())
            }
            ConsensusMessage::ZabRead {
                read_id,
                zxid,
                from,
            } => {
                if self.is_leader() || !self.validate_sender(from) {
                    return Ok(Vec::new());
                }
                if self.recovery_required.load(Ordering::Acquire)
                    || self.first_missing_zxid() <= zxid
                    || self.first_missing_committed_zxid() <= zxid
                {
                    let first_missing = self
                        .first_missing_zxid()
                        .min(self.first_missing_committed_zxid());
                    return Ok(vec![ConsensusMessage::ZabDiscover {
                        last_zxid: first_missing.saturating_sub(1),
                        from: self.cfg.node_id,
                    }]);
                }
                Ok(vec![ConsensusMessage::ZabReadAck {
                    read_id,
                    zxid,
                    from: self.cfg.node_id,
                }])
            }
            ConsensusMessage::ZabReadAck {
                read_id,
                zxid,
                from,
            } => {
                if !self.is_leader()
                    || !self.valid_active_follower(from)
                    || !self
                        .read_expected
                        .get(&read_id)
                        .is_some_and(|expected| expected.contains(&from))
                {
                    return Ok(Vec::new());
                }
                let Some((epoch, required)) = self
                    .read_requirements
                    .get(&read_id)
                    .map(|required| *required)
                else {
                    return Ok(Vec::new());
                };
                if epoch != token.epoch || zxid != required {
                    return Ok(Vec::new());
                }
                if let Some(mut acks) = self.read_acks.get_mut(&read_id) {
                    if acks.insert(from, zxid).is_none() {
                        if let Some(notify) = self
                            .read_notify
                            .get(&read_id)
                            .map(|notify| Arc::clone(notify.value()))
                        {
                            notify.notify_waiters();
                        }
                    }
                }
                Ok(Vec::new())
            }
            _ => Ok(Vec::new()),
        }
    }

    async fn handle_put(
        &self,
        ctx: &ReplicationContext<K, V>,
        _cache: &dyn CacheBackend<Key<K>, Value<V>>,
        _log: Option<&LogManager<K, V>>,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<(), ChaaparError> {
        let _guard = self.write_lock.lock().await;
        let request = ClientRequestId {
            client: ctx.node_id,
            sequence: self.next_zxid.load(Ordering::Acquire),
        };
        self.commit_slot(ctx, request, key, value).await.map(|_| ())
    }

    async fn handle_get(
        &self,
        ctx: &ReplicationContext<K, V>,
        cache: &dyn CacheBackend<Key<K>, Value<V>>,
        key: Key<K>,
    ) -> Result<Option<Value<V>>, ChaaparError> {
        let fence = self
            .fresh_read(ctx, key)
            .await
            .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
        self.revalidate(self.service_token(ctx.epoch)?)?;
        if fence.minimum.index == 0 {
            return Ok(cache.get(&key));
        }
        Ok(cache.get(&key))
    }
}

#[async_trait]
impl<const K: usize, const V: usize, const L: usize, const B: usize> ProtocolAdapter<K, V>
    for Zab<K, V, L, B>
{
    fn supports_remote_retention(&self) -> bool {
        true
    }

    fn uses_exact_recovery_targets(&self) -> bool {
        true
    }

    async fn commit_write(
        &self,
        ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        let _guard = self.write_lock.lock().await;
        if let Some((operation, replicas)) = self.requests.lock().get(&request).cloned() {
            if operation.key == key && operation.value == value {
                let digest = operation.digest();
                let mut certificate =
                    CommitCertificate::new(operation.identity, digest, replicas.clone());
                for replica in replicas {
                    certificate.acknowledge(RetentionAck {
                        identity: operation.identity,
                        digest,
                        replica,
                    });
                }
                return Ok(CommittedWrite {
                    operation,
                    certificate,
                });
            }
            return Err(ProtocolError::Message(
                "zab request id conflicts with a committed operation".into(),
            ));
        }
        self.commit_slot(ctx, request, key, value)
            .await
            .map_err(ProtocolError::from)
    }

    async fn read_fence(
        &self,
        ctx: &ReplicationContext<K, V>,
        key: Key<K>,
    ) -> Result<ReadFence, ProtocolError> {
        self.fresh_read(ctx, key).await
    }

    async fn on_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if new <= old
            || !self.manager().epoch_transition_committed(old, new)
            || *self.active_epoch.lock() != old
        {
            return Err(ProtocolError::EpochTransition { old, new });
        }
        let previous = *self.active_epoch.lock();
        let previous_accepted = *self.accepted_epoch.lock();
        let previous_leader = *self.accepted_leader.lock();
        *self.active_epoch.lock() = new;
        *self.accepted_epoch.lock() = new;
        *self.accepted_leader.lock() = self.cfg.leader_id;
        if let Err(error) = self.persist_snapshot(new) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.active_epoch.lock() = previous;
                *self.accepted_epoch.lock() = previous_accepted;
                *self.accepted_leader.lock() = previous_leader;
            }
            return Err(error.into());
        }
        self.clear_transient();
        Ok(())
    }

    async fn rollback_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if new <= old || self.manager().active_epoch() != new {
            return Err(ProtocolError::EpochTransition { old, new });
        }
        let previous = *self.active_epoch.lock();
        let previous_accepted = *self.accepted_epoch.lock();
        let previous_leader = *self.accepted_leader.lock();
        *self.active_epoch.lock() = old;
        *self.accepted_epoch.lock() = old;
        *self.accepted_leader.lock() = self.cfg.leader_id;
        if let Err(error) = self.persist_snapshot(old) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.active_epoch.lock() = previous;
                *self.accepted_epoch.lock() = previous_accepted;
                *self.accepted_leader.lock() = previous_leader;
            }
            return Err(error.into());
        }
        self.clear_transient();
        Ok(())
    }

    async fn validate_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if new <= old || self.manager().active_epoch() != old || *self.active_epoch.lock() != old {
            return Err(ProtocolError::EpochTransition { old, new });
        }
        self.manager()
            .validate_epoch_transition(old, new)
            .map_err(|_| ProtocolError::EpochTransition { old, new })?;
        Ok(())
    }

    async fn validate_configuration_change(
        &self,
        old: ConfigurationEpoch,
        configuration: &Configuration,
    ) -> Result<(), ProtocolError> {
        if configuration.members.is_empty() {
            return Err(ProtocolError::EpochTransition {
                old,
                new: configuration.epoch,
            });
        }
        self.validate_epoch_change(old, configuration.epoch).await
    }

    fn export_snapshot(
        &self,
        token: RecoveryToken,
        cut: &RecoveryCut,
    ) -> Result<ProtocolSnapshot, ProtocolError> {
        self.manager()
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        let state = self.recovery_snapshot(token.epoch, cut.frontiers.clone())?;
        let bytes = bincode::serialize(&state)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        Ok(ProtocolSnapshot {
            protocol: ProtocolKind::Zab,
            digest: checksum(&bytes),
            bytes,
        })
    }

    fn install_snapshot(
        &self,
        token: RecoveryToken,
        snapshot: &ProtocolSnapshot,
    ) -> Result<(), ProtocolError> {
        self.manager()
            .require_recovery()
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        self.manager()
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        if snapshot.protocol != ProtocolKind::Zab || snapshot.digest != checksum(&snapshot.bytes) {
            return Err(ProtocolError::Message(
                "invalid ZAB recovery snapshot".into(),
            ));
        }
        let state: ZabRecoverySnapshot<K, V> = bincode::deserialize(&snapshot.bytes)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        Self::validate_recovery_snapshot(&state, token.epoch)?;
        let history: BTreeMap<_, _> = state
            .committed_prefix
            .iter()
            .map(|entry| {
                (
                    entry.zxid,
                    Proposal {
                        zxid: entry.zxid,
                        request: entry.request,
                        key: entry.key,
                        value: entry.value,
                    },
                )
            })
            .collect();
        let requests = state
            .committed_prefix
            .iter()
            .filter_map(|entry| {
                entry.operation.clone().map(|operation| {
                    (
                        operation.identity.request,
                        (operation, vec![self.cfg.node_id]),
                    )
                })
            })
            .collect();
        *self.history.lock() = history.clone();
        *self.committed.lock() = history;
        *self.requests.lock() = requests;
        *self.active_epoch.lock() = state.current_epoch;
        *self.accepted_epoch.lock() = state.accepted_epoch;
        *self.accepted_leader.lock() = state.leader;
        self.next_zxid.store(
            state
                .committed_prefix
                .last()
                .map(|entry| entry.zxid.saturating_add(1))
                .unwrap_or(1),
            Ordering::Release,
        );
        *self.recovery_frontiers.lock() = state.frontiers;
        *self.recovery_snapshot_digest.lock() = Some(snapshot.digest);
        *self.recovery_committed_prefix_digest.lock() =
            Some(Self::committed_prefix_digest(&state.committed_prefix));
        *self.recovery_quorum.lock() = BTreeSet::new();
        self.recovery_quorum_evidence.lock().clear();
        self.resolved.lock().clear();
        self.recovery_sync_complete.store(false, Ordering::Release);
        Ok(())
    }

    async fn repair_state(
        &self,
        token: RecoveryToken,
        session: &RecoverySession,
        active_members: &BTreeSet<NodeId>,
    ) -> Result<(), ProtocolError> {
        self.repair_inflight_operations(token.epoch)?;
        self.recovery_discoveries.lock().clear();
        let local = self.recovery_snapshot(
            token.epoch,
            self.local_recovery_frontiers(token.epoch, active_members),
        )?;
        self.recovery_discoveries
            .lock()
            .insert(self.cfg.node_id, local);
        if active_members.len() <= 1 {
            let snapshot = self.choose_recovery_history(
                token.epoch,
                active_members,
                &session.per_shard_targets,
            )?;
            self.install_recovery_snapshot(token.epoch, &snapshot)?;
        }
        Ok(())
    }

    async fn repair_state_with_context(
        &self,
        token: RecoveryToken,
        session: &RecoverySession,
        active_members: &BTreeSet<NodeId>,
        context: &ReplicationContext<K, V>,
    ) -> Result<(), ProtocolError> {
        self.repair_state(token, session, active_members).await?;
        if self.recovery_sync_complete.load(Ordering::Acquire) {
            return Ok(());
        }
        let quorum = self.recovery_quorum_size(active_members);
        let peers: Vec<_> = session
            .selected_sources
            .iter()
            .copied()
            .filter(|peer| {
                *peer != self.cfg.node_id
                    && (active_members.is_empty() || active_members.contains(peer))
                    && !self.manager().lease_expired(*peer)
            })
            .collect();
        for peer in peers.iter().copied() {
            self.manager()
                .revalidate_recovery(token)
                .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
            let grant = self
                .manager()
                .recovery_source_grant(peer)
                .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
            let message = Self::recovery_protocol_message(
                token,
                context.node_id,
                grant,
                ZabRecoveryMessage::Discover {
                    from: context.node_id,
                },
            )?;
            context
                .transport
                .send(peer, message)
                .await
                .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        }
        let deadline = tokio::time::sleep(ZAB_RECOVERY_TIMEOUT);
        tokio::pin!(deadline);
        while self.recovery_discoveries.lock().len() < quorum {
            let notified = self.recovery_notify.notified();
            tokio::pin!(notified);
            let manager = self.manager();
            let wait_for_fault = manager.wait_for_recovery_token_change(token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = &mut notified => {}
                _ = &mut deadline => {
                    return Err(ProtocolError::RecoveryPending(
                        "zab recovery discovery did not reach quorum".into(),
                    ));
                }
                result = &mut wait_for_fault => {
                    return Err(ProtocolError::RecoveryPending(
                        result.err().map(|error| error.to_string()).unwrap_or_else(|| "zab recovery service unavailable".into()),
                    ));
                }
            }
        }
        let snapshot =
            self.choose_recovery_history(token.epoch, active_members, &session.per_shard_targets)?;
        self.install_recovery_snapshot(token.epoch, &snapshot)?;
        Ok(())
    }

    fn validate_state(
        &self,
        token: RecoveryToken,
        target: &[RecoveryFrontier],
    ) -> Result<Vec<u8>, ProtocolError> {
        self.manager()
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        if !self.recovery_sync_complete.load(Ordering::Acquire) {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery synchronization is incomplete".into(),
            ));
        }
        if !self.pending_proposals.lock().is_empty() || !self.pending_commits.lock().is_empty() {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery still has pending synchronization".into(),
            ));
        }
        self.validate_recovered_state_inner(token.epoch)?;
        let available = self.recovery_frontiers.lock().clone();
        if target.iter().any(|required| {
            available
                .iter()
                .find(|actual| actual.shard == required.shard)
                .is_none_or(|actual| !Self::frontier_covers(actual, required))
        }) {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery validation has uncovered frontiers".into(),
            ));
        }
        let members = self.manager().members();
        let quorum = self.recovery_quorum_size(&members);
        let quorum_ids = self.recovery_quorum.lock().clone();
        if quorum_ids.len() < quorum {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery validation lacks discovery quorum".into(),
            ));
        }
        let evidence = self.recovery_quorum_evidence.lock().clone();
        let committed = self.committed.lock().clone();
        if committed.keys().any(|zxid| {
            evidence
                .get(zxid)
                .is_none_or(|supporters| supporters.len() < quorum)
        }) {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery validation lacks committed zxid quorum evidence".into(),
            ));
        }
        let snapshot = ZabRecoverySnapshot {
            current_epoch: token.epoch,
            accepted_epoch: *self.accepted_epoch.lock(),
            leader: *self.accepted_leader.lock(),
            committed_prefix: committed
                .values()
                .copied()
                .map(|proposal| self.state_entry(proposal, true))
                .collect(),
            proposed_entries: self
                .history
                .lock()
                .values()
                .copied()
                .map(|proposal| self.state_entry(proposal, committed.contains_key(&proposal.zxid)))
                .collect(),
            frontiers: available,
        };
        let snapshot_bytes = bincode::serialize(&snapshot)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        let certificate = ZabRecoveryCertificate {
            session_id: token.session_id,
            quorum_ids,
            per_zxid_quorum: evidence,
            snapshot_digest: (*self.recovery_snapshot_digest.lock())
                .unwrap_or_else(|| checksum(&snapshot_bytes)),
            committed_prefix_digest: (*self.recovery_committed_prefix_digest.lock())
                .unwrap_or_else(|| Self::committed_prefix_digest(&snapshot.committed_prefix)),
            frontiers: snapshot.frontiers,
        };
        if certificate.committed_prefix_digest
            != Self::committed_prefix_digest(&snapshot.committed_prefix)
            || certificate.frontiers != self.recovery_frontiers.lock().clone()
        {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery validation proof does not match installed state".into(),
            ));
        }
        self.validate_recovery_certificate(
            token,
            committed.keys().next_back().copied().unwrap_or(0),
            &certificate,
        )?;
        bincode::serialize(&certificate).map_err(|error| ProtocolError::Message(error.to_string()))
    }

    fn activate_recovered_epoch(
        &self,
        token: RecoveryToken,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if token.epoch != epoch || *self.active_epoch.lock() != epoch {
            return Err(ProtocolError::EpochTransition {
                old: *self.active_epoch.lock(),
                new: epoch,
            });
        }
        Ok(())
    }

    fn recovery_target(&self, epoch: ConfigurationEpoch) -> Result<u64, ProtocolError> {
        if *self.active_epoch.lock() != epoch || self.manager().active_epoch() != epoch {
            return Err(ProtocolError::EpochTransition {
                old: *self.active_epoch.lock(),
                new: epoch,
            });
        }
        Ok(self
            .recovery_targets(epoch)?
            .iter()
            .map(|progress| progress.contiguous_index)
            .max()
            .unwrap_or(0))
    }

    fn recovery_targets(
        &self,
        epoch: ConfigurationEpoch,
    ) -> Result<Vec<MaterializationProgress>, ProtocolError> {
        if *self.active_epoch.lock() != epoch || self.manager().active_epoch() != epoch {
            return Err(ProtocolError::EpochTransition {
                old: *self.active_epoch.lock(),
                new: epoch,
            });
        }
        let configured = self.commit_indices.lock().targets(epoch);
        let operations = self
            .requests
            .lock()
            .values()
            .map(|(operation, _)| operation.commit_id())
            .collect::<Vec<_>>();
        Ok(exact_materialization_progress(
            epoch,
            configured.iter().map(|target| target.shard),
            operations,
        ))
    }

    fn configure_recovery_targets(
        &self,
        target: &[MaterializationProgress],
    ) -> Result<(), ProtocolError> {
        let active = self.manager().active_epoch();
        if *self.active_epoch.lock() != active
            || target.iter().any(|progress| progress.epoch != active)
        {
            return Err(ProtocolError::EpochTransition {
                old: active,
                new: target
                    .first()
                    .map(|progress| progress.epoch)
                    .unwrap_or(active),
            });
        }
        let mut allocator = self.commit_indices.lock();
        for progress in target {
            allocator.register_stream(progress.epoch, progress.shard);
        }
        Ok(())
    }

    fn repair_inflight_operations(&self, epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        self.recovery_target(epoch)?;
        self.clear_transient();
        self.recovery_required.store(
            matches!(
                self.manager().lifecycle(),
                chaapar_core::ReplicaLifecycle::Recovering
                    | chaapar_core::ReplicaLifecycle::Bootstrapping
            ),
            Ordering::Release,
        );
        self.recovery_admitted.store(false, Ordering::Release);
        self.recovery_sync_complete.store(false, Ordering::Release);
        self.recovery_discoveries.lock().clear();
        self.recovery_quorum.lock().clear();
        self.recovery_quorum_evidence.lock().clear();
        self.recovery_frontiers.lock().clear();
        *self.recovery_snapshot_digest.lock() = None;
        *self.recovery_committed_prefix_digest.lock() = None;
        self.read_acks.clear();
        self.read_expected.clear();
        self.read_notify.clear();
        Ok(())
    }

    async fn recover(&self, ctx: &ReplicationContext<K, V>) -> Result<(), ProtocolError> {
        self.recovery_target(ctx.epoch)?;
        self.recovery_admitted.store(false, Ordering::Release);
        self.clear_transient();
        self.read_acks.clear();
        self.read_expected.clear();
        self.read_requirements.clear();
        self.recovery_required.store(true, Ordering::Release);
        self.manager()
            .require_recovery()
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        let token = self
            .manager()
            .acquire_recovery_token()
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        let session = self.manager().recovery_session().ok_or_else(|| {
            ProtocolError::RecoveryPending("zab recovery session is missing".into())
        })?;
        let active_members = self.manager().active_members();
        self.repair_state_with_context(token, &session, &active_members, ctx)
            .await?;
        if let Err(error) = self.validate_recovered_state_inner(ctx.epoch) {
            self.recovery_required.store(true, Ordering::Release);
            return Err(error);
        }
        self.persist_snapshot(ctx.epoch)
            .map_err(ProtocolError::from)?;
        self.recovery_required.store(false, Ordering::Release);
        self.recovery_admitted.store(true, Ordering::Release);
        self.recovery_notify.notify_waiters();
        Ok(())
    }

    fn validate_recovered_state(&self, epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        if self.recovery_required.load(Ordering::Acquire) {
            return Err(ProtocolError::RecoveryPending(
                "zab discovery has not completed".into(),
            ));
        }
        self.validate_recovered_state_inner(epoch)
    }

    fn validate_recovered_state_for_target(
        &self,
        epoch: ConfigurationEpoch,
        target: &[MaterializationProgress],
    ) -> Result<(), ProtocolError> {
        ProtocolAdapter::validate_recovered_state(self, epoch)?;
        let available = self.recovery_targets(epoch)?;
        if target.iter().any(|progress| {
            progress.epoch != epoch
                || available
                    .iter()
                    .find(|candidate| candidate.epoch == epoch && candidate.shard == progress.shard)
                    .is_none_or(|candidate| candidate.contiguous_index < progress.contiguous_index)
        }) {
            return Err(ProtocolError::RecoveryPending(
                "zab recovery target is not committed".into(),
            ));
        }
        Ok(())
    }

    fn recovery_validation(
        &self,
        epoch: ConfigurationEpoch,
        target: &[MaterializationProgress],
    ) -> Result<RecoveryValidation, ProtocolError> {
        self.validate_recovered_state_for_target(epoch, target)?;
        Ok(RecoveryValidation::new(true, true, true, true, true))
    }
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> Zab<K, V, L, B> {
    fn validate_recovered_state_inner(
        &self,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        let history = self.history.lock().clone();
        let committed = self.committed.lock().clone();
        let history_max = history.keys().next_back().copied().unwrap_or(0);
        if history_max > 0 && Self::first_missing_in(&history) <= history_max {
            return Err(ProtocolError::RecoveryPending(
                "zab recovered history is not contiguous".into(),
            ));
        }
        let committed_max = committed.keys().next_back().copied().unwrap_or(0);
        if committed_max > 0 && Self::first_missing_in(&committed) <= committed_max {
            return Err(ProtocolError::RecoveryPending(
                "zab committed history is not contiguous".into(),
            ));
        }
        for zxid in history.keys() {
            if !committed.contains_key(zxid) && !self.resolved.lock().contains(zxid) {
                return Err(ProtocolError::RecoveryPending(
                    "zab proposal has no resolved committed status".into(),
                ));
            }
        }
        let configured = self.commit_indices.lock().targets(epoch);
        let available = self.recovery_targets(epoch)?;
        if configured.iter().any(|progress| {
            available
                .iter()
                .find(|candidate| candidate.epoch == epoch && candidate.shard == progress.shard)
                .is_none_or(|candidate| candidate.contiguous_index < progress.contiguous_index)
        }) {
            return Err(ProtocolError::RecoveryPending(
                "zab durable per-shard stream is incomplete".into(),
            ));
        }
        let requests = self.requests.lock();
        for (operation, _) in requests.values() {
            if operation.identity.epoch != epoch {
                continue;
            }
            if !committed.values().any(|proposal| {
                proposal.request == operation.identity.request
                    && proposal.key == operation.key
                    && proposal.value == operation.value
            }) {
                return Err(ProtocolError::RecoveryPending(
                    "zab durable request is not committed".into(),
                ));
            }
        }
        Ok(())
    }

    fn clear_transient(&self) {
        self.leader_pending.clear();
        self.leader_acks.clear();
        self.leader_expected.clear();
        self.leader_notify.clear();
        self.commit_acks.clear();
        self.commit_expected.clear();
        self.commit_notify.clear();
        self.pending_proposals.lock().clear();
        self.pending_commits.lock().clear();
        self.read_acks.clear();
        self.read_expected.clear();
        self.read_requirements.clear();
        self.read_notify.clear();
        self.recovery_followers.clear();
        self.recovery_admitted.store(false, Ordering::Release);
    }
}

/* zab.rs ends here */
