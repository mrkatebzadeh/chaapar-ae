/* craq.rs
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

use crate::consensus::engine::{
    validate_authenticated_source, versioned_consensus, ReplicationEngine,
};
use crate::fault_manager::FaultManager;
use crate::{
    cache::{CacheBackend, CacheHandle},
    log_manager::LogManager,
};
use async_trait::async_trait;
use chaapar_core::checkpoint::checksum;
use chaapar_core::replication::{
    CommittedWrite, ConsensusMessage, CraqStateEntry, ProtocolAdapter, ProtocolError, ProtocolKind,
    ProtocolSnapshot, RecoveryMessage, ReplicationContext,
};
use chaapar_core::transport::TransportError;
use chaapar_core::{
    exact_materialization_progress, ChaaparError, ClientRequestId, CommitCertificate, CommitId,
    CommitIndexAllocator, CommittedOperation, ConfigurationEpoch, FaultObservation, Key,
    MaterializationProgress, NodeId, OperationIdentity, ProtocolPosition, ReadFence, RecoveryCut,
    RecoveryFrontier, RecoverySequence, RecoverySession, RecoveryToken, RetentionAck, ServiceToken,
    Transport, Value,
};
use dashmap::DashMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{oneshot, Mutex as AsyncMutex};

#[cfg(test)]
const CRAQ_WAIT_TIMEOUT: Duration = Duration::from_millis(10);
#[cfg(not(test))]
const CRAQ_WAIT_TIMEOUT: Duration = Duration::from_millis(100);
const CRAQ_COMMITTED_REQUEST_LIMIT: usize = 1024;

#[derive(Debug, Clone)]
pub struct CraqConfig {
    pub node_id: NodeId,
    pub head_id: NodeId,
    pub tail_id: NodeId,
    pub predecessor_id: Option<NodeId>,
    pub successor_id: Option<NodeId>,
}

type PendingWrites = DashMap<u64, oneshot::Sender<()>>;
type PendingReads<const V: usize> = DashMap<u64, oneshot::Sender<(u64, Value<V>)>>;

struct WaiterCleanup<'a, T> {
    waiters: &'a DashMap<u64, oneshot::Sender<T>>,
    request_id: u64,
}

impl<T> Drop for WaiterCleanup<'_, T> {
    fn drop(&mut self) {
        self.waiters.remove(&self.request_id);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct CraqCommitKey<const K: usize> {
    key: Key<K>,
    version: u64,
    request_id: u64,
}

fn value_digest<const V: usize>(value: &Value<V>) -> u32 {
    checksum(value.as_slice())
}

#[derive(Debug, Clone, Copy)]
struct CraqReplay<const V: usize> {
    value: Value<V>,
    request: Option<ClientRequestId>,
    predecessor_delivery_complete: bool,
}

#[derive(Debug, Clone, Copy)]
struct CraqCommitted<const V: usize> {
    version: u64,
    request_id: Option<u64>,
    value: Value<V>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingInsert {
    Inserted,
    PendingDuplicate,
    CommittedDuplicate,
}

#[derive(Debug, Default, Clone)]
struct CraqStore<const K: usize, const V: usize> {
    committed: HashMap<Key<K>, CraqCommitted<V>>,
    pending: HashMap<Key<K>, BTreeMap<u64, (u64, Value<V>)>>,
    replays: HashMap<CraqCommitKey<K>, CraqReplay<V>>,
    committed_requests: HashMap<CraqCommitKey<K>, CraqReplay<V>>,
    identity_fences: HashMap<CraqCommitKey<K>, u32>,
}

#[derive(Serialize, Deserialize)]
struct PersistedCraqCommitted<const K: usize, const V: usize> {
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    key: Key<K>,
    version: u64,
    request_id: Option<u64>,
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    value: Value<V>,
}

#[derive(Serialize, Deserialize)]
struct PersistedCraqPending<const K: usize, const V: usize> {
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    key: Key<K>,
    version: u64,
    request_id: u64,
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    value: Value<V>,
}

#[derive(Serialize, Deserialize)]
struct PersistedCraqReplay<const K: usize, const V: usize> {
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    key: Key<K>,
    version: u64,
    request_id: u64,
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    value: Value<V>,
    request: Option<ClientRequestId>,
    predecessor_delivery_complete: bool,
}

#[derive(Serialize, Deserialize)]
struct PersistedCraqIdentityFence<const K: usize> {
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    key: Key<K>,
    version: u64,
    request_id: u64,
    value_digest: u32,
}

#[derive(Serialize, Deserialize)]
struct PersistedCraqState<const K: usize, const V: usize> {
    next_request: u64,
    active_epoch: ConfigurationEpoch,
    committed: Vec<PersistedCraqCommitted<K, V>>,
    pending: Vec<PersistedCraqPending<K, V>>,
    replays: Vec<PersistedCraqReplay<K, V>>,
    committed_requests: Vec<PersistedCraqReplay<K, V>>,
    request_origins: Vec<(u64, ClientRequestId)>,
    requests: Vec<(ClientRequestId, CommittedOperation<K, V>, Vec<NodeId>)>,
    #[serde(default)]
    commit_indices: CommitIndexAllocator,
    #[serde(default)]
    identity_fences: Vec<PersistedCraqIdentityFence<K>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CraqRecoveryValue<const K: usize, const V: usize> {
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    pub key: Key<K>,
    pub version: u64,
    pub request_id: Option<u64>,
    pub request: Option<ClientRequestId>,
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    pub value: Value<V>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CraqRecoveryReverseAck<const K: usize, const V: usize> {
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    pub key: Key<K>,
    pub version: u64,
    pub request_id: u64,
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    pub value: Value<V>,
    pub request: Option<ClientRequestId>,
    pub committed: bool,
    pub predecessor_delivery_complete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CraqRecoveryIdentityFence<const K: usize> {
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    pub key: Key<K>,
    pub version: u64,
    pub request_id: u64,
    pub value_digest: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CraqRecoverySnapshot<const K: usize, const V: usize> {
    pub chain_epoch: ConfigurationEpoch,
    pub chain_position: u64,
    pub committed: Vec<CraqRecoveryValue<K, V>>,
    pub dirty: Vec<CraqRecoveryValue<K, V>>,
    pub reverse_acknowledgments: Vec<CraqRecoveryReverseAck<K, V>>,
    pub identity_fences: Vec<CraqRecoveryIdentityFence<K>>,
    pub frontiers: Vec<RecoveryFrontier>,
    pub tail_evidence_source: Option<NodeId>,
    pub predecessor_evidence_source: Option<NodeId>,
    pub next_request: u64,
    pub request_origins: Vec<(u64, ClientRequestId)>,
    pub requests: Vec<(ClientRequestId, CommittedOperation<K, V>, Vec<NodeId>)>,
    pub commit_indices: CommitIndexAllocator,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum CraqRecoveryMessage<const K: usize, const V: usize> {
    StateRequest {
        from: NodeId,
    },
    State {
        from: NodeId,
        snapshot: CraqRecoverySnapshot<K, V>,
    },
}

impl<const K: usize, const V: usize> CraqStore<K, V> {
    fn latest_committed(&self, key: &Key<K>) -> Option<(u64, Value<V>)> {
        self.committed
            .get(key)
            .map(|committed| (committed.version, committed.value))
    }

    fn pending_max_version(&self, key: &Key<K>) -> Option<u64> {
        self.pending
            .get(key)
            .and_then(|m| m.keys().next_back().copied())
    }

    fn insert_pending(&mut self, key: Key<K>, version: u64, request_id: u64, value: Value<V>) {
        self.insert_pending_checked(key, version, request_id, value)
            .expect("conflicting CRAQ pending write");
    }

    fn insert_pending_checked(
        &mut self,
        key: Key<K>,
        version: u64,
        request_id: u64,
        value: Value<V>,
    ) -> Result<PendingInsert, ()> {
        let commit_key = CraqCommitKey {
            key,
            version,
            request_id,
        };
        if let Some(existing_digest) = self.identity_fences.get(&commit_key) {
            return if *existing_digest == value_digest(&value) {
                Ok(PendingInsert::CommittedDuplicate)
            } else {
                Err(())
            };
        }
        if let Some((existing_request, existing_value)) = self
            .pending
            .get(&key)
            .and_then(|pending| pending.get(&version))
        {
            return if *existing_request == request_id && *existing_value == value {
                Ok(PendingInsert::PendingDuplicate)
            } else {
                Err(())
            };
        }
        if let Some(existing) = self.committed_requests.get(&commit_key) {
            return if existing.value == value {
                Ok(PendingInsert::CommittedDuplicate)
            } else {
                Err(())
            };
        }
        if let Some(committed) = self.committed.get(&key) {
            if version < committed.version {
                return Err(());
            }
            if version == committed.version {
                return if committed.value == value
                    && committed.request_id.is_some_and(|id| id == request_id)
                {
                    Ok(PendingInsert::CommittedDuplicate)
                } else {
                    Err(())
                };
            }
        }
        if self.committed_requests.keys().any(|existing| {
            existing.key == key
                && (existing.version == version || existing.request_id == request_id)
        }) || self
            .identity_fences
            .keys()
            .any(|existing| existing.request_id == request_id && *existing != commit_key)
            || self.pending.iter().any(|(existing_key, pending)| {
                *existing_key == key
                    && pending
                        .values()
                        .any(|(existing_request, _)| *existing_request == request_id)
            })
        {
            return Err(());
        }
        let entry = self.pending.entry(key).or_default();
        entry.insert(version, (request_id, value));
        self.replays.entry(commit_key).or_insert(CraqReplay {
            value,
            request: None,
            predecessor_delivery_complete: false,
        });
        Ok(PendingInsert::Inserted)
    }

    fn insert_pending_next(&mut self, key: Key<K>, request_id: u64, value: Value<V>) -> u64 {
        let committed = self.latest_committed(&key).map(|(v, _)| v).unwrap_or(0);
        let pending_max = self.pending_max_version(&key).unwrap_or(0);
        let version = committed.max(pending_max) + 1;
        self.insert_pending(key, version, request_id, value);
        version
    }

    fn commit_version(&mut self, key: &Key<K>, version: u64, request_id: u64) -> bool {
        self.commit_version_with_delivery(key, version, request_id, true)
    }

    fn commit_version_with_delivery(
        &mut self,
        key: &Key<K>,
        version: u64,
        request_id: u64,
        predecessor_delivery_complete: bool,
    ) -> bool {
        let replay_key = CraqCommitKey {
            key: *key,
            version,
            request_id,
        };
        if self.committed_requests.contains_key(&replay_key) {
            if predecessor_delivery_complete {
                self.mark_predecessor_delivery(&replay_key, true);
                self.replays.remove(&replay_key);
                if let Some(pending) = self.pending.get_mut(key) {
                    pending.remove(&version);
                    if pending.is_empty() {
                        self.pending.remove(key);
                    }
                }
                self.compact_committed_requests();
            }
            return true;
        }
        if self.identity_fences.contains_key(&replay_key) {
            return true;
        }
        if self
            .committed_requests
            .keys()
            .any(|existing| existing.key == *key && existing.version == version)
        {
            return false;
        }
        if self.committed.get(key).is_some_and(|committed| {
            version == committed.version && committed.request_id == Some(request_id)
        }) {
            return true;
        }
        let Some(replay) = self.replays.get(&replay_key).copied() else {
            return false;
        };
        let Some(pend) = self.pending.get(key) else {
            return false;
        };
        if pend.get(&version).is_none_or(|(request, pending_value)| {
            *request != request_id || *pending_value != replay.value
        }) {
            return false;
        }
        if self.committed.get(key).is_some_and(|committed| {
            (version == committed.version
                && (committed.request_id != Some(request_id) || committed.value != replay.value))
                || (version != committed.version && committed.request_id == Some(request_id))
        }) {
            return false;
        }
        self.identity_fences
            .insert(replay_key, value_digest(&replay.value));
        let pend = self.pending.get_mut(key).expect("pending checked above");
        if predecessor_delivery_complete {
            self.replays.remove(&replay_key);
            pend.remove(&version);
        }
        if self
            .committed
            .get(key)
            .is_none_or(|committed| version > committed.version)
        {
            self.committed.insert(
                *key,
                CraqCommitted {
                    version,
                    request_id: Some(request_id),
                    value: replay.value,
                },
            );
        }
        let mut replay = replay;
        replay.predecessor_delivery_complete = predecessor_delivery_complete;
        self.committed_requests.insert(replay_key, replay);
        if predecessor_delivery_complete && pend.is_empty() {
            self.pending.remove(key);
        }
        self.compact_committed_requests();
        true
    }

    fn mark_predecessor_delivery(&mut self, key: &CraqCommitKey<K>, complete: bool) {
        if let Some(replay) = self.committed_requests.get_mut(key) {
            replay.predecessor_delivery_complete = complete;
        }
    }

    fn compact_committed_requests(&mut self) {
        let excess = self
            .committed_requests
            .len()
            .saturating_sub(CRAQ_COMMITTED_REQUEST_LIMIT);
        if excess == 0 {
            return;
        }
        let removable: Vec<_> = self
            .committed_requests
            .iter()
            .filter(|(key, replay)| {
                replay.predecessor_delivery_complete
                    && !self.replays.contains_key(key)
                    && !self
                        .pending
                        .get(&key.key)
                        .is_some_and(|pending| pending.contains_key(&key.version))
            })
            .take(excess)
            .map(|(key, _)| *key)
            .collect();
        for key in removable {
            self.committed_requests.remove(&key);
        }
    }

    fn apply_read_value(&mut self, key: Key<K>, version: u64, value: Value<V>) {
        if self
            .committed
            .get(&key)
            .is_some_and(|committed| committed.version >= version)
        {
            return;
        }
        self.committed.insert(
            key,
            CraqCommitted {
                version,
                request_id: None,
                value,
            },
        );
    }
}

pub struct Craq<const K: usize, const V: usize, const L: usize, const B: usize> {
    cfg: CraqConfig,
    transport: Arc<dyn Transport<K, V> + Send + Sync>,
    cache: CacheHandle<Key<K>, Value<V>>,
    store: Mutex<CraqStore<K, V>>,
    next_request: AtomicU64,
    fault_manager: Arc<FaultManager>,
    active_epoch: Mutex<ConfigurationEpoch>,
    storage: Mutex<Option<PathBuf>>,
    forwarded: Mutex<HashSet<CraqCommitKey<K>>>,
    request_origins: DashMap<u64, ClientRequestId>,
    pending_client_request: Mutex<Option<ClientRequestId>>,
    recovery_sources: Mutex<HashSet<NodeId>>,
    recovery_received: Mutex<HashSet<NodeId>>,
    recovery_state_transfer_complete: AtomicBool,
    recovery_notify: Arc<tokio::sync::Notify>,
    recovery_frontiers: Mutex<Vec<RecoveryFrontier>>,
    recovery_tail_source: Mutex<Option<NodeId>>,
    recovery_predecessor_source: Mutex<Option<NodeId>>,
    requests: Mutex<HashMap<ClientRequestId, (CommittedOperation<K, V>, Vec<NodeId>)>>,
    commit_indices: Mutex<CommitIndexAllocator>,
    pending_writes: PendingWrites,
    pending_reads: PendingReads<V>,
    durable_ack_expected: DashMap<CraqCommitKey<K>, HashSet<NodeId>>,
    durable_ack_received: DashMap<CraqCommitKey<K>, HashSet<NodeId>>,
    durable_ack_notify: DashMap<CraqCommitKey<K>, Arc<tokio::sync::Notify>>,
    write_lock: AsyncMutex<()>,
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> Craq<K, V, L, B> {
    pub fn new(
        cfg: CraqConfig,
        transport: Arc<dyn Transport<K, V> + Send + Sync>,
        cache: CacheHandle<Key<K>, Value<V>>,
    ) -> Arc<Self> {
        let node_id = cfg.node_id;
        Self::new_with_fault_manager(
            cfg,
            transport,
            cache,
            Arc::new(FaultManager::new(node_id, ConfigurationEpoch::ZERO)),
        )
    }

    pub fn new_with_fault_manager(
        cfg: CraqConfig,
        transport: Arc<dyn Transport<K, V> + Send + Sync>,
        cache: CacheHandle<Key<K>, Value<V>>,
        fault_manager: Arc<FaultManager>,
    ) -> Arc<Self> {
        let active_epoch = fault_manager.active_epoch();
        Arc::new(Self {
            cfg,
            transport,
            cache,
            store: Mutex::new(CraqStore::default()),
            next_request: AtomicU64::new(1),
            fault_manager,
            active_epoch: Mutex::new(active_epoch),
            storage: Mutex::new(None),
            forwarded: Mutex::new(HashSet::new()),
            request_origins: DashMap::new(),
            pending_client_request: Mutex::new(None),
            recovery_sources: Mutex::new(HashSet::new()),
            recovery_received: Mutex::new(HashSet::new()),
            recovery_state_transfer_complete: AtomicBool::new(true),
            recovery_notify: Arc::new(tokio::sync::Notify::new()),
            recovery_frontiers: Mutex::new(Vec::new()),
            recovery_tail_source: Mutex::new(None),
            recovery_predecessor_source: Mutex::new(None),
            requests: Mutex::new(HashMap::new()),
            commit_indices: Mutex::new(CommitIndexAllocator::default()),
            pending_writes: PendingWrites::new(),
            pending_reads: PendingReads::new(),
            durable_ack_expected: DashMap::new(),
            durable_ack_received: DashMap::new(),
            durable_ack_notify: DashMap::new(),
            write_lock: AsyncMutex::new(()),
        })
    }

    pub fn open(
        cfg: CraqConfig,
        transport: Arc<dyn Transport<K, V> + Send + Sync>,
        cache: CacheHandle<Key<K>, Value<V>>,
        path: impl AsRef<Path>,
    ) -> Result<Arc<Self>, ChaaparError> {
        Self::new(cfg, transport, cache).with_storage(path)
    }

    pub fn open_with_fault_manager(
        cfg: CraqConfig,
        transport: Arc<dyn Transport<K, V> + Send + Sync>,
        cache: CacheHandle<Key<K>, Value<V>>,
        fault_manager: Arc<FaultManager>,
        path: impl AsRef<Path>,
    ) -> Result<Arc<Self>, ChaaparError> {
        Self::new_with_fault_manager(cfg, transport, cache, fault_manager).with_storage(path)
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

    fn persistence_error(
        &self,
        outcome: chaapar_core::PersistenceOutcome,
        message: String,
    ) -> ChaaparError {
        if outcome == chaapar_core::PersistenceOutcome::Indeterminate {
            let _ = self
                .manager()
                .report_local_fault(chaapar_core::LocalFault::Persistence(outcome));
        }
        ChaaparError::PersistenceOutcome { outcome, message }
    }

    fn snapshot(&self, epoch: ConfigurationEpoch) -> PersistedCraqState<K, V> {
        let store = self.store.lock();
        PersistedCraqState {
            next_request: self.next_request.load(Ordering::Acquire),
            active_epoch: epoch,
            committed: store
                .committed
                .iter()
                .map(|(key, committed)| PersistedCraqCommitted {
                    key: *key,
                    version: committed.version,
                    request_id: committed.request_id,
                    value: committed.value,
                })
                .collect(),
            pending: store
                .pending
                .iter()
                .flat_map(|(key, entries)| {
                    entries
                        .iter()
                        .map(|(version, (request_id, value))| PersistedCraqPending {
                            key: *key,
                            version: *version,
                            request_id: *request_id,
                            value: *value,
                        })
                })
                .collect(),
            replays: store
                .replays
                .iter()
                .map(|(key, replay)| PersistedCraqReplay {
                    key: key.key,
                    version: key.version,
                    request_id: key.request_id,
                    value: replay.value,
                    request: replay.request,
                    predecessor_delivery_complete: replay.predecessor_delivery_complete,
                })
                .collect(),
            committed_requests: store
                .committed_requests
                .iter()
                .map(|(key, replay)| PersistedCraqReplay {
                    key: key.key,
                    version: key.version,
                    request_id: key.request_id,
                    value: replay.value,
                    request: replay.request,
                    predecessor_delivery_complete: replay.predecessor_delivery_complete,
                })
                .collect(),
            request_origins: self
                .request_origins
                .iter()
                .map(|entry| (*entry.key(), *entry.value()))
                .collect(),
            requests: self
                .requests
                .lock()
                .iter()
                .map(|(request, (operation, replicas))| {
                    (*request, operation.clone(), replicas.clone())
                })
                .collect(),
            commit_indices: self.commit_indices.lock().clone(),
            identity_fences: store
                .identity_fences
                .iter()
                .map(|(key, value_digest)| PersistedCraqIdentityFence {
                    key: key.key,
                    version: key.version,
                    request_id: key.request_id,
                    value_digest: *value_digest,
                })
                .collect(),
        }
    }

    fn recovery_frontiers(&self, epoch: ConfigurationEpoch) -> Vec<RecoveryFrontier> {
        let operations: Vec<_> = self
            .requests
            .lock()
            .values()
            .map(|(operation, _)| operation.clone())
            .filter(|operation| operation.identity.epoch == epoch)
            .collect();
        let mut shards: BTreeSet<_> = self
            .commit_indices
            .lock()
            .targets(epoch)
            .into_iter()
            .map(|progress| progress.shard)
            .collect();
        shards.extend(operations.iter().map(|operation| operation.identity.shard));
        let mut origins = self.manager().members();
        if origins.is_empty() {
            origins.insert(self.cfg.node_id);
        }
        shards
            .into_iter()
            .map(|shard| {
                let mut frontier = RecoveryFrontier::new(epoch, shard, origins.iter().copied());
                for operation in operations
                    .iter()
                    .filter(|operation| operation.identity.shard == shard)
                {
                    frontier.observe(operation.identity.recovery);
                }
                frontier
            })
            .collect()
    }

    fn recovery_snapshot(
        &self,
        epoch: ConfigurationEpoch,
        frontiers: &[RecoveryFrontier],
    ) -> CraqRecoverySnapshot<K, V> {
        let store = self.store.lock();
        let committed: Vec<_> = store
            .committed
            .iter()
            .map(|(key, committed)| {
                let request = committed.request_id.and_then(|request_id| {
                    store
                        .committed_requests
                        .get(&CraqCommitKey {
                            key: *key,
                            version: committed.version,
                            request_id,
                        })
                        .and_then(|replay| replay.request)
                        .or_else(|| self.original_request(request_id))
                });
                CraqRecoveryValue {
                    key: *key,
                    version: committed.version,
                    request_id: committed.request_id,
                    request,
                    value: committed.value,
                }
            })
            .collect();
        let dirty: Vec<_> = store
            .pending
            .iter()
            .flat_map(|(key, entries)| {
                entries
                    .iter()
                    .map(|(version, (request_id, value))| CraqRecoveryValue {
                        key: *key,
                        version: *version,
                        request_id: Some(*request_id),
                        request: store
                            .replays
                            .get(&CraqCommitKey {
                                key: *key,
                                version: *version,
                                request_id: *request_id,
                            })
                            .and_then(|replay| replay.request)
                            .or_else(|| self.original_request(*request_id)),
                        value: *value,
                    })
            })
            .collect();
        let mut reverse_acknowledgments: Vec<_> = store
            .replays
            .iter()
            .map(|(key, replay)| CraqRecoveryReverseAck {
                key: key.key,
                version: key.version,
                request_id: key.request_id,
                value: replay.value,
                request: replay
                    .request
                    .or_else(|| self.original_request(key.request_id)),
                committed: false,
                predecessor_delivery_complete: replay.predecessor_delivery_complete,
            })
            .collect();
        reverse_acknowledgments.extend(store.committed_requests.iter().map(|(key, replay)| {
            CraqRecoveryReverseAck {
                key: key.key,
                version: key.version,
                request_id: key.request_id,
                value: replay.value,
                request: replay
                    .request
                    .or_else(|| self.original_request(key.request_id)),
                committed: true,
                predecessor_delivery_complete: replay.predecessor_delivery_complete,
            }
        }));
        let chain_position = committed
            .iter()
            .map(|entry| entry.version)
            .chain(dirty.iter().map(|entry| entry.version))
            .chain(reverse_acknowledgments.iter().map(|entry| entry.version))
            .max()
            .unwrap_or(0);
        let snapshot_frontiers = if frontiers.is_empty() {
            self.recovery_frontiers(epoch)
        } else {
            frontiers.to_vec()
        };
        CraqRecoverySnapshot {
            chain_epoch: epoch,
            chain_position,
            committed,
            dirty,
            reverse_acknowledgments,
            identity_fences: store
                .identity_fences
                .iter()
                .map(|(key, value_digest)| CraqRecoveryIdentityFence {
                    key: key.key,
                    version: key.version,
                    request_id: key.request_id,
                    value_digest: *value_digest,
                })
                .collect(),
            frontiers: snapshot_frontiers,
            tail_evidence_source: *self.recovery_tail_source.lock(),
            predecessor_evidence_source: *self.recovery_predecessor_source.lock(),
            next_request: self.next_request.load(Ordering::Acquire),
            request_origins: self
                .request_origins
                .iter()
                .map(|entry| (*entry.key(), *entry.value()))
                .collect(),
            requests: self
                .requests
                .lock()
                .iter()
                .map(|(request, (operation, replicas))| {
                    (*request, operation.clone(), replicas.clone())
                })
                .collect(),
            commit_indices: self.commit_indices.lock().clone(),
        }
    }

    fn persist_snapshot(&self, epoch: ConfigurationEpoch) -> Result<(), ChaaparError> {
        crate::consensus::engine::persist_serialized(
            self.storage.lock().as_deref(),
            &self.snapshot(epoch),
        )
        .map_err(|(outcome, message)| self.persistence_error(outcome, message))
    }

    fn restore_state(&self) -> Result<(), ChaaparError> {
        let Some(path) = self.storage.lock().clone() else {
            return Ok(());
        };
        let Some(state) = crate::consensus::engine::load_serialized::<PersistedCraqState<K, V>>(
            &path,
        )
        .map_err(|message| ChaaparError::PersistenceOutcome {
            outcome: chaapar_core::PersistenceOutcome::NotWritten,
            message,
        })?
        else {
            return Ok(());
        };
        if state.active_epoch != self.manager().active_epoch() {
            return Err(ChaaparError::ConsensusFailure(
                "craq persisted epoch is not active".into(),
            ));
        }
        self.next_request
            .store(state.next_request.max(1), Ordering::Release);
        *self.active_epoch.lock() = state.active_epoch;
        let mut store = self.store.lock();
        for entry in state.committed {
            store.committed.insert(
                entry.key,
                CraqCommitted {
                    version: entry.version,
                    request_id: entry.request_id,
                    value: entry.value,
                },
            );
            self.on_commit_put(entry.key, entry.value);
        }
        for entry in state.pending {
            store
                .pending
                .entry(entry.key)
                .or_default()
                .insert(entry.version, (entry.request_id, entry.value));
        }
        for entry in state.replays {
            store.replays.insert(
                CraqCommitKey {
                    key: entry.key,
                    version: entry.version,
                    request_id: entry.request_id,
                },
                CraqReplay {
                    value: entry.value,
                    request: entry.request,
                    predecessor_delivery_complete: entry.predecessor_delivery_complete,
                },
            );
        }
        for entry in state.committed_requests {
            store.committed_requests.insert(
                CraqCommitKey {
                    key: entry.key,
                    version: entry.version,
                    request_id: entry.request_id,
                },
                CraqReplay {
                    value: entry.value,
                    request: entry.request,
                    predecessor_delivery_complete: entry.predecessor_delivery_complete,
                },
            );
        }
        for entry in state.identity_fences {
            store.identity_fences.insert(
                CraqCommitKey {
                    key: entry.key,
                    version: entry.version,
                    request_id: entry.request_id,
                },
                entry.value_digest,
            );
        }
        let committed_fences: Vec<_> = store
            .committed
            .iter()
            .filter_map(|(key, committed)| {
                committed.request_id.map(|request_id| {
                    (
                        CraqCommitKey {
                            key: *key,
                            version: committed.version,
                            request_id,
                        },
                        value_digest(&committed.value),
                    )
                })
            })
            .collect();
        for (key, digest) in committed_fences {
            store.identity_fences.entry(key).or_insert(digest);
        }
        drop(store);
        for (request_id, request) in state.request_origins {
            self.request_origins.insert(request_id, request);
        }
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
        Ok(())
    }

    fn on_commit_put(&self, key: Key<K>, value: Value<V>) {
        self.cache.put(key, value);
    }

    fn next_request_id(&self) -> u64 {
        self.next_request.fetch_add(1, Ordering::Relaxed)
    }

    fn allocate_commit_id(&self, epoch: ConfigurationEpoch, shard: u32) -> CommitId {
        self.commit_indices.lock().allocate(epoch, shard)
    }

    fn configured_predecessors(&self) -> Vec<NodeId> {
        let Some(configuration) = self.manager().configuration() else {
            return self.cfg.predecessor_id.into_iter().collect();
        };
        if configuration.edges.is_empty() {
            return self.cfg.predecessor_id.into_iter().collect();
        }
        configuration
            .edges
            .iter()
            .filter_map(|(source, targets)| targets.contains(&self.cfg.node_id).then_some(*source))
            .collect()
    }

    fn configured_successors(&self) -> Vec<NodeId> {
        let Some(configuration) = self.manager().configuration() else {
            return self.cfg.successor_id.into_iter().collect();
        };
        if configuration.edges.is_empty() {
            return self.cfg.successor_id.into_iter().collect();
        }
        configuration
            .edges
            .get(&self.cfg.node_id)
            .cloned()
            .unwrap_or_default()
    }

    fn predecessor(&self) -> Option<NodeId> {
        self.configured_predecessors().into_iter().next()
    }

    fn successor(&self) -> Option<NodeId> {
        self.configured_successors().into_iter().next()
    }

    fn chain_head(&self) -> NodeId {
        let Some(configuration) = self.manager().configuration() else {
            return self.cfg.head_id;
        };
        if configuration.edges.is_empty() {
            return self.cfg.head_id;
        }
        let nodes: BTreeSet<_> = configuration
            .members
            .iter()
            .copied()
            .chain(configuration.edges.keys().copied())
            .chain(configuration.edges.values().flatten().copied())
            .collect();
        nodes
            .iter()
            .copied()
            .find(|candidate| {
                !configuration
                    .edges
                    .values()
                    .any(|targets| targets.contains(candidate))
            })
            .unwrap_or(self.cfg.head_id)
    }

    fn chain_tail(&self) -> NodeId {
        let Some(configuration) = self.manager().configuration() else {
            return self.cfg.tail_id;
        };
        if configuration.edges.is_empty() {
            return self.cfg.tail_id;
        }
        let nodes: BTreeSet<_> = configuration
            .members
            .iter()
            .copied()
            .chain(configuration.edges.keys().copied())
            .chain(configuration.edges.values().flatten().copied())
            .collect();
        nodes
            .iter()
            .copied()
            .find(|candidate| configuration.edges.get(candidate).is_none_or(Vec::is_empty))
            .unwrap_or(self.cfg.tail_id)
    }

    fn is_predecessor(&self, source: NodeId) -> bool {
        self.configured_predecessors().contains(&source)
    }

    fn is_successor(&self, source: NodeId) -> bool {
        self.configured_successors().contains(&source)
    }

    fn is_head(&self) -> bool {
        self.cfg.node_id == self.chain_head()
    }

    fn is_tail(&self) -> bool {
        self.cfg.node_id == self.chain_tail()
    }

    fn chain_members(&self, ctx: &ReplicationContext<K, V>) -> Vec<NodeId> {
        if let Some(configuration) = self.manager().configuration() {
            if !configuration.edges.is_empty() {
                let tail = self.chain_tail();
                let mut members = vec![self.chain_head()];
                let mut current = members[0];
                for _ in 0..configuration.members.len().saturating_add(1) {
                    if current == tail {
                        break;
                    }
                    let Some(next) = configuration
                        .edges
                        .get(&current)
                        .and_then(|targets| targets.first())
                        .copied()
                    else {
                        break;
                    };
                    if members.contains(&next) {
                        break;
                    }
                    members.push(next);
                    current = next;
                }
                if !members.contains(&self.cfg.node_id) {
                    members.push(self.cfg.node_id);
                }
                if !members.contains(&tail) {
                    members.push(tail);
                }
                members.sort_unstable();
                members.dedup();
                return members;
            }
        }
        let configured = self.manager().members();
        if !configured.is_empty() {
            return configured.into_iter().collect();
        }
        let mut members = vec![self.cfg.head_id];
        let mut current = self.cfg.head_id;
        let limit = self.manager().members().len().max(2).saturating_add(1);
        for _ in 0..limit {
            if current == self.cfg.tail_id {
                break;
            }
            let Some(next) = ctx.overlay.out_edges(current).into_iter().next() else {
                break;
            };
            if members.contains(&next) {
                break;
            }
            members.push(next);
            current = next;
        }
        if !members.contains(&ctx.node_id) {
            members.push(ctx.node_id);
        }
        if !members.contains(&self.cfg.tail_id) {
            members.push(self.cfg.tail_id);
        }
        members.sort_unstable();
        members.dedup();
        members
    }

    async fn send_to(
        &self,
        target: NodeId,
        msg: ConsensusMessage<K, V>,
        token: ServiceToken,
    ) -> Result<(), ChaaparError> {
        self.revalidate(token)?;
        if let Err(error) = self
            .transport
            .send(target, versioned_consensus(token.epoch, msg))
            .await
        {
            match error {
                TransportError::Network(message) => {
                    self.manager()
                        .suspect(target, FaultObservation::transport_failure(&message));
                    return Err(ChaaparError::Network(message));
                }
                TransportError::Recoverable(message) => {
                    return Err(ChaaparError::Network(message));
                }
                TransportError::Serde(message) => return Err(ChaaparError::Serde(message)),
                TransportError::Unauthenticated => {
                    self.manager().suspect(
                        target,
                        FaultObservation::transport_failure("authenticated source unavailable"),
                    );
                    return Err(ChaaparError::Network(
                        "authenticated source unavailable".into(),
                    ));
                }
            }
        }
        self.revalidate(token)
    }

    fn begin_state_transfer(&self, epoch: ConfigurationEpoch) {
        let mut sources = HashSet::new();
        sources.extend(self.configured_predecessors());
        if !self.is_tail() {
            sources.insert(self.chain_tail());
        }
        *self.recovery_sources.lock() = sources.clone();
        self.recovery_received.lock().clear();
        *self.recovery_frontiers.lock() = Vec::new();
        *self.recovery_tail_source.lock() = None;
        *self.recovery_predecessor_source.lock() = None;
        self.recovery_state_transfer_complete
            .store(false, Ordering::Release);
        let manager = self.manager();
        let transport = self.transport.clone();
        let from = self.cfg.node_id;
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        for source in sources {
            let manager = manager.clone();
            let transport = transport.clone();
            handle.spawn(async move {
                let Ok(token) = manager.acquire_service_token(epoch) else {
                    return;
                };
                if manager.revalidate(token).is_err() {
                    return;
                }
                if let Err(error) = transport
                    .send(
                        source,
                        versioned_consensus(
                            epoch,
                            ConsensusMessage::CraqStateTransferRequest { from },
                        ),
                    )
                    .await
                {
                    manager.suspect(
                        source,
                        FaultObservation::transport_failure(error.to_string()),
                    );
                }
            });
        }
    }

    fn remember_request(&self, request_id: u64, request: ClientRequestId) {
        self.request_origins.insert(request_id, request);
    }

    fn original_request(&self, request_id: u64) -> Option<ClientRequestId> {
        self.request_origins
            .get(&request_id)
            .map(|entry| *entry.value())
    }

    fn write_message(
        &self,
        key: Key<K>,
        value: Value<V>,
        version: u64,
        request_id: u64,
        from: NodeId,
    ) -> ConsensusMessage<K, V> {
        if let Some(request) = self.original_request(request_id) {
            ConsensusMessage::CraqWriteOrdered {
                key,
                value,
                version,
                request_id,
                request,
                from,
            }
        } else {
            ConsensusMessage::CraqWrite {
                key,
                value,
                version,
                request_id,
                from,
            }
        }
    }

    fn commit_message(
        &self,
        key: Key<K>,
        version: u64,
        request_id: u64,
        from: NodeId,
    ) -> ConsensusMessage<K, V> {
        if let Some(request) = self.original_request(request_id) {
            ConsensusMessage::CraqCommitOrdered {
                key,
                version,
                request_id,
                request,
                from,
            }
        } else {
            ConsensusMessage::CraqCommit {
                key,
                version,
                request_id,
                from,
            }
        }
    }

    fn commit_ack_message(
        &self,
        key: Key<K>,
        version: u64,
        request_id: u64,
        from: NodeId,
    ) -> ConsensusMessage<K, V> {
        if let Some(request) = self.original_request(request_id) {
            ConsensusMessage::CraqCommitAckOrdered {
                key,
                version,
                request_id,
                request,
                from,
            }
        } else {
            ConsensusMessage::CraqCommitAck {
                key,
                version,
                request_id,
                from,
            }
        }
    }

    async fn forward_pending(&self, key: Key<K>, token: ServiceToken) -> Result<(), ChaaparError> {
        let next = {
            let store = self.store.lock();
            let committed = store
                .latest_committed(&key)
                .map(|(version, _)| version)
                .unwrap_or(0);
            store.pending.get(&key).and_then(|pending| {
                pending
                    .get(&committed.saturating_add(1))
                    .map(|(request_id, value)| (committed.saturating_add(1), *request_id, *value))
            })
        };
        let Some((version, request_id, value)) = next else {
            return Ok(());
        };
        let commit_key = CraqCommitKey {
            key,
            version,
            request_id,
        };
        {
            let mut forwarded = self.forwarded.lock();
            if !forwarded.insert(commit_key) {
                return Ok(());
            }
        }
        let result = if let Some(successor) = self.successor() {
            self.send_to(
                successor,
                self.write_message(key, value, version, request_id, self.cfg.node_id),
                token,
            )
            .await
        } else if let Some(predecessor) = self.predecessor() {
            self.send_to(
                predecessor,
                self.commit_message(key, version, request_id, self.cfg.node_id),
                token,
            )
            .await
        } else {
            let previous = self.store.lock().clone();
            let committed = {
                let mut store = self.store.lock();
                store.commit_version(&key, version, request_id)
            };
            if committed {
                match self.persist_snapshot(token.epoch) {
                    Ok(()) => {
                        self.on_commit_put(key, value);
                        Ok(())
                    }
                    Err(error) => {
                        if matches!(
                            error,
                            ChaaparError::PersistenceOutcome {
                                outcome: chaapar_core::PersistenceOutcome::NotWritten,
                                ..
                            }
                        ) {
                            *self.store.lock() = previous;
                        }
                        Err(error)
                    }
                }
            } else {
                Err(ChaaparError::ConsensusFailure(
                    "craq: stale or conflicting commit".into(),
                ))
            }
        };
        if result.is_err() {
            self.forwarded.lock().remove(&commit_key);
        }
        result
    }

    fn durable_commit(
        &self,
        key: &Key<K>,
        version: u64,
        request_id: u64,
        predecessor_delivery_complete: bool,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ChaaparError> {
        let previous = self.store.lock().clone();
        if !self.store.lock().commit_version_with_delivery(
            key,
            version,
            request_id,
            predecessor_delivery_complete,
        ) {
            return Err(ChaaparError::ConsensusFailure(
                "craq: stale or conflicting commit".into(),
            ));
        }
        let committed_value = self.store.lock().latest_committed(key);
        if let Err(error) = self.persist_snapshot(epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: chaapar_core::PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.store.lock() = previous;
            }
            return Err(error);
        }
        if let Some((_, value)) = committed_value {
            self.on_commit_put(*key, value);
        }
        Ok(())
    }

    fn local_committed(&self, key: &Key<K>) -> Option<Value<V>> {
        let store = self.store.lock();
        store.latest_committed(key).map(|(_, v)| v)
    }

    fn register_commit_waiter(
        &self,
        request_id: u64,
    ) -> (oneshot::Receiver<()>, WaiterCleanup<'_, ()>) {
        let (tx, rx) = oneshot::channel();
        self.pending_writes.insert(request_id, tx);
        (
            rx,
            WaiterCleanup {
                waiters: &self.pending_writes,
                request_id,
            },
        )
    }

    fn register_read_waiter(
        &self,
        request_id: u64,
    ) -> (
        oneshot::Receiver<(u64, Value<V>)>,
        WaiterCleanup<'_, (u64, Value<V>)>,
    ) {
        let (tx, rx) = oneshot::channel();
        self.pending_reads.insert(request_id, tx);
        (
            rx,
            WaiterCleanup {
                waiters: &self.pending_reads,
                request_id,
            },
        )
    }

    fn register_durable_ack(
        &self,
        commit_key: CraqCommitKey<K>,
        expected: impl IntoIterator<Item = NodeId>,
    ) {
        let expected: HashSet<_> = expected.into_iter().collect();
        self.durable_ack_expected
            .insert(commit_key, expected.clone());
        self.durable_ack_received
            .insert(commit_key, HashSet::from([self.cfg.node_id]));
        self.durable_ack_notify
            .insert(commit_key, Arc::new(tokio::sync::Notify::new()));
    }

    fn record_durable_ack(&self, commit_key: CraqCommitKey<K>, from: NodeId) -> bool {
        let Some(expected) = self.durable_ack_expected.get(&commit_key) else {
            return false;
        };
        if !expected.contains(&from) {
            return false;
        }
        let complete = self
            .durable_ack_received
            .entry(commit_key)
            .or_default()
            .insert(from);
        if let Some(notify) = self.durable_ack_notify.get(&commit_key) {
            notify.notify_waiters();
        }
        complete
    }

    fn durable_replicas(&self, commit_key: CraqCommitKey<K>) -> Vec<NodeId> {
        let mut replicas = self
            .durable_ack_received
            .get(&commit_key)
            .map(|received| received.iter().copied().collect::<Vec<_>>())
            .unwrap_or_default();
        replicas.sort_unstable();
        replicas.dedup();
        replicas
    }

    fn durable_ack_complete(&self, commit_key: CraqCommitKey<K>) -> bool {
        let expected = self
            .durable_ack_expected
            .get(&commit_key)
            .map(|expected| expected.len())
            .unwrap_or(1);
        self.durable_ack_received
            .get(&commit_key)
            .is_some_and(|received| received.len() >= expected)
    }

    fn release_write_if_durable(&self, commit_key: CraqCommitKey<K>) {
        if !self.durable_ack_expected.contains_key(&commit_key)
            || self.durable_ack_complete(commit_key)
        {
            if let Some((_, tx)) = self.pending_writes.remove(&commit_key.request_id) {
                let _ = tx.send(());
            }
        }
    }

    fn finalize_write_waiter(&self, request_id: u64) {
        self.pending_writes.remove(&request_id);
    }

    fn finalize_write_error(
        &self,
        _key: &Key<K>,
        _version: u64,
        request_id: u64,
        _error: &ChaaparError,
    ) {
        self.finalize_write_waiter(request_id);
    }

    fn clear_durable_ack(&self, commit_key: CraqCommitKey<K>) {
        self.durable_ack_expected.remove(&commit_key);
        self.durable_ack_received.remove(&commit_key);
        self.durable_ack_notify.remove(&commit_key);
    }

    fn authenticated_source_allowed(
        &self,
        source: NodeId,
        message: &ConsensusMessage<K, V>,
    ) -> bool {
        let manager = self.manager();
        let members = manager.members();
        let member = members.is_empty() || members.contains(&source);
        let role = match message {
            ConsensusMessage::CraqWrite { .. }
            | ConsensusMessage::CraqWriteOrdered { .. }
            | ConsensusMessage::CraqRead { .. }
                if !self.is_tail() =>
            {
                self.is_predecessor(source)
            }
            ConsensusMessage::CraqRead { .. } => {
                self.is_predecessor(source)
                    || self.chain_head() == source
                    || members.is_empty()
                    || members.contains(&source)
            }
            ConsensusMessage::CraqCommit { .. } | ConsensusMessage::CraqCommitOrdered { .. } => {
                self.is_successor(source) || (self.is_tail() && self.is_predecessor(source))
            }
            ConsensusMessage::CraqCommitAck { .. }
            | ConsensusMessage::CraqCommitAckOrdered { .. } => self.is_predecessor(source),
            ConsensusMessage::CraqDurableAck { .. } => {
                self.is_head()
                    && (source == self.chain_tail()
                        || self.is_successor(source)
                        || members.is_empty()
                        || members.contains(&source))
            }
            ConsensusMessage::CraqReadResp { .. } => self.chain_tail() == source,
            ConsensusMessage::CraqStateTransfer { .. } => {
                self.is_predecessor(source) || self.chain_tail() == source
            }
            ConsensusMessage::CraqStateTransferRequest { .. } => {
                self.is_predecessor(source)
                    || self.is_successor(source)
                    || self.chain_tail() == source
                    || self.chain_head() == source
            }
            _ => true,
        };
        if !member || !role {
            return false;
        }
        if matches!(message, ConsensusMessage::CraqStateTransferRequest { .. }) {
            manager.edge_allowed(self.cfg.node_id, source)
                || self.is_predecessor(source)
                || self.is_successor(source)
                || self.chain_tail() == source
        } else {
            manager.edge_allowed(source, self.cfg.node_id)
                || matches!(message, ConsensusMessage::CraqStateTransfer { .. })
                    && (self.is_predecessor(source) || self.chain_tail() == source)
        }
    }

    fn validate_recovery_snapshot_contents(
        &self,
        state: &CraqRecoverySnapshot<K, V>,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if state.chain_epoch != epoch || state.next_request == 0 {
            return Err(ProtocolError::EpochTransition {
                old: state.chain_epoch,
                new: epoch,
            });
        }
        if state
            .frontiers
            .iter()
            .any(|frontier| frontier.epoch != epoch)
        {
            return Err(ProtocolError::RecoveryPending(
                "craq recovery snapshot contains a stale frontier".into(),
            ));
        }
        if state
            .tail_evidence_source
            .is_some_and(|source| source != self.chain_tail())
            || state
                .predecessor_evidence_source
                .is_some_and(|source| !self.is_predecessor(source))
        {
            return Err(ProtocolError::RecoveryPending(
                "craq recovery snapshot contains evidence for the wrong chain role".into(),
            ));
        }
        if !state.committed.is_empty() && state.tail_evidence_source != Some(self.chain_tail()) {
            return Err(ProtocolError::RecoveryPending(
                "craq committed state has no configured tail evidence".into(),
            ));
        }
        if !state.dirty.is_empty()
            && !self.is_head()
            && state.predecessor_evidence_source != self.predecessor()
        {
            return Err(ProtocolError::RecoveryPending(
                "craq dirty state has no configured predecessor evidence".into(),
            ));
        }

        let mut committed = HashMap::new();
        for entry in &state.committed {
            if entry.version == 0 || committed.insert(entry.key, entry).is_some() {
                return Err(ProtocolError::RecoveryPending(
                    "craq recovery snapshot contains duplicate committed values".into(),
                ));
            }
        }
        let mut dirty = HashMap::new();
        for entry in &state.dirty {
            if entry.version == 0
                || entry.request_id.is_none()
                || dirty.insert((entry.key, entry.version), entry).is_some()
            {
                return Err(ProtocolError::RecoveryPending(
                    "craq recovery snapshot contains invalid dirty values".into(),
                ));
            }
            if committed
                .get(&entry.key)
                .is_some_and(|committed| entry.version <= committed.version)
            {
                return Err(ProtocolError::RecoveryPending(
                    "craq dirty value is not newer than the committed tail".into(),
                ));
            }
        }
        let mut fences = HashMap::new();
        for fence in &state.identity_fences {
            let key = CraqCommitKey {
                key: fence.key,
                version: fence.version,
                request_id: fence.request_id,
            };
            if fences.insert(key, fence.value_digest).is_some() {
                return Err(ProtocolError::RecoveryPending(
                    "craq recovery snapshot contains duplicate identity fences".into(),
                ));
            }
        }
        for reverse in &state.reverse_acknowledgments {
            let key = CraqCommitKey {
                key: reverse.key,
                version: reverse.version,
                request_id: reverse.request_id,
            };
            if reverse.version == 0
                || !reverse.committed
                    && dirty
                        .get(&(reverse.key, reverse.version))
                        .is_none_or(|entry| {
                            entry.request_id != Some(reverse.request_id)
                                || entry.value != reverse.value
                        })
                || reverse.committed
                    && !committed.get(&reverse.key).is_some_and(|entry| {
                        entry.version == reverse.version
                            && entry.request_id == Some(reverse.request_id)
                            && entry.value == reverse.value
                    })
                    && !fences.contains_key(&key)
            {
                return Err(ProtocolError::RecoveryPending(
                    "craq recovery snapshot contains invalid reverse acknowledgment".into(),
                ));
            }
        }
        for entry in &state.committed {
            let Some(request_id) = entry.request_id else {
                return Err(ProtocolError::RecoveryPending(
                    "craq committed value has no durable request identity".into(),
                ));
            };
            let key = CraqCommitKey {
                key: entry.key,
                version: entry.version,
                request_id,
            };
            if !fences
                .get(&key)
                .is_some_and(|digest| *digest == value_digest(&entry.value))
            {
                return Err(ProtocolError::RecoveryPending(
                    "craq committed value lacks reverse-commit evidence".into(),
                ));
            }
        }
        for fence in &state.identity_fences {
            let known_value = state
                .committed
                .iter()
                .find(|entry| {
                    entry.key == fence.key
                        && entry.version == fence.version
                        && entry.request_id == Some(fence.request_id)
                })
                .map(|entry| entry.value)
                .or_else(|| {
                    state
                        .dirty
                        .iter()
                        .find(|entry| {
                            entry.key == fence.key
                                && entry.version == fence.version
                                && entry.request_id == Some(fence.request_id)
                        })
                        .map(|entry| entry.value)
                });
            if known_value.is_some_and(|value| value_digest(&value) != fence.value_digest) {
                return Err(ProtocolError::RecoveryPending(
                    "craq identity fence does not match its value".into(),
                ));
            }
        }
        let max_position = state
            .committed
            .iter()
            .map(|entry| entry.version)
            .chain(state.dirty.iter().map(|entry| entry.version))
            .chain(
                state
                    .reverse_acknowledgments
                    .iter()
                    .map(|entry| entry.version),
            )
            .max()
            .unwrap_or(0);
        if state.chain_position < max_position {
            return Err(ProtocolError::RecoveryPending(
                "craq recovery snapshot chain position trails its values".into(),
            ));
        }
        for (_, operation, _) in &state.requests {
            if operation.identity.epoch != epoch {
                return Err(ProtocolError::RecoveryPending(
                    "craq recovery snapshot contains invalid operation identity".into(),
                ));
            }
            let ProtocolPosition::Craq {
                chain_epoch,
                version,
            } = operation.protocol_position
            else {
                return Err(ProtocolError::RecoveryPending(
                    "craq recovery snapshot contains a non-CRAQ operation position".into(),
                ));
            };
            if chain_epoch != epoch.0
                || !state.committed.iter().any(|entry| {
                    entry.key == operation.key
                        && entry.version == version
                        && entry.request == Some(operation.identity.request)
                        && entry.value == operation.value
                })
            {
                return Err(ProtocolError::RecoveryPending(
                    "craq recovery operation is absent from committed tail evidence".into(),
                ));
            }
        }
        Ok(())
    }

    fn recovery_protocol_message(
        token: RecoveryToken,
        target: NodeId,
        grant: chaapar_core::RecoverySourceGrant,
        message: CraqRecoveryMessage<K, V>,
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

    fn install_recovery_state(
        &self,
        source: NodeId,
        token: RecoveryToken,
        state: CraqRecoverySnapshot<K, V>,
    ) -> Result<(), ChaaparError> {
        if state.chain_epoch != token.epoch
            || (source == self.chain_tail()
                && !state.committed.is_empty()
                && state.tail_evidence_source != Some(self.chain_tail()))
            || (self.is_predecessor(source)
                && !state.dirty.is_empty()
                && state.predecessor_evidence_source.is_none())
        {
            return Err(ChaaparError::ConsensusFailure(
                "craq recovery source state does not match its chain role".into(),
            ));
        }
        let previous = self.store.lock().clone();
        let mut installed = Vec::new();
        {
            let mut store = self.store.lock();
            for entry in state.committed {
                if store.committed.get(&entry.key).is_some_and(|current| {
                    current.version > entry.version
                        || (current.version == entry.version
                            && (current.value != entry.value
                                || current.request_id != entry.request_id))
                }) {
                    return Err(ChaaparError::ConsensusFailure(
                        "craq recovery source contains a conflicting committed value".into(),
                    ));
                }
                store.committed.insert(
                    entry.key,
                    CraqCommitted {
                        version: entry.version,
                        request_id: entry.request_id,
                        value: entry.value,
                    },
                );
                if let Some(request_id) = entry.request_id {
                    let key = CraqCommitKey {
                        key: entry.key,
                        version: entry.version,
                        request_id,
                    };
                    store
                        .identity_fences
                        .insert(key, value_digest(&entry.value));
                }
                installed.push((entry.key, entry.value));
            }
            for entry in state.dirty {
                let Some(request_id) = entry.request_id else {
                    return Err(ChaaparError::ConsensusFailure(
                        "craq recovery dirty value has no request identity".into(),
                    ));
                };
                if store.committed.get(&entry.key).is_some_and(|committed| {
                    entry.version <= committed.version
                        && (entry.version < committed.version
                            || committed.request_id != Some(request_id)
                            || committed.value != entry.value)
                }) || store
                    .pending
                    .get(&entry.key)
                    .and_then(|pending| pending.get(&entry.version))
                    .is_some_and(|(current_request, current_value)| {
                        *current_request != request_id || *current_value != entry.value
                    })
                {
                    return Err(ChaaparError::ConsensusFailure(
                        "craq recovery source contains a conflicting dirty value".into(),
                    ));
                }
                store
                    .pending
                    .entry(entry.key)
                    .or_default()
                    .insert(entry.version, (request_id, entry.value));
                store.replays.insert(
                    CraqCommitKey {
                        key: entry.key,
                        version: entry.version,
                        request_id,
                    },
                    CraqReplay {
                        value: entry.value,
                        request: entry.request,
                        predecessor_delivery_complete: false,
                    },
                );
            }
            for entry in state.reverse_acknowledgments {
                let key = CraqCommitKey {
                    key: entry.key,
                    version: entry.version,
                    request_id: entry.request_id,
                };
                let replay = CraqReplay {
                    value: entry.value,
                    request: entry.request,
                    predecessor_delivery_complete: entry.predecessor_delivery_complete,
                };
                if entry.committed {
                    store.committed_requests.insert(key, replay);
                } else {
                    store.replays.insert(key, replay);
                }
            }
            for fence in state.identity_fences {
                store.identity_fences.insert(
                    CraqCommitKey {
                        key: fence.key,
                        version: fence.version,
                        request_id: fence.request_id,
                    },
                    fence.value_digest,
                );
            }
        }
        for (request, operation, replicas) in state.requests {
            self.requests
                .lock()
                .entry(request)
                .or_insert((operation.clone(), replicas));
            self.commit_indices.lock().observe(operation.commit_id());
        }
        *self.recovery_frontiers.lock() = state.frontiers;
        for (request_id, request) in state.request_origins {
            self.request_origins.insert(request_id, request);
        }
        if let Err(error) = self.persist_snapshot(token.epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: chaapar_core::PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.store.lock() = previous;
            }
            return Err(error);
        }
        for (key, value) in installed {
            self.on_commit_put(key, value);
        }
        if source == self.chain_tail() {
            *self.recovery_tail_source.lock() = Some(source);
        }
        if self.is_predecessor(source) {
            *self.recovery_predecessor_source.lock() = Some(source);
        }
        self.recovery_received.lock().insert(source);
        let sources = self.recovery_sources.lock();
        if sources.is_empty()
            || sources
                .iter()
                .all(|candidate| self.recovery_received.lock().contains(candidate))
        {
            self.recovery_state_transfer_complete
                .store(true, Ordering::Release);
            self.recovery_notify.notify_waiters();
        }
        Ok(())
    }

    fn validate_recovered_store(&self, epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        let store = self.store.lock().clone();
        if *self.active_epoch.lock() != epoch || self.manager().active_epoch() != epoch {
            return Err(ProtocolError::EpochTransition {
                old: *self.active_epoch.lock(),
                new: epoch,
            });
        }
        if !store.committed.is_empty()
            && *self.recovery_tail_source.lock() != Some(self.chain_tail())
        {
            return Err(ProtocolError::RecoveryPending(
                "craq committed state is absent from tail evidence".into(),
            ));
        }
        if !store.pending.is_empty()
            && !self.is_head()
            && *self.recovery_predecessor_source.lock() != self.predecessor()
        {
            return Err(ProtocolError::RecoveryPending(
                "craq dirty state is absent from predecessor evidence".into(),
            ));
        }
        for (key, pending) in &store.pending {
            let committed_version = store.committed.get(key).map_or(0, |entry| entry.version);
            for (version, (request_id, value)) in pending {
                if *version <= committed_version
                    || !store
                        .replays
                        .get(&CraqCommitKey {
                            key: *key,
                            version: *version,
                            request_id: *request_id,
                        })
                        .is_some_and(|replay| replay.value == *value)
                {
                    return Err(ProtocolError::RecoveryPending(
                        "craq dirty value has no matching replay".into(),
                    ));
                }
            }
        }
        for (key, committed) in &store.committed {
            let Some(request_id) = committed.request_id else {
                return Err(ProtocolError::RecoveryPending(
                    "craq committed state has no request identity".into(),
                ));
            };
            let commit_key = CraqCommitKey {
                key: *key,
                version: committed.version,
                request_id,
            };
            if !store
                .identity_fences
                .get(&commit_key)
                .is_some_and(|digest| *digest == value_digest(&committed.value))
                || store
                    .committed_requests
                    .get(&commit_key)
                    .is_some_and(|replay| {
                        replay.value != committed.value || !replay.predecessor_delivery_complete
                    })
            {
                return Err(ProtocolError::RecoveryPending(
                    "craq committed state has incomplete reverse evidence".into(),
                ));
            }
        }
        if !store.replays.is_empty()
            || store
                .committed_requests
                .values()
                .any(|replay| !replay.predecessor_delivery_complete)
        {
            return Err(ProtocolError::RecoveryPending(
                "craq recovery has unresolved reverse replays".into(),
            ));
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
                "craq durable per-shard stream is incomplete".into(),
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl<const K: usize, const V: usize, const L: usize, const B: usize> ReplicationEngine<K, V, L, B>
    for Craq<K, V, L, B>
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
        if !self.authenticated_source_allowed(source, &message) {
            return Err(ChaaparError::SenderRejected(format!(
                "CRAQ sender {source} is not a configured chain role"
            )));
        }
        let token = self.service_token(manager.active_epoch())?;
        let is_commit = matches!(
            &message,
            ConsensusMessage::CraqCommit { .. }
                | ConsensusMessage::CraqCommitOrdered { .. }
                | ConsensusMessage::CraqCommitAck { .. }
                | ConsensusMessage::CraqCommitAckOrdered { .. }
        );
        match self.on_message_with_token(message, token).await {
            Err(ChaaparError::ConsensusFailure(error))
                if is_commit && error.contains("craq: stale or conflicting commit") =>
            {
                Ok(vec![])
            }
            result => result,
        }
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
        if !self.authenticated_source_allowed(source, &message) {
            return Err(ChaaparError::SenderRejected(format!(
                "CRAQ sender {source} is not a configured chain role"
            )));
        }
        let is_commit = matches!(
            &message,
            ConsensusMessage::CraqCommit { .. }
                | ConsensusMessage::CraqCommitOrdered { .. }
                | ConsensusMessage::CraqCommitAck { .. }
                | ConsensusMessage::CraqCommitAckOrdered { .. }
        );
        match self.on_message_with_token(message, token).await {
            Err(ChaaparError::ConsensusFailure(error))
                if is_commit && error.contains("craq: stale or conflicting commit") =>
            {
                Ok(vec![])
            }
            result => result,
        }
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
                "craq recovery envelope epoch does not match its token".into(),
            ));
        }
        let manager = self.manager();
        if manager.is_serving() {
            if manager.active_epoch() != token.epoch {
                return Err(ChaaparError::ConsensusFailure(
                    "craq recovery message has a stale epoch".into(),
                ));
            }
        } else {
            manager
                .revalidate_recovery(token)
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
        }
        if source == self.cfg.node_id
            || manager.lease_expired(source)
            || (!manager.members().is_empty() && !manager.members().contains(&source))
        {
            return Err(ChaaparError::SenderRejected(
                "craq recovery source is not an active member".into(),
            ));
        }
        let RecoveryMessage::Protocol {
            session_id,
            target_epoch,
            recovery_only,
            payload,
        } = message
        else {
            return Err(ChaaparError::ConsensusFailure(
                "craq: unsupported recovery message".into(),
            ));
        };
        if !recovery_only || session_id != token.session_id || target_epoch != token.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "craq: invalid recovery envelope".into(),
            ));
        }
        let message: CraqRecoveryMessage<K, V> = bincode::deserialize(&payload)
            .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
        let reply = match message {
            CraqRecoveryMessage::StateRequest { from } => {
                if from != source
                    || (!self.is_successor(source)
                        && !self.is_predecessor(source)
                        && !(self.is_tail() && manager.members().contains(&source)))
                {
                    return Err(ChaaparError::SenderRejected(
                        "craq recovery request is not under the successor configuration".into(),
                    ));
                }
                CraqRecoveryMessage::State {
                    from: self.cfg.node_id,
                    snapshot: self.recovery_snapshot(token.epoch, &[]),
                }
            }
            CraqRecoveryMessage::State { from, snapshot } => {
                if from != source || (!self.is_predecessor(source) && source != self.chain_tail()) {
                    return Err(ChaaparError::SenderRejected(
                        "craq recovery state source is not a predecessor or tail".into(),
                    ));
                }
                self.install_recovery_state(source, token, snapshot)?;
                return Ok(Vec::new());
            }
        };
        Ok(vec![RecoveryMessage::Protocol {
            session_id: token.session_id,
            target_epoch: token.epoch,
            recovery_only: true,
            payload: bincode::serialize(&reply)
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?,
        }])
    }

    fn set_log_manager(&self, log: Option<Arc<LogManager<K, V>>>) {
        let _ = log;
    }

    fn requires_background_loop(&self) -> bool {
        true
    }

    async fn on_message(
        &self,
        msg: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        let service_token = self.service_token(self.manager().active_epoch())?;
        self.on_message_with_token(msg, service_token).await
    }

    async fn on_message_with_token(
        &self,
        msg: ConsensusMessage<K, V>,
        service_token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.revalidate(service_token)?;
        let msg = match msg {
            ConsensusMessage::CraqWriteOrdered {
                key,
                value,
                version,
                request_id,
                request,
                from,
            } => {
                self.remember_request(request_id, request);
                ConsensusMessage::CraqWrite {
                    key,
                    value,
                    version,
                    request_id,
                    from,
                }
            }
            ConsensusMessage::CraqCommitOrdered {
                key,
                version,
                request_id,
                request,
                from,
            } => {
                self.remember_request(request_id, request);
                ConsensusMessage::CraqCommit {
                    key,
                    version,
                    request_id,
                    from,
                }
            }
            ConsensusMessage::CraqCommitAckOrdered {
                key,
                version,
                request_id,
                request,
                from,
            } => {
                self.remember_request(request_id, request);
                ConsensusMessage::CraqCommitAck {
                    key,
                    version,
                    request_id,
                    from,
                }
            }
            message => message,
        };
        match msg {
            ConsensusMessage::CraqWrite {
                key,
                value,
                version,
                request_id,
                from,
            } => {
                if !self.is_predecessor(from) && from != self.cfg.node_id {
                    return Err(ChaaparError::SenderRejected(
                        "craq write source is not the configured predecessor".into(),
                    ));
                }
                if self.is_predecessor(from) {
                    *self.recovery_predecessor_source.lock() = Some(from);
                }
                let previous = self.store.lock().clone();
                {
                    let mut store = self.store.lock();
                    match store.insert_pending_checked(key, version, request_id, value) {
                        Ok(PendingInsert::CommittedDuplicate) => return Ok(vec![]),
                        Ok(PendingInsert::Inserted | PendingInsert::PendingDuplicate) => {}
                        Err(()) => {
                            return Err(ChaaparError::ConsensusFailure(
                                "craq: conflicting write".into(),
                            ));
                        }
                    }
                }
                if let Some(request) = self.original_request(request_id) {
                    if let Some(replay) = self.store.lock().replays.get_mut(&CraqCommitKey {
                        key,
                        version,
                        request_id,
                    }) {
                        replay.request = Some(request);
                    }
                }
                if let Err(error) = self.persist_snapshot(service_token.epoch) {
                    if matches!(
                        error,
                        ChaaparError::PersistenceOutcome {
                            outcome: chaapar_core::PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        *self.store.lock() = previous;
                    }
                    return Err(error);
                }
                if let Some(successor) = self.successor() {
                    self.send_to(
                        successor,
                        self.write_message(key, value, version, request_id, self.cfg.node_id),
                        service_token,
                    )
                    .await?;
                } else if let Some(predecessor) = self.predecessor() {
                    self.send_to(
                        predecessor,
                        self.commit_message(key, version, request_id, self.cfg.node_id),
                        service_token,
                    )
                    .await?;
                } else {
                    let previous = self.store.lock().clone();
                    let committed = {
                        let mut store = self.store.lock();
                        store.commit_version(&key, version, request_id)
                    };
                    if !committed {
                        return Err(ChaaparError::ConsensusFailure(
                            "craq: stale or conflicting commit".into(),
                        ));
                    }
                    match self.persist_snapshot(service_token.epoch) {
                        Ok(()) => {
                            *self.recovery_tail_source.lock() = Some(self.chain_tail());
                            self.on_commit_put(key, value)
                        }
                        Err(error) => {
                            if matches!(
                                error,
                                ChaaparError::PersistenceOutcome {
                                    outcome: chaapar_core::PersistenceOutcome::NotWritten,
                                    ..
                                }
                            ) {
                                *self.store.lock() = previous;
                            }
                            return Err(error);
                        }
                    }
                }
            }
            ConsensusMessage::CraqCommit {
                key,
                version,
                request_id,
                from,
            } => {
                let source_allowed = self.successor().is_some_and(|successor| successor == from)
                    || (self.successor().is_none()
                        && (self.is_predecessor(from) || from == self.cfg.node_id));
                if !source_allowed {
                    return Err(ChaaparError::SenderRejected(
                        "craq reverse commit source is not the configured successor".into(),
                    ));
                }
                let commit_key = CraqCommitKey {
                    key,
                    version,
                    request_id,
                };
                let committed_duplicate = {
                    let store = self.store.lock();
                    let pending_matches = store
                        .pending
                        .get(&key)
                        .and_then(|pending| pending.get(&version))
                        .is_some_and(|(request, _)| *request == request_id);
                    if store.committed_requests.contains_key(&commit_key)
                        || store.identity_fences.contains_key(&commit_key)
                        || store.committed.get(&key).is_some_and(|committed| {
                            version == committed.version && committed.request_id == Some(request_id)
                        })
                    {
                        true
                    } else if store.committed_requests.keys().any(|existing| {
                        existing.key == key
                            && (existing.version == version || existing.request_id == request_id)
                    }) || store
                        .pending
                        .get(&key)
                        .and_then(|pending| pending.get(&version))
                        .is_some_and(|(request, _)| *request != request_id)
                        || store.committed.get(&key).is_some_and(|committed| {
                            version == committed.version && committed.request_id != Some(request_id)
                        })
                    {
                        return Err(ChaaparError::ConsensusFailure(
                            "craq: stale or conflicting commit".into(),
                        ));
                    } else {
                        // A compacted completed tombstone is represented by a newer committed version.
                        store.committed.get(&key).is_some_and(|committed| {
                            version < committed.version && !pending_matches
                        })
                    }
                };
                if committed_duplicate {
                    let retry_predecessor = self.predecessor().filter(|_| {
                        self.store
                            .lock()
                            .committed_requests
                            .get(&commit_key)
                            .is_some_and(|replay| !replay.predecessor_delivery_complete)
                    });
                    if let Some(pred) = retry_predecessor {
                        self.send_to(
                            pred,
                            self.commit_message(key, version, request_id, self.cfg.node_id),
                            service_token,
                        )
                        .await?;
                    } else {
                        self.send_to(
                            from,
                            self.commit_ack_message(key, version, request_id, self.cfg.node_id),
                            service_token,
                        )
                        .await?;
                        if self.predecessor().is_none() {
                            self.record_durable_ack(commit_key, self.cfg.node_id);
                            self.release_write_if_durable(commit_key);
                        }
                    }
                    self.forward_pending(key, service_token).await?;
                    return Ok(vec![]);
                }
                if let Some(pred) = self.predecessor() {
                    self.persist_snapshot(service_token.epoch)?;
                    self.send_to(
                        pred,
                        self.commit_message(key, version, request_id, self.cfg.node_id),
                        service_token,
                    )
                    .await?;
                    return Ok(vec![]);
                }
                self.durable_commit(&key, version, request_id, true, service_token.epoch)?;
                *self.recovery_tail_source.lock() = Some(self.chain_tail());
                self.record_durable_ack(commit_key, self.cfg.node_id);
                self.send_to(
                    from,
                    self.commit_ack_message(key, version, request_id, self.cfg.node_id),
                    service_token,
                )
                .await?;
                self.release_write_if_durable(commit_key);
                self.forward_pending(key, service_token).await?;
            }
            ConsensusMessage::CraqCommitAck {
                key,
                version,
                request_id,
                from,
            } => {
                if !self.is_predecessor(from) && from != self.cfg.node_id {
                    return Err(ChaaparError::SenderRejected(
                        "craq commit acknowledgement source is not the configured predecessor"
                            .into(),
                    ));
                }
                let commit_key = CraqCommitKey {
                    key,
                    version,
                    request_id,
                };
                let committed_duplicate = {
                    let store = self.store.lock();
                    if store.committed_requests.contains_key(&commit_key)
                        || store.identity_fences.contains_key(&commit_key)
                        || store.committed.get(&key).is_some_and(|committed| {
                            version == committed.version && committed.request_id == Some(request_id)
                        })
                    {
                        true
                    } else if store.committed_requests.keys().any(|existing| {
                        existing.key == key
                            && (existing.version == version || existing.request_id == request_id)
                    }) || store
                        .pending
                        .get(&key)
                        .and_then(|pending| pending.get(&version))
                        .is_some_and(|(request, _)| *request != request_id)
                    {
                        return Err(ChaaparError::ConsensusFailure(
                            "craq: stale or conflicting commit".into(),
                        ));
                    } else {
                        false
                    }
                };
                let previous = self.store.lock().clone();
                let committed = {
                    let mut store = self.store.lock();
                    store.commit_version_with_delivery(&key, version, request_id, true)
                };
                if !committed && !committed_duplicate {
                    return Err(ChaaparError::ConsensusFailure(
                        "craq: stale or conflicting commit".into(),
                    ));
                }
                let committed_value = self.store.lock().latest_committed(&key);
                if let Err(error) = self.persist_snapshot(service_token.epoch) {
                    if matches!(
                        error,
                        ChaaparError::PersistenceOutcome {
                            outcome: chaapar_core::PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        *self.store.lock() = previous;
                    }
                    return Err(error);
                }
                if let Some((_, value)) = committed_value {
                    self.on_commit_put(key, value);
                }
                if committed {
                    *self.recovery_tail_source.lock() = Some(self.chain_tail());
                }
                self.record_durable_ack(commit_key, self.cfg.node_id);
                if self.chain_head() != self.cfg.node_id {
                    self.send_to(
                        self.chain_head(),
                        ConsensusMessage::CraqDurableAck {
                            key,
                            version,
                            request_id,
                            from: self.cfg.node_id,
                        },
                        service_token,
                    )
                    .await?;
                }
                if let Some(succ) = self.successor() {
                    self.send_to(
                        succ,
                        self.commit_ack_message(key, version, request_id, self.cfg.node_id),
                        service_token,
                    )
                    .await?;
                }
                self.forward_pending(key, service_token).await?;
            }
            ConsensusMessage::CraqDurableAck {
                key,
                version,
                request_id,
                from,
            } => {
                if !self.is_head() {
                    return Err(ChaaparError::SenderRejected(
                        "craq durable acknowledgement is only accepted by the head".into(),
                    ));
                }
                let commit_key = CraqCommitKey {
                    key,
                    version,
                    request_id,
                };
                if !self
                    .durable_ack_expected
                    .get(&commit_key)
                    .is_some_and(|expected| expected.contains(&from))
                {
                    return Err(ChaaparError::SenderRejected(
                        "craq durable acknowledgement is not named by the active certificate"
                            .into(),
                    ));
                }
                let retained = {
                    let store = self.store.lock();
                    store
                        .pending
                        .get(&key)
                        .and_then(|pending| pending.get(&version))
                        .is_some_and(|(request, _)| *request == request_id)
                        || store.committed_requests.contains_key(&commit_key)
                        || store.replays.contains_key(&commit_key)
                        || store.committed.get(&key).is_some_and(|committed| {
                            committed.version == version && committed.request_id == Some(request_id)
                        })
                };
                if !retained {
                    return Err(ChaaparError::SenderRejected(
                        "craq durable acknowledgement has no retained matching write".into(),
                    ));
                }
                self.record_durable_ack(commit_key, from);
                self.release_write_if_durable(commit_key);
            }
            ConsensusMessage::CraqRead {
                key,
                request_id,
                from,
            } if self.is_tail() => {
                let (version, value) = self
                    .store
                    .lock()
                    .latest_committed(&key)
                    .unwrap_or((0, [0u8; V]));
                self.send_to(
                    from,
                    ConsensusMessage::CraqReadResp {
                        key,
                        version,
                        value,
                        request_id,
                        from: self.cfg.node_id,
                    },
                    service_token,
                )
                .await?;
            }
            ConsensusMessage::CraqRead { .. } => {}
            ConsensusMessage::CraqReadResp {
                key,
                version,
                value,
                request_id,
                from: _,
            } => {
                {
                    let mut store = self.store.lock();
                    if version > 0 {
                        store.apply_read_value(key, version, value);
                    }
                }
                self.persist_snapshot(service_token.epoch)?;
                if let Some((_, tx)) = self.pending_reads.remove(&request_id) {
                    let _ = tx.send((version, value));
                }
            }
            ConsensusMessage::CraqStateTransferRequest { from } => {
                if from == self.cfg.node_id {
                    return Ok(Vec::new());
                }
                let requests: Vec<_> = self
                    .requests
                    .lock()
                    .values()
                    .map(|(operation, _)| operation.clone())
                    .collect();
                let store = self.store.lock();
                let mut entries: Vec<_> = requests
                    .iter()
                    .filter_map(|operation| {
                        store
                            .committed_requests
                            .iter()
                            .find(|(commit, replay)| {
                                commit.key == operation.key
                                    && replay
                                        .request
                                        .or_else(|| self.original_request(commit.request_id))
                                        == Some(operation.identity.request)
                                    && replay.value == operation.value
                            })
                            .map(|(commit, replay)| CraqStateEntry {
                                key: operation.key,
                                version: commit.version,
                                request_id: Some(commit.request_id),
                                request: Some(operation.identity.request),
                                operation: Some(operation.clone()),
                                value: replay.value,
                            })
                    })
                    .collect();
                let latest: Vec<_> = store
                    .committed
                    .iter()
                    .map(|(key, committed)| CraqStateEntry {
                        key: *key,
                        version: committed.version,
                        request_id: committed.request_id,
                        request: committed.request_id.and_then(|request_id| {
                            store
                                .committed_requests
                                .get(&CraqCommitKey {
                                    key: *key,
                                    version: committed.version,
                                    request_id,
                                })
                                .and_then(|replay| replay.request)
                                .or_else(|| self.original_request(request_id))
                        }),
                        operation: committed.request_id.and_then(|request_id| {
                            store
                                .committed_requests
                                .get(&CraqCommitKey {
                                    key: *key,
                                    version: committed.version,
                                    request_id,
                                })
                                .and_then(|replay| replay.request)
                                .or_else(|| self.original_request(request_id))
                                .and_then(|request| {
                                    self.requests
                                        .lock()
                                        .get(&request)
                                        .map(|(operation, _)| operation.clone())
                                })
                        }),
                        value: committed.value,
                    })
                    .collect();
                entries.extend(latest);
                entries.sort_by_key(|entry| (entry.key, entry.version, entry.request_id));
                entries.dedup_by(|left, right| {
                    left.key == right.key
                        && left.version == right.version
                        && left.request_id == right.request_id
                });
                return Ok(vec![ConsensusMessage::CraqStateTransfer {
                    entries,
                    from: self.cfg.node_id,
                }]);
            }
            ConsensusMessage::CraqStateTransfer { entries, from } => {
                let from_tail = from == self.chain_tail();
                let from_predecessor = self.is_predecessor(from);
                if !from_tail && !from_predecessor {
                    return Err(ChaaparError::SenderRejected(
                        "craq state transfer source is not a predecessor or tail".into(),
                    ));
                }
                let previous = self.store.lock().clone();
                let mut installed = Vec::new();
                let mut store = self.store.lock();
                for entry in entries {
                    if let Some(operation) = &entry.operation {
                        if operation.identity.epoch != service_token.epoch
                            || operation.key != entry.key
                            || operation.value != entry.value
                            || entry.request != Some(operation.identity.request)
                        {
                            return Err(ChaaparError::ConsensusFailure(
                                "craq state transfer contains invalid operation evidence".into(),
                            ));
                        }
                    }
                    store.apply_read_value(entry.key, entry.version, entry.value);
                    if let Some(request_id) = entry.request_id {
                        let commit_key = CraqCommitKey {
                            key: entry.key,
                            version: entry.version,
                            request_id,
                        };
                        store.committed_requests.insert(
                            commit_key,
                            CraqReplay {
                                value: entry.value,
                                request: entry.request,
                                predecessor_delivery_complete: true,
                            },
                        );
                        store
                            .identity_fences
                            .insert(commit_key, value_digest(&entry.value));
                    }
                    if let Some(operation) = entry.operation {
                        let mut replicas = vec![self.cfg.node_id, from];
                        replicas.sort_unstable();
                        replicas.dedup();
                        self.requests
                            .lock()
                            .insert(operation.identity.request, (operation.clone(), replicas));
                        self.commit_indices.lock().observe(operation.commit_id());
                    }
                    installed.push((entry.key, entry.value));
                }
                drop(store);
                if let Err(error) = self.persist_snapshot(service_token.epoch) {
                    if matches!(
                        error,
                        ChaaparError::PersistenceOutcome {
                            outcome: chaapar_core::PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        *self.store.lock() = previous;
                    }
                    return Err(error);
                }
                for (key, value) in installed {
                    self.on_commit_put(key, value);
                }
                if from_tail {
                    *self.recovery_tail_source.lock() = Some(from);
                }
                if from_predecessor {
                    *self.recovery_predecessor_source.lock() = Some(from);
                }
                self.recovery_received.lock().insert(from);
                let sources = self.recovery_sources.lock();
                if sources.is_empty()
                    || sources
                        .iter()
                        .all(|source| self.recovery_received.lock().contains(source))
                {
                    self.recovery_state_transfer_complete
                        .store(true, Ordering::Release);
                    self.recovery_notify.notify_waiters();
                }
            }
            _ => {}
        }
        Ok(vec![])
    }

    async fn handle_put(
        &self,
        ctx: &ReplicationContext<K, V>,
        _cache: &dyn CacheBackend<Key<K>, Value<V>>,
        _log: Option<&LogManager<K, V>>,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<(), ChaaparError> {
        let service_token = self.service_token(ctx.epoch)?;
        if self.manager().active_epoch() != ctx.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "craq: stale configuration epoch".into(),
            ));
        }
        if !self.is_head() {
            return Err(ChaaparError::ConsensusFailure(
                "craq writes must go to head".into(),
            ));
        }
        let request_id = self.next_request_id();
        if let Some(request) = self.pending_client_request.lock().take() {
            self.remember_request(request_id, request);
        }
        let previous = self.store.lock().clone();
        let version = {
            let mut store = self.store.lock();
            store.insert_pending_next(key, request_id, value)
        };
        let commit_key = CraqCommitKey {
            key,
            version,
            request_id,
        };
        let mut chain = self.chain_members(ctx);
        chain.sort_unstable();
        chain.dedup();
        self.register_durable_ack(commit_key, chain);
        if let Err(error) = self.persist_snapshot(ctx.epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: chaapar_core::PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.store.lock() = previous;
            }
            return Err(error);
        }
        if let Some(succ) = self.successor() {
            let (waiter, _waiter_cleanup) = self.register_commit_waiter(request_id);
            let result = match tokio::time::timeout(
                CRAQ_WAIT_TIMEOUT,
                async {
                    self.send_to(
                        succ,
                        self.write_message(key, value, version, request_id, self.cfg.node_id),
                        service_token,
                    )
                    .await?;
                    let manager = self.manager();
                    let wait_for_fault = manager.wait_for_token_change(service_token);
                    tokio::pin!(wait_for_fault);
                    tokio::select! {
                        result = waiter => {
                            result.map_err(|_| ChaaparError::ConsensusFailure("craq write commit channel closed".into()))
                        }
                        result = &mut wait_for_fault => {
                            let _ = result;
                            Err(ChaaparError::ConsensusFailure("craq: service unavailable".into()))
                        }
                    }
                },
            )
            .await
            {
                Ok(result) => result,
                Err(_) => {
                    self.manager()
                        .suspect(succ, FaultObservation::HeartbeatTimeout);
                    Err(ChaaparError::Network("craq write commit timed out".into()))
                }
            };
            if let Err(error) = result {
                self.finalize_write_error(&key, version, request_id, &error);
                return Err(error);
            }
        } else {
            let k = key;
            let v = value;
            let previous = self.store.lock().clone();
            let mut store = self.store.lock();
            if !store.commit_version(&k, version, request_id) {
                return Err(ChaaparError::ConsensusFailure(
                    "craq: stale or conflicting commit".into(),
                ));
            }
            drop(store);
            match self.persist_snapshot(ctx.epoch) {
                Ok(()) => {
                    *self.recovery_tail_source.lock() = Some(self.chain_tail());
                    self.on_commit_put(k, v)
                }
                Err(error) => {
                    if matches!(
                        error,
                        ChaaparError::PersistenceOutcome {
                            outcome: chaapar_core::PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        *self.store.lock() = previous;
                    }
                    return Err(error);
                }
            }
        }
        if let Err(error) = self.revalidate(service_token) {
            self.finalize_write_waiter(request_id);
            return Err(error);
        }
        Ok(())
    }

    async fn handle_get(
        &self,
        _ctx: &ReplicationContext<K, V>,
        _cache: &dyn CacheBackend<Key<K>, Value<V>>,
        key: Key<K>,
    ) -> Result<Option<Value<V>>, ChaaparError> {
        let service_token = self.service_token(_ctx.epoch)?;
        if self.manager().active_epoch() != _ctx.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "craq: stale configuration epoch".into(),
            ));
        }
        if self.is_tail() {
            self.revalidate(service_token)?;
            return Ok(self.local_committed(&key));
        }
        let request_id = self.next_request_id();
        let (waiter, _waiter_cleanup) = self.register_read_waiter(request_id);
        let result = match tokio::time::timeout(
            CRAQ_WAIT_TIMEOUT,
            async {
                self.send_to(
                    self.chain_tail(),
                    ConsensusMessage::CraqRead {
                        key,
                        request_id,
                        from: self.cfg.node_id,
                    },
                    service_token,
                )
                .await?;
                let manager = self.manager();
                let wait_for_fault = manager.wait_for_token_change(service_token);
                tokio::pin!(wait_for_fault);
                let (version, value) = tokio::select! {
                    result = waiter => result.map_err(|_| ChaaparError::ConsensusFailure("craq read response channel closed".into()))?,
                    result = &mut wait_for_fault => {
                        let _ = result;
                        return Err(ChaaparError::ConsensusFailure("craq: service unavailable".into()));
                    }
                };
                self.revalidate(service_token)?;
                if version == 0 {
                    Ok(None)
                } else {
                    Ok(Some(value))
                }
            },
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                self.manager()
                    .suspect(self.chain_tail(), FaultObservation::HeartbeatTimeout);
                Err(ChaaparError::Network("craq read timed out".into()))
            }
        };
        if result.is_err() {
            self.pending_reads.remove(&request_id);
        }
        result
    }
}

#[async_trait]
impl<const K: usize, const V: usize, const L: usize, const B: usize> ProtocolAdapter<K, V>
    for Craq<K, V, L, B>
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
        let _write_guard = self.write_lock.lock().await;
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
                "craq request id conflicts with a committed operation".into(),
            ));
        }
        *self.pending_client_request.lock() = Some(request);
        let result = <Self as ReplicationEngine<K, V, L, B>>::handle_put(
            self,
            ctx,
            &*self.cache,
            None,
            key,
            value,
        )
        .await;
        if let Err(error) = result {
            self.pending_client_request.lock().take();
            return Err(ProtocolError::from(error));
        }
        if self.store.lock().latest_committed(&key).is_none() {
            return Err(ProtocolError::Message(
                "craq commit did not reach the tail".into(),
            ));
        }
        let request_id = self
            .store
            .lock()
            .committed
            .get(&key)
            .and_then(|committed| committed.request_id)
            .ok_or_else(|| {
                ProtocolError::Message("craq commit has no durable request id".into())
            })?;
        let commit_key = CraqCommitKey {
            key,
            version: self
                .store
                .lock()
                .committed
                .get(&key)
                .map(|committed| committed.version)
                .unwrap_or(0),
            request_id,
        };
        let mut replicas = self.durable_replicas(commit_key);
        if replicas.is_empty() {
            return Err(ProtocolError::Message(
                "craq commit has no durable retention certificate".into(),
            ));
        }
        if self
            .durable_ack_expected
            .get(&commit_key)
            .is_some_and(|expected| expected.iter().any(|replica| !replicas.contains(replica)))
        {
            return Err(ProtocolError::Message(
                "craq remote chain retention acknowledgement is incomplete".into(),
            ));
        }
        let allocator_before = self.commit_indices.lock().clone();
        let id = self.allocate_commit_id(ctx.epoch, ctx.shard_for(&key));
        replicas.sort_unstable();
        replicas.dedup();
        let operation = CommittedOperation {
            identity: OperationIdentity::new(
                ctx.epoch,
                ctx.shard_for(&key),
                request,
                RecoverySequence::new(self.cfg.node_id, id.index),
            ),
            protocol_position: ProtocolPosition::Craq {
                chain_epoch: ctx.epoch.0,
                version: commit_key.version,
            },
            key,
            value,
        };
        let requests_before = self.requests.lock().clone();
        self.requests
            .lock()
            .insert(request, (operation.clone(), replicas.clone()));
        if let Err(error) = self.persist_snapshot(ctx.epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: chaapar_core::PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.requests.lock() = requests_before;
                *self.commit_indices.lock() = allocator_before;
            }
            return Err(ProtocolError::from(error));
        }
        self.clear_durable_ack(commit_key);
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

    async fn read_fence(
        &self,
        ctx: &ReplicationContext<K, V>,
        key: Key<K>,
    ) -> Result<ReadFence, ProtocolError> {
        let token = self.service_token(ctx.epoch).map_err(ProtocolError::from)?;
        if self.manager().active_epoch() != ctx.epoch {
            return Err(ProtocolError::Message("stale configuration epoch".into()));
        }
        let index = if self.is_tail() {
            self.requests
                .lock()
                .values()
                .filter(|(operation, _)| operation.key == key)
                .map(|(operation, _)| operation.identity.recovery.sequence)
                .max()
                .unwrap_or(0)
        } else {
            let request_id = self.next_request_id();
            let (waiter, _cleanup) = self.register_read_waiter(request_id);
            self.send_to(
                self.chain_tail(),
                ConsensusMessage::CraqRead {
                    key,
                    request_id,
                    from: self.cfg.node_id,
                },
                token,
            )
            .await
            .map_err(ProtocolError::from)?;
            match tokio::time::timeout(CRAQ_WAIT_TIMEOUT, waiter).await {
                Ok(Ok((_version, _))) => self
                    .requests
                    .lock()
                    .values()
                    .filter(|(operation, _)| operation.key == key)
                    .map(|(operation, _)| operation.identity.recovery.sequence)
                    .max()
                    .unwrap_or(0),
                Ok(Err(_)) => return Err(ProtocolError::Message("craq read waiter closed".into())),
                Err(_) => {
                    self.manager()
                        .suspect(self.chain_tail(), FaultObservation::HeartbeatTimeout);
                    return Err(ProtocolError::Message("craq read timed out".into()));
                }
            }
        };
        Ok(ReadFence::at_least(CommitId::new(
            ctx.epoch,
            ctx.shard_for(&key),
            index,
        )))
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
        *self.active_epoch.lock() = new;
        if let Err(error) = self.persist_snapshot(new) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: chaapar_core::PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.active_epoch.lock() = old;
            }
            return Err(error.into());
        }
        self.pending_writes.clear();
        self.pending_reads.clear();
        *self.pending_client_request.lock() = None;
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
        *self.active_epoch.lock() = old;
        if let Err(error) = self.persist_snapshot(old) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: chaapar_core::PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.active_epoch.lock() = new;
            }
            return Err(error.into());
        }
        self.pending_writes.clear();
        self.pending_reads.clear();
        *self.pending_client_request.lock() = None;
        Ok(())
    }

    async fn validate_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if *self.active_epoch.lock() != old
            || self.manager().validate_epoch_transition(old, new).is_err()
        {
            return Err(ProtocolError::EpochTransition { old, new });
        }
        Ok(())
    }

    fn export_snapshot(
        &self,
        token: RecoveryToken,
        cut: &RecoveryCut,
    ) -> Result<ProtocolSnapshot, ProtocolError> {
        self.manager()
            .require_recovery()
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        self.manager()
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        let state = self.recovery_snapshot(token.epoch, &cut.frontiers);
        let bytes = bincode::serialize(&state)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        Ok(ProtocolSnapshot {
            protocol: ProtocolKind::Craq,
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
        if snapshot.protocol != ProtocolKind::Craq || snapshot.digest != checksum(&snapshot.bytes) {
            return Err(ProtocolError::Message(
                "invalid CRAQ recovery snapshot".into(),
            ));
        }
        let state: CraqRecoverySnapshot<K, V> = bincode::deserialize(&snapshot.bytes)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        self.validate_recovery_snapshot_contents(&state, token.epoch)?;
        let CraqRecoverySnapshot {
            chain_epoch,
            committed,
            dirty,
            reverse_acknowledgments,
            identity_fences,
            frontiers,
            tail_evidence_source,
            predecessor_evidence_source,
            next_request,
            request_origins,
            requests,
            commit_indices,
            ..
        } = state;
        self.next_request
            .store(next_request.max(1), Ordering::Release);
        *self.active_epoch.lock() = chain_epoch;
        let mut store = CraqStore::default();
        for entry in committed {
            store.committed.insert(
                entry.key,
                CraqCommitted {
                    version: entry.version,
                    request_id: entry.request_id,
                    value: entry.value,
                },
            );
            if let Some(request_id) = entry.request_id {
                store.identity_fences.insert(
                    CraqCommitKey {
                        key: entry.key,
                        version: entry.version,
                        request_id,
                    },
                    value_digest(&entry.value),
                );
            }
        }
        for entry in dirty {
            let request_id = entry.request_id.expect("validated dirty request identity");
            store
                .pending
                .entry(entry.key)
                .or_default()
                .insert(entry.version, (request_id, entry.value));
            store.replays.insert(
                CraqCommitKey {
                    key: entry.key,
                    version: entry.version,
                    request_id,
                },
                CraqReplay {
                    value: entry.value,
                    request: entry.request,
                    predecessor_delivery_complete: false,
                },
            );
        }
        for entry in reverse_acknowledgments {
            let key = CraqCommitKey {
                key: entry.key,
                version: entry.version,
                request_id: entry.request_id,
            };
            let replay = CraqReplay {
                value: entry.value,
                request: entry.request,
                predecessor_delivery_complete: entry.predecessor_delivery_complete,
            };
            if entry.committed {
                store.committed_requests.insert(key, replay);
            } else {
                store.replays.insert(key, replay);
            }
        }
        for fence in identity_fences {
            store.identity_fences.insert(
                CraqCommitKey {
                    key: fence.key,
                    version: fence.version,
                    request_id: fence.request_id,
                },
                fence.value_digest,
            );
        }
        *self.store.lock() = store;
        self.request_origins.clear();
        for (request_id, request) in request_origins {
            self.request_origins.insert(request_id, request);
        }
        *self.requests.lock() = requests
            .into_iter()
            .map(|(request, operation, replicas)| (request, (operation, replicas)))
            .collect();
        *self.commit_indices.lock() = commit_indices;
        *self.recovery_frontiers.lock() = frontiers;
        *self.recovery_tail_source.lock() = tail_evidence_source;
        *self.recovery_predecessor_source.lock() = predecessor_evidence_source;
        self.recovery_state_transfer_complete
            .store(false, Ordering::Release);
        let committed_values: Vec<_> = self
            .store
            .lock()
            .committed
            .iter()
            .map(|(key, committed)| (*key, committed.value))
            .collect();
        for (key, value) in committed_values {
            self.on_commit_put(key, value);
        }
        Ok(())
    }

    async fn repair_state(
        &self,
        token: RecoveryToken,
        _session: &RecoverySession,
        _active_members: &std::collections::BTreeSet<NodeId>,
    ) -> Result<(), ProtocolError> {
        self.manager()
            .require_recovery()
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        self.manager()
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        self.forwarded.lock().clear();
        self.pending_writes.clear();
        self.pending_reads.clear();
        self.recovery_state_transfer_complete
            .store(true, Ordering::Release);
        Ok(())
    }

    async fn repair_state_with_context(
        &self,
        token: RecoveryToken,
        session: &RecoverySession,
        _active_members: &std::collections::BTreeSet<NodeId>,
        context: &ReplicationContext<K, V>,
    ) -> Result<(), ProtocolError> {
        self.manager()
            .require_recovery()
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        self.manager()
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        let mut sources: HashSet<_> = self.configured_predecessors().into_iter().collect();
        if !self.is_tail() {
            sources.insert(self.chain_tail());
        }
        sources.retain(|source| {
            session.selected_sources.is_empty() || session.selected_sources.contains(source)
        });
        *self.recovery_sources.lock() = sources.clone();
        self.recovery_received.lock().clear();
        self.recovery_state_transfer_complete
            .store(sources.is_empty(), Ordering::Release);
        if sources.is_empty() {
            self.recovery_notify.notify_waiters();
            return Ok(());
        }
        for source in sources.iter().copied() {
            self.manager()
                .revalidate_recovery(token)
                .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
            let grant = self
                .manager()
                .recovery_source_grant(source)
                .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
            let message = Self::recovery_protocol_message(
                token,
                context.node_id,
                grant,
                CraqRecoveryMessage::StateRequest {
                    from: context.node_id,
                },
            )
            .map_err(ProtocolError::from)?;
            context
                .transport
                .send(source, message)
                .await
                .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        }
        let deadline = tokio::time::sleep(CRAQ_WAIT_TIMEOUT);
        tokio::pin!(deadline);
        while !self
            .recovery_state_transfer_complete
            .load(Ordering::Acquire)
        {
            let notified = self.recovery_notify.notified();
            tokio::pin!(notified);
            let manager = self.manager();
            let wait_for_fault = manager.wait_for_recovery_token_change(token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = &mut notified => {}
                _ = &mut deadline => {
                    return Err(ProtocolError::RecoveryPending(
                        "craq recovery source reconciliation did not complete".into(),
                    ));
                }
                result = &mut wait_for_fault => {
                    return Err(ProtocolError::RecoveryPending(
                        result.err().map(|error| error.to_string()).unwrap_or_else(|| "craq recovery service unavailable".into()),
                    ));
                }
            }
        }
        Ok(())
    }

    fn validate_state(
        &self,
        token: RecoveryToken,
        target: &[RecoveryFrontier],
    ) -> Result<Vec<u8>, ProtocolError> {
        self.manager()
            .require_recovery()
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        self.manager()
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        if !self
            .recovery_state_transfer_complete
            .load(Ordering::Acquire)
        {
            return Err(ProtocolError::RecoveryPending(
                "craq recovery reconciliation is incomplete".into(),
            ));
        }
        self.validate_recovered_store(token.epoch)?;
        if target.iter().any(|frontier| {
            frontier.epoch != token.epoch
                || self
                    .recovery_frontiers
                    .lock()
                    .iter()
                    .find(|actual| actual.shard == frontier.shard)
                    .is_none_or(|actual| actual.highest_observed() < frontier.highest_observed())
        }) {
            return Err(ProtocolError::RecoveryPending(
                "craq recovery target frontier is not covered".into(),
            ));
        }
        let snapshot = self.export_snapshot(
            token,
            &RecoveryCut {
                frontiers: target.to_vec(),
            },
        )?;
        Ok(snapshot.digest.to_le_bytes().to_vec())
    }

    fn activate_recovered_epoch(
        &self,
        token: RecoveryToken,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        self.manager()
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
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
        self.forwarded.lock().clear();
        self.pending_writes.clear();
        self.pending_reads.clear();
        self.begin_state_transfer(epoch);
        Ok(())
    }

    async fn recover(&self, ctx: &ReplicationContext<K, V>) -> Result<(), ProtocolError> {
        self.recovery_target(ctx.epoch)?;
        self.manager()
            .require_recovery()
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        let token = self
            .manager()
            .acquire_recovery_token()
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        let session = self.manager().recovery_session().ok_or_else(|| {
            ProtocolError::RecoveryPending("craq recovery session is missing".into())
        })?;
        let active_members = self.manager().active_members();
        self.repair_state_with_context(token, &session, &active_members, ctx)
            .await?;
        self.validate_recovered_store(ctx.epoch)?;
        self.persist_snapshot(ctx.epoch)
            .map_err(ProtocolError::from)?;
        self.activate_recovered_epoch(token, ctx.epoch)
    }

    fn validate_recovered_state(&self, epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        self.recovery_target(epoch)?;
        if !self
            .recovery_state_transfer_complete
            .load(Ordering::Acquire)
        {
            return Err(ProtocolError::RecoveryPending(
                "craq state transfer is not complete".into(),
            ));
        }
        let store = self.store.lock();
        for (key, pending) in &store.pending {
            let committed = store
                .committed
                .get(key)
                .map(|value| value.version)
                .unwrap_or(0);
            if pending
                .keys()
                .next()
                .is_some_and(|version| *version <= committed)
            {
                return Err(ProtocolError::RecoveryPending(
                    "craq pending version is behind the committed tail".into(),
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
                "craq durable per-shard stream is incomplete".into(),
            ));
        }
        let mut latest: HashMap<Key<K>, CommittedOperation<K, V>> = HashMap::new();
        for (operation, _) in self.requests.lock().values() {
            if operation.identity.epoch != epoch {
                continue;
            }
            if latest
                .get(&operation.key)
                .is_none_or(|current| current.commit_id() < operation.commit_id())
            {
                latest.insert(operation.key, operation.clone());
            }
        }
        for operation in latest.values() {
            let committed = store
                .committed
                .get(&operation.key)
                .is_some_and(|entry| entry.value == operation.value);
            if !committed || self.cache.get(&operation.key) != Some(operation.value) {
                return Err(ProtocolError::RecoveryPending(
                    "craq durable request is not retained by the chain".into(),
                ));
            }
        }
        self.validate_recovered_store(epoch)?;
        Ok(())
    }

    fn recovery_validation(
        &self,
        epoch: ConfigurationEpoch,
        target: &[MaterializationProgress],
    ) -> Result<chaapar_core::RecoveryValidation, ProtocolError> {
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
                "craq recovery target is not committed".into(),
            ));
        }
        Ok(chaapar_core::RecoveryValidation::new(
            true, true, true, true, true,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{CacheBackendKind, CacheFactory};
    use crate::configuration::ConfigurationCoordinator;
    use async_trait::async_trait;
    use chaapar_core::configuration::Configuration;
    use chaapar_core::replication::ConsensusEnvelope;
    use chaapar_core::transport::TransportError;
    use chaapar_core::Message;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::oneshot;

    struct RecordingTransport<const K: usize, const V: usize> {
        sent: Arc<Mutex<Vec<Message<K, V>>>>,
    }

    struct FailingTransport;

    struct SerdeFailingTransport;

    struct FailFirstTransport {
        sends: AtomicUsize,
    }

    struct FailSecondTransport {
        sends: AtomicUsize,
        sent: Arc<Mutex<Vec<Message<8, 8>>>>,
    }

    struct RenewingTransport<const K: usize, const V: usize> {
        manager: Arc<FaultManager>,
    }

    struct BlockingTransport {
        started: Mutex<Option<oneshot::Sender<()>>>,
    }

    #[async_trait]
    impl<const K: usize, const V: usize> Transport<K, V> for RecordingTransport<K, V> {
        async fn send(
            &self,
            _target: NodeId,
            message: Message<K, V>,
        ) -> Result<(), TransportError> {
            self.sent.lock().push(message);
            Ok(())
        }

        async fn recv(&self) -> Result<Message<K, V>, TransportError> {
            Err(TransportError::Network("unused".into()))
        }
    }

    #[async_trait]
    impl<const K: usize, const V: usize> Transport<K, V> for FailingTransport {
        async fn send(
            &self,
            _target: NodeId,
            _message: Message<K, V>,
        ) -> Result<(), TransportError> {
            Err(TransportError::Network("peer unavailable".into()))
        }

        async fn recv(&self) -> Result<Message<K, V>, TransportError> {
            Err(TransportError::Network("unused".into()))
        }
    }

    #[async_trait]
    impl<const K: usize, const V: usize> Transport<K, V> for SerdeFailingTransport {
        async fn send(
            &self,
            _target: NodeId,
            _message: Message<K, V>,
        ) -> Result<(), TransportError> {
            Err(TransportError::Serde("not serialized".into()))
        }

        async fn recv(&self) -> Result<Message<K, V>, TransportError> {
            Err(TransportError::Network("unused".into()))
        }
    }

    #[async_trait]
    impl Transport<8, 8> for FailFirstTransport {
        async fn send(
            &self,
            _target: NodeId,
            _message: Message<8, 8>,
        ) -> Result<(), TransportError> {
            if self.sends.fetch_add(1, Ordering::Relaxed) == 0 {
                Err(TransportError::Network("first forward failed".into()))
            } else {
                Ok(())
            }
        }

        async fn recv(&self) -> Result<Message<8, 8>, TransportError> {
            Err(TransportError::Network("unused".into()))
        }
    }

    #[async_trait]
    impl Transport<8, 8> for FailSecondTransport {
        async fn send(
            &self,
            _target: NodeId,
            message: Message<8, 8>,
        ) -> Result<(), TransportError> {
            self.sent.lock().push(message);
            if self.sends.fetch_add(1, Ordering::Relaxed) == 1 {
                Err(TransportError::Network("duplicate forward lost".into()))
            } else {
                Ok(())
            }
        }

        async fn recv(&self) -> Result<Message<8, 8>, TransportError> {
            Err(TransportError::Network("unused".into()))
        }
    }

    #[async_trait]
    impl<const K: usize, const V: usize> Transport<K, V> for RenewingTransport<K, V> {
        async fn send(
            &self,
            _target: NodeId,
            _message: Message<K, V>,
        ) -> Result<(), TransportError> {
            self.manager.renew_lease(1);
            Ok(())
        }

        async fn recv(&self) -> Result<Message<K, V>, TransportError> {
            Err(TransportError::Network("unused".into()))
        }
    }

    #[async_trait]
    impl Transport<8, 8> for BlockingTransport {
        async fn send(
            &self,
            _target: NodeId,
            _message: Message<8, 8>,
        ) -> Result<(), TransportError> {
            if let Some(started) = self.started.lock().take() {
                let _ = started.send(());
            }
            std::future::pending::<()>().await;
            Ok(())
        }

        async fn recv(&self) -> Result<Message<8, 8>, TransportError> {
            Err(TransportError::Network("unused".into()))
        }
    }

    #[tokio::test]
    async fn reconfiguration_cancels_an_old_craq_send_before_network_send() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let transport: Arc<dyn Transport<K, V> + Send + Sync> =
            Arc::new(RecordingTransport { sent: sent.clone() });
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 1,
                head_id: 1,
                tail_id: 2,
                predecessor_id: None,
                successor_id: Some(2),
            },
            transport,
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let old_token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();
        let configuration = Configuration::new(
            ConfigurationEpoch(1),
            vec![1, 2],
            BTreeMap::new(),
            BTreeMap::new(),
        );
        let mut coordinator = ConfigurationCoordinator::new([1, 2]);
        coordinator.prepare(configuration.epoch).unwrap();
        coordinator.accept(configuration.clone()).unwrap();
        coordinator.acknowledge(1).unwrap();
        coordinator.acknowledge(2).unwrap();
        let coordinator = Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        ));
        let generation = manager.lease_generation();
        manager
            .begin_epoch_transition_with_coordinator(
                ConfigurationEpoch::ZERO,
                configuration.epoch,
                generation,
                coordinator,
            )
            .unwrap();
        manager
            .prepare_successor_configuration(ConfigurationEpoch::ZERO, generation, &configuration)
            .unwrap();
        manager
            .commit_successor_configuration(
                ConfigurationEpoch::ZERO,
                old_token.lease_generation,
                configuration,
            )
            .await
            .unwrap();
        manager
            .finish_epoch_transition(ConfigurationEpoch::ZERO, ConfigurationEpoch(1))
            .unwrap();

        let result = craq
            .send_to(
                2,
                ConsensusMessage::CraqWrite {
                    key: [0; K],
                    value: [1; V],
                    version: 1,
                    request_id: 1,
                    from: 1,
                },
                old_token,
            )
            .await;

        assert!(result.is_err());
        assert!(sent.lock().is_empty());
        assert_eq!(old_token.epoch, ConfigurationEpoch::ZERO);
    }

    #[test]
    fn craq_keeps_lower_unresolved_versions_until_their_terminal_commit() {
        const K: usize = 8;
        const V: usize = 8;
        let key = [0; K];
        let mut store = CraqStore::<K, V>::default();
        store.insert_pending(key, 1, 11, [1; V]);
        store.insert_pending(key, 2, 12, [2; V]);

        assert!(store.commit_version(&key, 2, 12));
        assert_eq!(
            store.pending.get(&key).unwrap().get(&1),
            Some(&(11, [1; V]))
        );
        assert!(store.replays.contains_key(&CraqCommitKey {
            key,
            version: 1,
            request_id: 11,
        }));

        store.apply_read_value(key, 3, [3; V]);
        assert_eq!(
            store.pending.get(&key).unwrap().get(&1),
            Some(&(11, [1; V]))
        );
        assert!(store.replays.contains_key(&CraqCommitKey {
            key,
            version: 1,
            request_id: 11,
        }));

        assert!(store.commit_version(&key, 1, 11));
        assert!(!store.replays.contains_key(&CraqCommitKey {
            key,
            version: 1,
            request_id: 11,
        }));
    }

    #[tokio::test]
    async fn predecessor_keeps_replay_state_after_pre_delivery_failure() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(2, ConfigurationEpoch::ZERO));
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 2,
                head_id: 1,
                tail_id: 3,
                predecessor_id: Some(1),
                successor_id: Some(3),
            },
            Arc::new(SerdeFailingTransport),
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();

        assert!(matches!(
            craq.on_message_with_token(
                ConsensusMessage::CraqWrite {
                    key: [0; K],
                    value: [1; V],
                    version: 4,
                    request_id: 44,
                    from: 1,
                },
                token,
            )
            .await,
            Err(ChaaparError::Serde(_))
        ));
        let store = craq.store.lock();
        assert_eq!(
            store.pending.get(&[0; K]).unwrap().get(&4),
            Some(&(44, [1; V]))
        );
        assert!(store.replays.contains_key(&CraqCommitKey {
            key: [0; K],
            version: 4,
            request_id: 44,
        }));
    }

    #[tokio::test]
    async fn stale_craq_commit_keeps_head_waiter_and_replay_state() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 1,
                head_id: 1,
                tail_id: 2,
                predecessor_id: None,
                successor_id: Some(2),
            },
            Arc::new(RecordingTransport {
                sent: Arc::new(Mutex::new(Vec::new())),
            }),
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let key = [0; K];
        craq.store.lock().insert_pending(key, 1, 7, [1; V]);
        let (waiter, _cleanup) = craq.register_commit_waiter(7);
        let token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();

        let error = craq
            .on_message_with_token(
                ConsensusMessage::CraqCommit {
                    key,
                    version: 1,
                    request_id: 8,
                    from: 2,
                },
                token,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ChaaparError::ConsensusFailure(message)
                if message.contains("stale") && message.contains("conflict")
        ));
        assert!(craq.pending_writes.contains_key(&7));
        let store = craq.store.lock();
        assert_eq!(store.pending.get(&key).unwrap().get(&1), Some(&(7, [1; V])));
        assert!(store.replays.contains_key(&CraqCommitKey {
            key,
            version: 1,
            request_id: 7,
        }));
        drop(store);

        craq.on_message_with_token(
            ConsensusMessage::CraqCommit {
                key,
                version: 1,
                request_id: 7,
                from: 2,
            },
            token,
        )
        .await
        .unwrap();
        assert!(waiter.await.is_ok());
    }

    #[tokio::test]
    async fn identical_craq_commits_are_idempotent_but_conflicts_are_rejected() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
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
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let key = [0; K];
        craq.store.lock().insert_pending(key, 1, 7, [1; V]);
        let token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();
        let commit = ConsensusMessage::CraqCommit {
            key,
            version: 1,
            request_id: 7,
            from: 1,
        };

        craq.on_message_with_token(commit.clone(), token)
            .await
            .unwrap();
        craq.on_message_with_token(commit, token).await.unwrap();
        assert_eq!(craq.local_committed(&key), Some([1; V]));

        let conflict = craq
            .on_message_with_token(
                ConsensusMessage::CraqWrite {
                    key,
                    value: [2; V],
                    version: 1,
                    request_id: 7,
                    from: 1,
                },
                token,
            )
            .await;
        assert!(conflict.is_err());
        assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
    }

    #[tokio::test]
    async fn commit_forward_failure_keeps_replay_for_retry() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(2, ConfigurationEpoch::ZERO));
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 2,
                head_id: 1,
                tail_id: 2,
                predecessor_id: Some(1),
                successor_id: None,
            },
            Arc::new(FailFirstTransport {
                sends: AtomicUsize::new(0),
            }),
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();
        let write = ConsensusMessage::CraqWrite {
            key: [0; K],
            value: [1; V],
            version: 1,
            request_id: 9,
            from: 1,
        };

        assert!(craq.on_message_with_token(write, token).await.is_err());
        {
            let store = craq.store.lock();
            assert_eq!(
                store.pending.get(&[0; K]).unwrap().get(&1),
                Some(&(9, [1; V]))
            );
            assert!(store.replays.contains_key(&CraqCommitKey {
                key: [0; K],
                version: 1,
                request_id: 9,
            }));
        }

        craq.on_message_with_token(
            ConsensusMessage::CraqCommit {
                key: [0; K],
                version: 1,
                request_id: 9,
                from: 1,
            },
            token,
        )
        .await
        .unwrap();
        craq.on_message_with_token(
            ConsensusMessage::CraqCommitAck {
                key: [0; K],
                version: 1,
                request_id: 9,
                from: 1,
            },
            token,
        )
        .await
        .unwrap();
        assert!(craq.store.lock().pending.is_empty());
        assert_eq!(craq.local_committed(&[0; K]), Some([1; V]));
    }

    #[tokio::test]
    async fn duplicate_craq_commit_retries_predecessor_delivery_after_loss() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(2, ConfigurationEpoch::ZERO));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 2,
                head_id: 1,
                tail_id: 2,
                predecessor_id: Some(1),
                successor_id: None,
            },
            Arc::new(FailSecondTransport {
                sends: AtomicUsize::new(0),
                sent: sent.clone(),
            }),
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let key = [0; K];
        craq.store.lock().insert_pending(key, 1, 7, [1; V]);
        let token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();
        let commit = ConsensusMessage::CraqCommit {
            key,
            version: 1,
            request_id: 7,
            from: 1,
        };

        craq.on_message_with_token(commit.clone(), token)
            .await
            .unwrap();
        assert!(craq
            .on_message_with_token(commit.clone(), token)
            .await
            .is_err());
        assert!(craq.store.lock().replays.contains_key(&CraqCommitKey {
            key,
            version: 1,
            request_id: 7,
        }));
        for request_id in 1..=CRAQ_COMMITTED_REQUEST_LIMIT as u64 {
            let other_key = request_id.to_le_bytes();
            let mut store = craq.store.lock();
            store.insert_pending(other_key, 1, request_id, [request_id as u8; V]);
            assert!(store.commit_version(&other_key, 1, request_id));
        }
        assert!(craq.store.lock().replays.contains_key(&CraqCommitKey {
            key,
            version: 1,
            request_id: 7,
        }));
        craq.on_message_with_token(commit, token).await.unwrap();
        craq.on_message_with_token(
            ConsensusMessage::CraqCommitAck {
                key,
                version: 1,
                request_id: 7,
                from: 1,
            },
            token,
        )
        .await
        .unwrap();

        assert_eq!(sent.lock().len(), 4);
        assert_eq!(craq.local_committed(&key), Some([1; V]));
    }

    #[test]
    fn committed_request_tombstones_are_bounded_without_dropping_unresolved_replays() {
        const K: usize = 8;
        const V: usize = 8;
        const LIMIT: usize = 1024;
        let unresolved_key = [255; K];
        let mut store = CraqStore::<K, V>::default();
        store.insert_pending(unresolved_key, 1, 99_999, [9; V]);

        for request_id in 0..=(LIMIT as u64) {
            let key = request_id.to_le_bytes();
            store.insert_pending(key, 1, request_id, [request_id as u8; V]);
            assert!(store.commit_version(&key, 1, request_id));
        }

        assert!(store.replays.contains_key(&CraqCommitKey {
            key: unresolved_key,
            version: 1,
            request_id: 99_999,
        }));
        assert!(store.committed_requests.len() <= LIMIT);
    }

    #[test]
    fn delayed_stale_same_version_write_after_compaction_is_ignored() {
        const K: usize = 8;
        const V: usize = 8;
        let mut store = CraqStore::<K, V>::default();
        let mut committed = Vec::new();

        for request_id in 0..=(CRAQ_COMMITTED_REQUEST_LIMIT as u64) {
            let key = request_id.to_le_bytes();
            let value = [request_id as u8; V];
            store.insert_pending(key, 1, request_id, value);
            assert!(store.commit_version(&key, 1, request_id));
            committed.push((key, request_id, value));
        }

        let (key, request_id, value) = committed
            .into_iter()
            .find(|(key, request_id, _)| {
                !store.committed_requests.contains_key(&CraqCommitKey {
                    key: *key,
                    version: 1,
                    request_id: *request_id,
                })
            })
            .expect("compaction should evict a completed tombstone");

        assert_eq!(
            store.insert_pending_checked(key, 1, request_id, value),
            Ok(PendingInsert::CommittedDuplicate)
        );
        assert_eq!(store.latest_committed(&key), Some((1, value)));
    }

    #[test]
    fn equal_version_conflicting_value_after_compaction_is_rejected() {
        const K: usize = 8;
        const V: usize = 8;
        let mut store = CraqStore::<K, V>::default();
        let mut committed = Vec::new();

        for request_id in 0..=(CRAQ_COMMITTED_REQUEST_LIMIT as u64) {
            let key = request_id.to_le_bytes();
            let value = [request_id as u8; V];
            store.insert_pending(key, 1, request_id, value);
            assert!(store.commit_version(&key, 1, request_id));
            committed.push((key, request_id, value));
        }

        let (key, _, value) = committed
            .into_iter()
            .find(|(key, request_id, _)| {
                !store.committed_requests.contains_key(&CraqCommitKey {
                    key: *key,
                    version: 1,
                    request_id: *request_id,
                })
            })
            .expect("compaction should evict a completed tombstone");

        assert_eq!(
            store.insert_pending_checked(key, 1, u64::MAX, [0xff; V]),
            Err(())
        );
        assert_eq!(store.latest_committed(&key), Some((1, value)));
    }

    #[tokio::test]
    async fn post_enqueue_predecessor_rejection_keeps_replay_state() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(2, ConfigurationEpoch::ZERO));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 2,
                head_id: 1,
                tail_id: 2,
                predecessor_id: Some(1),
                successor_id: None,
            },
            Arc::new(RecordingTransport { sent: sent.clone() }),
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();

        craq.on_message_with_token(
            ConsensusMessage::CraqWrite {
                key: [0; K],
                value: [1; V],
                version: 1,
                request_id: 7,
                from: 1,
            },
            token,
        )
        .await
        .unwrap();

        assert_eq!(sent.lock().len(), 1);
        let store = craq.store.lock();
        assert!(store
            .pending
            .get(&[0; K])
            .is_some_and(|pending| { pending.get(&1) == Some(&(7, [1; V])) }));
        assert!(store.replays.contains_key(&CraqCommitKey {
            key: [0; K],
            version: 1,
            request_id: 7,
        }));
        assert_eq!(store.latest_committed(&[0; K]), None);
        drop(store);

        craq.store.lock().committed.insert(
            [0; K],
            CraqCommitted {
                version: 1,
                request_id: Some(8),
                value: [8; V],
            },
        );
        let result = craq
            .on_authenticated_message_with_token(
                1,
                ConfigurationEpoch::ZERO,
                token,
                ConsensusMessage::CraqCommit {
                    key: [0; K],
                    version: 1,
                    request_id: 7,
                    from: 1,
                },
            )
            .await;
        assert!(result.is_ok());
        assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
        let store = craq.store.lock();
        assert!(store.replays.contains_key(&CraqCommitKey {
            key: [0; K],
            version: 1,
            request_id: 7,
        }));
    }

    #[tokio::test]
    async fn duplicate_craq_commit_is_forwarded_again_before_predecessor_ack() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(2, ConfigurationEpoch::ZERO));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 2,
                head_id: 1,
                tail_id: 2,
                predecessor_id: Some(1),
                successor_id: None,
            },
            Arc::new(RecordingTransport { sent: sent.clone() }),
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        craq.store.lock().insert_pending([0; K], 1, 7, [1; V]);
        let token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();
        let commit = ConsensusMessage::CraqCommit {
            key: [0; K],
            version: 1,
            request_id: 7,
            from: 1,
        };

        craq.on_message_with_token(commit.clone(), token)
            .await
            .unwrap();
        craq.on_message_with_token(commit, token).await.unwrap();

        assert_eq!(sent.lock().len(), 2);
        let store = craq.store.lock();
        assert!(store.replays.contains_key(&CraqCommitKey {
            key: [0; K],
            version: 1,
            request_id: 7,
        }));
        assert_eq!(store.latest_committed(&[0; K]), None);
    }

    #[test]
    fn bounded_tombstone_compaction_preserves_identity_fences() {
        const K: usize = 8;
        const V: usize = 8;
        let mut store = CraqStore::<K, V>::default();
        let mut committed = Vec::new();

        for request_id in 0..=(CRAQ_COMMITTED_REQUEST_LIMIT as u64) {
            let key = request_id.to_le_bytes();
            let value = [request_id as u8; V];
            store.insert_pending(key, 1, request_id, value);
            assert!(store.commit_version(&key, 1, request_id));
            committed.push((key, request_id, value));
        }

        let (key, request_id, value) = committed
            .into_iter()
            .find(|(key, request_id, _)| {
                !store.committed_requests.contains_key(&CraqCommitKey {
                    key: *key,
                    version: 1,
                    request_id: *request_id,
                })
            })
            .expect("compaction should evict a completed tombstone");
        assert!(store.committed_requests.len() <= CRAQ_COMMITTED_REQUEST_LIMIT);
        assert_eq!(
            store.insert_pending_checked(key, 1, request_id, value),
            Ok(PendingInsert::CommittedDuplicate)
        );
    }

    #[tokio::test]
    async fn authenticated_craq_message_rejects_old_envelope_epoch_without_forwarding() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let transport: Arc<dyn Transport<K, V> + Send + Sync> =
            Arc::new(RecordingTransport { sent: sent.clone() });
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 1,
                head_id: 1,
                tail_id: 2,
                predecessor_id: None,
                successor_id: Some(2),
            },
            transport,
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let old_token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();
        let configuration = Configuration::new(
            ConfigurationEpoch(1),
            vec![1, 2],
            BTreeMap::new(),
            BTreeMap::new(),
        );
        let mut coordinator = ConfigurationCoordinator::new([1, 2]);
        coordinator.prepare(configuration.epoch).unwrap();
        coordinator.accept(configuration.clone()).unwrap();
        coordinator.acknowledge(1).unwrap();
        coordinator.acknowledge(2).unwrap();
        let coordinator = Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        ));
        let generation = manager.lease_generation();
        manager
            .begin_epoch_transition_with_coordinator(
                ConfigurationEpoch::ZERO,
                configuration.epoch,
                generation,
                coordinator,
            )
            .unwrap();
        manager
            .prepare_successor_configuration(ConfigurationEpoch::ZERO, generation, &configuration)
            .unwrap();
        manager
            .commit_successor_configuration(
                ConfigurationEpoch::ZERO,
                old_token.lease_generation,
                configuration,
            )
            .await
            .unwrap();
        manager
            .finish_epoch_transition(ConfigurationEpoch::ZERO, ConfigurationEpoch(1))
            .unwrap();

        let result = craq
            .on_authenticated_message_with_token(
                1,
                ConfigurationEpoch::ZERO,
                old_token,
                ConsensusMessage::CraqWrite {
                    key: [0; K],
                    value: [1; V],
                    version: 1,
                    request_id: 1,
                    from: 1,
                },
            )
            .await;

        assert!(result.is_err());
        assert!(sent.lock().is_empty());
    }

    #[tokio::test]
    async fn late_craq_commit_after_network_error_replays_the_value() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(FailingTransport);
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 1,
                head_id: 1,
                tail_id: 2,
                predecessor_id: None,
                successor_id: Some(2),
            },
            transport.clone(),
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport,
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                std::time::Duration::from_secs(1),
            )),
        };

        assert!(craq
            .handle_put(&context, &*craq.cache, None, [0; K], [1; V])
            .await
            .is_err());
        assert!(craq.pending_writes.is_empty());
        assert!(!craq.store.lock().pending.is_empty());

        let token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();
        assert!(craq
            .on_message_with_token(
                ConsensusMessage::CraqCommit {
                    key: [0; K],
                    version: 1,
                    request_id: 1,
                    from: 2,
                },
                token,
            )
            .await
            .is_err());
        assert!(craq.store.lock().pending.is_empty());
        assert_eq!(craq.local_committed(&[0; K]), Some([1; V]));

        craq.store.lock().insert_pending([0; K], 2, 2, [2; V]);
        assert!(craq
            .handle_get(&context, &*craq.cache, [0; K])
            .await
            .is_err());
        assert!(craq.pending_reads.is_empty());
        assert!(!craq.store.lock().pending.is_empty());
        assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
    }

    #[tokio::test]
    async fn late_craq_commit_after_token_error_replays_the_value() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let transport: Arc<dyn Transport<K, V> + Send + Sync> =
            Arc::new(RenewingTransport::<K, V> {
                manager: manager.clone(),
            });
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 1,
                head_id: 1,
                tail_id: 2,
                predecessor_id: None,
                successor_id: Some(2),
            },
            transport.clone(),
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport,
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                std::time::Duration::from_secs(1),
            )),
        };

        assert!(craq
            .handle_put(&context, &*craq.cache, None, [0; K], [1; V])
            .await
            .is_err());
        assert!(craq.pending_writes.is_empty());
        assert!(!craq.store.lock().pending.is_empty());

        let token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();
        assert!(craq
            .on_message_with_token(
                ConsensusMessage::CraqCommit {
                    key: [0; K],
                    version: 1,
                    request_id: 1,
                    from: 2,
                },
                token,
            )
            .await
            .is_err());
        assert!(craq.store.lock().pending.is_empty());
        assert_eq!(craq.local_committed(&[0; K]), Some([1; V]));
        assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
    }

    #[tokio::test]
    async fn canceled_craq_write_cleans_waiter_but_keeps_replay_state() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let (started, ready) = oneshot::channel();
        let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(BlockingTransport {
            started: Mutex::new(Some(started)),
        });
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 1,
                head_id: 1,
                tail_id: 2,
                predecessor_id: None,
                successor_id: Some(2),
            },
            transport.clone(),
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport,
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                std::time::Duration::from_secs(1),
            )),
        };

        let task = tokio::spawn({
            let craq = craq.clone();
            async move {
                craq.handle_put(&context, &*craq.cache, None, [0; K], [1; V])
                    .await
            }
        });
        ready.await.unwrap();
        task.abort();
        let _ = task.await;

        assert!(craq.pending_writes.is_empty());
        assert!(!craq.store.lock().pending.is_empty());
    }

    #[tokio::test]
    async fn timed_out_craq_write_cleans_waiter_but_keeps_replay_state() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        });
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 1,
                head_id: 1,
                tail_id: 2,
                predecessor_id: None,
                successor_id: Some(2),
            },
            transport.clone(),
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager,
        );
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport,
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                Duration::from_secs(1),
            )),
        };
        let task = tokio::spawn({
            let craq = craq.clone();
            async move {
                craq.handle_put(&context, &*craq.cache, None, [0; K], [1; V])
                    .await
            }
        });
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(CRAQ_WAIT_TIMEOUT + Duration::from_millis(20)).await;
        tokio::task::yield_now().await;

        assert!(task.is_finished());
        assert!(task.await.unwrap().is_err());
        assert!(craq.pending_writes.is_empty());
        assert!(!craq.store.lock().pending.is_empty());
    }

    #[tokio::test]
    async fn successful_single_node_craq_write_removes_pending_state() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        });
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 1,
                head_id: 1,
                tail_id: 1,
                predecessor_id: None,
                successor_id: None,
            },
            transport.clone(),
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager,
        );
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport,
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                Duration::from_secs(1),
            )),
        };

        craq.handle_put(&context, &*craq.cache, None, [0; K], [1; V])
            .await
            .unwrap();

        assert!(craq.store.lock().pending.is_empty());
        assert_eq!(craq.local_committed(&[0; K]), Some([1; V]));
    }

    #[tokio::test]
    async fn successful_tail_craq_write_removes_pending_state() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(2, ConfigurationEpoch::ZERO));
        let transport: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(RecordingTransport {
            sent: Arc::new(Mutex::new(Vec::new())),
        });
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 2,
                head_id: 1,
                tail_id: 2,
                predecessor_id: Some(1),
                successor_id: None,
            },
            transport,
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();

        craq.on_message_with_token(
            ConsensusMessage::CraqWrite {
                key: [0; K],
                value: [1; V],
                version: 1,
                request_id: 9,
                from: 1,
            },
            token,
        )
        .await
        .unwrap();
        craq.on_message_with_token(
            ConsensusMessage::CraqCommitAck {
                key: [0; K],
                version: 1,
                request_id: 9,
                from: 1,
            },
            token,
        )
        .await
        .unwrap();

        assert!(craq.store.lock().pending.is_empty());
        assert_eq!(craq.local_committed(&[0; K]), Some([1; V]));
    }

    #[tokio::test]
    async fn authenticated_duplicate_commit_after_compaction_is_acknowledged() {
        const K: usize = 8;
        const V: usize = 8;
        let manager = Arc::new(FaultManager::new(2, ConfigurationEpoch::ZERO));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let craq = Craq::<K, V, 1, 1>::new_with_fault_manager(
            CraqConfig {
                node_id: 2,
                head_id: 1,
                tail_id: 3,
                predecessor_id: Some(1),
                successor_id: Some(3),
            },
            Arc::new(RecordingTransport { sent: sent.clone() }),
            CacheFactory::build::<Key<K>, Value<V>, 8, 1>(CacheBackendKind::CacheTable, 1),
            manager.clone(),
        );
        let token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();
        let mut store = craq.store.lock();
        let mut committed = Vec::new();

        for request_id in 0..=CRAQ_COMMITTED_REQUEST_LIMIT as u64 {
            let key = request_id.to_le_bytes();
            let old_request_id = request_id * 2;
            let new_request_id = old_request_id + 1;
            let old_value = [request_id as u8; V];
            let new_value = [(request_id as u8).wrapping_add(1); V];
            store.insert_pending(key, 1, old_request_id, old_value);
            assert!(store.commit_version(&key, 1, old_request_id));
            store.insert_pending(key, 2, new_request_id, new_value);
            assert!(store.commit_version(&key, 2, new_request_id));
            committed.push((key, old_request_id, old_value));
        }

        let (key, request_id, value) = committed
            .into_iter()
            .find(|(key, request_id, _)| {
                !store.committed_requests.contains_key(&CraqCommitKey {
                    key: *key,
                    version: 1,
                    request_id: *request_id,
                })
            })
            .expect("compaction should evict a completed same-key tombstone");
        assert_eq!(
            store.latest_committed(&key),
            Some((2, [key[0].wrapping_add(1); V]))
        );
        drop(store);

        craq.on_authenticated_message_with_token(
            3,
            ConfigurationEpoch::ZERO,
            token,
            ConsensusMessage::CraqCommit {
                key,
                version: 1,
                request_id,
                from: 3,
            },
        )
        .await
        .unwrap();

        let sent = sent.lock();
        assert!(matches!(
            sent.last(),
            Some(Message::VersionedConsensus(ConsensusEnvelope {
                message: ConsensusMessage::CraqCommitAck {
                    key: ack_key,
                    version: 1,
                    request_id: ack_request_id,
                    from: 2,
                },
                ..
            })) if *ack_key == key && *ack_request_id == request_id
        ));
        assert_eq!(value, [key[0]; V]);
    }
}

/* craq.rs ends here */
