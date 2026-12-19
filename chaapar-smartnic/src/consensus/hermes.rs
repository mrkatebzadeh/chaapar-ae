/* hermes.rs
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
    CommittedWrite, HermesStateEntry, ProtocolAdapter, ProtocolError, ProtocolKind,
    ProtocolSnapshot, RecoveryMessage,
};
use chaapar_core::{
    exact_materialization_progress,
    replication::{ConsensusMessage, ReplicationContext},
    ChaaparError, ClientRequestId, CommitCertificate, CommitId, CommitIndexAllocator,
    CommittedOperation, ConfigurationEpoch, Key, LocalFault, MaterializationProgress, Message,
    NodeId, OperationIdentity, PersistenceOutcome, ProtocolPosition, ReadFence, RecoveryCut,
    RecoveryEnvelope, RecoveryFrontier, RecoverySequence, RecoverySession, RecoveryToken,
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

const HERMES_RECOVERY_TIMEOUT: Duration = Duration::from_millis(100);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct InvalidationOrder {
    epoch: ConfigurationEpoch,
    timestamp: u64,
    request_id: u64,
    client_id: u64,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct KeyState {
    order: InvalidationOrder,
    version: u64,
    valid: bool,
}

struct AckWaiter<const V: usize> {
    expected: HashSet<NodeId>,
    request: ClientRequestId,
    order: InvalidationOrder,
    value: Value<V>,
    received: Mutex<HashSet<NodeId>>,
    notify: Notify,
}

impl<const V: usize> AckWaiter<V> {
    fn new(
        expected: impl IntoIterator<Item = NodeId>,
        request: ClientRequestId,
        order: InvalidationOrder,
        value: Value<V>,
    ) -> Self {
        Self {
            expected: expected.into_iter().collect(),
            request,
            order,
            value,
            received: Mutex::new(HashSet::new()),
            notify: Notify::new(),
        }
    }

    fn record(
        &self,
        from: NodeId,
        request: ClientRequestId,
        order: InvalidationOrder,
        value: Value<V>,
    ) {
        if request == self.request
            && order == self.order
            && value == self.value
            && self.expected.contains(&from)
            && self.received.lock().insert(from)
        {
            self.notify.notify_waiters();
        }
    }

    fn complete(&self) -> bool {
        self.received.lock().len() == self.expected.len()
    }

    fn replicas(&self) -> Vec<NodeId> {
        let mut replicas: Vec<_> = self.received.lock().iter().copied().collect();
        replicas.sort_unstable();
        replicas
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct PersistedKeyState<const K: usize> {
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    key: Key<K>,
    state: KeyState,
}

#[derive(Clone, Serialize, Deserialize)]
struct PersistedPendingValue<const K: usize, const V: usize> {
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    key: Key<K>,
    version: u64,
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    value: Value<V>,
}

#[derive(Clone, Serialize, Deserialize)]
struct PersistedValue<const K: usize, const V: usize> {
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    key: Key<K>,
    order: InvalidationOrder,
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    value: Value<V>,
}

#[derive(Clone, Serialize, Deserialize)]
struct PersistedPreviousValue<const K: usize, const V: usize> {
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    key: Key<K>,
    version: u64,
    previous: Option<PersistedValue<K, V>>,
}

#[derive(Clone, Serialize, Deserialize)]
struct PersistedHermesState<const K: usize, const V: usize> {
    next_timestamp: u64,
    active_epoch: ConfigurationEpoch,
    states: Vec<PersistedKeyState<K>>,
    pending_values: Vec<PersistedPendingValue<K, V>>,
    values: Vec<PersistedValue<K, V>>,
    #[serde(default)]
    previous_values: Vec<PersistedPreviousValue<K, V>>,
    #[serde(default)]
    pending_finalizations: Vec<PersistedValue<K, V>>,
    #[serde(default)]
    frontiers: Vec<RecoveryFrontier>,
    requests: Vec<(ClientRequestId, CommittedOperation<K, V>, Vec<NodeId>)>,
    #[serde(default)]
    commit_indices: CommitIndexAllocator,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct HermesRecoveryRecord<const K: usize, const V: usize> {
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    key: Key<K>,
    order: InvalidationOrder,
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    value: Value<V>,
    finalized: bool,
}

#[derive(Clone, Serialize, Deserialize)]
enum HermesRecoveryMessage<const K: usize, const V: usize> {
    Query {
        from: NodeId,
    },
    Snapshot {
        from: NodeId,
        snapshot: PersistedHermesState<K, V>,
    },
    Replay {
        from: NodeId,
        records: Vec<HermesRecoveryRecord<K, V>>,
        digest: u32,
    },
    ReplayAck {
        from: NodeId,
        digest: u32,
    },
}

#[derive(Serialize)]
struct HermesRecoveryCertificate {
    epoch: ConfigurationEpoch,
    digest: u32,
    acknowledgments: BTreeMap<NodeId, u32>,
}

pub struct Hermes<const K: usize, const V: usize, const L: usize, const B: usize> {
    id: NodeId,
    cache: CacheHandle<Key<K>, Value<V>>,
    states: DashMap<Key<K>, KeyState>,
    waiters: DashMap<Key<K>, Arc<Notify>>,
    pending_values: DashMap<(Key<K>, u64), Value<V>>,
    durable_values: DashMap<Key<K>, (InvalidationOrder, Value<V>)>,
    previous_values: DashMap<(Key<K>, u64), Option<(InvalidationOrder, Value<V>)>>,
    ack_waiters: DashMap<(Key<K>, u64), Arc<AckWaiter<V>>>,
    finalize_waiters: DashMap<(Key<K>, u64), Arc<AckWaiter<V>>>,
    previous_states: DashMap<(Key<K>, u64), Option<KeyState>>,
    requests: Mutex<HashMap<ClientRequestId, (CommittedOperation<K, V>, Vec<NodeId>)>>,
    next_timestamp: AtomicU64,
    active_epoch: Mutex<ConfigurationEpoch>,
    storage: Mutex<Option<PathBuf>>,
    fault_manager: Arc<FaultManager>,
    commit_indices: Mutex<CommitIndexAllocator>,
    write_lock: AsyncMutex<()>,
    recovery_sources: Mutex<HashSet<NodeId>>,
    recovery_received: Mutex<HashSet<NodeId>>,
    recovery_state_transfer_complete: std::sync::atomic::AtomicBool,
    recovery_notify: Arc<Notify>,
    recovery_snapshots: Mutex<HashMap<NodeId, PersistedHermesState<K, V>>>,
    recovery_expected_members: Mutex<BTreeSet<NodeId>>,
    recovery_acknowledgments: Mutex<BTreeMap<NodeId, u32>>,
    recovery_digest: Mutex<Option<u32>>,
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> Hermes<K, V, L, B> {
    pub fn new(id: NodeId, cache: CacheHandle<Key<K>, Value<V>>) -> Arc<Self> {
        Self::new_with_fault_manager(
            id,
            cache,
            Arc::new(FaultManager::new(id, ConfigurationEpoch::ZERO)),
        )
    }

    pub fn new_with_fault_manager(
        id: NodeId,
        cache: CacheHandle<Key<K>, Value<V>>,
        fault_manager: Arc<FaultManager>,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            cache,
            states: DashMap::new(),
            waiters: DashMap::new(),
            pending_values: DashMap::new(),
            durable_values: DashMap::new(),
            previous_values: DashMap::new(),
            ack_waiters: DashMap::new(),
            finalize_waiters: DashMap::new(),
            previous_states: DashMap::new(),
            requests: Mutex::new(HashMap::new()),
            next_timestamp: AtomicU64::new(1),
            active_epoch: Mutex::new(fault_manager.active_epoch()),
            storage: Mutex::new(None),
            fault_manager,
            commit_indices: Mutex::new(CommitIndexAllocator::default()),
            write_lock: AsyncMutex::new(()),
            recovery_sources: Mutex::new(HashSet::new()),
            recovery_received: Mutex::new(HashSet::new()),
            recovery_state_transfer_complete: std::sync::atomic::AtomicBool::new(true),
            recovery_notify: Arc::new(Notify::new()),
            recovery_snapshots: Mutex::new(HashMap::new()),
            recovery_expected_members: Mutex::new(BTreeSet::new()),
            recovery_acknowledgments: Mutex::new(BTreeMap::new()),
            recovery_digest: Mutex::new(None),
        })
    }

    pub fn open(
        id: NodeId,
        cache: CacheHandle<Key<K>, Value<V>>,
        path: impl AsRef<Path>,
    ) -> Result<Arc<Self>, ChaaparError> {
        Self::new(id, cache).with_storage(path)
    }

    pub fn open_with_fault_manager(
        id: NodeId,
        cache: CacheHandle<Key<K>, Value<V>>,
        fault_manager: Arc<FaultManager>,
        path: impl AsRef<Path>,
    ) -> Result<Arc<Self>, ChaaparError> {
        Self::new_with_fault_manager(id, cache, fault_manager).with_storage(path)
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

    fn persistence_error(&self, outcome: PersistenceOutcome, message: String) -> ChaaparError {
        if outcome == PersistenceOutcome::Indeterminate {
            let _ = self
                .manager()
                .report_local_fault(LocalFault::Persistence(outcome));
        }
        ChaaparError::PersistenceOutcome { outcome, message }
    }

    fn persist_rollback(&self, epoch: ConfigurationEpoch) -> Result<(), ChaaparError> {
        match self.persist_snapshot(epoch) {
            Ok(()) => Ok(()),
            Err(ChaaparError::PersistenceOutcome { outcome, .. }) => {
                let fault = self
                    .manager()
                    .report_local_fault(LocalFault::Persistence(outcome));
                Err(ChaaparError::ConsensusFailure(fault.to_string()))
            }
            Err(error) => Err(error),
        }
    }

    fn snapshot(&self, epoch: ConfigurationEpoch) -> PersistedHermesState<K, V> {
        PersistedHermesState {
            next_timestamp: self.next_timestamp.load(Ordering::Acquire),
            active_epoch: epoch,
            states: self
                .states
                .iter()
                .map(|entry| PersistedKeyState {
                    key: *entry.key(),
                    state: *entry.value(),
                })
                .collect(),
            pending_values: self
                .pending_values
                .iter()
                .map(|entry| PersistedPendingValue {
                    key: entry.key().0,
                    version: entry.key().1,
                    value: *entry.value(),
                })
                .collect(),
            values: self
                .durable_values
                .iter()
                .map(|entry| PersistedValue {
                    key: *entry.key(),
                    order: entry.value().0,
                    value: entry.value().1,
                })
                .collect(),
            previous_values: self
                .previous_values
                .iter()
                .map(|entry| PersistedPreviousValue {
                    key: entry.key().0,
                    version: entry.key().1,
                    previous: entry.value().map(|(order, value)| PersistedValue {
                        key: entry.key().0,
                        order,
                        value,
                    }),
                })
                .collect(),
            pending_finalizations: self
                .durable_values
                .iter()
                .map(|entry| PersistedValue {
                    key: *entry.key(),
                    order: entry.value().0,
                    value: entry.value().1,
                })
                .collect(),
            frontiers: self.recovery_frontiers(epoch),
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

    fn recovery_frontiers(&self, epoch: ConfigurationEpoch) -> Vec<RecoveryFrontier> {
        let mut origins = self.manager().members();
        if origins.is_empty() {
            origins.insert(self.id);
        }
        let mut frontiers = BTreeMap::<u32, RecoveryFrontier>::new();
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

    fn merge_recovery_record(
        records: &mut Vec<HermesRecoveryRecord<K, V>>,
        candidate: HermesRecoveryRecord<K, V>,
    ) -> Result<(), ChaaparError> {
        if let Some(existing) = records
            .iter_mut()
            .find(|record| record.key == candidate.key)
        {
            match candidate.order.cmp(&existing.order) {
                std::cmp::Ordering::Less => {}
                std::cmp::Ordering::Equal => {
                    if existing.value != candidate.value {
                        return Err(ChaaparError::ConsensusFailure(
                            "hermes recovery found conflicting values at one invalidation order"
                                .into(),
                        ));
                    }
                    existing.finalized |= candidate.finalized;
                }
                std::cmp::Ordering::Greater => *existing = candidate,
            }
        } else {
            records.push(candidate);
        }
        Ok(())
    }

    fn recovery_records(
        snapshot: &PersistedHermesState<K, V>,
    ) -> Result<Vec<HermesRecoveryRecord<K, V>>, ChaaparError> {
        let mut records = Vec::new();
        for entry in &snapshot.states {
            let value = if entry.state.valid {
                snapshot
                    .values
                    .iter()
                    .find(|value| value.key == entry.key && value.order == entry.state.order)
                    .or_else(|| {
                        snapshot.pending_finalizations.iter().find(|value| {
                            value.key == entry.key && value.order == entry.state.order
                        })
                    })
                    .map(|value| value.value)
            } else {
                snapshot
                    .pending_values
                    .iter()
                    .find(|pending| {
                        pending.key == entry.key && pending.version == entry.state.version
                    })
                    .map(|pending| pending.value)
            };
            let Some(value) = value else {
                return Err(ChaaparError::ConsensusFailure(
                    "hermes recovery snapshot has a key without a value".into(),
                ));
            };
            Self::merge_recovery_record(
                &mut records,
                HermesRecoveryRecord {
                    key: entry.key,
                    order: entry.state.order,
                    value,
                    finalized: entry.state.valid,
                },
            )?;
        }
        for value in snapshot
            .values
            .iter()
            .chain(snapshot.pending_finalizations.iter())
        {
            Self::merge_recovery_record(
                &mut records,
                HermesRecoveryRecord {
                    key: value.key,
                    order: value.order,
                    value: value.value,
                    finalized: true,
                },
            )?;
        }
        records.sort_by_key(|record| (record.key, record.order));
        Ok(records)
    }

    fn recovery_digest(records: &[HermesRecoveryRecord<K, V>]) -> Result<u32, ChaaparError> {
        bincode::serialize(records)
            .map(|bytes| checksum(&bytes))
            .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))
    }

    fn encode_recovery_message(
        token: RecoveryToken,
        message: HermesRecoveryMessage<K, V>,
    ) -> Result<RecoveryMessage, ChaaparError> {
        Ok(RecoveryMessage::Protocol {
            session_id: token.session_id,
            target_epoch: token.epoch,
            recovery_only: true,
            payload: bincode::serialize(&message)
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?,
        })
    }

    fn decode_recovery_message(
        token: RecoveryToken,
        message: RecoveryMessage,
    ) -> Result<HermesRecoveryMessage<K, V>, ChaaparError> {
        let RecoveryMessage::Protocol {
            session_id,
            target_epoch,
            recovery_only,
            payload,
        } = message
        else {
            return Err(ChaaparError::ConsensusFailure(
                "hermes: unsupported recovery message".into(),
            ));
        };
        if !recovery_only || session_id != token.session_id || target_epoch != token.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "hermes: invalid recovery envelope".into(),
            ));
        }
        bincode::deserialize(&payload)
            .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))
    }

    fn recovery_member(&self, member: NodeId) -> bool {
        member != self.id
            && (self.manager().members().is_empty() || self.manager().members().contains(&member))
    }

    fn apply_recovery_record(
        &self,
        epoch: ConfigurationEpoch,
        record: &HermesRecoveryRecord<K, V>,
    ) -> Result<(), ChaaparError> {
        let request = ClientRequestId {
            client: record.order.client_id,
            sequence: record.order.request_id,
        };
        let _ = self.apply_invalidate(
            epoch,
            record.key,
            record.order.timestamp,
            request,
            record.value,
        )?;
        if record.finalized {
            if self.apply_finalize(
                epoch,
                record.key,
                record.order.timestamp,
                request,
                record.value,
            )? {
                // A recovery replay is a proof-backed finalization, not an abortable write.
                self.previous_values
                    .remove(&(record.key, record.order.timestamp));
            }
        }
        Ok(())
    }

    fn apply_recovery_records(
        &self,
        epoch: ConfigurationEpoch,
        records: &[HermesRecoveryRecord<K, V>],
    ) -> Result<(), ChaaparError> {
        for record in records {
            self.apply_recovery_record(epoch, record)?;
        }
        self.persist_snapshot(epoch)
    }

    fn recovery_proof(&self) -> Result<(), ProtocolError> {
        let expected = self.recovery_expected_members.lock().clone();
        if expected.is_empty() {
            return Ok(());
        }
        let Some(digest) = *self.recovery_digest.lock() else {
            return Err(ProtocolError::RecoveryPending(
                "hermes recovery has no convergence digest".into(),
            ));
        };
        let acknowledgments = self.recovery_acknowledgments.lock();
        if acknowledgments.len() != expected.len()
            || expected
                .iter()
                .any(|member| acknowledgments.get(member) != Some(&digest))
        {
            return Err(ProtocolError::RecoveryPending(
                "hermes recovery lacks all-active-member finalization acknowledgments".into(),
            ));
        }
        Ok(())
    }

    fn persist_snapshot(&self, epoch: ConfigurationEpoch) -> Result<(), ChaaparError> {
        persist_serialized(self.storage.lock().as_deref(), &self.snapshot(epoch))
            .map_err(|(outcome, message)| self.persistence_error(outcome, message))
    }

    fn restore_state(&self) -> Result<(), ChaaparError> {
        let Some(path) = self.storage.lock().clone() else {
            return Ok(());
        };
        let Some(state) =
            load_serialized::<PersistedHermesState<K, V>>(&path).map_err(|message| {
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
                "hermes persisted epoch is not active".into(),
            ));
        }
        self.next_timestamp
            .store(state.next_timestamp.max(1), Ordering::Release);
        *self.active_epoch.lock() = state.active_epoch;
        for entry in state.states {
            self.states.insert(entry.key, entry.state);
        }
        for entry in state.pending_values {
            self.pending_values
                .insert((entry.key, entry.version), entry.value);
        }
        for entry in state.values {
            self.durable_values
                .insert(entry.key, (entry.order, entry.value));
            if self.states.get(&entry.key).is_some_and(|state| state.valid) {
                self.cache.put(entry.key, entry.value);
            }
        }
        for entry in state.previous_values {
            self.previous_values.insert(
                (entry.key, entry.version),
                entry
                    .previous
                    .map(|previous| (previous.order, previous.value)),
            );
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

    fn notify_for(&self, key: &Key<K>) -> Arc<Notify> {
        let waiter = self
            .waiters
            .entry(*key)
            .or_insert_with(|| Arc::new(Notify::new()));
        Arc::clone(waiter.value())
    }

    fn key_valid(&self, key: &Key<K>) -> bool {
        self.states
            .get(key)
            .map(|state| state.valid)
            .unwrap_or(true)
    }

    fn restore_failed_write(
        &self,
        key: Key<K>,
        version: u64,
        previous: Option<KeyState>,
    ) -> Result<(), ChaaparError> {
        self.pending_values.remove(&(key, version));
        self.previous_states.remove(&(key, version));
        let previous_value = self
            .previous_values
            .remove(&(key, version))
            .map(|(_, value)| value);
        match (previous, previous_value.flatten()) {
            (Some(previous), Some((previous_order, value))) => {
                self.states.insert(key, previous);
                self.durable_values.insert(key, (previous_order, value));
                self.cache.put(key, value);
            }
            (Some(previous), None) => {
                self.states.insert(key, previous);
                self.durable_values.remove(&key);
                self.cache.remove(&key);
            }
            (None, Some((previous_order, value))) => {
                self.states.insert(
                    key,
                    KeyState {
                        order: previous_order,
                        version: previous_order.timestamp,
                        valid: true,
                    },
                );
                self.durable_values.insert(key, (previous_order, value));
                self.cache.put(key, value);
            }
            (None, None) => {
                self.states.remove(&key);
                self.durable_values.remove(&key);
                self.cache.remove(&key);
            }
        }
        if let Some(waiter) = self.waiters.remove(&key).map(|(_, waiter)| waiter) {
            waiter.notify_waiters();
        }
        match self.persist_snapshot(*self.active_epoch.lock()) {
            Ok(()) => Ok(()),
            Err(ChaaparError::PersistenceOutcome { outcome, .. }) => {
                let fault = self
                    .manager()
                    .report_local_fault(LocalFault::Persistence(outcome));
                Err(ChaaparError::ConsensusFailure(fault.to_string()))
            }
            Err(error) => Err(error),
        }
    }

    async fn abort_remote_write(
        &self,
        ctx: &ReplicationContext<K, V>,
        token: ServiceToken,
        peers: &[NodeId],
        key: Key<K>,
        order: InvalidationOrder,
        value: Value<V>,
    ) {
        for peer in peers.iter().copied() {
            if self.revalidate(token).is_err() {
                break;
            }
            if let Err(error) = ctx
                .transport
                .send(
                    peer,
                    versioned_consensus(
                        ctx.epoch,
                        ConsensusMessage::HermesAbortOrdered {
                            key,
                            epoch: order.epoch,
                            timestamp: order.timestamp,
                            request_id: order.request_id,
                            client_id: order.client_id,
                            version: order.timestamp,
                            value,
                            from: ctx.node_id,
                        },
                    ),
                )
                .await
            {
                self.manager().suspect(
                    peer,
                    chaapar_core::FaultObservation::transport_failure(error.to_string()),
                );
            }
        }
    }

    fn clear_transient(&self) {
        self.ack_waiters.clear();
        self.finalize_waiters.clear();
        self.recovery_snapshots.lock().clear();
        self.recovery_expected_members.lock().clear();
        self.recovery_acknowledgments.lock().clear();
        *self.recovery_digest.lock() = None;
        self.pending_values.clear();
        self.previous_states.clear();
        let keys: Vec<_> = self.waiters.iter().map(|entry| *entry.key()).collect();
        for key in keys {
            if let Some((_, waiter)) = self.waiters.remove(&key) {
                waiter.notify_waiters();
            }
        }
    }

    fn recovery_peers(&self, ctx: &ReplicationContext<K, V>) -> Vec<NodeId> {
        let members = self.manager().members();
        let mut peers: Vec<_> = if members.is_empty() {
            ctx.overlay.out_edges(ctx.node_id)
        } else {
            members.into_iter().collect()
        };
        peers.retain(|peer| {
            *peer != self.id
                && !self.manager().lease_expired(*peer)
                && self.manager().edge_allowed(ctx.node_id, *peer)
        });
        peers.sort_unstable();
        peers.dedup();
        peers
    }

    fn state_transfer_entries(&self, epoch: ConfigurationEpoch) -> Vec<HermesStateEntry<K, V>> {
        let mut entries: Vec<_> = self
            .requests
            .lock()
            .values()
            .filter_map(|(operation, _)| {
                if operation.identity.epoch != epoch {
                    return None;
                }
                Some(HermesStateEntry {
                    operation: operation.clone(),
                    timestamp: operation.identity.recovery.sequence,
                })
            })
            .collect();
        entries.sort_by_key(|entry| entry.operation.commit_id());
        entries
    }

    async fn request_state_transfer(
        &self,
        ctx: &ReplicationContext<K, V>,
        token: ServiceToken,
    ) -> Result<(), ProtocolError> {
        let peers = self.recovery_peers(ctx);
        if peers.is_empty() {
            let explicit_zero = !self.recovery_targets(ctx.epoch)?.is_empty()
                && self
                    .recovery_targets(ctx.epoch)?
                    .iter()
                    .all(|progress| progress.contiguous_index == 0);
            if !explicit_zero {
                return Err(ProtocolError::RecoveryPending(
                    "hermes recovery has no state-transfer source".into(),
                ));
            }
            self.recovery_state_transfer_complete
                .store(true, Ordering::Release);
            return Ok(());
        }
        *self.recovery_sources.lock() = peers.iter().copied().collect();
        self.recovery_received.lock().clear();
        self.recovery_state_transfer_complete
            .store(false, Ordering::Release);
        for peer in peers {
            self.revalidate(token).map_err(ProtocolError::from)?;
            ctx.transport
                .send(
                    peer,
                    versioned_consensus(
                        ctx.epoch,
                        ConsensusMessage::HermesStateTransferRequest { from: self.id },
                    ),
                )
                .await
                .map_err(|error| {
                    ProtocolError::RecoveryPending(format!(
                        "hermes state transfer request failed: {error}"
                    ))
                })?;
        }
        let deadline = tokio::time::sleep(HERMES_RECOVERY_TIMEOUT);
        tokio::pin!(deadline);
        while !self
            .recovery_state_transfer_complete
            .load(Ordering::Acquire)
        {
            let notified = self.recovery_notify.notified();
            tokio::pin!(notified);
            let manager = self.manager();
            let wait_for_fault = manager.wait_for_token_change(token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = &mut notified => {}
                _ = &mut deadline => {
                    return Err(ProtocolError::RecoveryPending(
                        "hermes state transfer did not complete before admission".into(),
                    ));
                }
                result = &mut wait_for_fault => {
                    return Err(ProtocolError::RecoveryPending(
                        result
                            .err()
                            .map(|error| error.to_string())
                            .unwrap_or_else(|| "hermes recovery service unavailable".into()),
                    ));
                }
            }
        }
        Ok(())
    }

    fn install_state_transfer(
        &self,
        epoch: ConfigurationEpoch,
        from: NodeId,
        entries: Vec<HermesStateEntry<K, V>>,
    ) -> Result<(), ChaaparError> {
        for entry in entries {
            let operation = entry.operation;
            if operation.identity.epoch != epoch || entry.timestamp == 0 {
                return Err(ChaaparError::ConsensusFailure(
                    "hermes state transfer contains an invalid operation".into(),
                ));
            }
            self.next_timestamp
                .fetch_max(entry.timestamp.saturating_add(1), Ordering::AcqRel);
            let _ = self.apply_invalidate(
                epoch,
                operation.key,
                entry.timestamp,
                operation.identity.request,
                operation.value,
            )?;
            let _ = self.apply_finalize(
                epoch,
                operation.key,
                entry.timestamp,
                operation.identity.request,
                operation.value,
            )?;
            let mut replicas = vec![self.id, from];
            replicas.sort_unstable();
            replicas.dedup();
            self.requests
                .lock()
                .insert(operation.identity.request, (operation.clone(), replicas));
            self.commit_indices.lock().observe(operation.commit_id());
        }
        self.persist_snapshot(epoch)?;
        self.recovery_received.lock().insert(from);
        let sources = self.recovery_sources.lock().clone();
        if sources.is_empty()
            || sources
                .iter()
                .all(|source| self.recovery_received.lock().contains(source))
        {
            self.recovery_state_transfer_complete
                .store(true, Ordering::Release);
            self.recovery_notify.notify_waiters();
        }
        Ok(())
    }

    fn allocate_commit_id(&self, epoch: ConfigurationEpoch, shard: u32) -> CommitId {
        self.commit_indices.lock().allocate(epoch, shard)
    }

    fn next_order(
        &self,
        key: &Key<K>,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) -> (InvalidationOrder, Option<KeyState>) {
        let previous = self.states.get(key).map(|state| *state);
        let timestamp = self.next_timestamp.fetch_add(1, Ordering::AcqRel);
        let order = InvalidationOrder {
            epoch,
            timestamp,
            request_id: request.sequence,
            client_id: request.client,
        };
        self.states.insert(
            *key,
            KeyState {
                order,
                version: timestamp,
                valid: false,
            },
        );
        (order, previous)
    }

    async fn propose_put_with_request(
        &self,
        ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<(InvalidationOrder, Vec<NodeId>), ChaaparError> {
        let token = self.service_token(ctx.epoch)?;
        if self.manager().active_epoch() != ctx.epoch || *self.active_epoch.lock() != ctx.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "hermes: stale configuration epoch".into(),
            ));
        }
        let retry = self.states.get(&key).and_then(|state| {
            (state.order.epoch == ctx.epoch
                && !state.valid
                && state.order.request_id == request.sequence
                && state.order.client_id == request.client)
                .then(|| {
                    let order = state.order;
                    let previous = self
                        .previous_states
                        .get(&(key, order.timestamp))
                        .and_then(|previous| *previous);
                    (order, previous)
                })
        });
        if retry.is_some_and(|(order, _)| {
            !self
                .pending_values
                .get(&(key, order.timestamp))
                .is_some_and(|pending| *pending == value)
        }) {
            return Err(ChaaparError::ConsensusFailure(
                "hermes request conflicts with an unresolved value".into(),
            ));
        }
        let (order, previous) = retry.unwrap_or_else(|| self.next_order(&key, ctx.epoch, request));
        if retry.is_none() {
            self.previous_states
                .insert((key, order.timestamp), previous);
            self.pending_values.insert((key, order.timestamp), value);
        }
        if retry.is_none() {
            if let Err(error) = self.persist_snapshot(ctx.epoch) {
                if matches!(
                    error,
                    ChaaparError::PersistenceOutcome {
                        outcome: PersistenceOutcome::NotWritten,
                        ..
                    }
                ) {
                    return Err(
                        match self.restore_failed_write(key, order.timestamp, previous) {
                            Ok(()) => error,
                            Err(rollback) => rollback,
                        },
                    );
                }
                return Err(error);
            }
        }

        let outs = ctx.overlay.out_edges(ctx.node_id);
        let members = self.manager().members();
        let live: Vec<NodeId> = outs
            .into_iter()
            .filter(|node| members.is_empty() || members.contains(node))
            .collect();
        if let Some(expired) = live
            .iter()
            .copied()
            .find(|peer| self.manager().lease_expired(*peer))
        {
            self.manager()
                .suspect(expired, chaapar_core::FaultObservation::HeartbeatTimeout);
            return Err(
                match self.restore_failed_write(key, order.timestamp, previous) {
                    Ok(()) => ChaaparError::ConsensusFailure(
                        "hermes: active peer lease is expired".into(),
                    ),
                    Err(rollback) => rollback,
                },
            );
        }
        let waiter = Arc::new(AckWaiter::new(live.iter().copied(), request, order, value));
        let waiter_key = (key, order.timestamp);
        self.ack_waiters.insert(waiter_key, waiter.clone());

        for peer in live.iter().copied() {
            if let Err(error) = self.revalidate(token) {
                self.ack_waiters.remove(&waiter_key);
                self.abort_remote_write(ctx, token, &live, key, order, value)
                    .await;
                return Err(
                    match self.restore_failed_write(key, order.timestamp, previous) {
                        Ok(()) => error,
                        Err(rollback) => rollback,
                    },
                );
            }
            if let Err(error) = ctx
                .transport
                .send(
                    peer,
                    versioned_consensus(
                        ctx.epoch,
                        ConsensusMessage::HermesInvalidateOrdered {
                            key,
                            epoch: ctx.epoch,
                            timestamp: order.timestamp,
                            request_id: request.sequence,
                            client_id: request.client,
                            version: order.timestamp,
                            value,
                            from: ctx.node_id,
                        },
                    ),
                )
                .await
            {
                self.manager().suspect(
                    peer,
                    chaapar_core::FaultObservation::transport_failure(error.to_string()),
                );
                self.ack_waiters.remove(&waiter_key);
                let network = ChaaparError::Network(error.to_string());
                self.abort_remote_write(ctx, token, &live, key, order, value)
                    .await;
                return Err(
                    match self.restore_failed_write(key, order.timestamp, previous) {
                        Ok(()) => network,
                        Err(rollback) => rollback,
                    },
                );
            }
        }

        while !waiter.complete() {
            let notified = waiter.notify.notified();
            tokio::pin!(notified);
            if let Err(error) = self.revalidate(token) {
                self.ack_waiters.remove(&waiter_key);
                self.abort_remote_write(ctx, token, &live, key, order, value)
                    .await;
                return Err(
                    match self.restore_failed_write(key, order.timestamp, previous) {
                        Ok(()) => error,
                        Err(rollback) => rollback,
                    },
                );
            }
            let manager = self.manager();
            let wait_for_fault = manager.wait_for_token_change(token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = &mut notified => {}
                result = &mut wait_for_fault => {
                    let _ = result;
                    self.ack_waiters.remove(&waiter_key);
                    let unavailable = ChaaparError::ConsensusFailure("hermes: service unavailable".into());
                    self.abort_remote_write(ctx, token, &live, key, order, value)
                        .await;
                    return Err(match self.restore_failed_write(key, order.timestamp, previous) {
                        Ok(()) => unavailable,
                        Err(rollback) => rollback,
                    });
                }
            }
        }
        self.ack_waiters.remove(&waiter_key);
        let finalize_waiter = Arc::new(AckWaiter::new(live.iter().copied(), request, order, value));
        self.finalize_waiters
            .insert(waiter_key, finalize_waiter.clone());
        for peer in live.iter().copied() {
            if let Err(error) = self.revalidate(token) {
                self.finalize_waiters.remove(&waiter_key);
                self.abort_remote_write(ctx, token, &live, key, order, value)
                    .await;
                return Err(
                    match self.restore_failed_write(key, order.timestamp, previous) {
                        Ok(()) => error,
                        Err(rollback) => rollback,
                    },
                );
            }
            if let Err(error) = ctx
                .transport
                .send(
                    peer,
                    versioned_consensus(
                        ctx.epoch,
                        ConsensusMessage::HermesFinalizeOrdered {
                            key,
                            epoch: ctx.epoch,
                            timestamp: order.timestamp,
                            request_id: request.sequence,
                            client_id: request.client,
                            version: order.timestamp,
                            value,
                            from: ctx.node_id,
                        },
                    ),
                )
                .await
            {
                self.manager().suspect(
                    peer,
                    chaapar_core::FaultObservation::transport_failure(error.to_string()),
                );
                let network = ChaaparError::Network(error.to_string());
                self.finalize_waiters.remove(&waiter_key);
                self.abort_remote_write(ctx, token, &live, key, order, value)
                    .await;
                return Err(
                    match self.restore_failed_write(key, order.timestamp, previous) {
                        Ok(()) => network,
                        Err(rollback) => rollback,
                    },
                );
            }
        }

        let deadline = tokio::time::sleep(Duration::from_millis(100));
        tokio::pin!(deadline);
        while !finalize_waiter.complete() {
            let notified = finalize_waiter.notify.notified();
            tokio::pin!(notified);
            if let Err(error) = self.revalidate(token) {
                self.finalize_waiters.remove(&waiter_key);
                self.abort_remote_write(ctx, token, &live, key, order, value)
                    .await;
                return Err(
                    match self.restore_failed_write(key, order.timestamp, previous) {
                        Ok(()) => error,
                        Err(rollback) => rollback,
                    },
                );
            }
            let manager = self.manager();
            let wait_for_fault = manager.wait_for_token_change(token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = &mut notified => {}
                _ = &mut deadline => {
                    self.finalize_waiters.remove(&waiter_key);
                    let timeout = ChaaparError::Network("hermes finalization acknowledgement timed out".into());
                    self.abort_remote_write(ctx, token, &live, key, order, value)
                        .await;
                    return Err(match self.restore_failed_write(key, order.timestamp, previous) {
                        Ok(()) => timeout,
                        Err(rollback) => rollback,
                    });
                }
                _result = &mut wait_for_fault => {
                    self.finalize_waiters.remove(&waiter_key);
                    let unavailable = ChaaparError::ConsensusFailure("hermes: service unavailable".into());
                    self.abort_remote_write(ctx, token, &live, key, order, value)
                        .await;
                    return Err(match self.restore_failed_write(key, order.timestamp, previous) {
                        Ok(()) => unavailable,
                        Err(rollback) => rollback,
                    });
                }
            }
        }
        self.finalize_waiters.remove(&waiter_key);
        let replicas = finalize_waiter.replicas();

        let mut certificate_replicas = replicas;
        certificate_replicas.push(ctx.node_id);
        certificate_replicas.sort_unstable();
        certificate_replicas.dedup();
        let previous_state = self.states.get(&key).map(|state| *state);
        let previous_value = self.durable_values.get(&key).map(|entry| *entry.value());
        let previous_pending = self
            .pending_values
            .get(&(key, order.timestamp))
            .map(|entry| *entry);
        let allocator_before = self.commit_indices.lock().clone();
        self.apply_finalize(ctx.epoch, key, order.timestamp, request, value)?;
        let id = self.allocate_commit_id(ctx.epoch, ctx.shard_for(&key));
        let operation = CommittedOperation {
            identity: OperationIdentity::new(
                ctx.epoch,
                ctx.shard_for(&key),
                request,
                RecoverySequence::new(ctx.node_id, id.index),
            ),
            protocol_position: ProtocolPosition::Hermes {
                membership_epoch: ctx.epoch.0,
                timestamp: order.timestamp,
                writer: ctx.node_id,
            },
            key,
            value,
        };
        self.requests
            .lock()
            .insert(request, (operation, certificate_replicas));
        if let Err(error) = self.persist_snapshot(ctx.epoch) {
            self.requests.lock().remove(&request);
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                if let Some(previous) = previous_state {
                    self.states.insert(key, previous);
                } else {
                    self.states.remove(&key);
                }
                if let Some(previous) = previous_value {
                    self.durable_values.insert(key, previous);
                } else {
                    self.durable_values.remove(&key);
                }
                if let Some(previous) = previous_pending {
                    self.pending_values.insert((key, order.timestamp), previous);
                }
                *self.commit_indices.lock() = allocator_before;
                let _ = self.persist_snapshot(ctx.epoch);
            }
            return Err(error);
        }
        self.previous_states.remove(&(key, order.timestamp));
        self.previous_values.remove(&(key, order.timestamp));
        self.cache.put(key, value);
        if let Some((_, waiter)) = self.waiters.remove(&key) {
            waiter.notify_waiters();
        }
        self.revalidate(token)?;
        Ok((
            order,
            self.requests
                .lock()
                .get(&request)
                .map(|(_, replicas)| replicas.clone())
                .unwrap_or_default(),
        ))
    }

    fn apply_invalidate(
        &self,
        epoch: ConfigurationEpoch,
        key: Key<K>,
        version: u64,
        request: ClientRequestId,
        value: Value<V>,
    ) -> Result<bool, ChaaparError> {
        let order = InvalidationOrder {
            epoch,
            timestamp: version,
            request_id: request.sequence,
            client_id: request.client,
        };
        if let Some(state) = self.states.get(&key) {
            if order < state.order {
                return Ok(false);
            }
            if order == state.order && state.valid {
                return Ok(self.durable_values.get(&key).is_some_and(|entry| {
                    let (durable_order, durable_value) = *entry.value();
                    durable_order == order && durable_value == value
                }));
            }
            if order == state.order
                && self
                    .pending_values
                    .get(&(key, version))
                    .is_some_and(|pending| *pending != value)
            {
                return Err(ChaaparError::ConsensusFailure(
                    "hermes invalidation conflicts with the pending value".into(),
                ));
            }
        }
        let previous_state = self.states.get(&key).map(|state| *state);
        let previous_pending = self
            .pending_values
            .get(&(key, version))
            .map(|pending| *pending);
        if !self.previous_values.contains_key(&(key, version)) {
            self.previous_values.insert(
                (key, version),
                self.durable_values.get(&key).map(|entry| *entry.value()),
            );
        }
        self.pending_values.insert((key, version), value);
        self.states.insert(
            key,
            KeyState {
                order,
                version,
                valid: false,
            },
        );
        if let Err(error) = self.persist_snapshot(epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                if let Some(previous) = previous_state {
                    self.states.insert(key, previous);
                } else {
                    self.states.remove(&key);
                }
                if let Some(previous) = previous_pending {
                    self.pending_values.insert((key, version), previous);
                } else {
                    self.pending_values.remove(&(key, version));
                }
            }
            return Err(error);
        }
        Ok(true)
    }

    fn apply_finalize(
        &self,
        epoch: ConfigurationEpoch,
        key: Key<K>,
        version: u64,
        request: ClientRequestId,
        value: Value<V>,
    ) -> Result<bool, ChaaparError> {
        let order = InvalidationOrder {
            epoch,
            timestamp: version,
            request_id: request.sequence,
            client_id: request.client,
        };
        if self
            .states
            .get(&key)
            .is_some_and(|state| order < state.order)
        {
            return Ok(false);
        }
        if self.states.get(&key).is_none() {
            return Err(ChaaparError::ConsensusFailure(
                "hermes finalization arrived before invalidation".into(),
            ));
        }
        if self
            .states
            .get(&key)
            .is_some_and(|state| state.order == order && state.valid)
        {
            return Ok(self.durable_values.get(&key).is_some_and(|entry| {
                let (durable_order, durable_value) = *entry.value();
                durable_order == order && durable_value == value
            }));
        }
        if !self
            .pending_values
            .get(&(key, version))
            .is_some_and(|pending| *pending == value)
        {
            return Err(ChaaparError::ConsensusFailure(
                "hermes finalization does not match invalidation".into(),
            ));
        }
        let previous_state = self.states.get(&key).map(|state| *state);
        let previous_value = self.durable_values.get(&key).map(|entry| *entry);
        let previous_pending = self.pending_values.get(&(key, version)).map(|value| *value);
        self.pending_values.remove(&(key, version));
        self.states.insert(
            key,
            KeyState {
                order,
                version,
                valid: true,
            },
        );
        self.durable_values.insert(key, (order, value));
        if let Err(error) = self.persist_snapshot(epoch) {
            if let Some(previous) = previous_state {
                self.states.insert(key, previous);
            } else {
                self.states.remove(&key);
            }
            if let Some(previous) = previous_value {
                self.durable_values.insert(key, previous);
            } else {
                self.durable_values.remove(&key);
            }
            if let Some(previous) = previous_pending {
                self.pending_values.insert((key, version), previous);
            }
            if let Err(rollback) = self.persist_rollback(epoch) {
                return Err(rollback);
            }
            return Err(error);
        }
        self.cache.put(key, value);
        if let Some((_, waiter)) = self.waiters.remove(&key) {
            waiter.notify_waiters();
        }
        Ok(true)
    }

    fn apply_abort(
        &self,
        epoch: ConfigurationEpoch,
        key: Key<K>,
        version: u64,
        request: ClientRequestId,
        value: Value<V>,
    ) -> Result<bool, ChaaparError> {
        let order = InvalidationOrder {
            epoch,
            timestamp: version,
            request_id: request.sequence,
            client_id: request.client,
        };
        let Some(state) = self.states.get(&key).map(|state| *state) else {
            return Ok(false);
        };
        if state.order != order {
            return Ok(false);
        }
        if state.valid {
            return Ok(false);
        }
        if self
            .pending_values
            .get(&(key, version))
            .is_some_and(|pending| *pending != value)
        {
            return Err(ChaaparError::ConsensusFailure(
                "hermes abort conflicts with the pending value".into(),
            ));
        }
        let previous_state = state;
        let previous_pending = self.pending_values.remove(&(key, version));
        if let Some((previous_order, previous_value)) =
            self.durable_values.get(&key).map(|entry| *entry.value())
        {
            self.states.insert(
                key,
                KeyState {
                    order: previous_order,
                    version: previous_order.timestamp,
                    valid: true,
                },
            );
            self.cache.put(key, previous_value);
        } else {
            self.states.remove(&key);
        }
        if let Err(error) = self.persist_snapshot(epoch) {
            self.states.insert(key, previous_state);
            if let Some(previous) = previous_pending {
                self.pending_values.insert((key, version), previous.1);
            }
            return Err(error);
        }
        self.previous_values.remove(&(key, version));
        if let Some((_, waiter)) = self.waiters.remove(&key) {
            waiter.notify_waiters();
        }
        Ok(true)
    }
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> Hermes<K, V, L, B> {
    pub async fn on_message(
        &self,
        message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        let token = self.service_token(self.manager().active_epoch())?;
        self.on_message_with_token(message, token).await
    }

    pub async fn on_message_with_token(
        &self,
        message: ConsensusMessage<K, V>,
        token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.revalidate(token)?;
        match message {
            ConsensusMessage::HermesInvalidate {
                key,
                version,
                value,
                from,
            } => {
                let _ = self.apply_invalidate(
                    token.epoch,
                    key,
                    version,
                    ClientRequestId {
                        client: from,
                        sequence: version,
                    },
                    value,
                )?;
                Ok(vec![ConsensusMessage::HermesInvalidateAck {
                    key,
                    version,
                    from: self.id,
                }])
            }
            ConsensusMessage::HermesInvalidateAck { key, version, from } => {
                let _ = (key, version, from);
                Ok(Vec::new())
            }
            ConsensusMessage::HermesFinalize {
                key,
                version,
                value,
                from,
            } => {
                let _ = self.apply_finalize(
                    token.epoch,
                    key,
                    version,
                    ClientRequestId {
                        client: from,
                        sequence: version,
                    },
                    value,
                )?;
                Ok(Vec::new())
            }
            ConsensusMessage::HermesInvalidateOrdered {
                key,
                epoch,
                timestamp,
                request_id,
                client_id,
                version,
                value,
                from: _,
            } => {
                if epoch != token.epoch {
                    return Err(ChaaparError::ConsensusFailure(
                        "hermes invalidation epoch is stale".into(),
                    ));
                }
                let request = ClientRequestId {
                    client: client_id,
                    sequence: request_id,
                };
                if version != timestamp {
                    return Err(ChaaparError::ConsensusFailure(
                        "hermes invalidation timestamp does not match its version".into(),
                    ));
                }
                if !self.apply_invalidate(epoch, key, timestamp, request, value)? {
                    return Ok(Vec::new());
                }
                Ok(vec![ConsensusMessage::HermesInvalidateAckOrdered {
                    key,
                    epoch,
                    timestamp,
                    request_id,
                    client_id,
                    version,
                    value,
                    from: self.id,
                }])
            }
            ConsensusMessage::HermesInvalidateAckOrdered {
                key,
                epoch,
                timestamp,
                version,
                request_id,
                client_id,
                value,
                from,
            } => {
                if epoch != token.epoch {
                    return Err(ChaaparError::ConsensusFailure(
                        "hermes acknowledgment epoch is stale".into(),
                    ));
                }
                if version != timestamp {
                    return Err(ChaaparError::ConsensusFailure(
                        "hermes acknowledgment timestamp does not match its version".into(),
                    ));
                }
                if let Some(waiter) = self.ack_waiters.get(&(key, version)) {
                    waiter.record(
                        from,
                        ClientRequestId {
                            client: client_id,
                            sequence: request_id,
                        },
                        InvalidationOrder {
                            epoch,
                            timestamp,
                            request_id,
                            client_id,
                        },
                        value,
                    );
                }
                Ok(Vec::new())
            }
            ConsensusMessage::HermesFinalizeOrdered {
                key,
                epoch,
                timestamp,
                request_id,
                client_id,
                version,
                value,
                from: _,
            } => {
                if epoch != token.epoch {
                    return Err(ChaaparError::ConsensusFailure(
                        "hermes finalization epoch is stale".into(),
                    ));
                }
                if version != timestamp {
                    return Err(ChaaparError::ConsensusFailure(
                        "hermes finalization timestamp does not match its version".into(),
                    ));
                }
                if !self.apply_finalize(
                    epoch,
                    key,
                    timestamp,
                    ClientRequestId {
                        client: client_id,
                        sequence: request_id,
                    },
                    value,
                )? {
                    return Ok(Vec::new());
                }
                Ok(vec![ConsensusMessage::HermesFinalizeAckOrdered {
                    key,
                    epoch,
                    timestamp,
                    request_id,
                    client_id,
                    version,
                    value,
                    from: self.id,
                }])
            }
            ConsensusMessage::HermesAbortOrdered {
                key,
                epoch,
                timestamp,
                request_id,
                client_id,
                version,
                value,
                ..
            } => {
                if epoch != token.epoch || version != timestamp {
                    return Err(ChaaparError::ConsensusFailure(
                        "hermes abort message is malformed".into(),
                    ));
                }
                let _ = self.apply_abort(
                    epoch,
                    key,
                    timestamp,
                    ClientRequestId {
                        client: client_id,
                        sequence: request_id,
                    },
                    value,
                )?;
                Ok(Vec::new())
            }
            ConsensusMessage::HermesFinalizeAckOrdered {
                key,
                epoch,
                timestamp,
                request_id,
                client_id,
                version,
                value,
                from,
            } => {
                if epoch != token.epoch || version != timestamp {
                    return Err(ChaaparError::ConsensusFailure(
                        "hermes finalization acknowledgment is malformed".into(),
                    ));
                }
                if let Some(waiter) = self.finalize_waiters.get(&(key, version)) {
                    waiter.record(
                        from,
                        ClientRequestId {
                            client: client_id,
                            sequence: request_id,
                        },
                        InvalidationOrder {
                            epoch,
                            timestamp,
                            request_id,
                            client_id,
                        },
                        value,
                    );
                }
                Ok(Vec::new())
            }
            ConsensusMessage::HermesStateTransferRequest { from } => {
                if from == self.id
                    || (!self.manager().members().is_empty()
                        && !self.manager().members().contains(&from))
                {
                    return Ok(Vec::new());
                }
                Ok(vec![ConsensusMessage::HermesStateTransfer {
                    entries: self.state_transfer_entries(token.epoch),
                    from: self.id,
                }])
            }
            ConsensusMessage::HermesStateTransfer { entries, from } => {
                if from == self.id
                    || (!self.manager().members().is_empty()
                        && !self.manager().members().contains(&from))
                {
                    return Ok(Vec::new());
                }
                self.install_state_transfer(token.epoch, from, entries)?;
                Ok(Vec::new())
            }
            _ => Ok(Vec::new()),
        }
    }

    pub async fn propose_put_ctx(
        &self,
        ctx: &ReplicationContext<K, V>,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<u64, ChaaparError> {
        let _guard = self.write_lock.lock().await;
        let request = ClientRequestId {
            client: ctx.node_id,
            sequence: self.next_timestamp.load(Ordering::Acquire),
        };
        let (order, _) = self
            .propose_put_with_request(ctx, request, key, value)
            .await?;
        Ok(order.timestamp)
    }

    pub async fn propose_get_ctx(
        &self,
        ctx: &ReplicationContext<K, V>,
        key: Key<K>,
    ) -> Result<(), ChaaparError> {
        let token = self.service_token(ctx.epoch)?;
        if self.manager().active_epoch() != ctx.epoch || *self.active_epoch.lock() != ctx.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "hermes: stale configuration epoch".into(),
            ));
        }
        while !self.key_valid(&key) {
            let notify = self.notify_for(&key);
            let manager = self.manager();
            let wait_for_fault = manager.wait_for_token_change(token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = notify.notified() => {}
                result = &mut wait_for_fault => {
                    let _ = result;
                    return Err(ChaaparError::ConsensusFailure("hermes: service unavailable".into()));
                }
            }
        }
        self.revalidate(token)
    }
}

#[async_trait]
impl<const K: usize, const V: usize, const L: usize, const B: usize> ReplicationEngine<K, V, L, B>
    for Hermes<K, V, L, B>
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
        let state_transfer = matches!(
            &message,
            ConsensusMessage::HermesStateTransferRequest { .. }
                | ConsensusMessage::HermesStateTransfer { .. }
        );
        if !manager.edge_allowed(source, self.id)
            && !(state_transfer && manager.edge_allowed(self.id, source))
        {
            return Err(ChaaparError::SenderRejected(format!(
                "Hermes sender {source} is not an active edge"
            )));
        }
        self.on_message_with_token(message, self.service_token(manager.active_epoch())?)
            .await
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
        let state_transfer = matches!(
            &message,
            ConsensusMessage::HermesStateTransferRequest { .. }
                | ConsensusMessage::HermesStateTransfer { .. }
        );
        if !manager.edge_allowed(source, self.id)
            && !(state_transfer && manager.edge_allowed(self.id, source))
        {
            return Err(ChaaparError::SenderRejected(format!(
                "Hermes sender {source} is not an active edge"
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
                "hermes recovery envelope has a stale epoch".into(),
            ));
        }
        if self.manager().is_serving() {
            if self.manager().active_epoch() != token.epoch {
                return Err(ChaaparError::ConsensusFailure(
                    "hermes recovery message has a stale epoch".into(),
                ));
            }
        } else {
            self.manager()
                .revalidate_recovery(token)
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
        }
        let message = Self::decode_recovery_message(token, message)?;
        match message {
            HermesRecoveryMessage::Query { from } => {
                if from != source || !self.recovery_member(source) {
                    return Ok(Vec::new());
                }
                Ok(vec![Self::encode_recovery_message(
                    token,
                    HermesRecoveryMessage::Snapshot {
                        from: self.id,
                        snapshot: self.snapshot(token.epoch),
                    },
                )?])
            }
            HermesRecoveryMessage::Snapshot { from, snapshot } => {
                if self.manager().is_serving()
                    || from != source
                    || !self.recovery_member(source)
                    || snapshot.active_epoch != token.epoch
                {
                    return Ok(Vec::new());
                }
                self.recovery_snapshots.lock().insert(source, snapshot);
                self.recovery_notify.notify_waiters();
                Ok(Vec::new())
            }
            HermesRecoveryMessage::Replay {
                from,
                records,
                digest,
            } => {
                if !self.manager().is_serving()
                    || from != source
                    || !self.recovery_member(source)
                    || Self::recovery_digest(&records)? != digest
                {
                    return Ok(Vec::new());
                }
                self.apply_recovery_records(token.epoch, &records)?;
                Ok(vec![Self::encode_recovery_message(
                    token,
                    HermesRecoveryMessage::ReplayAck {
                        from: self.id,
                        digest,
                    },
                )?])
            }
            HermesRecoveryMessage::ReplayAck { from, digest } => {
                if self.manager().is_serving()
                    || from != source
                    || !self.recovery_member(source)
                    || self.recovery_digest.lock().as_ref() != Some(&digest)
                {
                    return Ok(Vec::new());
                }
                self.recovery_acknowledgments.lock().insert(source, digest);
                self.recovery_notify.notify_waiters();
                Ok(Vec::new())
            }
        }
    }

    fn set_log_manager(&self, _log: Option<Arc<LogManager<K, V>>>) {}

    fn requires_background_loop(&self) -> bool {
        true
    }

    async fn on_message(
        &self,
        message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        Hermes::on_message(self, message).await
    }

    async fn on_message_with_token(
        &self,
        message: ConsensusMessage<K, V>,
        token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        Hermes::on_message_with_token(self, message, token).await
    }

    async fn handle_put(
        &self,
        ctx: &ReplicationContext<K, V>,
        _cache: &dyn CacheBackend<Key<K>, Value<V>>,
        _log: Option<&LogManager<K, V>>,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<(), ChaaparError> {
        self.propose_put_ctx(ctx, key, value).await.map(|_| ())
    }

    async fn handle_get(
        &self,
        ctx: &ReplicationContext<K, V>,
        _cache: &dyn CacheBackend<Key<K>, Value<V>>,
        key: Key<K>,
    ) -> Result<Option<Value<V>>, ChaaparError> {
        self.propose_get_ctx(ctx, key).await?;
        Ok(self.cache.get(&key))
    }
}

#[async_trait]
impl<const K: usize, const V: usize, const L: usize, const B: usize> ProtocolAdapter<K, V>
    for Hermes<K, V, L, B>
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
                "hermes request id conflicts with a committed operation".into(),
            ));
        }
        let (_order, replicas) = self
            .propose_put_with_request(ctx, request, key, value)
            .await
            .map_err(ProtocolError::from)?;
        let operation = self
            .requests
            .lock()
            .get(&request)
            .map(|(operation, _)| operation.clone())
            .ok_or_else(|| {
                ProtocolError::Message("hermes committed request was not retained".into())
            })?;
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
        self.propose_get_ctx(ctx, key)
            .await
            .map_err(ProtocolError::from)?;
        let state = self
            .requests
            .lock()
            .values()
            .filter(|(operation, _)| operation.key == key)
            .map(|(operation, _)| operation.identity.recovery.sequence)
            .max()
            .unwrap_or(0);
        Ok(ReadFence::at_least(CommitId::new(
            ctx.epoch,
            ctx.shard_for(&key),
            state,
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
        let previous = *self.active_epoch.lock();
        *self.active_epoch.lock() = new;
        if let Err(error) = self.persist_snapshot(new) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.active_epoch.lock() = previous;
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
        *self.active_epoch.lock() = old;
        if let Err(error) = self.persist_snapshot(old) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.active_epoch.lock() = previous;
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
        let mut state = self.snapshot(token.epoch);
        if !cut.frontiers.is_empty() {
            state.frontiers = cut.frontiers.clone();
        }
        let bytes = bincode::serialize(&state)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        Ok(ProtocolSnapshot {
            protocol: ProtocolKind::Hermes,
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
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        if snapshot.protocol != ProtocolKind::Hermes || snapshot.digest != checksum(&snapshot.bytes)
        {
            return Err(ProtocolError::Message(
                "invalid Hermes recovery snapshot".into(),
            ));
        }
        let state: PersistedHermesState<K, V> = bincode::deserialize(&snapshot.bytes)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        if state.active_epoch != token.epoch {
            return Err(ProtocolError::EpochTransition {
                old: state.active_epoch,
                new: token.epoch,
            });
        }
        let records = Self::recovery_records(&state).map_err(ProtocolError::from)?;
        self.next_timestamp
            .fetch_max(state.next_timestamp.max(1), Ordering::AcqRel);
        *self.active_epoch.lock() = state.active_epoch;
        for record in &records {
            self.apply_recovery_record(token.epoch, record)
                .map_err(ProtocolError::from)?;
        }
        for (request, operation, replicas) in state.requests {
            let replace = self
                .requests
                .lock()
                .get(&request)
                .is_none_or(|(current, _)| current.commit_id() < operation.commit_id());
            if replace {
                self.requests.lock().insert(request, (operation, replicas));
            }
        }
        let mut allocator = self.commit_indices.lock();
        for frontier in &state.frontiers {
            if frontier.epoch != token.epoch {
                return Err(ProtocolError::EpochTransition {
                    old: frontier.epoch,
                    new: token.epoch,
                });
            }
            allocator.register_stream(frontier.epoch, frontier.shard);
            if frontier.highest_observed() > 0 {
                allocator.observe(CommitId::new(
                    frontier.epoch,
                    frontier.shard,
                    frontier.highest_observed(),
                ));
            }
        }
        for target in state.commit_indices.targets(token.epoch) {
            allocator.register_stream(target.epoch, target.shard);
            if target.contiguous_index > 0 {
                allocator.observe(CommitId::new(
                    target.epoch,
                    target.shard,
                    target.contiguous_index,
                ));
            }
        }
        for (operation, _) in self.requests.lock().values() {
            allocator.observe(operation.commit_id());
        }
        drop(allocator);
        self.persist_snapshot(token.epoch)
            .map_err(ProtocolError::from)
    }

    async fn repair_state(
        &self,
        token: RecoveryToken,
        _session: &RecoverySession,
        _active_members: &std::collections::BTreeSet<NodeId>,
    ) -> Result<(), ProtocolError> {
        self.repair_inflight_operations(token.epoch)
    }

    async fn repair_state_with_context(
        &self,
        token: RecoveryToken,
        _session: &RecoverySession,
        active_members: &BTreeSet<NodeId>,
        context: &ReplicationContext<K, V>,
    ) -> Result<(), ProtocolError> {
        self.manager()
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        let mut members = active_members.clone();
        if members.is_empty() {
            members.extend(self.manager().active_members());
        }
        members.insert(self.id);
        *self.recovery_expected_members.lock() = members.clone();
        self.recovery_snapshots.lock().clear();
        self.recovery_acknowledgments.lock().clear();
        *self.recovery_digest.lock() = None;
        self.recovery_state_transfer_complete
            .store(false, Ordering::Release);
        self.recovery_snapshots
            .lock()
            .insert(self.id, self.snapshot(token.epoch));

        for peer in members.iter().copied().filter(|peer| *peer != self.id) {
            let grant = self
                .manager()
                .recovery_source_grant(peer)
                .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
            let message = Self::encode_recovery_message(
                token,
                HermesRecoveryMessage::Query { from: self.id },
            )
            .map_err(ProtocolError::from)?;
            context
                .transport
                .send(
                    peer,
                    Message::VersionedRecovery(RecoveryEnvelope {
                        target: self.id,
                        epoch: token.epoch,
                        token,
                        grant,
                        message,
                    }),
                )
                .await
                .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        }

        let deadline = tokio::time::sleep(HERMES_RECOVERY_TIMEOUT);
        tokio::pin!(deadline);
        while self
            .recovery_snapshots
            .lock()
            .keys()
            .copied()
            .collect::<BTreeSet<_>>()
            != members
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
                        "hermes recovery snapshot discovery timed out".into(),
                    ));
                }
                result = &mut wait_for_fault => {
                    return Err(ProtocolError::RecoveryPending(
                        result.err().map(|error| error.to_string()).unwrap_or_else(|| "hermes recovery service unavailable".into()),
                    ));
                }
            }
        }

        let snapshots = self.recovery_snapshots.lock().clone();
        let mut records = Vec::new();
        for member in &members {
            let snapshot = snapshots.get(member).ok_or_else(|| {
                ProtocolError::RecoveryPending("hermes recovery snapshot is incomplete".into())
            })?;
            if snapshot.active_epoch != token.epoch {
                return Err(ProtocolError::EpochTransition {
                    old: snapshot.active_epoch,
                    new: token.epoch,
                });
            }
            for record in Self::recovery_records(snapshot).map_err(ProtocolError::from)? {
                Self::merge_recovery_record(&mut records, record).map_err(ProtocolError::from)?;
            }
        }
        for record in &mut records {
            record.finalized = true;
        }
        records.sort_by_key(|record| (record.key, record.order));
        let digest = Self::recovery_digest(&records).map_err(ProtocolError::from)?;
        let mut invalidations = records.clone();
        for record in &mut invalidations {
            record.finalized = false;
        }
        self.apply_recovery_records(token.epoch, &invalidations)
            .map_err(ProtocolError::from)?;
        *self.recovery_digest.lock() = Some(digest);

        for peer in members.iter().copied().filter(|peer| *peer != self.id) {
            let grant = self
                .manager()
                .recovery_source_grant(peer)
                .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
            let message = Self::encode_recovery_message(
                token,
                HermesRecoveryMessage::Replay {
                    from: self.id,
                    records: records.clone(),
                    digest,
                },
            )
            .map_err(ProtocolError::from)?;
            context
                .transport
                .send(
                    peer,
                    Message::VersionedRecovery(RecoveryEnvelope {
                        target: self.id,
                        epoch: token.epoch,
                        token,
                        grant,
                        message,
                    }),
                )
                .await
                .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        }

        let peers: BTreeSet<_> = members
            .iter()
            .copied()
            .filter(|peer| *peer != self.id)
            .collect();
        let deadline = tokio::time::sleep(HERMES_RECOVERY_TIMEOUT);
        tokio::pin!(deadline);
        while self
            .recovery_acknowledgments
            .lock()
            .keys()
            .copied()
            .collect::<BTreeSet<_>>()
            != peers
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
                        "hermes recovery finalization acknowledgments timed out".into(),
                    ));
                }
                result = &mut wait_for_fault => {
                    return Err(ProtocolError::RecoveryPending(
                        result.err().map(|error| error.to_string()).unwrap_or_else(|| "hermes recovery service unavailable".into()),
                    ));
                }
            }
        }
        self.apply_recovery_records(token.epoch, &records)
            .map_err(ProtocolError::from)?;
        self.recovery_acknowledgments.lock().insert(self.id, digest);
        self.recovery_state_transfer_complete
            .store(true, Ordering::Release);
        self.recovery_notify.notify_waiters();
        self.persist_snapshot(token.epoch)
            .map_err(ProtocolError::from)
    }

    fn validate_state(
        &self,
        token: RecoveryToken,
        _target: &[RecoveryFrontier],
    ) -> Result<Vec<u8>, ProtocolError> {
        self.manager()
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        if self.recovery_expected_members.lock().is_empty() {
            let mut members = self.manager().active_members();
            if members.is_empty() {
                members.insert(self.id);
            }
            *self.recovery_expected_members.lock() = members;
        }
        ProtocolAdapter::validate_recovered_state(self, token.epoch)?;
        self.recovery_proof()?;
        let digest = (*self.recovery_digest.lock()).ok_or_else(|| {
            ProtocolError::RecoveryPending("hermes recovery has no validation digest".into())
        })?;
        let acknowledgments = self.recovery_acknowledgments.lock().clone();
        let certificate = HermesRecoveryCertificate {
            epoch: token.epoch,
            digest,
            acknowledgments,
        };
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
        let mut records =
            Self::recovery_records(&self.snapshot(epoch)).map_err(ProtocolError::from)?;
        for record in &mut records {
            record.finalized = true;
        }
        self.apply_recovery_records(epoch, &records)
            .map_err(ProtocolError::from)?;
        self.previous_states.clear();
        self.previous_values.clear();
        self.clear_transient();
        self.recovery_sources.lock().clear();
        self.recovery_received.lock().clear();
        self.recovery_state_transfer_complete
            .store(false, Ordering::Release);
        self.persist_snapshot(epoch).map_err(ProtocolError::from)
    }

    async fn recover(&self, ctx: &ReplicationContext<K, V>) -> Result<(), ProtocolError> {
        self.repair_inflight_operations(ctx.epoch)?;
        let token = self.service_token(ctx.epoch).map_err(ProtocolError::from)?;
        self.request_state_transfer(ctx, token).await?;
        ProtocolAdapter::validate_recovered_state(self, ctx.epoch)?;
        self.persist_snapshot(ctx.epoch)
            .map_err(ProtocolError::from)
    }

    fn validate_recovered_state(&self, epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        self.recovery_target(epoch)?;
        self.recovery_proof()?;
        if self.states.iter().any(|state| !state.value().valid) {
            return Err(ProtocolError::RecoveryPending(
                "hermes has an invalidated key without a finalization".into(),
            ));
        }
        let configured = self.commit_indices.lock().targets(epoch);
        if configured
            .iter()
            .any(|progress| progress.contiguous_index > 0)
            && !self
                .recovery_state_transfer_complete
                .load(Ordering::Acquire)
        {
            return Err(ProtocolError::RecoveryPending(
                "hermes state transfer is not complete".into(),
            ));
        }
        let available = self.recovery_targets(epoch)?;
        if configured.iter().any(|progress| {
            available
                .iter()
                .find(|candidate| candidate.epoch == epoch && candidate.shard == progress.shard)
                .is_none_or(|candidate| candidate.contiguous_index < progress.contiguous_index)
        }) {
            return Err(ProtocolError::RecoveryPending(
                "hermes durable per-shard stream is incomplete".into(),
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
            if !self
                .states
                .get(&operation.key)
                .is_some_and(|state| state.valid)
                || !self
                    .durable_values
                    .get(&operation.key)
                    .is_some_and(|entry| entry.value().1 == operation.value)
                || self.cache.get(&operation.key) != Some(operation.value)
            {
                return Err(ProtocolError::RecoveryPending(
                    "hermes committed operation lacks finalized cache evidence".into(),
                ));
            }
        }
        Ok(())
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
                "hermes recovery target is not finalized".into(),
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

/* hermes.rs ends here */
