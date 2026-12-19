/* multipaxos.rs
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
    versioned_recovery, ReplicationEngine,
};
use crate::fault_manager::FaultManager;
use crate::log_manager::LogManager;
use async_trait::async_trait;
use chaapar_core::checkpoint::checksum;
use chaapar_core::configuration::Configuration;
use chaapar_core::replication::{
    CommittedWrite, ConsensusMessage, MultiPaxosAcceptedEntry, MultiPaxosStateEntry,
    ProtocolAdapter, ProtocolError, ProtocolKind, ProtocolSnapshot, RecoveryMessage,
    ReplicationContext,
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

const MULTIPAXOS_RECOVERY_TIMEOUT: Duration = Duration::from_millis(100);

fn restore_map_entry<K: Ord, V>(map: &mut BTreeMap<K, V>, key: K, previous: Option<V>) {
    if let Some(previous) = previous {
        map.insert(key, previous);
    } else {
        map.remove(&key);
    }
}

#[derive(Debug, Clone, Copy)]
pub struct MultiPaxosConfig {
    pub node_id: NodeId,
    pub leader_id: NodeId,
    pub ballot: u64,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
struct Proposal<const K: usize, const V: usize> {
    slot: u64,
    ballot: u64,
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    key: Key<K>,
    #[serde(with = "chaapar_core::types::serde_byte_array")]
    value: Value<V>,
    request: Option<ClientRequestId>,
}

#[derive(Serialize, Deserialize)]
struct PersistedMultiPaxosState<const K: usize, const V: usize> {
    ballot: u64,
    promised_ballot: u64,
    next_slot: u64,
    active_epoch: ConfigurationEpoch,
    accepted: Vec<Proposal<K, V>>,
    committed: Vec<Proposal<K, V>>,
    requests: Vec<(ClientRequestId, CommittedOperation<K, V>, Vec<NodeId>)>,
    #[serde(default)]
    commit_indices: CommitIndexAllocator,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiPaxosRecoverySnapshot<const K: usize, const V: usize> {
    pub epoch: ConfigurationEpoch,
    pub promised_ballot: u64,
    pub coordinator_ballot: u64,
    pub next_slot: u64,
    pub accepted_slots: Vec<MultiPaxosAcceptedEntry<K, V>>,
    pub chosen_prefix: Vec<MultiPaxosStateEntry<K, V>>,
    pub holes: BTreeSet<u64>,
    pub frontiers: Vec<RecoveryFrontier>,
    pub requests: Vec<(ClientRequestId, CommittedOperation<K, V>, Vec<NodeId>)>,
    pub commit_indices: CommitIndexAllocator,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiPaxosRecoveryCertificate {
    pub quorum_ids: BTreeSet<NodeId>,
    pub prepare_quorum_ids: BTreeSet<NodeId>,
    pub accept_quorum_ids: BTreeSet<NodeId>,
    pub snapshot_digest: u32,
    pub chosen_prefix_digest: u32,
}

pub struct MultiPaxos<const K: usize, const V: usize, const L: usize, const B: usize> {
    cfg: MultiPaxosConfig,
    cache: CacheHandle<Key<K>, Value<V>>,
    next_slot: AtomicU64,
    current_ballot: AtomicU64,
    active_epoch: Mutex<ConfigurationEpoch>,
    fault_manager: Arc<FaultManager>,
    storage: Mutex<Option<PathBuf>>,

    leader_pending: DashMap<u64, Proposal<K, V>>,
    leader_acks: DashMap<u64, HashSet<NodeId>>,
    leader_expected: DashMap<u64, HashSet<NodeId>>,
    leader_notify: DashMap<u64, Arc<Notify>>,
    prepare_acks: DashMap<u64, HashSet<NodeId>>,
    prepare_expected: DashMap<u64, HashSet<NodeId>>,
    prepare_notify: DashMap<u64, Arc<Notify>>,
    prepared_ballot: Mutex<Option<(ConfigurationEpoch, u64)>>,
    recovery_accept_acks: DashMap<(u64, u64), HashSet<NodeId>>,
    recovery_accept_expected: DashMap<(u64, u64), HashSet<NodeId>>,
    recovery_accept_notify: DashMap<(u64, u64), Arc<Notify>>,
    recovery_prepare_quorum: Mutex<BTreeSet<NodeId>>,
    recovery_accept_quorum: Mutex<BTreeSet<NodeId>>,
    recovery_snapshot_digest: Mutex<Option<u32>>,
    recovery_snapshot_chosen_prefix_digest: Mutex<Option<u32>>,

    promised_ballot: Mutex<u64>,
    accepted: Mutex<BTreeMap<u64, Proposal<K, V>>>,
    committed: Mutex<BTreeMap<u64, Proposal<K, V>>>,
    requests: Mutex<HashMap<ClientRequestId, (CommittedOperation<K, V>, Vec<NodeId>)>>,
    commit_indices: Mutex<CommitIndexAllocator>,
    committed_read_fences: Mutex<HashMap<Key<K>, u64>>,
    committed_read_fence_lock: Mutex<()>,
    applied_slot: Mutex<u64>,
    pending_commits: Mutex<BTreeMap<u64, (Option<ClientRequestId>, Key<K>, Value<V>)>>,
    commit_acks: DashMap<u64, HashSet<NodeId>>,
    commit_expected: DashMap<u64, HashSet<NodeId>>,
    commit_notify: DashMap<u64, Arc<Notify>>,
    recovery_required: std::sync::atomic::AtomicBool,
    recovery_state_received: std::sync::atomic::AtomicBool,
    recovery_notify: Arc<Notify>,
    write_lock: AsyncMutex<()>,
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> MultiPaxos<K, V, L, B> {
    pub fn new(cfg: MultiPaxosConfig, cache: CacheHandle<Key<K>, Value<V>>) -> Arc<Self> {
        let node_id = cfg.node_id;
        Self::new_with_fault_manager(
            cfg,
            cache,
            Arc::new(FaultManager::new(node_id, ConfigurationEpoch::ZERO)),
        )
    }

    pub fn new_with_fault_manager(
        cfg: MultiPaxosConfig,
        cache: CacheHandle<Key<K>, Value<V>>,
        fault_manager: Arc<FaultManager>,
    ) -> Arc<Self> {
        let recovery_required = !fault_manager.is_serving();
        Arc::new(Self {
            cfg,
            cache,
            next_slot: AtomicU64::new(1),
            current_ballot: AtomicU64::new(cfg.ballot),
            active_epoch: Mutex::new(fault_manager.active_epoch()),
            fault_manager,
            storage: Mutex::new(None),
            leader_pending: DashMap::new(),
            leader_acks: DashMap::new(),
            leader_expected: DashMap::new(),
            leader_notify: DashMap::new(),
            prepare_acks: DashMap::new(),
            prepare_expected: DashMap::new(),
            prepare_notify: DashMap::new(),
            prepared_ballot: Mutex::new(None),
            recovery_accept_acks: DashMap::new(),
            recovery_accept_expected: DashMap::new(),
            recovery_accept_notify: DashMap::new(),
            recovery_prepare_quorum: Mutex::new(BTreeSet::new()),
            recovery_accept_quorum: Mutex::new(BTreeSet::new()),
            recovery_snapshot_digest: Mutex::new(None),
            recovery_snapshot_chosen_prefix_digest: Mutex::new(None),
            promised_ballot: Mutex::new(cfg.ballot),
            accepted: Mutex::new(BTreeMap::new()),
            committed: Mutex::new(BTreeMap::new()),
            requests: Mutex::new(HashMap::new()),
            commit_indices: Mutex::new(CommitIndexAllocator::default()),
            committed_read_fences: Mutex::new(HashMap::new()),
            committed_read_fence_lock: Mutex::new(()),
            applied_slot: Mutex::new(1),
            pending_commits: Mutex::new(BTreeMap::new()),
            commit_acks: DashMap::new(),
            commit_expected: DashMap::new(),
            commit_notify: DashMap::new(),
            recovery_required: std::sync::atomic::AtomicBool::new(recovery_required),
            recovery_state_received: std::sync::atomic::AtomicBool::new(false),
            recovery_notify: Arc::new(Notify::new()),
            write_lock: AsyncMutex::new(()),
        })
    }

    pub fn open(
        cfg: MultiPaxosConfig,
        cache: CacheHandle<Key<K>, Value<V>>,
        path: impl AsRef<Path>,
    ) -> Result<Arc<Self>, ChaaparError> {
        Self::new(cfg, cache).with_storage(path)
    }

    pub fn open_with_fault_manager(
        cfg: MultiPaxosConfig,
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

    fn ballot(&self) -> u64 {
        self.current_ballot.load(Ordering::Acquire)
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

    fn snapshot(&self, active_epoch: ConfigurationEpoch) -> PersistedMultiPaxosState<K, V> {
        PersistedMultiPaxosState {
            ballot: self.ballot(),
            promised_ballot: *self.promised_ballot.lock(),
            next_slot: self.next_slot.load(Ordering::Acquire),
            active_epoch,
            accepted: self.accepted.lock().values().copied().collect(),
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
        }
    }

    fn recovery_snapshot(
        &self,
        epoch: ConfigurationEpoch,
        cut: &RecoveryCut,
    ) -> Result<MultiPaxosRecoverySnapshot<K, V>, ProtocolError> {
        let accepted = self.accepted.lock().clone();
        let committed = self.committed.lock().clone();
        let requests = self.requests.lock().clone();
        let max_slot = accepted
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
            .max(committed.keys().next_back().copied().unwrap_or(0));

        let mut chosen_prefix = Vec::new();
        for slot in 1..=max_slot {
            let Some(proposal) = committed.get(&slot).copied() else {
                continue;
            };
            let committed_operation = proposal.request.and_then(|request| {
                requests
                    .get(&request)
                    .map(|(operation, _)| operation.clone())
            });
            if let Some(operation) = &committed_operation {
                if operation.identity.epoch != epoch
                    || operation.identity.request
                        != proposal.request.unwrap_or(operation.identity.request)
                    || operation.key != proposal.key
                    || operation.value != proposal.value
                {
                    return Err(ProtocolError::Message(
                        "multipaxos recovery snapshot contains an invalid operation".into(),
                    ));
                }
            }
            chosen_prefix.push(MultiPaxosStateEntry {
                slot,
                ballot: proposal.ballot,
                request: proposal.request,
                key: proposal.key,
                value: proposal.value,
                committed: committed_operation,
            });
        }
        if committed.keys().next_back().copied().unwrap_or(0) != chosen_prefix.len() as u64 {
            return Err(ProtocolError::RecoveryPending(
                "multipaxos recovery snapshot has a missing chosen slot".into(),
            ));
        }

        let accepted_slots = accepted
            .values()
            .copied()
            .map(|proposal| MultiPaxosAcceptedEntry {
                slot: proposal.slot,
                ballot: proposal.ballot,
                request: proposal.request,
                key: proposal.key,
                value: proposal.value,
            })
            .collect::<Vec<_>>();
        let holes = (1..=max_slot)
            .filter(|slot| !accepted.contains_key(slot) && !committed.contains_key(slot))
            .collect();
        if cut.frontiers.iter().any(|frontier| frontier.epoch != epoch) {
            return Err(ProtocolError::EpochTransition {
                old: epoch,
                new: cut
                    .frontiers
                    .iter()
                    .find(|frontier| frontier.epoch != epoch)
                    .map(|frontier| frontier.epoch)
                    .unwrap_or(epoch),
            });
        }

        Ok(MultiPaxosRecoverySnapshot {
            epoch,
            promised_ballot: *self.promised_ballot.lock(),
            coordinator_ballot: self.ballot(),
            next_slot: self
                .next_slot
                .load(Ordering::Acquire)
                .max(max_slot.saturating_add(1)),
            accepted_slots,
            chosen_prefix,
            holes,
            frontiers: cut.frontiers.clone(),
            requests: requests
                .into_iter()
                .map(|(request, (operation, replicas))| (request, operation, replicas))
                .collect(),
            commit_indices: self.commit_indices.lock().clone(),
        })
    }

    fn validate_recovery_snapshot(
        snapshot: &MultiPaxosRecoverySnapshot<K, V>,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if snapshot.epoch != epoch
            || snapshot.next_slot == 0
            || snapshot.promised_ballot < snapshot.coordinator_ballot
        {
            return Err(ProtocolError::Message(
                "invalid Multi-Paxos recovery snapshot metadata".into(),
            ));
        }
        let mut accepted = BTreeMap::new();
        for entry in &snapshot.accepted_slots {
            if entry.slot == 0
                || entry.ballot > snapshot.coordinator_ballot
                || accepted.insert(entry.slot, entry).is_some()
            {
                return Err(ProtocolError::Message(
                    "invalid Multi-Paxos accepted slot".into(),
                ));
            }
        }
        let mut chosen = BTreeMap::new();
        for entry in &snapshot.chosen_prefix {
            if entry.slot != chosen.len() as u64 + 1
                || entry.ballot > snapshot.coordinator_ballot
                || chosen.insert(entry.slot, entry).is_some()
                || accepted.get(&entry.slot).is_none_or(|accepted| {
                    accepted.ballot != entry.ballot
                        || accepted.request != entry.request
                        || accepted.key != entry.key
                        || accepted.value != entry.value
                })
            {
                return Err(ProtocolError::RecoveryPending(
                    "multipaxos recovery snapshot has an invalid chosen prefix".into(),
                ));
            }
            if let Some(operation) = &entry.committed {
                if operation.identity.epoch != epoch
                    || operation.identity.request
                        != entry.request.unwrap_or(operation.identity.request)
                    || operation.key != entry.key
                    || operation.value != entry.value
                {
                    return Err(ProtocolError::Message(
                        "multipaxos chosen operation does not match its slot".into(),
                    ));
                }
            }
        }
        let max_slot = accepted
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
            .max(chosen.keys().next_back().copied().unwrap_or(0));
        let holes: BTreeSet<_> = (1..=max_slot)
            .filter(|slot| !accepted.contains_key(slot) && !chosen.contains_key(slot))
            .collect();
        if holes != snapshot.holes || snapshot.next_slot <= max_slot {
            return Err(ProtocolError::RecoveryPending(
                "multipaxos recovery snapshot has unresolved slot metadata".into(),
            ));
        }
        if snapshot
            .frontiers
            .iter()
            .any(|frontier| frontier.epoch != epoch)
        {
            return Err(ProtocolError::EpochTransition {
                old: epoch,
                new: snapshot
                    .frontiers
                    .iter()
                    .find(|frontier| frontier.epoch != epoch)
                    .map(|frontier| frontier.epoch)
                    .unwrap_or(epoch),
            });
        }
        for (request, operation, _) in &snapshot.requests {
            if *request != operation.identity.request || operation.identity.epoch != epoch {
                return Err(ProtocolError::Message(
                    "multipaxos recovery request identity is invalid".into(),
                ));
            }
        }
        Ok(())
    }

    fn chosen_prefix_digest(snapshot: &MultiPaxosRecoverySnapshot<K, V>) -> u32 {
        bincode::serialize(&snapshot.chosen_prefix)
            .map(|bytes| checksum(&bytes))
            .unwrap_or_default()
    }

    fn persist_snapshot(&self, active_epoch: ConfigurationEpoch) -> Result<(), ChaaparError> {
        let storage = self.storage.lock();
        let Some(path) = storage.as_deref() else {
            return Ok(());
        };
        persist_serialized(Some(path), &self.snapshot(active_epoch))
            .map_err(|(outcome, message)| self.persistence_error(outcome, message))
    }

    fn restore_state(&self) -> Result<(), ChaaparError> {
        let Some(path) = self.storage.lock().clone() else {
            return Ok(());
        };
        let Some(state) =
            load_serialized::<PersistedMultiPaxosState<K, V>>(&path).map_err(|message| {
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
                "multipaxos persisted epoch is not active".into(),
            ));
        }
        self.manager()
            .require_recovery()
            .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
        self.recovery_required.store(true, Ordering::Release);
        self.current_ballot
            .store(state.ballot.max(self.cfg.ballot), Ordering::Release);
        *self.promised_ballot.lock() = state.promised_ballot.max(self.cfg.ballot);
        self.next_slot
            .store(state.next_slot.max(1), Ordering::Release);
        *self.active_epoch.lock() = state.active_epoch;
        *self.accepted.lock() = state
            .accepted
            .into_iter()
            .map(|proposal| (proposal.slot, proposal))
            .collect();
        *self.committed.lock() = state
            .committed
            .into_iter()
            .map(|proposal| (proposal.slot, proposal))
            .collect();
        {
            let _fence_guard = self.committed_read_fence_lock.lock();
            *self.requests.lock() = state
                .requests
                .into_iter()
                .map(|(request, operation, replicas)| (request, (operation, replicas)))
                .collect();
            self.rebuild_committed_read_fences();
        }
        *self.commit_indices.lock() = state.commit_indices;
        *self.applied_slot.lock() = 1;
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
        self.apply_committed();
        Ok(())
    }

    fn apply_committed(&self) {
        let mut slot = self.applied_slot.lock();
        loop {
            let proposal = self.committed.lock().get(&*slot).copied();
            let Some(proposal) = proposal else {
                break;
            };
            if proposal.request.is_some() {
                self.cache.put(proposal.key, proposal.value);
            }
            let Some(next_slot) = slot.checked_add(1) else {
                break;
            };
            *slot = next_slot;
        }
    }

    fn rebuild_committed_read_fences(&self) {
        let fences: HashMap<Key<K>, u64> =
            self.requests
                .lock()
                .values()
                .fold(HashMap::new(), |mut fences, (operation, _)| {
                    let sequence = operation.identity.recovery.sequence;
                    fences
                        .entry(operation.key)
                        .and_modify(|current| *current = (*current).max(sequence))
                        .or_insert(sequence);
                    fences
                });
        *self.committed_read_fences.lock() = fences;
    }

    fn advance_committed_read_fence(&self, key: Key<K>, sequence: u64) {
        self.committed_read_fences
            .lock()
            .entry(key)
            .and_modify(|current| *current = (*current).max(sequence))
            .or_insert(sequence);
    }

    fn reset_applied_cursor(&self) {
        *self.applied_slot.lock() = 1;
    }

    fn committed_index_for_key(&self, key: &Key<K>) -> u64 {
        let _fence_guard = self.committed_read_fence_lock.lock();
        self.committed_read_fences
            .lock()
            .get(key)
            .copied()
            .unwrap_or(0)
    }

    fn allocate_commit_id(&self, epoch: ConfigurationEpoch, shard: u32) -> CommitId {
        self.commit_indices.lock().allocate(epoch, shard)
    }

    fn clear_waiter(&self, slot: u64) {
        self.leader_pending.remove(&slot);
        self.leader_acks.remove(&slot);
        self.leader_expected.remove(&slot);
        self.leader_notify.remove(&slot);
    }

    fn buffer_commit(
        &self,
        slot: u64,
        request: Option<ClientRequestId>,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<(), ChaaparError> {
        let mut pending = self.pending_commits.lock();
        if let Some(existing) = pending.get(&slot) {
            let request_conflicts = existing
                .0
                .zip(request)
                .is_some_and(|(left, right)| left != right);
            if request_conflicts || existing.1 != key || existing.2 != value {
                return Err(ChaaparError::ConsensusFailure(
                    "multipaxos: conflicting buffered commit".into(),
                ));
            }
            return Ok(());
        }
        pending.insert(slot, (request, key, value));
        Ok(())
    }

    fn commit_predecessors_complete(&self, slot: u64) -> bool {
        (1..slot).all(|prefix| self.committed.lock().contains_key(&prefix))
    }

    fn drain_pending_commits(
        &self,
        epoch: ConfigurationEpoch,
    ) -> Result<Vec<(u64, Option<ClientRequestId>)>, ChaaparError> {
        let slots: Vec<_> = self.pending_commits.lock().keys().copied().collect();
        let mut drained = Vec::new();
        for slot in slots {
            if !self.accepted.lock().contains_key(&slot) || !self.commit_predecessors_complete(slot)
            {
                break;
            }
            let Some((request, key, value)) = self.pending_commits.lock().remove(&slot) else {
                continue;
            };
            let accepted_request = self
                .accepted
                .lock()
                .get(&slot)
                .and_then(|proposal| proposal.request);
            if request.is_some_and(|request| Some(request) != accepted_request) {
                self.pending_commits
                    .lock()
                    .insert(slot, (request, key, value));
                return Err(ChaaparError::ConsensusFailure(
                    "multipaxos: buffered commit conflicts with accepted proposal".into(),
                ));
            }
            if let Err(error) =
                self.apply_follower_commit(slot, accepted_request, key, value, epoch)
            {
                self.pending_commits
                    .lock()
                    .insert(slot, (request, key, value));
                return Err(error);
            }
            drained.push((slot, accepted_request));
        }
        Ok(drained)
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
            })
            .collect();
        followers.sort_unstable();
        followers.dedup();
        followers
    }

    fn recovery_entries(&self) -> Vec<MultiPaxosStateEntry<K, V>> {
        let accepted = self.accepted.lock().clone();
        let committed = self.committed.lock().clone();
        let requests = self.requests.lock();
        let mut entries: BTreeMap<u64, MultiPaxosStateEntry<K, V>> = accepted
            .into_values()
            .map(|proposal| {
                let committed = proposal.request.and_then(|request| {
                    requests
                        .get(&request)
                        .map(|(operation, _)| operation.clone())
                });
                (
                    proposal.slot,
                    MultiPaxosStateEntry {
                        slot: proposal.slot,
                        ballot: proposal.ballot,
                        request: proposal.request,
                        key: proposal.key,
                        value: proposal.value,
                        committed,
                    },
                )
            })
            .collect();
        for proposal in committed.into_values() {
            if entries.contains_key(&proposal.slot) {
                continue;
            }
            let committed = proposal.request.and_then(|request| {
                requests
                    .get(&request)
                    .map(|(operation, _)| operation.clone())
            });
            entries.insert(
                proposal.slot,
                MultiPaxosStateEntry {
                    slot: proposal.slot,
                    ballot: proposal.ballot,
                    request: proposal.request,
                    key: proposal.key,
                    value: proposal.value,
                    committed,
                },
            );
        }
        entries.into_values().collect()
    }

    fn install_recovery_state(
        &self,
        epoch: ConfigurationEpoch,
        from: NodeId,
        entries: Vec<MultiPaxosStateEntry<K, V>>,
    ) -> Result<(), ChaaparError> {
        let _fence_guard = self.committed_read_fence_lock.lock();
        let previous_accepted = self.accepted.lock().clone();
        let previous_committed = self.committed.lock().clone();
        let previous_requests = self.requests.lock().clone();
        let previous_indices = self.commit_indices.lock().clone();
        let previous_next_slot = self.next_slot.load(Ordering::Acquire);
        let previous_ballot = self.current_ballot.load(Ordering::Acquire);
        let previous_promised = *self.promised_ballot.lock();

        for entry in entries {
            if let Some(operation) = &entry.committed {
                if operation.identity.epoch != epoch
                    || entry.request != Some(operation.identity.request)
                    || operation.key != entry.key
                    || operation.value != entry.value
                {
                    return Err(ChaaparError::ConsensusFailure(
                        "multipaxos recovery state contains an invalid committed operation".into(),
                    ));
                }
            }
            let proposal = Proposal {
                slot: entry.slot,
                ballot: entry.ballot,
                request: entry.request,
                key: entry.key,
                value: entry.value,
            };
            if self
                .accepted
                .lock()
                .get(&entry.slot)
                .is_some_and(|current| {
                    current.ballot == entry.ballot
                        && (current.request != proposal.request
                            || current.key != proposal.key
                            || current.value != proposal.value)
                })
            {
                return Err(ChaaparError::ConsensusFailure(
                    "multipaxos recovery state conflicts with an accepted slot".into(),
                ));
            }
            self.accepted.lock().insert(entry.slot, proposal);
            if let Some(operation) = entry.committed {
                if self
                    .committed
                    .lock()
                    .get(&entry.slot)
                    .is_some_and(|current| {
                        current.key != entry.key
                            || current.value != entry.value
                            || current.request != entry.request
                    })
                {
                    return Err(ChaaparError::ConsensusFailure(
                        "multipaxos recovery state conflicts with a committed slot".into(),
                    ));
                }
                self.committed.lock().insert(entry.slot, proposal);
                let mut replicas = vec![self.cfg.node_id, from];
                replicas.sort_unstable();
                replicas.dedup();
                self.requests
                    .lock()
                    .insert(operation.identity.request, (operation.clone(), replicas));
                self.commit_indices.lock().observe(operation.commit_id());
            }
            self.next_slot
                .fetch_max(entry.slot.saturating_add(1), Ordering::AcqRel);
            self.current_ballot
                .fetch_max(entry.ballot, Ordering::AcqRel);
            self.promised_ballot.lock().clone_from(&entry.ballot);
        }
        if let Err(error) = self.persist_snapshot(epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                *self.accepted.lock() = previous_accepted;
                *self.committed.lock() = previous_committed;
                *self.requests.lock() = previous_requests;
                *self.commit_indices.lock() = previous_indices;
                self.rebuild_committed_read_fences();
                self.reset_applied_cursor();
                self.next_slot.store(previous_next_slot, Ordering::Release);
                self.current_ballot
                    .store(previous_ballot, Ordering::Release);
                *self.promised_ballot.lock() = previous_promised;
            }
            return Err(error);
        }
        self.rebuild_committed_read_fences();
        self.reset_applied_cursor();
        self.apply_committed();
        self.recovery_state_received.store(true, Ordering::Release);
        self.recovery_notify.notify_waiters();
        Ok(())
    }

    async fn ensure_prepared(
        &self,
        ctx: &ReplicationContext<K, V>,
        token: ServiceToken,
        followers: &[NodeId],
    ) -> Result<(), ChaaparError> {
        let ballot = self.ballot();
        if *self.prepared_ballot.lock() == Some((ctx.epoch, ballot)) {
            return Ok(());
        }
        self.prepare_acks
            .insert(ballot, HashSet::from([self.cfg.node_id]));
        self.prepare_expected
            .insert(ballot, followers.iter().copied().collect());
        let notify = Arc::new(Notify::new());
        self.prepare_notify.insert(ballot, notify.clone());
        for follower in followers.iter().copied() {
            if let Err(error) = self.revalidate(token) {
                self.prepare_acks.remove(&ballot);
                self.prepare_expected.remove(&ballot);
                self.prepare_notify.remove(&ballot);
                return Err(error);
            }
            if let Err(error) = ctx
                .transport
                .send(
                    follower,
                    versioned_consensus(
                        ctx.epoch,
                        ConsensusMessage::MultiPaxosPrepare {
                            ballot,
                            from: self.cfg.node_id,
                        },
                    ),
                )
                .await
            {
                self.manager().suspect(
                    follower,
                    chaapar_core::FaultObservation::transport_failure(error.to_string()),
                );
                self.prepare_acks.remove(&ballot);
                self.prepare_expected.remove(&ballot);
                self.prepare_notify.remove(&ballot);
                return Err(ChaaparError::Network(error.to_string()));
            }
        }
        let quorum = Self::quorum_size(followers.len());
        loop {
            if let Err(error) = self.revalidate(token) {
                self.prepare_acks.remove(&ballot);
                self.prepare_notify.remove(&ballot);
                return Err(error);
            }
            let count = self
                .prepare_acks
                .get(&ballot)
                .map(|acks| acks.value().len())
                .unwrap_or(0);
            if count >= quorum {
                break;
            }
            let manager = self.manager();
            let wait_for_fault = manager.wait_for_token_change(token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = notify.notified() => {}
                result = &mut wait_for_fault => {
                    self.prepare_acks.remove(&ballot);
                    self.prepare_expected.remove(&ballot);
                    self.prepare_notify.remove(&ballot);
                    return Err(ChaaparError::ConsensusFailure(
                        result.err().map(|error| error.to_string()).unwrap_or_else(|| "multipaxos: service unavailable".into())
                    ));
                }
            }
        }
        self.prepare_acks.remove(&ballot);
        self.prepare_expected.remove(&ballot);
        self.prepare_notify.remove(&ballot);
        let max_slot = self
            .accepted
            .lock()
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
            .max(
                self.committed
                    .lock()
                    .keys()
                    .next_back()
                    .copied()
                    .unwrap_or(0),
            );
        self.next_slot
            .fetch_max(max_slot.saturating_add(1), Ordering::AcqRel);
        for slot in 1..=max_slot {
            if self.committed.lock().contains_key(&slot) {
                continue;
            }
            let proposal = self
                .accepted
                .lock()
                .get(&slot)
                .copied()
                .unwrap_or(Proposal {
                    slot,
                    ballot,
                    key: [0; K],
                    value: [0; V],
                    request: None,
                });
            let mut proposal = proposal;
            proposal.ballot = ballot;
            if let Err(error) = self
                .replicate_proposal(ctx, token, followers, proposal)
                .await
            {
                *self.prepared_ballot.lock() = None;
                return Err(error);
            }
        }
        *self.prepared_ballot.lock() = Some((ctx.epoch, ballot));
        Ok(())
    }

    async fn ensure_prepared_recovery(
        &self,
        ctx: &ReplicationContext<K, V>,
        token: RecoveryToken,
        followers: &[NodeId],
    ) -> Result<(), ChaaparError> {
        let ballot = self.ballot();
        if *self.prepared_ballot.lock() == Some((ctx.epoch, ballot)) {
            return Ok(());
        }
        self.recovery_accept_acks.clear();
        self.recovery_accept_expected.clear();
        self.recovery_accept_notify.clear();
        self.recovery_prepare_quorum.lock().clear();
        self.recovery_accept_quorum.lock().clear();
        self.prepare_acks
            .insert(ballot, HashSet::from([self.cfg.node_id]));
        self.prepare_expected
            .insert(ballot, followers.iter().copied().collect());
        let notify = Arc::new(Notify::new());
        self.prepare_notify.insert(ballot, notify.clone());
        for follower in followers.iter().copied() {
            if let Err(error) = self.manager().revalidate_recovery(token) {
                self.prepare_acks.remove(&ballot);
                self.prepare_expected.remove(&ballot);
                self.prepare_notify.remove(&ballot);
                return Err(ChaaparError::ConsensusFailure(error.to_string()));
            }
            let grant = self
                .manager()
                .recovery_source_grant(follower)
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
            if let Err(error) = ctx
                .transport
                .send(
                    follower,
                    versioned_recovery(
                        ctx.epoch,
                        token,
                        ctx.node_id,
                        grant,
                        ConsensusMessage::MultiPaxosPrepare {
                            ballot,
                            from: self.cfg.node_id,
                        },
                    ),
                )
                .await
            {
                self.manager().suspect(
                    follower,
                    chaapar_core::FaultObservation::transport_failure(error.to_string()),
                );
                self.prepare_acks.remove(&ballot);
                self.prepare_expected.remove(&ballot);
                self.prepare_notify.remove(&ballot);
                return Err(ChaaparError::Network(error.to_string()));
            }
        }
        let quorum = Self::quorum_size(followers.len());
        let deadline = tokio::time::sleep(MULTIPAXOS_RECOVERY_TIMEOUT);
        tokio::pin!(deadline);
        loop {
            if let Err(error) = self.manager().revalidate_recovery(token) {
                self.prepare_acks.remove(&ballot);
                self.prepare_expected.remove(&ballot);
                self.prepare_notify.remove(&ballot);
                return Err(ChaaparError::ConsensusFailure(error.to_string()));
            }
            let count = self
                .prepare_acks
                .get(&ballot)
                .map(|acks| acks.value().len())
                .unwrap_or(0);
            if count >= quorum {
                break;
            }
            let manager = self.manager();
            let wait_for_fault = manager.wait_for_recovery_token_change(token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = notify.notified() => {}
                result = &mut wait_for_fault => {
                    self.prepare_acks.remove(&ballot);
                    self.prepare_expected.remove(&ballot);
                    self.prepare_notify.remove(&ballot);
                    return Err(ChaaparError::ConsensusFailure(
                        result
                            .err()
                            .map(|error| error.to_string())
                            .unwrap_or_else(|| "multipaxos: recovery unavailable".into()),
                    ));
                }
                _ = &mut deadline => {
                    self.prepare_acks.remove(&ballot);
                    self.prepare_expected.remove(&ballot);
                    self.prepare_notify.remove(&ballot);
                    return Err(ChaaparError::ConsensusFailure(
                        "multipaxos: recovery prepare quorum timed out".into(),
                    ));
                }
            }
        }
        let prepare_quorum = self
            .prepare_acks
            .get(&ballot)
            .map(|acks| acks.value().clone())
            .unwrap_or_default();
        *self.recovery_prepare_quorum.lock() = prepare_quorum.into_iter().collect();
        self.prepare_acks.remove(&ballot);
        self.prepare_expected.remove(&ballot);
        self.prepare_notify.remove(&ballot);
        let previous_ballot = self.ballot();
        let previous_promised = *self.promised_ballot.lock();
        let repair_ballot = self
            .accepted
            .lock()
            .values()
            .map(|proposal| proposal.ballot)
            .max()
            .unwrap_or(ballot)
            .max(ballot);
        self.current_ballot
            .fetch_max(repair_ballot, Ordering::AcqRel);
        let current_ballot = self.ballot();
        let promised_ballot = (*self.promised_ballot.lock()).max(current_ballot);
        *self.promised_ballot.lock() = promised_ballot;
        if current_ballot != previous_ballot || promised_ballot != previous_promised {
            if let Err(error) = self.persist_snapshot(ctx.epoch) {
                if matches!(
                    error,
                    ChaaparError::PersistenceOutcome {
                        outcome: PersistenceOutcome::NotWritten,
                        ..
                    }
                ) {
                    self.current_ballot
                        .store(previous_ballot, Ordering::Release);
                    *self.promised_ballot.lock() = previous_promised;
                }
                return Err(error);
            }
        }
        let max_slot = self
            .accepted
            .lock()
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
            .max(
                self.committed
                    .lock()
                    .keys()
                    .next_back()
                    .copied()
                    .unwrap_or(0),
            );
        if max_slot == 0 {
            *self.recovery_accept_quorum.lock() = self.recovery_prepare_quorum.lock().clone();
            *self.prepared_ballot.lock() = Some((ctx.epoch, current_ballot));
            return Ok(());
        }
        for slot in 1..=max_slot {
            if self.committed.lock().contains_key(&slot)
                && !self.accepted.lock().contains_key(&slot)
            {
                return Err(ChaaparError::ConsensusFailure(
                    "multipaxos: committed slot has no accepted value".into(),
                ));
            }
            let proposal = self
                .accepted
                .lock()
                .get(&slot)
                .copied()
                .unwrap_or(Proposal {
                    slot,
                    ballot: current_ballot,
                    key: [0; K],
                    value: [0; V],
                    request: None,
                });
            let proposal = Proposal {
                ballot: current_ballot,
                ..proposal
            };
            self.repair_recovery_proposal(ctx, token, followers, proposal)
                .await?;
        }
        *self.prepared_ballot.lock() = Some((ctx.epoch, current_ballot));
        Ok(())
    }

    async fn repair_recovery_proposal(
        &self,
        ctx: &ReplicationContext<K, V>,
        token: RecoveryToken,
        followers: &[NodeId],
        proposal: Proposal<K, V>,
    ) -> Result<(), ChaaparError> {
        let key = (proposal.ballot, proposal.slot);
        let notify = Arc::new(Notify::new());
        self.recovery_accept_acks
            .insert(key, HashSet::from([self.cfg.node_id]));
        self.recovery_accept_expected
            .insert(key, followers.iter().copied().collect());
        self.recovery_accept_notify.insert(key, notify.clone());

        let previous_accepted = self.accepted.lock().insert(proposal.slot, proposal);
        if let Err(error) = self.persist_snapshot(ctx.epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                restore_map_entry(&mut self.accepted.lock(), proposal.slot, previous_accepted);
            }
            self.recovery_accept_acks.remove(&key);
            self.recovery_accept_expected.remove(&key);
            self.recovery_accept_notify.remove(&key);
            return Err(error);
        }

        for follower in followers.iter().copied() {
            self.manager()
                .revalidate_recovery(token)
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
            let grant = self
                .manager()
                .recovery_source_grant(follower)
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
            if let Err(error) = ctx
                .transport
                .send(
                    follower,
                    versioned_recovery(
                        ctx.epoch,
                        token,
                        ctx.node_id,
                        grant,
                        ConsensusMessage::MultiPaxosAcceptOrdered {
                            ballot: proposal.ballot,
                            slot: proposal.slot,
                            request: proposal.request,
                            key: proposal.key,
                            value: proposal.value,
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
                self.recovery_accept_acks.remove(&key);
                self.recovery_accept_expected.remove(&key);
                self.recovery_accept_notify.remove(&key);
                return Err(ChaaparError::Network(error.to_string()));
            }
        }

        let quorum = Self::quorum_size(followers.len());
        let deadline = tokio::time::sleep(MULTIPAXOS_RECOVERY_TIMEOUT);
        tokio::pin!(deadline);
        loop {
            self.manager()
                .revalidate_recovery(token)
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
            let count = self
                .recovery_accept_acks
                .get(&key)
                .map(|acks| acks.value().len())
                .unwrap_or(0);
            if count >= quorum {
                break;
            }
            let manager = self.manager();
            let wait_for_fault = manager.wait_for_recovery_token_change(token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = notify.notified() => {}
                result = &mut wait_for_fault => {
                    self.recovery_accept_acks.remove(&key);
                    self.recovery_accept_expected.remove(&key);
                    self.recovery_accept_notify.remove(&key);
                    return Err(ChaaparError::ConsensusFailure(
                        result.err().map(|error| error.to_string()).unwrap_or_else(|| "multipaxos: recovery unavailable".into()),
                    ));
                }
                _ = &mut deadline => {
                    self.recovery_accept_acks.remove(&key);
                    self.recovery_accept_expected.remove(&key);
                    self.recovery_accept_notify.remove(&key);
                    return Err(ChaaparError::ConsensusFailure(
                        "multipaxos: recovery accept quorum timed out".into(),
                    ));
                }
            }
        }
        let accepted_quorum = self
            .recovery_accept_acks
            .get(&key)
            .map(|acks| acks.value().clone())
            .unwrap_or_default();
        self.recovery_accept_quorum.lock().extend(accepted_quorum);
        self.recovery_accept_acks.remove(&key);
        self.recovery_accept_expected.remove(&key);
        self.recovery_accept_notify.remove(&key);

        let previous_committed = self.committed.lock().insert(proposal.slot, proposal);
        let previous_request = proposal.request.and_then(|request| {
            self.requests
                .lock()
                .get(&request)
                .cloned()
                .map(|entry| (request, entry))
        });
        if let Some(request) = proposal.request {
            let existing_request = self.requests.lock().get(&request).cloned();
            if let Some((operation, replicas)) = existing_request {
                let mut operation = operation;
                operation.protocol_position = ProtocolPosition::MultiPaxos {
                    ballot: proposal.ballot,
                    slot: proposal.slot,
                };
                self.requests.lock().insert(request, (operation, replicas));
            }
        }
        if let Err(error) = self.persist_snapshot(ctx.epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                restore_map_entry(
                    &mut self.committed.lock(),
                    proposal.slot,
                    previous_committed,
                );
                self.reset_applied_cursor();
                if let Some((request, entry)) = previous_request {
                    self.requests.lock().insert(request, entry);
                }
            }
            return Err(error);
        }
        self.apply_committed();
        Ok(())
    }

    async fn replicate_proposal(
        &self,
        ctx: &ReplicationContext<K, V>,
        token: ServiceToken,
        followers: &[NodeId],
        proposal: Proposal<K, V>,
    ) -> Result<Vec<NodeId>, ChaaparError> {
        let slot = proposal.slot;
        self.leader_pending.insert(slot, proposal);
        self.leader_expected
            .insert(slot, followers.iter().copied().collect());
        self.leader_acks
            .insert(slot, HashSet::from([self.cfg.node_id]));
        let notify = Arc::new(Notify::new());
        self.leader_notify.insert(slot, notify.clone());

        let previous = self.accepted.lock().insert(slot, proposal);
        if let Err(error) = self.persist_snapshot(ctx.epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                restore_map_entry(&mut self.accepted.lock(), slot, previous);
            }
            self.clear_waiter(slot);
            return Err(error);
        }

        for follower in followers.iter().copied() {
            if let Err(error) = self.revalidate(token) {
                self.clear_waiter(slot);
                return Err(error);
            }
            if let Err(error) = ctx
                .transport
                .send(
                    follower,
                    versioned_consensus(
                        ctx.epoch,
                        ConsensusMessage::MultiPaxosAcceptOrdered {
                            ballot: proposal.ballot,
                            slot,
                            request: proposal.request,
                            key: proposal.key,
                            value: proposal.value,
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
                self.clear_waiter(slot);
                return Err(ChaaparError::Network(error.to_string()));
            }
        }

        let quorum = Self::quorum_size(followers.len());
        loop {
            if let Err(error) = self.revalidate(token) {
                self.clear_waiter(slot);
                return Err(error);
            }
            let count = self
                .leader_acks
                .get(&slot)
                .map(|acks| acks.value().len())
                .unwrap_or(0);
            if count >= quorum {
                break;
            }
            let manager = self.manager();
            let wait_for_fault = manager.wait_for_token_change(token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = notify.notified() => {}
                result = &mut wait_for_fault => {
                    self.clear_waiter(slot);
                    return Err(ChaaparError::ConsensusFailure(
                        result.err().map(|error| error.to_string()).unwrap_or_else(|| "multipaxos: service unavailable".into())
                    ));
                }
            }
        }

        let previous_committed = self.committed.lock().insert(slot, proposal);
        if let Err(error) = self.persist_snapshot(ctx.epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                restore_map_entry(&mut self.committed.lock(), slot, previous_committed);
                self.reset_applied_cursor();
            }
            self.clear_waiter(slot);
            return Err(error);
        }
        self.apply_committed();
        self.commit_acks
            .insert(slot, HashSet::from([self.cfg.node_id]));
        self.commit_expected
            .insert(slot, followers.iter().copied().collect());
        let commit_notify = Arc::new(Notify::new());
        self.commit_notify.insert(slot, commit_notify.clone());
        for follower in followers.iter().copied() {
            if let Err(error) = self.revalidate(token) {
                self.clear_waiter(slot);
                return Err(error);
            }
            if let Err(error) = ctx
                .transport
                .send(
                    follower,
                    versioned_consensus(
                        ctx.epoch,
                        ConsensusMessage::MultiPaxosCommitOrdered {
                            slot,
                            request: proposal.request,
                            key: proposal.key,
                            value: proposal.value,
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
                self.clear_waiter(slot);
                return Err(ChaaparError::Network(error.to_string()));
            }
        }
        let quorum = Self::quorum_size(followers.len());
        let deadline = tokio::time::sleep(Duration::from_millis(100));
        tokio::pin!(deadline);
        loop {
            if let Err(error) = self.revalidate(token) {
                self.clear_waiter(slot);
                self.clear_commit_waiter(slot);
                return Err(error);
            }
            let count = self
                .commit_acks
                .get(&slot)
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
                    self.clear_waiter(slot);
                    self.clear_commit_waiter(slot);
                    return Err(ChaaparError::Network(
                        "multipaxos commit durability acknowledgement timed out".into(),
                    ));
                }
                result = &mut wait_for_fault => {
                    self.clear_waiter(slot);
                    self.clear_commit_waiter(slot);
                    return Err(ChaaparError::ConsensusFailure(
                        result.err().map(|error| error.to_string()).unwrap_or_else(|| "multipaxos: service unavailable".into())
                    ));
                }
            }
        }
        let mut replicas = self
            .commit_acks
            .get(&slot)
            .map(|acks| acks.iter().copied().collect::<Vec<_>>())
            .unwrap_or_default();
        replicas.sort_unstable();
        replicas.dedup();
        self.clear_waiter(slot);
        self.clear_commit_waiter(slot);
        Ok(replicas)
    }

    async fn commit_slot(
        &self,
        ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ChaaparError> {
        let service_token = self.service_token(ctx.epoch)?;
        if self.manager().active_epoch() != ctx.epoch || *self.active_epoch.lock() != ctx.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "multipaxos: stale configuration epoch".into(),
            ));
        }
        if !self.is_leader() {
            return Err(ChaaparError::ConsensusFailure(
                "multipaxos: not leader".into(),
            ));
        }

        if self.recovery_required.load(Ordering::Acquire) {
            self.recover(ctx).await.map_err(ChaaparError::from)?;
        }
        let followers = self.active_followers(ctx);
        if let Some(expired) = followers
            .iter()
            .copied()
            .find(|follower| self.manager().lease_expired(*follower))
        {
            self.manager()
                .suspect(expired, chaapar_core::FaultObservation::HeartbeatTimeout);
            return Err(ChaaparError::ConsensusFailure(
                "multipaxos: active follower lease is expired".into(),
            ));
        }
        self.ensure_prepared(ctx, service_token, &followers).await?;
        let existing = self
            .accepted
            .lock()
            .values()
            .find(|proposal| {
                proposal.request == Some(request) && proposal.key == key && proposal.value == value
            })
            .copied();
        let slot = existing
            .map(|proposal| proposal.slot)
            .unwrap_or_else(|| self.next_slot.fetch_add(1, Ordering::AcqRel));
        let proposal = existing
            .map(|mut proposal| {
                proposal.ballot = self.ballot();
                proposal
            })
            .unwrap_or(Proposal {
                slot,
                ballot: self.ballot(),
                key,
                value,
                request: Some(request),
            });
        let replicas = self
            .replicate_proposal(ctx, service_token, &followers, proposal)
            .await?;
        let allocator_before = self.commit_indices.lock().clone();
        let commit_id = self.allocate_commit_id(ctx.epoch, ctx.shard_for(&key));
        let operation = CommittedOperation {
            identity: OperationIdentity::new(
                ctx.epoch,
                ctx.shard_for(&key),
                request,
                RecoverySequence::new(self.cfg.node_id, commit_id.index),
            ),
            protocol_position: ProtocolPosition::MultiPaxos {
                ballot: proposal.ballot,
                slot: proposal.slot,
            },
            key,
            value,
        };
        let previous_request = {
            let _fence_guard = self.committed_read_fence_lock.lock();
            let previous_request = self
                .requests
                .lock()
                .insert(request, (operation.clone(), replicas.clone()));
            if previous_request.is_some() {
                self.rebuild_committed_read_fences();
            } else {
                self.advance_committed_read_fence(key, operation.identity.recovery.sequence);
            }
            previous_request
        };
        if let Err(error) = self.persist_snapshot(ctx.epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                let _fence_guard = self.committed_read_fence_lock.lock();
                if let Some(previous_request) = previous_request {
                    self.requests.lock().insert(request, previous_request);
                } else {
                    self.requests.lock().remove(&request);
                }
                self.rebuild_committed_read_fences();
                *self.commit_indices.lock() = allocator_before;
            }
            return Err(error);
        }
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

    fn validate_sender(&self, from: NodeId, expected: NodeId) -> bool {
        from == expected
            && (self.manager().members().is_empty() || self.manager().members().contains(&from))
    }

    fn valid_active_follower(&self, from: NodeId) -> bool {
        from != self.cfg.node_id
            && (self.manager().members().is_empty() || self.manager().members().contains(&from))
            && !self.manager().lease_expired(from)
    }

    fn apply_follower_commit(
        &self,
        slot: u64,
        request: Option<ClientRequestId>,
        key: Key<K>,
        value: Value<V>,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ChaaparError> {
        let Some(accepted) = self.accepted.lock().get(&slot).copied() else {
            return Err(ChaaparError::ConsensusFailure(
                "multipaxos: commit has no accepted proposal".into(),
            ));
        };
        if accepted.key != key
            || accepted.value != value
            || request.is_some_and(|r| accepted.request != Some(r))
        {
            return Err(ChaaparError::ConsensusFailure(
                "multipaxos: commit conflicts with accepted proposal".into(),
            ));
        }
        let committed = self.committed.lock().get(&slot).copied();
        if let Some(committed) = committed {
            if committed.key != key
                || committed.value != value
                || request.is_some_and(|r| committed.request != Some(r))
            {
                return Err(ChaaparError::ConsensusFailure(
                    "multipaxos: conflicting committed slot".into(),
                ));
            }
            return Ok(());
        }
        let previous = self.committed.lock().insert(slot, accepted);
        if let Err(error) = self.persist_snapshot(epoch) {
            if matches!(
                error,
                ChaaparError::PersistenceOutcome {
                    outcome: PersistenceOutcome::NotWritten,
                    ..
                }
            ) {
                restore_map_entry(&mut self.committed.lock(), slot, previous);
                self.reset_applied_cursor();
            }
            return Err(error);
        }
        self.apply_committed();
        Ok(())
    }

    fn clear_commit_waiter(&self, slot: u64) {
        self.commit_acks.remove(&slot);
        self.commit_expected.remove(&slot);
        self.commit_notify.remove(&slot);
    }
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> MultiPaxos<K, V, L, B> {
    async fn on_recovery_message_with_token(
        &self,
        message: ConsensusMessage<K, V>,
        token: RecoveryToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        if !self.manager().is_serving() {
            self.manager()
                .revalidate_recovery(token)
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
        } else if token.epoch != self.manager().active_epoch() {
            return Err(ChaaparError::ConsensusFailure(
                "multipaxos: recovery message has a stale epoch".into(),
            ));
        }
        match message {
            ConsensusMessage::MultiPaxosRecoveryRequest { from } => {
                if !self.is_leader() || !self.valid_active_follower(from) {
                    return Ok(Vec::new());
                }
                Ok(vec![ConsensusMessage::MultiPaxosRecoveryState {
                    entries: self.recovery_entries(),
                    from: self.cfg.node_id,
                }])
            }
            ConsensusMessage::MultiPaxosRecoveryState { entries, from } => {
                if self.is_leader() || !self.validate_sender(from, self.cfg.leader_id) {
                    return Ok(Vec::new());
                }
                self.install_recovery_state(token.epoch, from, entries)?;
                Ok(Vec::new())
            }
            ConsensusMessage::MultiPaxosPrepare { ballot, from } => {
                if self.is_leader() || !self.validate_sender(from, self.cfg.leader_id) {
                    return Ok(Vec::new());
                }
                if ballot < *self.promised_ballot.lock() {
                    let promised = *self.promised_ballot.lock();
                    let accepted = self
                        .accepted
                        .lock()
                        .values()
                        .map(|proposal| MultiPaxosAcceptedEntry {
                            slot: proposal.slot,
                            ballot: proposal.ballot,
                            request: proposal.request,
                            key: proposal.key,
                            value: proposal.value,
                        })
                        .collect();
                    return Ok(vec![ConsensusMessage::MultiPaxosPromise {
                        ballot: promised,
                        accepted,
                        from: self.cfg.node_id,
                    }]);
                }
                let old = *self.promised_ballot.lock();
                let old_ballot = self.ballot();
                *self.promised_ballot.lock() = ballot;
                self.current_ballot.fetch_max(ballot, Ordering::AcqRel);
                if let Err(error) = self.persist_snapshot(token.epoch) {
                    if matches!(
                        error,
                        ChaaparError::PersistenceOutcome {
                            outcome: PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        *self.promised_ballot.lock() = old;
                        self.current_ballot.store(old_ballot, Ordering::Release);
                    }
                    return Err(error);
                }
                let accepted = self
                    .accepted
                    .lock()
                    .values()
                    .map(|proposal| MultiPaxosAcceptedEntry {
                        slot: proposal.slot,
                        ballot: proposal.ballot,
                        request: proposal.request,
                        key: proposal.key,
                        value: proposal.value,
                    })
                    .collect();
                Ok(vec![ConsensusMessage::MultiPaxosPromise {
                    ballot,
                    accepted,
                    from: self.cfg.node_id,
                }])
            }
            ConsensusMessage::MultiPaxosPromise {
                ballot,
                accepted,
                from,
            } => {
                let Some(prepare_ballot) = self
                    .prepare_expected
                    .iter()
                    .find_map(|entry| entry.value().contains(&from).then_some(*entry.key()))
                else {
                    return Ok(Vec::new());
                };
                if !self.is_leader() || !self.valid_active_follower(from) {
                    return Ok(Vec::new());
                }
                let previous_slots = self.accepted.lock().clone();
                let previous_ballot = self.ballot();
                let previous_promised = *self.promised_ballot.lock();
                let mut changed = false;
                let mut slots = self.accepted.lock();
                for entry in accepted {
                    if entry.slot == 0 {
                        *slots = previous_slots.clone();
                        return Err(ChaaparError::ConsensusFailure(
                            "multipaxos: promise contains slot zero".into(),
                        ));
                    }
                    let proposal = Proposal {
                        slot: entry.slot,
                        ballot: entry.ballot,
                        key: entry.key,
                        value: entry.value,
                        request: entry.request,
                    };
                    if slots.get(&entry.slot).is_some_and(|current| {
                        current.ballot == entry.ballot
                            && (current.request != proposal.request
                                || current.key != proposal.key
                                || current.value != proposal.value)
                    }) {
                        *slots = previous_slots.clone();
                        return Err(ChaaparError::ConsensusFailure(
                            "multipaxos: conflicting accepted values at one ballot".into(),
                        ));
                    }
                    if slots
                        .get(&entry.slot)
                        .is_none_or(|current| current.ballot < entry.ballot)
                    {
                        slots.insert(entry.slot, proposal);
                        changed = true;
                    }
                }
                drop(slots);
                let highest_ballot = self
                    .accepted
                    .lock()
                    .values()
                    .map(|proposal| proposal.ballot)
                    .max()
                    .unwrap_or(ballot);
                self.current_ballot
                    .fetch_max(highest_ballot, Ordering::AcqRel);
                let current_ballot = self.ballot();
                let promised = *self.promised_ballot.lock();
                if current_ballot > promised {
                    *self.promised_ballot.lock() = current_ballot;
                }
                let current_changed = self.ballot() != previous_ballot
                    || *self.promised_ballot.lock() != previous_promised;
                if changed || current_changed {
                    if let Err(error) = self.persist_snapshot(token.epoch) {
                        if matches!(
                            error,
                            ChaaparError::PersistenceOutcome {
                                outcome: PersistenceOutcome::NotWritten,
                                ..
                            }
                        ) {
                            *self.accepted.lock() = previous_slots;
                            self.current_ballot
                                .store(previous_ballot, Ordering::Release);
                            *self.promised_ballot.lock() = previous_promised;
                        }
                        return Err(error);
                    }
                }
                if let Some(mut acks) = self.prepare_acks.get_mut(&prepare_ballot) {
                    if acks.insert(from) {
                        if let Some(notify) = self
                            .prepare_notify
                            .get(&prepare_ballot)
                            .map(|notify| Arc::clone(notify.value()))
                        {
                            notify.notify_waiters();
                        }
                    }
                }
                Ok(Vec::new())
            }
            ConsensusMessage::MultiPaxosAcceptOrdered {
                ballot,
                slot,
                request,
                key,
                value,
                from,
            } => {
                if self.is_leader() || !self.validate_sender(from, self.cfg.leader_id) {
                    return Ok(Vec::new());
                }
                if slot == 0 || ballot < *self.promised_ballot.lock() {
                    return Ok(Vec::new());
                }
                if self.accepted.lock().get(&slot).is_some_and(|current| {
                    current.ballot > ballot
                        || (current.ballot == ballot
                            && (current.request != request
                                || current.key != key
                                || current.value != value))
                }) {
                    return Ok(Vec::new());
                }
                let proposal = Proposal {
                    slot,
                    ballot,
                    request,
                    key,
                    value,
                };
                let previous = self.accepted.lock().insert(slot, proposal);
                let previous_promised = *self.promised_ballot.lock();
                let previous_ballot = self.ballot();
                *self.promised_ballot.lock() = previous_promised.max(ballot);
                self.current_ballot.fetch_max(ballot, Ordering::AcqRel);
                if let Err(error) = self.persist_snapshot(token.epoch) {
                    if matches!(
                        error,
                        ChaaparError::PersistenceOutcome {
                            outcome: PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        restore_map_entry(&mut self.accepted.lock(), slot, previous);
                        *self.promised_ballot.lock() = previous_promised;
                        self.current_ballot
                            .store(previous_ballot, Ordering::Release);
                    }
                    return Err(error);
                }
                Ok(vec![ConsensusMessage::MultiPaxosAcceptedOrdered {
                    ballot,
                    slot,
                    from: self.cfg.node_id,
                }])
            }
            ConsensusMessage::MultiPaxosAcceptedOrdered { ballot, slot, from } => {
                let key = (ballot, slot);
                if !self.is_leader()
                    || !self.valid_active_follower(from)
                    || !self
                        .recovery_accept_expected
                        .get(&key)
                        .is_some_and(|expected| expected.contains(&from))
                {
                    return Ok(Vec::new());
                }
                if let Some(mut acks) = self.recovery_accept_acks.get_mut(&key) {
                    if acks.insert(from) {
                        if let Some(notify) = self
                            .recovery_accept_notify
                            .get(&key)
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
}

#[async_trait]
impl<const K: usize, const V: usize, const L: usize, const B: usize> ReplicationEngine<K, V, L, B>
    for MultiPaxos<K, V, L, B>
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
        if !manager.edge_allowed(source, self.cfg.node_id) {
            return Err(ChaaparError::SenderRejected(format!(
                "Multi-Paxos sender {source} is not an active edge"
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
        if !manager.edge_allowed(source, self.cfg.node_id) {
            return Err(ChaaparError::SenderRejected(format!(
                "Multi-Paxos sender {source} is not an active edge"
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
                "recovery envelope epoch does not match its token".into(),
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
                "multipaxos: unsupported recovery message".into(),
            ));
        };
        if !recovery_only || session_id != token.session_id || target_epoch != token.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "multipaxos: invalid recovery envelope".into(),
            ));
        }
        let consensus: ConsensusMessage<K, V> = bincode::deserialize(&payload)
            .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
        let manager = self.manager();
        validate_authenticated_source(Some(&manager), source, &consensus)?;
        if !manager.edge_allowed(source, self.cfg.node_id) {
            return Err(ChaaparError::SenderRejected(format!(
                "Multi-Paxos recovery sender {source} is not an active edge"
            )));
        }
        let out = self
            .on_recovery_message_with_token(consensus, token)
            .await?;
        out.into_iter()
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

    fn set_log_manager(&self, _log: Option<Arc<LogManager<K, V>>>) {}

    fn requires_background_loop(&self) -> bool {
        true
    }

    async fn on_message(
        &self,
        message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        let manager = self.manager();
        if let Ok(token) = manager.acquire_service_token(manager.active_epoch()) {
            self.on_message_with_token(message, token).await
        } else {
            Err(ChaaparError::ConsensusFailure(
                "multipaxos: service token required for ordinary messages".into(),
            ))
        }
    }

    async fn on_message_with_token(
        &self,
        message: ConsensusMessage<K, V>,
        service_token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.revalidate(service_token)?;
        match message {
            ConsensusMessage::MultiPaxosRecoveryRequest { from } => {
                if !self.is_leader() || !self.valid_active_follower(from) {
                    return Ok(Vec::new());
                }
                Ok(vec![ConsensusMessage::MultiPaxosRecoveryState {
                    entries: self.recovery_entries(),
                    from: self.cfg.node_id,
                }])
            }
            ConsensusMessage::MultiPaxosRecoveryState { entries, from } => {
                if self.is_leader() || !self.validate_sender(from, self.cfg.leader_id) {
                    return Ok(Vec::new());
                }
                self.install_recovery_state(service_token.epoch, from, entries)?;
                Ok(Vec::new())
            }
            ConsensusMessage::MultiPaxosPrepare { ballot, from } => {
                if self.is_leader() || !self.validate_sender(from, self.cfg.leader_id) {
                    return Ok(Vec::new());
                }
                if ballot < *self.promised_ballot.lock() {
                    return Ok(Vec::new());
                }
                let old = *self.promised_ballot.lock();
                let old_ballot = self.ballot();
                *self.promised_ballot.lock() = ballot;
                self.current_ballot.fetch_max(ballot, Ordering::AcqRel);
                if let Err(error) = self.persist_snapshot(service_token.epoch) {
                    if matches!(
                        error,
                        ChaaparError::PersistenceOutcome {
                            outcome: PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        *self.promised_ballot.lock() = old;
                        self.current_ballot.store(old_ballot, Ordering::Release);
                    }
                    return Err(error);
                }
                let accepted = self
                    .accepted
                    .lock()
                    .values()
                    .map(|proposal| MultiPaxosAcceptedEntry {
                        slot: proposal.slot,
                        ballot: proposal.ballot,
                        request: proposal.request,
                        key: proposal.key,
                        value: proposal.value,
                    })
                    .collect();
                Ok(vec![ConsensusMessage::MultiPaxosPromise {
                    ballot,
                    accepted,
                    from: self.cfg.node_id,
                }])
            }
            ConsensusMessage::MultiPaxosPromise {
                ballot,
                accepted,
                from,
            } => {
                if !self.is_leader()
                    || ballot != self.ballot()
                    || !self.valid_active_follower(from)
                    || !self
                        .prepare_expected
                        .get(&ballot)
                        .is_some_and(|expected| expected.contains(&from))
                {
                    return Ok(Vec::new());
                }
                let mut changed = false;
                let previous_slots = self.accepted.lock().clone();
                let mut slots = self.accepted.lock();
                for entry in accepted {
                    let proposal = Proposal {
                        slot: entry.slot,
                        ballot: entry.ballot,
                        key: entry.key,
                        value: entry.value,
                        request: entry.request,
                    };
                    if slots.get(&entry.slot).is_some_and(|current| {
                        current.ballot == entry.ballot
                            && (current.request != proposal.request
                                || current.key != proposal.key
                                || current.value != proposal.value)
                    }) {
                        *slots = previous_slots.clone();
                        return Err(ChaaparError::ConsensusFailure(
                            "multipaxos: conflicting accepted values at one ballot".into(),
                        ));
                    }
                    if slots
                        .get(&entry.slot)
                        .is_none_or(|current| current.ballot < entry.ballot)
                    {
                        slots.insert(entry.slot, proposal);
                        changed = true;
                    }
                }
                drop(slots);
                if changed {
                    if let Err(error) = self.persist_snapshot(service_token.epoch) {
                        if matches!(
                            error,
                            ChaaparError::PersistenceOutcome {
                                outcome: PersistenceOutcome::NotWritten,
                                ..
                            }
                        ) {
                            *self.accepted.lock() = previous_slots;
                        }
                        return Err(error);
                    }
                }
                if let Some(mut acks) = self.prepare_acks.get_mut(&ballot) {
                    if acks.insert(from) {
                        if let Some(notify) = self
                            .prepare_notify
                            .get(&ballot)
                            .map(|notify| Arc::clone(notify.value()))
                        {
                            notify.notify_waiters();
                        }
                    }
                }
                Ok(Vec::new())
            }
            ConsensusMessage::MultiPaxosAcceptOrdered {
                ballot,
                slot,
                request,
                key,
                value,
                from,
            } => {
                if self.is_leader() || !self.validate_sender(from, self.cfg.leader_id) {
                    return Ok(Vec::new());
                }
                if ballot < *self.promised_ballot.lock() {
                    return Ok(Vec::new());
                }
                let proposal = Proposal {
                    slot,
                    ballot,
                    key,
                    value,
                    request,
                };
                if self
                    .pending_commits
                    .lock()
                    .get(&slot)
                    .is_some_and(|pending| {
                        pending
                            .0
                            .zip(request)
                            .is_some_and(|(left, right)| left != right)
                            || pending.1 != key
                            || pending.2 != value
                    })
                {
                    return Err(ChaaparError::ConsensusFailure(
                        "multipaxos: conflicting buffered commit".into(),
                    ));
                }
                let old_promised = *self.promised_ballot.lock();
                let old_ballot = self.ballot();
                if self.accepted.lock().get(&slot).is_some_and(|existing| {
                    existing.ballot == ballot
                        && (existing.request != request
                            || existing.key != key
                            || existing.value != value)
                }) {
                    return Err(ChaaparError::ConsensusFailure(
                        "multipaxos: conflicting accepted value".into(),
                    ));
                }
                let previous = self.accepted.lock().insert(slot, proposal);
                self.promised_ballot.lock().clone_from(&ballot);
                self.current_ballot.fetch_max(ballot, Ordering::AcqRel);
                if let Err(error) = self.persist_snapshot(service_token.epoch) {
                    if matches!(
                        error,
                        ChaaparError::PersistenceOutcome {
                            outcome: PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        restore_map_entry(&mut self.accepted.lock(), slot, previous);
                        *self.promised_ballot.lock() = old_promised;
                        self.current_ballot.store(old_ballot, Ordering::Release);
                    }
                    return Err(error);
                }
                let mut replies = vec![ConsensusMessage::MultiPaxosAcceptedOrdered {
                    ballot,
                    slot,
                    from: self.cfg.node_id,
                }];
                for (drained_slot, drained_request) in
                    self.drain_pending_commits(service_token.epoch)?
                {
                    replies.push(ConsensusMessage::MultiPaxosCommitAckOrdered {
                        slot: drained_slot,
                        request: drained_request,
                        from: self.cfg.node_id,
                    });
                }
                Ok(replies)
            }
            ConsensusMessage::MultiPaxosAccept {
                ballot,
                slot,
                key,
                value,
                from,
            } => {
                if self.is_leader() || !self.validate_sender(from, self.cfg.leader_id) {
                    return Ok(Vec::new());
                }
                if ballot < *self.promised_ballot.lock() {
                    return Ok(Vec::new());
                }
                let proposal = Proposal {
                    slot,
                    ballot,
                    key,
                    value,
                    request: Some(ClientRequestId {
                        client: from,
                        sequence: slot,
                    }),
                };
                if self
                    .pending_commits
                    .lock()
                    .get(&slot)
                    .is_some_and(|pending| pending.1 != key || pending.2 != value)
                {
                    return Err(ChaaparError::ConsensusFailure(
                        "multipaxos: conflicting buffered commit".into(),
                    ));
                }
                let previous = self.accepted.lock().insert(slot, proposal);
                self.promised_ballot.lock().clone_from(&ballot);
                self.current_ballot.fetch_max(ballot, Ordering::AcqRel);
                if let Err(error) = self.persist_snapshot(service_token.epoch) {
                    if matches!(
                        error,
                        ChaaparError::PersistenceOutcome {
                            outcome: PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        restore_map_entry(&mut self.accepted.lock(), slot, previous);
                    }
                    return Err(error);
                }
                let mut replies = vec![ConsensusMessage::MultiPaxosAccepted {
                    ballot,
                    slot,
                    from: self.cfg.node_id,
                }];
                for (drained_slot, drained_request) in
                    self.drain_pending_commits(service_token.epoch)?
                {
                    replies.push(ConsensusMessage::MultiPaxosCommitAckOrdered {
                        slot: drained_slot,
                        request: drained_request,
                        from: self.cfg.node_id,
                    });
                }
                Ok(replies)
            }
            ConsensusMessage::MultiPaxosAccepted { ballot, slot, from } => {
                if !self.is_leader()
                    || ballot != self.ballot()
                    || !self.valid_active_follower(from)
                    || !self
                        .leader_expected
                        .get(&slot)
                        .is_some_and(|expected| expected.contains(&from))
                {
                    return Ok(Vec::new());
                }
                let mut acks = self.leader_acks.entry(slot).or_default();
                if acks.insert(from) {
                    if let Some(notify) = self
                        .leader_notify
                        .get(&slot)
                        .map(|notify| Arc::clone(notify.value()))
                    {
                        notify.notify_waiters();
                    }
                }
                Ok(Vec::new())
            }
            ConsensusMessage::MultiPaxosAcceptedOrdered { ballot, slot, from } => {
                if !self.is_leader()
                    || ballot != self.ballot()
                    || !self.valid_active_follower(from)
                    || !self
                        .leader_expected
                        .get(&slot)
                        .is_some_and(|expected| expected.contains(&from))
                {
                    return Ok(Vec::new());
                }
                let mut acks = self.leader_acks.entry(slot).or_default();
                if acks.insert(from) {
                    if let Some(notify) = self
                        .leader_notify
                        .get(&slot)
                        .map(|notify| Arc::clone(notify.value()))
                    {
                        notify.notify_waiters();
                    }
                }
                Ok(Vec::new())
            }
            ConsensusMessage::MultiPaxosCommit {
                slot,
                key,
                value,
                from,
            } => {
                if self.is_leader() || !self.validate_sender(from, self.cfg.leader_id) {
                    return Ok(Vec::new());
                }
                if !self.accepted.lock().contains_key(&slot) {
                    self.buffer_commit(slot, None, key, value)?;
                    return Ok(Vec::new());
                }
                if !self.commit_predecessors_complete(slot) {
                    self.buffer_commit(slot, None, key, value)?;
                    return Ok(Vec::new());
                }
                let request = self
                    .accepted
                    .lock()
                    .get(&slot)
                    .and_then(|proposal| proposal.request);
                self.apply_follower_commit(slot, request, key, value, service_token.epoch)?;
                let mut replies = vec![ConsensusMessage::MultiPaxosCommitAckOrdered {
                    slot,
                    request,
                    from: self.cfg.node_id,
                }];
                for (drained_slot, drained_request) in
                    self.drain_pending_commits(service_token.epoch)?
                {
                    replies.push(ConsensusMessage::MultiPaxosCommitAckOrdered {
                        slot: drained_slot,
                        request: drained_request,
                        from: self.cfg.node_id,
                    });
                }
                Ok(replies)
            }
            ConsensusMessage::MultiPaxosCommitOrdered {
                slot,
                request,
                key,
                value,
                from,
            } => {
                if self.is_leader() || !self.validate_sender(from, self.cfg.leader_id) {
                    return Ok(Vec::new());
                }
                if !self.accepted.lock().contains_key(&slot) {
                    self.buffer_commit(slot, request, key, value)?;
                    return Ok(Vec::new());
                }
                if !self.commit_predecessors_complete(slot) {
                    self.buffer_commit(slot, request, key, value)?;
                    return Ok(Vec::new());
                }
                self.apply_follower_commit(slot, request, key, value, service_token.epoch)?;
                let mut replies = vec![ConsensusMessage::MultiPaxosCommitAckOrdered {
                    slot,
                    request,
                    from: self.cfg.node_id,
                }];
                for (drained_slot, drained_request) in
                    self.drain_pending_commits(service_token.epoch)?
                {
                    replies.push(ConsensusMessage::MultiPaxosCommitAckOrdered {
                        slot: drained_slot,
                        request: drained_request,
                        from: self.cfg.node_id,
                    });
                }
                Ok(replies)
            }
            ConsensusMessage::MultiPaxosCommitAckOrdered {
                slot,
                request,
                from,
            } => {
                if !self.is_leader()
                    || !self.valid_active_follower(from)
                    || !self
                        .commit_expected
                        .get(&slot)
                        .is_some_and(|expected| expected.contains(&from))
                    || !self
                        .leader_pending
                        .get(&slot)
                        .is_some_and(|proposal| proposal.request == request)
                {
                    return Ok(Vec::new());
                }
                if let Some(mut acks) = self.commit_acks.get_mut(&slot) {
                    if acks.insert(from) {
                        if let Some(notify) = self
                            .commit_notify
                            .get(&slot)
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

    fn start(&self, _ctx: &ReplicationContext<K, V>) {}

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
            sequence: self.next_slot.load(Ordering::Acquire),
        };
        let _ = self.commit_slot(ctx, request, key, value).await?;
        Ok(())
    }

    async fn handle_get(
        &self,
        ctx: &ReplicationContext<K, V>,
        cache: &dyn CacheBackend<Key<K>, Value<V>>,
        key: Key<K>,
    ) -> Result<Option<Value<V>>, ChaaparError> {
        let token = self.service_token(ctx.epoch)?;
        if self.manager().active_epoch() != ctx.epoch || *self.active_epoch.lock() != ctx.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "multipaxos: stale configuration epoch".into(),
            ));
        }
        self.revalidate(token)?;
        Ok(cache.get(&key))
    }
}

#[async_trait]
impl<const K: usize, const V: usize, const L: usize, const B: usize> ProtocolAdapter<K, V>
    for MultiPaxos<K, V, L, B>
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
                "multipaxos request id conflicts with a committed operation".into(),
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
        let token = self.service_token(ctx.epoch).map_err(ProtocolError::from)?;
        if !self.is_leader() || *self.active_epoch.lock() != ctx.epoch {
            return Err(ProtocolError::Message(
                "multipaxos read requires the active leader".into(),
            ));
        }
        self.revalidate(token).map_err(ProtocolError::from)?;
        let followers = self.active_followers(ctx);
        self.ensure_prepared(ctx, token, &followers)
            .await
            .map_err(ProtocolError::from)?;
        Ok(ReadFence::at_least(CommitId::new(
            ctx.epoch,
            ctx.shard_for(&key),
            self.committed_index_for_key(&key),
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
        let _fence_guard = self.committed_read_fence_lock.lock();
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
                self.rebuild_committed_read_fences();
                self.reset_applied_cursor();
                self.apply_committed();
            }
            return Err(error.into());
        }
        self.rebuild_committed_read_fences();
        self.reset_applied_cursor();
        self.apply_committed();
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
        let _fence_guard = self.committed_read_fence_lock.lock();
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
                self.rebuild_committed_read_fences();
                self.reset_applied_cursor();
                self.apply_committed();
            }
            return Err(error.into());
        }
        self.rebuild_committed_read_fences();
        self.reset_applied_cursor();
        self.apply_committed();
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
        if configuration.epoch <= old || configuration.members.is_empty() {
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
        let state = self.recovery_snapshot(token.epoch, cut)?;
        Self::validate_recovery_snapshot(&state, token.epoch)?;
        let bytes = bincode::serialize(&state)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        Ok(ProtocolSnapshot {
            protocol: ProtocolKind::MultiPaxos,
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
        if snapshot.protocol != ProtocolKind::MultiPaxos
            || snapshot.digest != checksum(&snapshot.bytes)
        {
            return Err(ProtocolError::Message(
                "invalid Multi-Paxos recovery snapshot".into(),
            ));
        }
        let state: MultiPaxosRecoverySnapshot<K, V> = bincode::deserialize(&snapshot.bytes)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        Self::validate_recovery_snapshot(&state, token.epoch)?;
        self.clear_transient();
        *self.recovery_snapshot_digest.lock() = Some(snapshot.digest);
        *self.recovery_snapshot_chosen_prefix_digest.lock() =
            Some(Self::chosen_prefix_digest(&state));
        let max_slot = state
            .accepted_slots
            .iter()
            .map(|entry| entry.slot)
            .chain(state.chosen_prefix.iter().map(|entry| entry.slot))
            .max()
            .unwrap_or(0);
        let current_ballot = self
            .ballot()
            .max(state.coordinator_ballot)
            .max(self.cfg.ballot);
        let promised_ballot = (*self.promised_ballot.lock())
            .max(state.promised_ballot)
            .max(current_ballot);
        self.current_ballot.store(current_ballot, Ordering::Release);
        *self.promised_ballot.lock() = promised_ballot;
        self.next_slot.store(
            state.next_slot.max(max_slot.saturating_add(1)).max(1),
            Ordering::Release,
        );
        *self.active_epoch.lock() = state.epoch;
        *self.accepted.lock() = state
            .accepted_slots
            .into_iter()
            .map(|entry| {
                (
                    entry.slot,
                    Proposal {
                        slot: entry.slot,
                        ballot: entry.ballot,
                        request: entry.request,
                        key: entry.key,
                        value: entry.value,
                    },
                )
            })
            .collect();
        *self.committed.lock() = state
            .chosen_prefix
            .into_iter()
            .map(|entry| {
                (
                    entry.slot,
                    Proposal {
                        slot: entry.slot,
                        ballot: entry.ballot,
                        request: entry.request,
                        key: entry.key,
                        value: entry.value,
                    },
                )
            })
            .collect();
        {
            let _fence_guard = self.committed_read_fence_lock.lock();
            *self.requests.lock() = state
                .requests
                .into_iter()
                .map(|(request, operation, replicas)| (request, (operation, replicas)))
                .collect();
            self.rebuild_committed_read_fences();
        }
        *self.commit_indices.lock() = state.commit_indices;
        self.reset_applied_cursor();
        self.recovery_required.store(true, Ordering::Release);
        self.apply_committed();
        Ok(())
    }

    async fn repair_state(
        &self,
        token: RecoveryToken,
        _session: &RecoverySession,
        _active_members: &BTreeSet<NodeId>,
    ) -> Result<(), ProtocolError> {
        self.repair_inflight_operations(token.epoch)
    }

    async fn repair_state_with_context(
        &self,
        token: RecoveryToken,
        session: &RecoverySession,
        active_members: &BTreeSet<NodeId>,
        context: &ReplicationContext<K, V>,
    ) -> Result<(), ProtocolError> {
        self.repair_state(token, session, active_members).await?;
        self.ensure_prepared_recovery(context, token, &self.active_followers(context))
            .await
            .map_err(ProtocolError::from)?;
        self.recovery_required.store(false, Ordering::Release);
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
        self.validate_recovered_state_for_target(
            token.epoch,
            &target
                .iter()
                .map(|frontier| {
                    MaterializationProgress::new(
                        frontier.epoch,
                        frontier.shard,
                        frontier.highest_observed(),
                    )
                })
                .collect::<Vec<_>>(),
        )?;
        let snapshot = <Self as ProtocolAdapter<K, V>>::export_snapshot(
            self,
            token,
            &RecoveryCut {
                frontiers: target.to_vec(),
            },
        )?;
        let state: MultiPaxosRecoverySnapshot<K, V> = bincode::deserialize(&snapshot.bytes)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        let prepare_quorum = self.recovery_prepare_quorum.lock().clone();
        let accept_quorum = self.recovery_accept_quorum.lock().clone();
        if prepare_quorum.is_empty() || accept_quorum.is_empty() {
            return Err(ProtocolError::RecoveryPending(
                "multipaxos recovery lacks quorum evidence".into(),
            ));
        }
        let quorum_ids = prepare_quorum.union(&accept_quorum).copied().collect();
        let certificate = MultiPaxosRecoveryCertificate {
            quorum_ids,
            prepare_quorum_ids: prepare_quorum,
            accept_quorum_ids: accept_quorum,
            snapshot_digest: (*self.recovery_snapshot_digest.lock()).unwrap_or(snapshot.digest),
            chosen_prefix_digest: (*self.recovery_snapshot_chosen_prefix_digest.lock())
                .unwrap_or(Self::chosen_prefix_digest(&state)),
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
        self.clear_transient();
        self.recovery_required
            .store(self.manager().lifecycle().is_recovery(), Ordering::Release);
        Ok(())
    }

    async fn recover(&self, ctx: &ReplicationContext<K, V>) -> Result<(), ProtocolError> {
        self.recovery_target(ctx.epoch)?;
        self.recovery_required.store(true, Ordering::Release);
        *self.recovery_snapshot_digest.lock() = None;
        *self.recovery_snapshot_chosen_prefix_digest.lock() = None;
        self.clear_transient();
        let token = self
            .manager()
            .acquire_recovery_token()
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        if self.is_leader() {
            let followers = self.active_followers(ctx);
            self.ensure_prepared_recovery(ctx, token, &followers)
                .await
                .map_err(ProtocolError::from)?;
        } else {
            self.recovery_state_received.store(false, Ordering::Release);
            let grant = self
                .manager()
                .recovery_source_grant(self.cfg.leader_id)
                .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
            ctx.transport
                .send(
                    self.cfg.leader_id,
                    versioned_recovery(
                        ctx.epoch,
                        token,
                        ctx.node_id,
                        grant,
                        ConsensusMessage::MultiPaxosRecoveryRequest {
                            from: self.cfg.node_id,
                        },
                    ),
                )
                .await
                .map_err(|error| {
                    ProtocolError::RecoveryPending(format!(
                        "multipaxos state transfer request failed: {error}"
                    ))
                })?;
            let deadline = tokio::time::sleep(MULTIPAXOS_RECOVERY_TIMEOUT);
            tokio::pin!(deadline);
            while !self.recovery_state_received.load(Ordering::Acquire) {
                let notified = self.recovery_notify.notified();
                tokio::pin!(notified);
                let manager = self.manager();
                let wait_for_fault = manager.wait_for_recovery_token_change(token);
                tokio::pin!(wait_for_fault);
                tokio::select! {
                    _ = &mut notified => {}
                    _ = &mut deadline => {
                        return Err(ProtocolError::RecoveryPending(
                            "multipaxos state transfer did not complete before admission".into(),
                        ));
                    }
                    result = &mut wait_for_fault => {
                        return Err(ProtocolError::RecoveryPending(
                            result
                                .err()
                                .map(|error| error.to_string())
                                .unwrap_or_else(|| "multipaxos recovery service unavailable".into()),
                        ));
                    }
                }
            }
        }
        if let Err(error) = self.validate_recovered_state_inner(ctx.epoch) {
            self.recovery_required.store(true, Ordering::Release);
            return Err(error);
        }
        self.recovery_required.store(false, Ordering::Release);
        self.persist_snapshot(ctx.epoch)
            .map_err(ProtocolError::from)?;
        Ok(())
    }

    fn validate_recovered_state(&self, epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        if self.recovery_required.load(Ordering::Acquire) {
            return Err(ProtocolError::RecoveryPending(
                "multipaxos prepare recovery is not complete".into(),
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
                "multipaxos recovery target is not committed".into(),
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

impl<const K: usize, const V: usize, const L: usize, const B: usize> MultiPaxos<K, V, L, B> {
    fn validate_recovered_state_inner(
        &self,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        let accepted = self.accepted.lock().clone();
        let committed = self.committed.lock().clone();
        let coordinator_ballot = self.ballot();
        if *self.promised_ballot.lock() < coordinator_ballot {
            return Err(ProtocolError::RecoveryPending(
                "multipaxos promised ballot trails the coordinator ballot".into(),
            ));
        }
        if accepted
            .values()
            .any(|proposal| proposal.slot == 0 || proposal.ballot > coordinator_ballot)
        {
            return Err(ProtocolError::RecoveryPending(
                "multipaxos accepted value has not adopted the highest ballot".into(),
            ));
        }
        let max_slot = accepted
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
            .max(committed.keys().next_back().copied().unwrap_or(0));
        for slot in 1..=max_slot {
            let Some(accepted_proposal) = accepted.get(&slot) else {
                if committed.contains_key(&slot) {
                    return Err(ProtocolError::Message(
                        "multipaxos committed slot lacks its accepted value".into(),
                    ));
                }
                return Err(ProtocolError::RecoveryPending(
                    "multipaxos recovery contains an unresolved slot".into(),
                ));
            };
            let Some(proposal) = committed.get(&slot) else {
                return Err(ProtocolError::RecoveryPending(
                    "multipaxos accepted slot is not chosen".into(),
                ));
            };
            if accepted_proposal.ballot != proposal.ballot
                || accepted_proposal.request != proposal.request
                || accepted_proposal.key != proposal.key
                || accepted_proposal.value != proposal.value
            {
                return Err(ProtocolError::Message(
                    "multipaxos chosen slot conflicts with its accepted value".into(),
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
                "multipaxos durable per-shard stream is incomplete".into(),
            ));
        }
        let requests = self.requests.lock();
        for (operation, _) in requests.values() {
            if operation.identity.epoch != epoch {
                continue;
            }
            if !committed.values().any(|proposal| {
                proposal.request == Some(operation.identity.request)
                    && proposal.key == operation.key
                    && proposal.value == operation.value
            }) {
                return Err(ProtocolError::RecoveryPending(
                    "multipaxos durable request is not committed".into(),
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
        self.prepare_acks.clear();
        self.prepare_expected.clear();
        self.prepare_notify.clear();
        self.recovery_accept_acks.clear();
        self.recovery_accept_expected.clear();
        self.recovery_accept_notify.clear();
        self.recovery_prepare_quorum.lock().clear();
        self.recovery_accept_quorum.lock().clear();
        self.commit_acks.clear();
        self.commit_expected.clear();
        self.commit_notify.clear();
        self.pending_commits.lock().clear();
        *self.prepared_ballot.lock() = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{CacheBackendKind, CacheFactory};
    use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
    use std::time::{SystemTime, UNIX_EPOCH};

    type TestMultiPaxos = MultiPaxos<KEY_SIZE, VALUE_SIZE, 64, 8>;

    fn new_node() -> Arc<TestMultiPaxos> {
        let cache = CacheFactory::build::<Key<KEY_SIZE>, Value<VALUE_SIZE>, 64, 8>(
            CacheBackendKind::DashMap,
            1,
        );
        TestMultiPaxos::new(
            MultiPaxosConfig {
                node_id: 1,
                leader_id: 1,
                ballot: 1,
            },
            cache,
        )
    }

    fn proposal(
        slot: u64,
        key: Key<KEY_SIZE>,
        value: Value<VALUE_SIZE>,
    ) -> Proposal<KEY_SIZE, VALUE_SIZE> {
        Proposal {
            slot,
            ballot: 1,
            key,
            value,
            request: Some(ClientRequestId {
                client: 1,
                sequence: slot,
            }),
        }
    }

    #[test]
    fn applied_cursor_waits_for_holes_and_replays_contiguously() {
        let node = new_node();
        let mut first_key = [0; KEY_SIZE];
        first_key[0] = 1;
        let mut second_key = [0; KEY_SIZE];
        second_key[0] = 2;
        let first_value = [11; VALUE_SIZE];
        let second_value = [22; VALUE_SIZE];

        node.committed
            .lock()
            .insert(2, proposal(2, second_key, second_value));
        node.apply_committed();
        assert_eq!(node.cache.get(&second_key), None);
        assert_eq!(*node.applied_slot.lock(), 1);

        node.committed
            .lock()
            .insert(1, proposal(1, first_key, first_value));
        node.apply_committed();
        assert_eq!(node.cache.get(&first_key), Some(first_value));
        assert_eq!(node.cache.get(&second_key), Some(second_value));
        assert_eq!(*node.applied_slot.lock(), 3);

        node.apply_committed();
        assert_eq!(node.cache.get(&first_key), Some(first_value));
        assert_eq!(node.cache.get(&second_key), Some(second_value));
        assert_eq!(*node.applied_slot.lock(), 3);
    }

    #[test]
    fn restored_request_table_rebuilds_per_key_committed_fence() {
        let node = new_node();
        let mut key = [0; KEY_SIZE];
        key[0] = 7;
        let request = ClientRequestId {
            client: 9,
            sequence: 3,
        };
        let operation = CommittedOperation {
            identity: OperationIdentity::new(
                ConfigurationEpoch::ZERO,
                0,
                request,
                RecoverySequence::new(1, 17),
            ),
            protocol_position: ProtocolPosition::MultiPaxos { ballot: 1, slot: 1 },
            key,
            value: [33; VALUE_SIZE],
        };
        let mut other_key = [0; KEY_SIZE];
        other_key[0] = 8;
        let older_request = ClientRequestId {
            client: 9,
            sequence: 2,
        };
        let newer_operation = CommittedOperation {
            identity: OperationIdentity::new(
                ConfigurationEpoch::ZERO,
                0,
                ClientRequestId {
                    client: 9,
                    sequence: 4,
                },
                RecoverySequence::new(1, 31),
            ),
            protocol_position: ProtocolPosition::MultiPaxos { ballot: 1, slot: 2 },
            key,
            value: [44; VALUE_SIZE],
        };
        let other_operation = CommittedOperation {
            identity: OperationIdentity::new(
                ConfigurationEpoch::ZERO,
                0,
                ClientRequestId {
                    client: 9,
                    sequence: 5,
                },
                RecoverySequence::new(1, 99),
            ),
            protocol_position: ProtocolPosition::MultiPaxos { ballot: 1, slot: 3 },
            key: other_key,
            value: [55; VALUE_SIZE],
        };
        let older_operation = CommittedOperation {
            identity: OperationIdentity::new(
                ConfigurationEpoch::ZERO,
                0,
                older_request,
                RecoverySequence::new(1, 12),
            ),
            protocol_position: ProtocolPosition::MultiPaxos { ballot: 1, slot: 4 },
            key,
            value: [66; VALUE_SIZE],
        };
        let state = PersistedMultiPaxosState {
            ballot: 1,
            promised_ballot: 1,
            next_slot: 2,
            active_epoch: ConfigurationEpoch::ZERO,
            accepted: vec![proposal(1, key, operation.value)],
            committed: vec![proposal(1, key, operation.value)],
            requests: vec![
                (request, operation, vec![1]),
                (newer_operation.identity.request, newer_operation, vec![1]),
                (other_operation.identity.request, other_operation, vec![1]),
                (older_request, older_operation, vec![1]),
            ],
            commit_indices: CommitIndexAllocator::default(),
        };
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "chaapar-multipaxos-restore-{}-{nonce}.bin",
            std::process::id()
        ));
        std::fs::write(&path, bincode::serialize(&state).unwrap()).unwrap();
        *node.storage.lock() = Some(path.clone());

        node.restore_state().unwrap();

        assert_eq!(node.committed_index_for_key(&key), 31);
        assert_eq!(node.committed_index_for_key(&other_key), 99);
        assert_eq!(node.cache.get(&key), Some([33; VALUE_SIZE]));
        let _ = std::fs::remove_file(path);
    }
}

/* multipaxos.rs ends here */
