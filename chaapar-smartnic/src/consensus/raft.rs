/* raft.rs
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

use async_trait::async_trait;
use chaapar_core::checkpoint::checksum;
use chaapar_core::configuration::Configuration;
use chaapar_core::replication::{
    CommittedWrite, ConsensusEnvelope, ConsensusMessage, ProtocolAdapter, ProtocolError,
    ProtocolKind, ProtocolSnapshot, RaftEntry, ReplicationContext,
};
use chaapar_core::{ChaaparError, Key, Message, NodeId, Transport, Value};
use chaapar_core::{
    ClientRequestId, CommitCertificate, CommitId, CommittedOperation, ConfigurationEpoch,
    LocalFault, MaterializationProgress, OperationIdentity, PersistenceOutcome, ProtocolPosition,
    ReadFence, RecoveryCut, RecoveryFrontier, RecoverySequence, RecoverySession, RecoveryToken,
    RecoveryValidation, RetentionAck, ServiceToken,
};
use dashmap::DashMap;
use parking_lot::Mutex;
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::{Display, Formatter};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, Notify};

use crate::cache::{CacheBackend, CacheHandle};
use crate::consensus::engine::{
    validate_authenticated_source, versioned_consensus, ReplicationEngine,
};
use crate::fault_manager::FaultManager;
use crate::log_manager::LogManager;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Follower,
    Candidate,
    Promoting,
    Leader,
}

#[derive(Debug)]
struct PersistenceFailure {
    outcome: PersistenceOutcome,
    message: String,
}

impl PersistenceFailure {
    fn new(outcome: PersistenceOutcome, message: impl Into<String>) -> Self {
        Self {
            outcome,
            message: message.into(),
        }
    }
}

impl Display for PersistenceFailure {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

#[derive(Debug, Serialize, Deserialize)]
enum RaftCommand<const K: usize, const V: usize> {
    Put {
        #[serde(with = "chaapar_core::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "chaapar_core::types::serde_byte_array")]
        value: Value<V>,
    },
    Noop,
}

#[derive(Debug, Serialize, Deserialize)]
struct PersistedRaftState {
    current_term: u64,
    voted_for: Option<NodeId>,
    log: Vec<RaftEntry>,
    commit_index: u64,
    last_applied: u64,
    active_epoch: ConfigurationEpoch,
}

// Bound replay and trigger an atomic full-snapshot compaction at this tail size.
const RAFT_TAIL_MAX_BYTES: usize = 8 * 1024 * 1024;

#[derive(Default)]
struct RaftTailState {
    snapshot_bytes: u64,
    bytes: usize,
}

// Frames follow the unchanged legacy bincode snapshot prefix in the same file.
// Older releases cannot safely be downgraded after framed appends.
#[derive(Serialize, Deserialize)]
struct RaftTailAppend {
    start_index: u64,
    entries: Vec<RaftEntry>,
    commit_index: u64,
}

struct ReadRound {
    term: u64,
    epoch: ConfigurationEpoch,
    acknowledgements: HashSet<NodeId>,
}

pub struct Raft<const K: usize, const V: usize, const L: usize, const B: usize> {
    id: NodeId,
    cache: CacheHandle<Key<K>, Value<V>>,
    self_ref: Mutex<Weak<Raft<K, V, L, B>>>,
    current_term: Mutex<u64>,
    role: Mutex<Role>,
    voted_for: Mutex<Option<NodeId>>,
    log: Mutex<Vec<RaftEntry>>, // 1-based indices; index 0 is implicit with term 0
    commit_index: Mutex<u64>,
    last_applied: Mutex<u64>,
    leader_id: Mutex<Option<NodeId>>,
    last_heartbeat: Mutex<Instant>,
    election_timeout: Mutex<Duration>,
    next_index: DashMap<NodeId, u64>,
    match_index: DashMap<NodeId, u64>,
    votes_granted: Mutex<HashSet<NodeId>>,
    vote_generation: AtomicU64,
    leader_ready: Mutex<bool>,
    started: AtomicBool,
    transport: Mutex<Option<Arc<dyn Transport<K, V> + Send + Sync>>>,
    overlay: Mutex<Option<Arc<chaapar_core::net::DigraphOverlay>>>,
    commit_notify: Notify,
    read_notify: Notify,
    read_rounds: DashMap<u64, ReadRound>,
    next_read_id: AtomicU64,
    append_lock: AsyncMutex<()>,
    active_epoch: Mutex<ConfigurationEpoch>,
    active_members: Mutex<Option<BTreeSet<NodeId>>>,
    storage: Mutex<Option<PathBuf>>,
    raft_tail: Mutex<RaftTailState>,
    persist_calls: AtomicU64,
    fail_persist_call: AtomicU64,
    fail_persist_calls: Mutex<HashSet<u64>>,
    #[cfg(test)]
    fail_persist_after_write_call: AtomicU64,
    #[cfg(test)]
    persist_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    promotion_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    fault_manager: Arc<FaultManager>,
    commit_generation: AtomicU64,
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> Raft<K, V, L, B> {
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
        let active_epoch = fault_manager.active_epoch();
        let active_members = fault_manager
            .configuration()
            .map(|configuration| configuration.members.into_iter().collect());
        let raft = Arc::new(Self {
            id,
            cache,
            self_ref: Mutex::new(Weak::new()),
            current_term: Mutex::new(0),
            role: Mutex::new(Role::Follower),
            voted_for: Mutex::new(None),
            log: Mutex::new(Vec::new()),
            commit_index: Mutex::new(0),
            last_applied: Mutex::new(0),
            leader_id: Mutex::new(None),
            last_heartbeat: Mutex::new(Instant::now()),
            election_timeout: Mutex::new(Duration::from_millis(150)),
            next_index: DashMap::new(),
            match_index: DashMap::new(),
            votes_granted: Mutex::new(HashSet::new()),
            vote_generation: AtomicU64::new(0),
            leader_ready: Mutex::new(false),
            started: AtomicBool::new(false),
            transport: Mutex::new(None),
            overlay: Mutex::new(None),
            commit_notify: Notify::new(),
            read_notify: Notify::new(),
            read_rounds: DashMap::new(),
            next_read_id: AtomicU64::new(1),
            append_lock: AsyncMutex::new(()),
            active_epoch: Mutex::new(active_epoch),
            active_members: Mutex::new(active_members),
            storage: Mutex::new(None),
            raft_tail: Mutex::new(RaftTailState::default()),
            persist_calls: AtomicU64::new(0),
            fail_persist_call: AtomicU64::new(0),
            fail_persist_calls: Mutex::new(HashSet::new()),
            #[cfg(test)]
            fail_persist_after_write_call: AtomicU64::new(0),
            #[cfg(test)]
            persist_hook: Mutex::new(None),
            #[cfg(test)]
            promotion_hook: Mutex::new(None),
            fault_manager,
            commit_generation: AtomicU64::new(0),
        });
        *raft.self_ref.lock() = Arc::downgrade(&raft);
        raft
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

    fn durable_state(
        &self,
        current_term: u64,
        voted_for: Option<NodeId>,
        active_epoch: ConfigurationEpoch,
    ) -> PersistedRaftState {
        PersistedRaftState {
            current_term,
            voted_for,
            log: self.log.lock().clone(),
            commit_index: *self.commit_index.lock(),
            last_applied: *self.last_applied.lock(),
            active_epoch,
        }
    }

    fn persist_snapshot(&self, state: &PersistedRaftState) -> Result<(), ChaaparError> {
        match self.persist_snapshot_inner(state) {
            Ok(PersistenceOutcome::Durable) => Ok(()),
            Ok(outcome) => Err(ChaaparError::PersistenceOutcome {
                outcome,
                message: "unexpected non-durable successful persistence result".into(),
            }),
            Err(error) => {
                let PersistenceFailure { outcome, message } = error;
                let _ = self.fault_manager.handle_persistence_outcome(outcome);
                self.notify_commit_failure();
                Err(ChaaparError::PersistenceOutcome { outcome, message })
            }
        }
    }

    fn persist_snapshot_with_token(
        &self,
        state: &PersistedRaftState,
        service_token: ServiceToken,
    ) -> Result<(), ChaaparError> {
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        self.persist_snapshot(state)?;
        if let Err(error) = self.fault_manager.revalidate(service_token) {
            return Err(self.mark_indeterminate(format!(
                "raft durable state was committed before token revalidation failed: {error}"
            )));
        }
        Ok(())
    }

    fn persist_snapshot_inner(
        &self,
        state: &PersistedRaftState,
    ) -> Result<PersistenceOutcome, PersistenceFailure> {
        #[cfg(test)]
        let persist_hook = self.persist_hook.lock().clone();
        #[cfg(test)]
        if let Some(persist_hook) = persist_hook {
            persist_hook();
        }
        let call = self.persist_calls.fetch_add(1, Ordering::Relaxed) + 1;
        if self.fail_persist_call.load(Ordering::Relaxed) == call
            || self.fail_persist_calls.lock().contains(&call)
        {
            return Err(PersistenceFailure::new(
                PersistenceOutcome::NotWritten,
                "injected persistence failure",
            ));
        }
        let Some(path) = self.storage.lock().clone() else {
            return Ok(PersistenceOutcome::Durable);
        };
        let bytes = bincode::serialize(state).map_err(|error| {
            PersistenceFailure::new(PersistenceOutcome::NotWritten, error.to_string())
        })?;
        let mut raft_tail = self.raft_tail.lock();
        let temporary = path.with_extension("tmp");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .map_err(|error| {
                PersistenceFailure::new(PersistenceOutcome::NotWritten, error.to_string())
            })?;
        file.write_all(&bytes).map_err(|error| {
            PersistenceFailure::new(PersistenceOutcome::NotWritten, error.to_string())
        })?;
        file.sync_data().map_err(|error| {
            PersistenceFailure::new(PersistenceOutcome::NotWritten, error.to_string())
        })?;
        std::fs::rename(&temporary, &path).map_err(|error| {
            PersistenceFailure::new(PersistenceOutcome::Indeterminate, error.to_string())
        })?;
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        std::fs::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| {
                PersistenceFailure::new(PersistenceOutcome::Indeterminate, error.to_string())
            })?;
        raft_tail.snapshot_bytes = bytes.len() as u64;
        raft_tail.bytes = 0;
        Ok(PersistenceOutcome::Durable)
    }

    fn persist_tail_append_inner(
        &self,
        start_index: u64,
        entries: &[RaftEntry],
        commit_index: u64,
    ) -> Result<Option<PersistenceOutcome>, PersistenceFailure> {
        let Some(path) = self.storage.lock().clone() else {
            #[cfg(test)]
            let persist_hook = self.persist_hook.lock().clone();
            #[cfg(test)]
            if let Some(persist_hook) = persist_hook {
                persist_hook();
            }
            let call = self.persist_calls.fetch_add(1, Ordering::Relaxed) + 1;
            if self.fail_persist_call.load(Ordering::Relaxed) == call
                || self.fail_persist_calls.lock().contains(&call)
            {
                return Err(PersistenceFailure::new(
                    PersistenceOutcome::NotWritten,
                    "injected persistence failure",
                ));
            }
            return Ok(Some(PersistenceOutcome::Durable));
        };
        if !path.exists() || entries.is_empty() {
            return Ok(None);
        }
        let append = RaftTailAppend {
            start_index,
            entries: entries.to_vec(),
            commit_index,
        };
        let payload = bincode::serialize(&append).map_err(|error| {
            PersistenceFailure::new(PersistenceOutcome::NotWritten, error.to_string())
        })?;
        if payload.len() > RAFT_TAIL_MAX_BYTES {
            return Ok(None);
        }
        let mut frame = Vec::with_capacity(payload.len() + 12);
        let length = (payload.len() as u32).to_le_bytes();
        frame.extend_from_slice(&length);
        frame.extend_from_slice(&checksum(&length).to_le_bytes());
        frame.extend_from_slice(&payload);
        let frame_checksum = checksum(&frame);
        frame.extend_from_slice(&frame_checksum.to_le_bytes());

        let mut raft_tail = self.raft_tail.lock();
        if raft_tail.bytes.saturating_add(frame.len()) > RAFT_TAIL_MAX_BYTES {
            return Ok(None);
        }

        #[cfg(test)]
        let persist_hook = self.persist_hook.lock().clone();
        #[cfg(test)]
        if let Some(persist_hook) = persist_hook {
            persist_hook();
        }
        let call = self.persist_calls.fetch_add(1, Ordering::Relaxed) + 1;
        if self.fail_persist_call.load(Ordering::Relaxed) == call
            || self.fail_persist_calls.lock().contains(&call)
        {
            return Err(PersistenceFailure::new(
                PersistenceOutcome::NotWritten,
                "injected persistence failure",
            ));
        }

        let expected_len = raft_tail
            .snapshot_bytes
            .saturating_add(raft_tail.bytes as u64);
        let file_len = std::fs::metadata(&path)
            .map_err(|error| {
                PersistenceFailure::new(PersistenceOutcome::Indeterminate, error.to_string())
            })?
            .len();
        if file_len != expected_len {
            return Err(PersistenceFailure::new(
                PersistenceOutcome::Indeterminate,
                "raft state file changed outside the tail append path",
            ));
        }
        let mut file = OpenOptions::new()
            .append(true)
            .open(&path)
            .map_err(|error| {
                let outcome = if error.kind() == std::io::ErrorKind::NotFound {
                    PersistenceOutcome::Indeterminate
                } else {
                    PersistenceOutcome::NotWritten
                };
                PersistenceFailure::new(outcome, error.to_string())
            })?;
        file.write_all(&frame).map_err(|error| {
            PersistenceFailure::new(PersistenceOutcome::Indeterminate, error.to_string())
        })?;
        #[cfg(test)]
        if self.fail_persist_after_write_call.load(Ordering::Relaxed) == call {
            return Err(PersistenceFailure::new(
                PersistenceOutcome::Indeterminate,
                "injected tail fsync failure",
            ));
        }
        file.sync_data().map_err(|error| {
            PersistenceFailure::new(PersistenceOutcome::Indeterminate, error.to_string())
        })?;
        raft_tail.bytes += frame.len();
        Ok(Some(PersistenceOutcome::Durable))
    }

    fn persist_tail_append(
        &self,
        start_index: u64,
        entries: &[RaftEntry],
        commit_index: u64,
    ) -> Result<bool, ChaaparError> {
        match self.persist_tail_append_inner(start_index, entries, commit_index) {
            Ok(Some(PersistenceOutcome::Durable)) => Ok(true),
            Ok(Some(outcome)) => Err(ChaaparError::PersistenceOutcome {
                outcome,
                message: "unexpected non-durable successful tail persistence result".into(),
            }),
            Ok(None) => Ok(false),
            Err(error) => {
                let PersistenceFailure { outcome, message } = error;
                let _ = self.fault_manager.handle_persistence_outcome(outcome);
                self.notify_commit_failure();
                Err(ChaaparError::PersistenceOutcome { outcome, message })
            }
        }
    }

    fn prepare_tail_append(&self, service_token: ServiceToken) -> Result<(), ChaaparError> {
        let Some(path) = self.storage.lock().clone() else {
            return Ok(());
        };
        if path.exists() {
            return Ok(());
        }
        let state = self.durable_state(
            *self.current_term.lock(),
            *self.voted_for.lock(),
            service_token.epoch,
        );
        self.persist_snapshot_with_token(&state, service_token)
    }

    fn persist_state(&self) -> Result<(), ChaaparError> {
        let state = self.durable_state(
            *self.current_term.lock(),
            *self.voted_for.lock(),
            *self.active_epoch.lock(),
        );
        self.persist_snapshot(&state)
    }

    fn persist_state_with_token(&self, service_token: ServiceToken) -> Result<(), ChaaparError> {
        let state = self.durable_state(
            *self.current_term.lock(),
            *self.voted_for.lock(),
            service_token.epoch,
        );
        self.persist_snapshot_with_token(&state, service_token)
    }

    fn persist_term_vote(
        &self,
        current_term: u64,
        voted_for: Option<NodeId>,
    ) -> Result<(), ChaaparError> {
        let state = self.durable_state(current_term, voted_for, *self.active_epoch.lock());
        self.persist_snapshot(&state)
    }

    fn persist_epoch(&self, active_epoch: ConfigurationEpoch) -> Result<(), ChaaparError> {
        let state = self.durable_state(
            *self.current_term.lock(),
            *self.voted_for.lock(),
            active_epoch,
        );
        self.persist_snapshot(&state)
    }

    fn unavailable_error(reason: impl Into<String>) -> ChaaparError {
        ChaaparError::ConsensusFailure(format!("replica unavailable: {}", reason.into()))
    }

    fn persistence_outcome(error: &ChaaparError) -> Option<PersistenceOutcome> {
        match error {
            ChaaparError::PersistenceOutcome { outcome, .. } => Some(*outcome),
            _ => None,
        }
    }

    pub fn fault_manager(&self) -> Arc<FaultManager> {
        self.fault_manager.clone()
    }

    fn ensure_service(
        &self,
        epoch: ConfigurationEpoch,
    ) -> Result<chaapar_core::ServiceToken, ChaaparError> {
        self.fault_manager
            .acquire_service_token(epoch)
            .map_err(|error| Self::unavailable_error(error.to_string()))
    }

    fn notify_commit_failure(&self) {
        self.commit_generation.fetch_add(1, Ordering::AcqRel);
        self.commit_notify.notify_waiters();
        self.read_notify.notify_waiters();
    }

    fn mark_unavailable(&self, reason: impl Into<String>) -> ChaaparError {
        self.mark_fault(LocalFault::Other(reason.into()))
    }

    fn mark_decode(&self, reason: impl Into<String>) -> ChaaparError {
        self.mark_fault(LocalFault::Decode(reason.into()))
    }

    fn mark_apply(&self, reason: impl Into<String>) -> ChaaparError {
        self.mark_fault(LocalFault::Apply(reason.into()))
    }

    fn mark_fault(&self, fault: LocalFault) -> ChaaparError {
        let reason = fault.to_string();
        self.fault_manager.report_local_fault(fault);
        self.notify_commit_failure();
        Self::unavailable_error(reason)
    }

    fn mark_indeterminate(&self, reason: impl Into<String>) -> ChaaparError {
        let reason = reason.into();
        self.fault_manager
            .report_local_fault(chaapar_core::LocalFault::Persistence(
                PersistenceOutcome::Indeterminate,
            ));
        self.notify_commit_failure();
        ChaaparError::PersistenceOutcome {
            outcome: PersistenceOutcome::Indeterminate,
            message: reason,
        }
    }

    #[cfg(test)]
    fn fail_persist_on_call(&self, call: u64) {
        self.fail_persist_call.store(call, Ordering::Relaxed);
    }

    #[cfg(test)]
    fn fail_persist_on_calls(&self, calls: &[u64]) {
        self.fail_persist_calls.lock().extend(calls.iter().copied());
    }

    #[cfg(test)]
    fn fail_tail_sync_on_call(&self, call: u64) {
        self.fail_persist_after_write_call
            .store(call, Ordering::Relaxed);
    }

    #[cfg(test)]
    fn set_persist_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.persist_hook.lock() = Some(hook);
    }

    #[cfg(test)]
    fn set_promotion_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.promotion_hook.lock() = Some(hook);
    }

    #[cfg(test)]
    fn run_promotion_hook(&self) {
        if let Some(hook) = self.promotion_hook.lock().take() {
            hook();
        }
    }

    fn replay_raft_tail(
        &self,
        path: &Path,
        bytes: &[u8],
        snapshot_len: usize,
        state: &mut PersistedRaftState,
    ) -> Result<usize, ChaaparError> {
        let tail_len = bytes.len().saturating_sub(snapshot_len);
        if tail_len > RAFT_TAIL_MAX_BYTES {
            return Err(self.mark_decode("raft tail exceeds its size bound"));
        }
        // Incomplete final frames are unacknowledged: append responses follow sync_data.
        let mut offset = snapshot_len;
        while offset < bytes.len() {
            let remaining = bytes.len() - offset;
            if remaining < 8 {
                break;
            }
            let length_bytes = &bytes[offset..offset + 4];
            let payload_len =
                u32::from_le_bytes(length_bytes.try_into().expect("fixed-width slice")) as usize;
            let length_checksum = u32::from_le_bytes(
                bytes[offset + 4..offset + 8]
                    .try_into()
                    .expect("fixed-width slice"),
            );
            if checksum(length_bytes) != length_checksum
                || payload_len == 0
                || payload_len > RAFT_TAIL_MAX_BYTES
            {
                return Err(self.mark_decode("raft tail frame has a corrupt length"));
            }
            let frame_len = payload_len + 12;
            if remaining < frame_len {
                break;
            }
            let payload_start = offset + 8;
            let payload_end = payload_start + payload_len;
            let expected_checksum = u32::from_le_bytes(
                bytes[payload_end..payload_end + 4]
                    .try_into()
                    .expect("fixed-width slice"),
            );
            let payload = &bytes[payload_start..payload_end];
            if checksum(&bytes[offset..payload_end]) != expected_checksum {
                return Err(self.mark_decode("raft tail frame checksum mismatch"));
            }
            let append: RaftTailAppend = bincode::deserialize(payload).map_err(|error| {
                self.mark_decode(format!("raft tail frame decode failed: {error}"))
            })?;
            let expected_start = state.log.len() as u64 + 1;
            let resulting_len = state.log.len() as u64 + append.entries.len() as u64;
            if append.entries.is_empty()
                || append.start_index != expected_start
                || append.commit_index < state.commit_index
                || append.commit_index > resulting_len
            {
                return Err(self.mark_decode("raft tail frame is inconsistent with snapshot"));
            }
            state.log.extend(append.entries);
            state.commit_index = append.commit_index;
            offset += frame_len;
        }

        if offset < bytes.len() {
            let file = OpenOptions::new().write(true).open(path).map_err(|error| {
                self.mark_unavailable(format!("raft tail repair open failed: {error}"))
            })?;
            file.set_len(offset as u64)
                .and_then(|()| file.sync_data())
                .map_err(|error| {
                    self.mark_unavailable(format!("raft tail repair failed: {error}"))
                })?;
        }
        Ok(offset - snapshot_len)
    }

    fn restore_state(&self) -> Result<(), ChaaparError> {
        let Some(path) = self.storage.lock().clone() else {
            return Ok(());
        };
        let (state, snapshot_bytes, tail_bytes) = if path.exists() {
            let bytes = std::fs::read(&path).map_err(|error| {
                self.mark_unavailable(format!("raft state read failed: {error}"))
            })?;
            let mut cursor = std::io::Cursor::new(bytes.as_slice());
            let mut state: PersistedRaftState = bincode::deserialize_from(&mut cursor)
                .map_err(|error| self.mark_decode(format!("raft state decode failed: {error}")))?;
            let snapshot_len = cursor.position() as usize;
            if state.commit_index > state.log.len() as u64
                || state.last_applied > state.commit_index
            {
                return Err(self.mark_apply("raft state has an invalid committed or applied index"));
            }
            let tail_bytes = self.replay_raft_tail(&path, &bytes, snapshot_len, &mut state)?;
            (state, snapshot_len as u64, tail_bytes)
        } else {
            let state = self.durable_state(
                *self.current_term.lock(),
                *self.voted_for.lock(),
                *self.active_epoch.lock(),
            );
            (state, 0, 0)
        };
        if state.commit_index > state.log.len() as u64 {
            return Err(self.mark_apply("raft tail has an invalid committed index"));
        }
        {
            let mut raft_tail = self.raft_tail.lock();
            raft_tail.snapshot_bytes = snapshot_bytes;
            raft_tail.bytes = tail_bytes;
        }
        *self.current_term.lock() = state.current_term;
        *self.voted_for.lock() = state.voted_for;
        *self.log.lock() = state.log;
        *self.commit_index.lock() = state.commit_index;
        *self.active_epoch.lock() = state.active_epoch;
        // A restarted cache is empty even when the durable log is committed.
        // Re-apply the committed prefix before the node participates.
        *self.last_applied.lock() = 0;
        self.apply_committed()?;
        Ok(())
    }

    fn log_term_at(&self, idx: u64) -> u64 {
        if idx == 0 {
            return 0;
        }
        let log = self.log.lock();
        if (idx as usize) <= log.len() {
            log[idx as usize - 1].term
        } else {
            u64::MAX
        }
    }

    fn last_log_index(&self) -> u64 {
        self.log.lock().len() as u64
    }

    fn last_log_term(&self) -> u64 {
        let idx = self.last_log_index();
        self.log_term_at(idx)
    }

    fn reset_election_timeout(&self) {
        let mut rng = rand::thread_rng();
        let ms = rng.gen_range(150..300);
        *self.election_timeout.lock() = Duration::from_millis(ms);
    }

    fn transition_term(
        &self,
        term: u64,
        role: Role,
        voted_for: Option<NodeId>,
        leader: Option<NodeId>,
    ) -> Result<(), ChaaparError> {
        self.persist_term_vote(term, voted_for)?;
        *self.current_term.lock() = term;
        *self.role.lock() = role;
        *self.voted_for.lock() = voted_for;
        *self.leader_id.lock() = leader;
        *self.leader_ready.lock() = false;
        if role != Role::Candidate {
            self.votes_granted.lock().clear();
        }
        self.vote_generation.fetch_add(1, Ordering::AcqRel);
        self.notify_commit_failure();
        Ok(())
    }

    fn become_follower(&self, term: u64, leader: Option<NodeId>) -> Result<(), ChaaparError> {
        self.transition_term(term, Role::Follower, None, leader)?;
        *self.last_heartbeat.lock() = Instant::now();
        self.reset_election_timeout();
        Ok(())
    }

    fn peers(&self) -> Vec<NodeId> {
        if let Some(members) = self.active_members.lock().clone() {
            return members
                .into_iter()
                .filter(|member| *member != self.id)
                .collect();
        }
        self.overlay
            .lock()
            .as_ref()
            .map(|o| o.out_edges(self.id))
            .unwrap_or_default()
    }

    fn install_configuration(&self, configuration: &Configuration) {
        let members: BTreeSet<_> = configuration.members.iter().copied().collect();
        *self.active_members.lock() = Some(members.clone());
        let Some(overlay) = self.overlay.lock().clone() else {
            return;
        };
        let default_edges: Vec<_> = members
            .iter()
            .copied()
            .filter(|member| *member != self.id)
            .collect();
        for member in members {
            let edges = configuration
                .edges
                .get(&member)
                .cloned()
                .unwrap_or_else(|| default_edges.clone());
            overlay.set_out_edges(member, edges);
        }
    }

    fn majority(&self, peers: &[NodeId]) -> usize {
        let total = peers.len() + 1;
        total / 2 + 1
    }

    async fn handle_request_vote(
        &self,
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
        service_token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        let _append_guard = self.append_lock.lock().await;
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        let current_term = *self.current_term.lock();
        if term < current_term {
            self.fault_manager
                .revalidate(service_token)
                .map_err(|error| Self::unavailable_error(error.to_string()))?;
            return Ok(vec![ConsensusMessage::RequestVoteResponse {
                term: current_term,
                vote_granted: false,
                from: self.id,
            }]);
        }

        let up_to_date = {
            let my_last_term = self.last_log_term();
            let my_last_index = self.last_log_index();
            (last_log_term > my_last_term)
                || (last_log_term == my_last_term && last_log_index >= my_last_index)
        };

        let higher_term = term > current_term;
        let previous_vote = if higher_term {
            None
        } else {
            *self.voted_for.lock()
        };
        let can_vote = previous_vote.is_none() || previous_vote.as_ref() == Some(&candidate_id);
        let vote_granted = can_vote && up_to_date;
        let proposed_vote = if vote_granted {
            Some(candidate_id)
        } else {
            previous_vote
        };
        if higher_term || proposed_vote != previous_vote {
            self.persist_term_vote(term, proposed_vote)?;
            *self.current_term.lock() = term;
            if higher_term {
                *self.role.lock() = Role::Follower;
                *self.leader_id.lock() = None;
                *self.leader_ready.lock() = false;
                self.votes_granted.lock().clear();
                self.vote_generation.fetch_add(1, Ordering::AcqRel);
            }
            *self.voted_for.lock() = proposed_vote;
            if higher_term {
                self.notify_commit_failure();
            }
        }
        if vote_granted {
            *self.last_heartbeat.lock() = Instant::now();
            self.reset_election_timeout();
        }

        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        Ok(vec![ConsensusMessage::RequestVoteResponse {
            term,
            vote_granted,
            from: self.id,
        }])
    }

    async fn handle_append_entries(
        &self,
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<RaftEntry>,
        leader_commit: u64,
        read_id: u64,
        service_token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        let _append_guard = self.append_lock.lock().await;
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        let current_term = *self.current_term.lock();
        if term < current_term {
            self.fault_manager
                .revalidate(service_token)
                .map_err(|error| Self::unavailable_error(error.to_string()))?;
            return Ok(vec![ConsensusMessage::AppendEntriesResponse {
                term: current_term,
                success: false,
                match_index: 0,
                from: self.id,
                read_id,
            }]);
        }

        if term > current_term {
            self.transition_term(term, Role::Follower, None, Some(leader_id))?;
        } else if *self.role.lock() != Role::Follower {
            let voted_for = *self.voted_for.lock();
            self.transition_term(term, Role::Follower, voted_for, Some(leader_id))?;
        }
        *self.leader_id.lock() = Some(leader_id);
        *self.last_heartbeat.lock() = Instant::now();
        self.fault_manager.renew(leader_id);
        self.reset_election_timeout();

        let my_term_at_prev = self.log_term_at(prev_log_index);
        if my_term_at_prev != prev_log_term {
            let last_index = self.last_log_index();
            let response_term = *self.current_term.lock();
            self.fault_manager
                .revalidate(service_token)
                .map_err(|error| Self::unavailable_error(error.to_string()))?;
            return Ok(vec![ConsensusMessage::AppendEntriesResponse {
                term: response_term,
                success: false,
                // The existing wire field is also the conflict hint: retry
                // from the follower's durable suffix instead of blindly
                // walking one entry at a time.
                match_index: last_index,
                from: self.id,
                read_id,
            }]);
        }

        let (has_tail_append, has_conflict) = {
            let log = self.log.lock();
            let mut idx = prev_log_index as usize;
            let mut has_tail_append = false;
            let mut has_conflict = false;
            for entry in &entries {
                idx += 1;
                if idx <= log.len() {
                    if log[idx - 1].term != entry.term {
                        has_conflict = true;
                        break;
                    }
                } else {
                    has_tail_append = true;
                }
            }
            (has_tail_append, has_conflict)
        };
        if has_tail_append && !has_conflict {
            self.prepare_tail_append(service_token)?;
        }

        // Keep rollback data only for the replaced suffix. Persistence still
        // snapshots and serializes the full log on the fallback path.
        let old_len = self.last_log_index() as usize;
        let old_commit = *self.commit_index.lock();
        let mut replaced_suffix = None;
        let mut appended_entries = Vec::new();
        let mut log_changed = false;
        {
            let mut log = self.log.lock();
            let mut idx = prev_log_index as usize;
            for entry in entries {
                idx += 1;
                if log.len() >= idx {
                    if log[idx - 1].term != entry.term {
                        if idx as u64 <= old_commit {
                            return Err(self.mark_unavailable(
                                "append attempted to overwrite a committed raft entry",
                            ));
                        }
                        replaced_suffix = Some((idx - 1, log.split_off(idx - 1)));
                        log.push(entry);
                        log_changed = true;
                    }
                } else {
                    appended_entries.push(entry.clone());
                    log.push(entry);
                    log_changed = true;
                }
            }
        }

        let last_index = self.last_log_index();
        let mut ci = self.commit_index.lock();
        // An older in-flight append must not record a regressing commit in the tail.
        let new_commit = (*ci).max(leader_commit.min(last_index));
        let commit_changed = new_commit > *ci;
        if commit_changed {
            *ci = new_commit;
        }
        drop(ci);

        if log_changed || commit_changed {
            let persisted = if replaced_suffix.is_none() && !appended_entries.is_empty() {
                match self.persist_tail_append(old_len as u64 + 1, &appended_entries, new_commit) {
                    Ok(true) => Ok(()),
                    Ok(false) => self.persist_state(),
                    Err(error) => Err(error),
                }
            } else {
                self.persist_state()
            };
            if let Err(error) = persisted {
                if Self::persistence_outcome(&error) == Some(PersistenceOutcome::NotWritten) {
                    let mut log = self.log.lock();
                    if let Some((replaced_at, suffix)) = replaced_suffix {
                        log.truncate(replaced_at);
                        log.extend(suffix);
                    } else {
                        log.truncate(old_len);
                    }
                    *self.commit_index.lock() = old_commit;
                }
                return Err(error);
            }
        }
        self.apply_committed()?;

        let response_term = *self.current_term.lock();

        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;

        Ok(vec![ConsensusMessage::AppendEntriesResponse {
            term: response_term,
            success: true,
            match_index: self.last_log_index(),
            from: self.id,
            read_id,
        }])
    }

    fn encode_put(key: Key<K>, value: Value<V>) -> Result<Vec<u8>, ChaaparError> {
        bincode::serialize(&RaftCommand::<K, V>::Put { key, value })
            .map_err(|e| ChaaparError::Serde(format!("{e}")))
    }

    fn encode_noop() -> Result<Vec<u8>, ChaaparError> {
        bincode::serialize(&RaftCommand::<K, V>::Noop)
            .map_err(|e| ChaaparError::Serde(format!("{e}")))
    }

    fn decode_cmd(data: &[u8]) -> Result<RaftCommand<K, V>, ChaaparError> {
        bincode::deserialize::<RaftCommand<K, V>>(data)
            .map_err(|e| ChaaparError::Serde(format!("{e}")))
    }

    fn apply_committed(&self) -> Result<(), ChaaparError> {
        let mut last_applied = self.last_applied.lock();
        let commit_index = *self.commit_index.lock();
        while *last_applied < commit_index {
            let next_index = *last_applied + 1;
            let entry = {
                let log = self.log.lock();
                let Some(entry) = log.get(next_index as usize - 1) else {
                    return Err(self.mark_apply(format!(
                        "committed index {next_index} is missing from the raft log"
                    )));
                };
                entry.clone()
            };
            let command = match Self::decode_cmd(&entry.data) {
                Ok(command) => command,
                Err(error) => {
                    return Err(self.mark_decode(format!("commit apply failed: {error}")));
                }
            };
            match command {
                RaftCommand::Put { key, value } => {
                    self.cache.put(key, value);
                }
                RaftCommand::Noop => {}
            }
            *last_applied = next_index;
        }
        self.commit_notify.notify_waiters();
        Ok(())
    }

    async fn send_append_entries(&self, peer: NodeId, read_id: u64) -> Result<(), ChaaparError> {
        let token = self.ensure_service(*self.active_epoch.lock())?;
        let _append_guard = self.append_lock.lock().await;
        if *self.role.lock() != Role::Leader {
            return Err(ChaaparError::ConsensusFailure("not leader".into()));
        }
        self.send_append_entries_with_token_locked(peer, read_id, token)
            .await
    }

    async fn send_append_entries_with_token_locked(
        &self,
        peer: NodeId,
        read_id: u64,
        token: ServiceToken,
    ) -> Result<(), ChaaparError> {
        self.fault_manager
            .revalidate(token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        let transport = self.transport.lock().clone().ok_or_else(|| {
            ChaaparError::ConsensusFailure("raft transport not initialized".into())
        })?;

        let term = *self.current_term.lock();
        let commit_index = *self.commit_index.lock();
        let last_index = self.last_log_index();
        let next_index = self
            .next_index
            .get(&peer)
            .map(|entry| *entry.value())
            .unwrap_or(last_index + 1);
        let next_index = next_index.clamp(1, last_index.saturating_add(1));
        let prev = next_index.saturating_sub(1);
        let prev_term = self.log_term_at(prev);
        let entries = if next_index == 0 {
            vec![]
        } else {
            let log = self.log.lock();
            log[(next_index as usize - 1)..].to_vec()
        };

        self.fault_manager
            .revalidate(token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        let send = transport.send(
            peer,
            Message::VersionedConsensus(ConsensusEnvelope {
                epoch: token.epoch,
                message: ConsensusMessage::AppendEntries {
                    term,
                    leader_id: self.id,
                    prev_log_index: prev,
                    prev_log_term: prev_term,
                    entries,
                    leader_commit: commit_index,
                    read_id,
                },
            }),
        );
        tokio::pin!(send);
        let wait_for_fault = self.fault_manager.wait_for_token_change(token);
        tokio::pin!(wait_for_fault);
        let send_result = tokio::select! {
            result = &mut send => result,
            result = &mut wait_for_fault => {
                let reason = match result {
                    Ok(()) => "service token changed".to_string(),
                    Err(error) => error.to_string(),
                };
                return Err(Self::unavailable_error(reason));
            }
        };
        send_result.map_err(|e| ChaaparError::Network(format!("{e}")))?;
        self.fault_manager
            .revalidate(token)
            .map_err(|error| Self::unavailable_error(error.to_string()))
    }

    fn update_leader_indices(&self, peer: NodeId, match_index: u64) {
        let match_index = match_index.min(self.last_log_index());
        self.match_index.insert(peer, match_index);
        self.next_index.insert(peer, match_index.saturating_add(1));
    }

    fn retaining_replicas(&self, index: u64, peers: &[NodeId]) -> Vec<NodeId> {
        let mut replicas = vec![self.id];
        replicas.extend(peers.iter().copied().filter(|peer| {
            self.match_index
                .get(peer)
                .is_some_and(|match_index| *match_index >= index)
        }));
        replicas
    }

    fn read_round_ready(&self, read_id: u64, peers: &[NodeId]) -> bool {
        let quorum = self.majority(peers);
        self.read_rounds
            .get(&read_id)
            .is_some_and(|round| round.acknowledgements.len() >= quorum)
    }

    #[cfg(test)]
    fn maybe_advance_commit(&self, peers: &[NodeId]) -> Result<(), ChaaparError> {
        let token = self.ensure_service(*self.active_epoch.lock())?;
        self.maybe_advance_commit_with_token_locked(peers, token)
    }

    fn maybe_advance_commit_with_token_locked(
        &self,
        peers: &[NodeId],
        service_token: ServiceToken,
    ) -> Result<(), ChaaparError> {
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        if *self.role.lock() != Role::Leader {
            return Ok(());
        }
        let mut match_indexes: Vec<u64> = peers
            .iter()
            .map(|peer| {
                self.match_index
                    .get(peer)
                    .map(|entry| *entry.value())
                    .unwrap_or(0)
            })
            .collect();
        match_indexes.push(self.last_log_index());
        match_indexes.sort_unstable();
        let quorum_index = match_indexes[match_indexes.len() - self.majority(peers)];
        let current_term = *self.current_term.lock();
        if quorum_index > *self.commit_index.lock()
            && self.log_term_at(quorum_index) == current_term
        {
            let old_commit = *self.commit_index.lock();
            let old_ready = *self.leader_ready.lock();
            *self.commit_index.lock() = quorum_index;
            *self.leader_ready.lock() = true;
            let mut state = self.durable_state(
                *self.current_term.lock(),
                *self.voted_for.lock(),
                service_token.epoch,
            );
            state.commit_index = quorum_index;
            if let Err(error) = self.persist_snapshot_with_token(&state, service_token) {
                if Self::persistence_outcome(&error) != Some(PersistenceOutcome::Indeterminate) {
                    *self.commit_index.lock() = old_commit;
                    *self.leader_ready.lock() = old_ready;
                } else {
                    self.apply_committed()?;
                }
                self.notify_commit_failure();
                return Err(error);
            }
            self.apply_committed()?;
        }
        Ok(())
    }

    async fn start_election(&self) -> Result<(), ChaaparError> {
        let service_token = self.ensure_service(*self.active_epoch.lock())?;
        let _append_guard = self.append_lock.lock().await;
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        let peers = self.peers();
        let cur_term = *self.current_term.lock() + 1;
        self.transition_term(cur_term, Role::Candidate, Some(self.id), None)?;
        self.votes_granted.lock().clear();
        self.votes_granted.lock().insert(self.id);
        let vote_generation = self.vote_generation.load(Ordering::Acquire);
        *self.last_heartbeat.lock() = Instant::now();
        self.reset_election_timeout();

        if peers.is_empty() {
            self.become_leader_with_token_locked(&peers, service_token, cur_term, vote_generation)
                .await?;
            return Ok(());
        }

        let last_log_index = self.last_log_index();
        let last_log_term = self.last_log_term();
        let transport = { self.transport.lock().clone() };
        drop(_append_guard);

        let validate_election = || {
            self.fault_manager
                .revalidate(service_token)
                .map_err(|error| Self::unavailable_error(error.to_string()))?;
            if !matches!(
                *self.role.lock(),
                Role::Candidate | Role::Promoting | Role::Leader
            ) || *self.current_term.lock() != cur_term
                || self.vote_generation.load(Ordering::Acquire) != vote_generation
                || *self.active_epoch.lock() != service_token.epoch
            {
                return Err(Self::unavailable_error("election was invalidated"));
            }
            Ok(())
        };
        validate_election()?;

        if let Some(transport) = transport {
            let mut sends = tokio::task::JoinSet::new();
            for peer in peers.iter().copied() {
                let transport = transport.clone();
                let message = versioned_consensus(
                    service_token.epoch,
                    ConsensusMessage::RequestVote {
                        term: cur_term,
                        candidate_id: self.id,
                        last_log_index,
                        last_log_term,
                    },
                );
                sends.spawn(async move {
                    let result = match tokio::time::timeout(
                        Duration::from_millis(100),
                        transport.send(peer, message),
                    )
                    .await
                    {
                        Ok(result) => result,
                        Err(_) => Err(chaapar_core::transport::TransportError::Network(
                            "request vote send timed out".into(),
                        )),
                    };
                    (peer, result)
                });
            }

            let wait_for_fault = self.fault_manager.wait_for_token_change(service_token);
            tokio::pin!(wait_for_fault);
            while !sends.is_empty() {
                tokio::select! {
                    result = sends.join_next() => {
                        let Some(result) = result else { break };
                        let (peer, send_result) = result.map_err(|error| {
                            Self::unavailable_error(format!("request vote task failed: {error}"))
                        })?;
                        validate_election()?;
                        if let Err(error) = send_result {
                            self.fault_manager.suspect(
                                peer,
                                chaapar_core::FaultObservation::TransportFailure(error.to_string()),
                            );
                        }
                    }
                    result = &mut wait_for_fault => {
                        let reason = match result {
                            Ok(()) => "service token changed".to_string(),
                            Err(error) => error.to_string(),
                        };
                        return Err(Self::unavailable_error(reason));
                    }
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {
                        validate_election()?;
                    }
                }
            }
        }
        validate_election()?;
        Ok(())
    }

    #[cfg(test)]
    async fn become_leader(&self, peers: &[NodeId]) -> Result<(), ChaaparError> {
        let token = self.ensure_service(*self.active_epoch.lock())?;
        let _append_guard = self.append_lock.lock().await;
        let term = *self.current_term.lock();
        let vote_generation = self.vote_generation.load(Ordering::Acquire);
        self.become_leader_with_token_locked(peers, token, term, vote_generation)
            .await
    }

    fn rollback_leadership(
        &self,
        previous_role: Role,
        previous_leader: Option<NodeId>,
        previous_ready: bool,
        previous_commit: u64,
        previous_last_applied: u64,
        previous_log: &[RaftEntry],
        previous_next_index: &HashMap<NodeId, u64>,
        previous_match_index: &HashMap<NodeId, u64>,
        persist: bool,
    ) -> Result<(), ChaaparError> {
        if persist {
            let state = PersistedRaftState {
                current_term: *self.current_term.lock(),
                voted_for: *self.voted_for.lock(),
                log: previous_log.to_vec(),
                commit_index: previous_commit,
                last_applied: previous_last_applied,
                active_epoch: *self.active_epoch.lock(),
            };
            self.persist_snapshot(&state)?;
        }
        *self.role.lock() = previous_role;
        *self.leader_id.lock() = previous_leader;
        *self.leader_ready.lock() = previous_ready;
        *self.commit_index.lock() = previous_commit;
        *self.last_applied.lock() = previous_last_applied;
        *self.log.lock() = previous_log.to_vec();
        self.next_index.clear();
        for (peer, index) in previous_next_index {
            self.next_index.insert(*peer, *index);
        }
        self.match_index.clear();
        for (peer, index) in previous_match_index {
            self.match_index.insert(*peer, *index);
        }
        Ok(())
    }

    fn rollback_leadership_with_error(
        &self,
        previous_role: Role,
        previous_leader: Option<NodeId>,
        previous_ready: bool,
        previous_commit: u64,
        previous_last_applied: u64,
        previous_log: &[RaftEntry],
        previous_next_index: &HashMap<NodeId, u64>,
        previous_match_index: &HashMap<NodeId, u64>,
        persist: bool,
        error: ChaaparError,
    ) -> Result<(), ChaaparError> {
        if self.fault_manager.lifecycle() == chaapar_core::ReplicaLifecycle::Faulted {
            return Err(error);
        }
        if let Err(rollback_error) = self.rollback_leadership(
            previous_role,
            previous_leader,
            previous_ready,
            previous_commit,
            previous_last_applied,
            previous_log,
            previous_next_index,
            previous_match_index,
            persist,
        ) {
            return Err(self.mark_indeterminate(format!(
                "raft leadership rollback was indeterminate: {rollback_error}"
            )));
        }
        Err(error)
    }

    fn validate_promotion_locked(
        &self,
        peers: &[NodeId],
        service_token: ServiceToken,
        expected_term: u64,
        expected_vote_generation: u64,
        expected_role: Role,
    ) -> Result<(), ChaaparError> {
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        if *self.role.lock() != expected_role
            || *self.current_term.lock() != expected_term
            || self.vote_generation.load(Ordering::Acquire) != expected_vote_generation
            || *self.active_epoch.lock() != service_token.epoch
            || *self.voted_for.lock() != Some(self.id)
            || self.votes_granted.lock().len() < self.majority(peers)
        {
            return Err(Self::unavailable_error(
                "leadership promotion was invalidated",
            ));
        }
        Ok(())
    }

    async fn become_leader_with_token_locked(
        &self,
        peers: &[NodeId],
        service_token: ServiceToken,
        expected_term: u64,
        expected_vote_generation: u64,
    ) -> Result<(), ChaaparError> {
        let result = self
            .promote_leader_locked(
                peers,
                service_token,
                expected_term,
                expected_vote_generation,
            )
            .await;
        if result.is_err() {
            self.notify_commit_failure();
        }
        result
    }

    async fn promote_leader_locked(
        &self,
        peers: &[NodeId],
        service_token: ServiceToken,
        expected_term: u64,
        expected_vote_generation: u64,
    ) -> Result<(), ChaaparError> {
        self.validate_promotion_locked(
            peers,
            service_token,
            expected_term,
            expected_vote_generation,
            Role::Candidate,
        )?;
        let previous_role = *self.role.lock();
        let previous_leader = *self.leader_id.lock();
        let previous_ready = *self.leader_ready.lock();
        let previous_commit = *self.commit_index.lock();
        let previous_last_applied = *self.last_applied.lock();
        let previous_log = self.log.lock().clone();
        let previous_next_index = self
            .next_index
            .iter()
            .map(|entry| (*entry.key(), *entry.value()))
            .collect::<HashMap<_, _>>();
        let previous_match_index = self
            .match_index
            .iter()
            .map(|entry| (*entry.key(), *entry.value()))
            .collect::<HashMap<_, _>>();
        let noop = Self::encode_noop()?;
        *self.role.lock() = Role::Promoting;
        *self.leader_id.lock() = None;
        *self.leader_ready.lock() = false;

        let term = *self.current_term.lock();
        self.log.lock().push(RaftEntry { term, data: noop });
        if let Err(error) = self.persist_state_with_token(service_token) {
            if self.fault_manager.lifecycle() == chaapar_core::ReplicaLifecycle::Faulted {
                return Err(error);
            }
            return self.rollback_leadership_with_error(
                previous_role,
                previous_leader,
                previous_ready,
                previous_commit,
                previous_last_applied,
                &previous_log,
                &previous_next_index,
                &previous_match_index,
                matches!(
                    &error,
                    ChaaparError::PersistenceOutcome {
                        outcome: PersistenceOutcome::Indeterminate,
                        ..
                    }
                ),
                error,
            );
        }

        let last_index = self.last_log_index();
        self.next_index.clear();
        self.match_index.clear();
        for peer in peers {
            self.next_index.insert(*peer, last_index + 1);
            self.match_index.insert(*peer, 0);
        }

        if peers.is_empty() {
            let mut state = self.durable_state(
                *self.current_term.lock(),
                *self.voted_for.lock(),
                service_token.epoch,
            );
            state.commit_index = last_index;
            if let Err(error) = self.persist_snapshot_with_token(&state, service_token) {
                if self.fault_manager.lifecycle() == chaapar_core::ReplicaLifecycle::Faulted {
                    *self.commit_index.lock() = last_index;
                    *self.leader_ready.lock() = true;
                    self.apply_committed()?;
                    return Err(error);
                }
                return self.rollback_leadership_with_error(
                    previous_role,
                    previous_leader,
                    previous_ready,
                    previous_commit,
                    previous_last_applied,
                    &previous_log,
                    &previous_next_index,
                    &previous_match_index,
                    true,
                    error,
                );
            }
            *self.commit_index.lock() = last_index;
            *self.leader_ready.lock() = true;
        } else {
            for peer in peers.iter().copied() {
                if let Err(error) = self
                    .send_append_entries_with_token_locked(peer, 0, service_token)
                    .await
                {
                    return self.rollback_leadership_with_error(
                        previous_role,
                        previous_leader,
                        previous_ready,
                        previous_commit,
                        previous_last_applied,
                        &previous_log,
                        &previous_next_index,
                        &previous_match_index,
                        true,
                        error,
                    );
                }
            }
        }

        #[cfg(test)]
        self.run_promotion_hook();
        if let Err(error) = self.validate_promotion_locked(
            peers,
            service_token,
            expected_term,
            expected_vote_generation,
            Role::Promoting,
        ) {
            return self.rollback_leadership_with_error(
                previous_role,
                previous_leader,
                previous_ready,
                previous_commit,
                previous_last_applied,
                &previous_log,
                &previous_next_index,
                &previous_match_index,
                true,
                error,
            );
        }
        *self.role.lock() = Role::Leader;
        *self.leader_id.lock() = Some(self.id);
        if peers.is_empty() {
            self.apply_committed()?;
        }
        Ok(())
    }

    async fn election_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            if !self.fault_manager.is_serving() {
                if matches!(
                    self.fault_manager.lifecycle(),
                    chaapar_core::ReplicaLifecycle::Faulted
                        | chaapar_core::ReplicaLifecycle::Fenced
                ) {
                    break;
                }
                let epoch = *self.active_epoch.lock();
                if self.fault_manager.wait_for_service(epoch).await.is_err() {
                    if matches!(
                        self.fault_manager.lifecycle(),
                        chaapar_core::ReplicaLifecycle::Faulted
                            | chaapar_core::ReplicaLifecycle::Fenced
                    ) {
                        break;
                    }
                    continue;
                }
            }
            if matches!(*self.role.lock(), Role::Leader | Role::Promoting) {
                continue;
            }
            let elapsed = self.last_heartbeat.lock().elapsed();
            let timeout = *self.election_timeout.lock();
            if elapsed >= timeout {
                if let Some(leader) = *self.leader_id.lock() {
                    self.fault_manager
                        .suspect(leader, chaapar_core::FaultObservation::HeartbeatTimeout);
                }
                if self.start_election().await.is_err() {
                    *self.role.lock() = Role::Follower;
                }
            }
        }
    }

    async fn heartbeat_loop(self: Arc<Self>) {
        let mut interval = tokio::time::interval(Duration::from_millis(50));
        loop {
            interval.tick().await;
            if !self.fault_manager.is_serving() {
                if matches!(
                    self.fault_manager.lifecycle(),
                    chaapar_core::ReplicaLifecycle::Faulted
                        | chaapar_core::ReplicaLifecycle::Fenced
                ) {
                    break;
                }
                let epoch = *self.active_epoch.lock();
                if self.fault_manager.wait_for_service(epoch).await.is_err() {
                    if matches!(
                        self.fault_manager.lifecycle(),
                        chaapar_core::ReplicaLifecycle::Faulted
                            | chaapar_core::ReplicaLifecycle::Fenced
                    ) {
                        break;
                    }
                    continue;
                }
            }
            if *self.role.lock() != Role::Leader {
                continue;
            }
            let peers = self.peers();
            for p in peers.iter().copied() {
                if let Err(error) = self.send_append_entries(p, 0).await {
                    self.fault_manager.suspect(
                        p,
                        chaapar_core::FaultObservation::TransportFailure(error.to_string()),
                    );
                }
            }
        }
    }

    async fn handle_message(
        &self,
        msg: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        let token = self.ensure_service(*self.active_epoch.lock())?;
        self.handle_message_with_token(msg, token).await
    }

    async fn handle_message_with_token(
        &self,
        msg: ConsensusMessage<K, V>,
        service_token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        if *self.active_epoch.lock() != service_token.epoch {
            return Err(Self::unavailable_error("raft epoch is not installed"));
        }
        match msg {
            ConsensusMessage::Heartbeat { from, term } => {
                let _append_guard = self.append_lock.lock().await;
                self.fault_manager
                    .revalidate(service_token)
                    .map_err(|error| Self::unavailable_error(error.to_string()))?;
                if term >= *self.current_term.lock() {
                    let voted_for = if term == *self.current_term.lock() {
                        *self.voted_for.lock()
                    } else {
                        None
                    };
                    self.transition_term(term, Role::Follower, voted_for, Some(from))?;
                    *self.last_heartbeat.lock() = Instant::now();
                    self.reset_election_timeout();
                }
                self.fault_manager
                    .revalidate(service_token)
                    .map_err(|error| Self::unavailable_error(error.to_string()))?;
                Ok(vec![])
            }
            ConsensusMessage::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                self.handle_request_vote(
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                    service_token,
                )
                .await
            }
            ConsensusMessage::RequestVoteResponse {
                term,
                vote_granted,
                from,
            } => {
                let _append_guard = self.append_lock.lock().await;
                self.fault_manager
                    .revalidate(service_token)
                    .map_err(|error| Self::unavailable_error(error.to_string()))?;
                if term > *self.current_term.lock() {
                    self.become_follower(term, None)?;
                    return Ok(vec![]);
                }
                if *self.role.lock() == Role::Candidate && term == *self.current_term.lock() {
                    let peers = self.peers();
                    if !peers.is_empty() && !peers.contains(&from) {
                        return Ok(vec![]);
                    }
                    if vote_granted {
                        self.votes_granted.lock().insert(from);
                    }
                    if self.votes_granted.lock().len() >= self.majority(&peers) {
                        let expected_term = *self.current_term.lock();
                        let expected_vote_generation = self.vote_generation.load(Ordering::Acquire);
                        self.become_leader_with_token_locked(
                            &peers,
                            service_token,
                            expected_term,
                            expected_vote_generation,
                        )
                        .await?;
                    }
                }
                Ok(vec![])
            }
            ConsensusMessage::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_id,
            } => {
                self.handle_append_entries(
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                    read_id,
                    service_token,
                )
                .await
            }
            ConsensusMessage::AppendEntriesResponse {
                term,
                success,
                match_index,
                from,
                read_id,
            } => {
                let _append_guard = self.append_lock.lock().await;
                self.fault_manager
                    .revalidate(service_token)
                    .map_err(|error| Self::unavailable_error(error.to_string()))?;
                if term > *self.current_term.lock() {
                    self.become_follower(term, None)?;
                    self.read_notify.notify_waiters();
                    self.commit_notify.notify_waiters();
                    return Ok(vec![]);
                }
                if term < *self.current_term.lock() {
                    return Ok(vec![]);
                }
                if *self.role.lock() != Role::Leader {
                    return Ok(vec![]);
                }
                let peers = self.peers();
                if !peers.is_empty() && !peers.contains(&from) {
                    return Ok(vec![]);
                }
                if success {
                    self.update_leader_indices(from, match_index);
                    let current_term = *self.current_term.lock();
                    if read_id != 0 {
                        let peers = self.peers();
                        if let Some(mut round) = self.read_rounds.get_mut(&read_id) {
                            if round.term == current_term
                                && round.epoch == service_token.epoch
                                && peers.contains(&from)
                            {
                                round.acknowledgements.insert(from);
                            }
                        }
                    }
                    self.fault_manager.renew(from);
                    self.read_notify.notify_waiters();
                } else {
                    let hinted_next = match_index.saturating_add(1).max(1);
                    let current_next = self
                        .next_index
                        .get(&from)
                        .map(|entry| *entry.value())
                        .unwrap_or_else(|| self.last_log_index().saturating_add(1));
                    self.next_index
                        .insert(from, hinted_next.min(current_next.saturating_sub(1).max(1)));
                    self.read_notify.notify_waiters();
                    if read_id != 0 {
                        if let Err(error) = self
                            .send_append_entries_with_token_locked(from, read_id, service_token)
                            .await
                        {
                            if self.fault_manager.revalidate(service_token).is_err() {
                                return Err(error);
                            }
                            self.fault_manager.suspect(
                                from,
                                chaapar_core::FaultObservation::TransportFailure(error.to_string()),
                            );
                        }
                    }
                }
                self.maybe_advance_commit_with_token_locked(&peers, service_token)?;
                Ok(vec![])
            }
            other => {
                self.fault_manager
                    .revalidate(service_token)
                    .map_err(|error| Self::unavailable_error(error.to_string()))?;
                Ok(vec![other])
            }
        }
    }

    async fn replicate_to_peers(
        &self,
        peers: &[NodeId],
        read_id: u64,
        service_token: ServiceToken,
    ) -> Result<(), ChaaparError> {
        let _append_guard = self.append_lock.lock().await;
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        let quorum = self.majority(peers);
        let mut successful = 1;
        let mut first_error = None;
        for peer in peers.iter().copied() {
            match self
                .send_append_entries_with_token_locked(peer, read_id, service_token)
                .await
            {
                Ok(()) => successful += 1,
                Err(error) => {
                    if self.fault_manager.revalidate(service_token).is_err() {
                        return Err(error);
                    }
                    self.fault_manager.suspect(
                        peer,
                        chaapar_core::FaultObservation::TransportFailure(error.to_string()),
                    );
                    first_error.get_or_insert(error);
                }
            }
        }
        if successful < quorum {
            return Err(first_error
                .unwrap_or_else(|| Self::unavailable_error("replication quorum unavailable")));
        }
        Ok(())
    }

    async fn wait_for_commit(
        &self,
        index: u64,
        generation: u64,
        term: u64,
        service_token: ServiceToken,
    ) -> Result<(), ChaaparError> {
        loop {
            let notified = self.commit_notify.notified();
            tokio::pin!(notified);
            if let Err(error) = self.fault_manager.revalidate(service_token) {
                return Err(Self::unavailable_error(error.to_string()));
            }
            if *self.role.lock() != Role::Leader
                || *self.current_term.lock() != term
                || *self.active_epoch.lock() != service_token.epoch
            {
                return Err(Self::unavailable_error(
                    "leadership or configuration changed",
                ));
            }
            if self.commit_generation.load(Ordering::Acquire) != generation {
                return Err(Self::unavailable_error("commit advancement failed"));
            }
            if *self.commit_index.lock() >= index {
                self.fault_manager
                    .revalidate(service_token)
                    .map_err(|error| Self::unavailable_error(error.to_string()))?;
                if *self.role.lock() != Role::Leader
                    || *self.current_term.lock() != term
                    || *self.active_epoch.lock() != service_token.epoch
                {
                    return Err(Self::unavailable_error(
                        "leadership or configuration changed",
                    ));
                }
                return Ok(());
            }
            let wait_for_fault = self.fault_manager.wait_for_token_change(service_token);
            tokio::pin!(wait_for_fault);
            tokio::select! {
                _ = notified => {}
                result = &mut wait_for_fault => match result {
                    Ok(()) => {}
                    Err(error) => return Err(Self::unavailable_error(error.to_string())),
                },
            }
        }
    }

    async fn read_index(
        &self,
        peers: &[NodeId],
        epoch: ConfigurationEpoch,
    ) -> Result<u64, ChaaparError> {
        let token = self.ensure_service(epoch)?;
        let term = *self.current_term.lock();
        if *self.role.lock() != Role::Leader || *self.active_epoch.lock() != epoch {
            return Err(ChaaparError::ConsensusFailure(
                "leadership or configuration changed".into(),
            ));
        }
        let index = *self.commit_index.lock();
        let mut acknowledgements = HashSet::new();
        acknowledgements.insert(self.id);
        let read_id = self.next_read_id.fetch_add(1, Ordering::Relaxed);
        self.read_rounds.insert(
            read_id,
            ReadRound {
                term,
                epoch,
                acknowledgements,
            },
        );
        let generation = self.commit_generation.load(Ordering::Acquire);
        if let Err(error) = self.replicate_to_peers(peers, read_id, token).await {
            self.read_rounds.remove(&read_id);
            return Err(error);
        }

        let ready = if peers.is_empty() {
            true
        } else {
            match tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    let notified = self.read_notify.notified();
                    tokio::pin!(notified);
                    if *self.role.lock() != Role::Leader
                        || *self.current_term.lock() != term
                        || *self.active_epoch.lock() != epoch
                    {
                        break Ok(false);
                    }
                    if self.read_round_ready(read_id, peers) {
                        break Ok(true);
                    }
                    if self.commit_generation.load(Ordering::Acquire) != generation {
                        break Ok(false);
                    }
                    let wait_for_fault = self.fault_manager.wait_for_token_change(token);
                    tokio::pin!(wait_for_fault);
                    tokio::select! {
                        _ = notified => {}
                        result = &mut wait_for_fault => match result {
                            Ok(()) => {}
                            Err(error) => break Err(Self::unavailable_error(error.to_string())),
                        },
                    }
                }
            })
            .await
            {
                Ok(Ok(ready)) => ready,
                Ok(Err(error)) => {
                    self.read_rounds.remove(&read_id);
                    return Err(error);
                }
                Err(_) => false,
            }
        };
        let still_current = *self.role.lock() == Role::Leader
            && *self.current_term.lock() == term
            && *self.active_epoch.lock() == epoch;
        let result = if ready && still_current {
            self.fault_manager
                .revalidate(token)
                .map_err(|error| Self::unavailable_error(error.to_string()))?;
            Ok((*self.commit_index.lock()).max(index))
        } else {
            Err(ChaaparError::ConsensusFailure(
                "read-index quorum unavailable".into(),
            ))
        };
        self.read_rounds.remove(&read_id);
        result
    }

    fn validate_configuration_change(
        &self,
        old: ConfigurationEpoch,
        configuration: &chaapar_core::configuration::Configuration,
    ) -> Result<(), ProtocolError> {
        if configuration.members.is_empty()
            || configuration.epoch <= old
            || *self.active_epoch.lock() != old
            || self.fault_manager.active_epoch() != old
        {
            return Err(ProtocolError::EpochTransition {
                old,
                new: configuration.epoch,
            });
        }
        self.validate_recovered_state(old)?;
        if self
            .fault_manager
            .configuration()
            .is_some_and(|active| active.epoch != old)
        {
            return Err(ProtocolError::EpochTransition {
                old,
                new: configuration.epoch,
            });
        }
        if let Some(active) = self.fault_manager.configuration() {
            let has_state_transfer_source = active
                .members
                .iter()
                .any(|member| configuration.members.contains(member));
            if !active.members.is_empty() && !has_state_transfer_source {
                return Err(ProtocolError::Message(
                    "joint-consensus configuration has no state-transfer source".into(),
                ));
            }
            for member in configuration
                .members
                .iter()
                .filter(|member| !active.members.contains(member))
            {
                if !configuration.recovery_targets.contains_key(member) {
                    return Err(ProtocolError::Message(format!(
                        "joining replica {member} has no recovery target"
                    )));
                }
            }
        }
        Ok(())
    }

    pub async fn on_configuration_committed(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        let configuration = self
            .fault_manager
            .configuration()
            .ok_or_else(|| ProtocolError::Message("raft configuration is not installed".into()))?;
        if configuration.epoch != new {
            return Err(ProtocolError::EpochTransition { old, new });
        }
        self.on_configuration_committed_with_configuration(old, &configuration)
            .await
    }

    async fn on_configuration_committed_with_configuration(
        &self,
        old: ConfigurationEpoch,
        configuration: &Configuration,
    ) -> Result<(), ProtocolError> {
        let new = configuration.epoch;
        let _append_guard = self.append_lock.lock().await;
        if new <= old || *self.active_epoch.lock() != old {
            return Err(ProtocolError::EpochTransition { old, new });
        }
        if !self.fault_manager.epoch_transition_committed(old, new) {
            return Err(ProtocolError::EpochTransition { old, new });
        }
        self.persist_epoch(new).map_err(ProtocolError::from)?;
        self.install_configuration(configuration);
        *self.active_epoch.lock() = new;
        *self.role.lock() = Role::Follower;
        *self.leader_id.lock() = None;
        *self.leader_ready.lock() = false;
        self.votes_granted.lock().clear();
        self.next_index.clear();
        self.match_index.clear();
        self.read_rounds.clear();
        self.elect_or_install_coordinator(new)?;
        self.notify_commit_failure();
        Ok(())
    }

    pub fn elect_or_install_coordinator(
        &self,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if self.fault_manager.lifecycle() == chaapar_core::ReplicaLifecycle::Faulted
            || self.fault_manager.active_epoch() != epoch
            || *self.active_epoch.lock() != epoch
        {
            return Err(ProtocolError::Message(
                "raft coordinator transition is unavailable".into(),
            ));
        }
        *self.role.lock() = Role::Follower;
        *self.leader_id.lock() = None;
        *self.leader_ready.lock() = false;
        self.votes_granted.lock().clear();
        self.vote_generation.fetch_add(1, Ordering::AcqRel);
        *self.last_heartbeat.lock() = Instant::now();
        self.reset_election_timeout();
        self.notify_commit_failure();
        Ok(())
    }

    pub fn recovery_target(&self, epoch: ConfigurationEpoch) -> Result<u64, ProtocolError> {
        if *self.active_epoch.lock() != epoch || self.fault_manager.active_epoch() != epoch {
            return Err(ProtocolError::EpochTransition {
                old: *self.active_epoch.lock(),
                new: epoch,
            });
        }
        let commit_index = *self.commit_index.lock();
        if commit_index > self.last_log_index() {
            return Err(ProtocolError::from(
                self.mark_apply("raft recovery target exceeds the durable log"),
            ));
        }
        Ok(commit_index)
    }

    pub fn validate_recovered_state(&self, epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        self.recovery_target(epoch)?;
        let commit_index = *self.commit_index.lock();
        let log = self.log.lock().clone();
        for entry in log.iter().take(commit_index as usize) {
            Self::decode_cmd(&entry.data).map_err(|error| {
                ProtocolError::from(
                    self.mark_decode(format!("recovered raft entry decode failed: {error}")),
                )
            })?;
        }
        if *self.last_applied.lock() != commit_index {
            return Err(ProtocolError::from(
                self.mark_apply("raft recovered state is not fully materialized"),
            ));
        }
        Ok(())
    }

    pub fn repair_inflight_operations(
        &self,
        epoch: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        self.validate_recovered_state(epoch)?;
        *self.role.lock() = Role::Follower;
        *self.leader_id.lock() = None;
        *self.leader_ready.lock() = false;
        self.votes_granted.lock().clear();
        self.next_index.clear();
        self.match_index.clear();
        self.read_rounds.clear();
        self.vote_generation.fetch_add(1, Ordering::AcqRel);
        self.notify_commit_failure();
        Ok(())
    }
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> Raft<K, V, L, B> {
    async fn commit_put(
        &self,
        ctx: &ReplicationContext<K, V>,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<u64, ChaaparError> {
        let service_token = self.ensure_service(ctx.epoch)?;
        self.start(ctx);
        if *self.role.lock() != Role::Leader {
            return Err(ChaaparError::ConsensusFailure("not leader".into()));
        }
        if *self.active_epoch.lock() != ctx.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "stale configuration epoch".into(),
            ));
        }
        let append_guard = self.append_lock.lock().await;
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        if *self.role.lock() != Role::Leader {
            return Err(ChaaparError::ConsensusFailure("not leader".into()));
        }
        if *self.active_epoch.lock() != ctx.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "stale configuration epoch".into(),
            ));
        }
        let term = *self.current_term.lock();
        let entry = RaftEntry {
            term,
            data: Self::encode_put(key, value)?,
        };
        let old_log_len = self.log.lock().len();
        self.log.lock().push(entry);
        let index = self.last_log_index();
        if let Err(error) = self.persist_state() {
            if Self::persistence_outcome(&error) == Some(PersistenceOutcome::NotWritten) {
                self.log.lock().truncate(old_log_len);
            }
            return Err(error);
        }
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;

        let peers = self.peers();
        if peers.is_empty() {
            let old_commit = *self.commit_index.lock();
            let old_ready = *self.leader_ready.lock();
            let mut state = self.durable_state(
                *self.current_term.lock(),
                *self.voted_for.lock(),
                service_token.epoch,
            );
            state.commit_index = index;
            self.fault_manager
                .revalidate(service_token)
                .map_err(|error| Self::unavailable_error(error.to_string()))?;
            if let Err(error) = self.persist_snapshot_with_token(&state, service_token) {
                if Self::persistence_outcome(&error) != Some(PersistenceOutcome::Indeterminate) {
                    *self.commit_index.lock() = old_commit;
                    *self.leader_ready.lock() = old_ready;
                } else {
                    *self.commit_index.lock() = index;
                    *self.leader_ready.lock() = true;
                    self.apply_committed()?;
                }
                self.notify_commit_failure();
                return Err(error);
            }
            *self.commit_index.lock() = index;
            *self.leader_ready.lock() = true;
            drop(append_guard);
            self.apply_committed()?;
            if let Err(error) = self.fault_manager.revalidate(service_token) {
                return Err(self.mark_indeterminate(format!(
                    "raft commit was applied before token revalidation failed: {error}"
                )));
            }
            return Ok(index);
        }

        let generation = self.commit_generation.load(Ordering::Acquire);
        drop(append_guard);
        self.replicate_to_peers(&peers, 0, service_token).await?;
        self.wait_for_commit(index, generation, term, service_token)
            .await?;
        if let Err(error) = self.fault_manager.revalidate(service_token) {
            return Err(Self::unavailable_error(error.to_string()));
        }
        Ok(index)
    }
}

#[async_trait]
impl<const K: usize, const V: usize, const L: usize, const B: usize> ReplicationEngine<K, V, L, B>
    for Raft<K, V, L, B>
{
    fn fault_manager(&self) -> Option<Arc<FaultManager>> {
        Some(self.fault_manager())
    }

    async fn on_authenticated_message(
        &self,
        source: NodeId,
        message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        validate_authenticated_source(Some(&self.fault_manager), source, &message)?;
        if !self.fault_manager.edge_allowed(source, self.id) {
            return Err(ChaaparError::SenderRejected(format!(
                "Raft sender {source} is not an active edge"
            )));
        }
        let token = self.ensure_service(*self.active_epoch.lock())?;
        self.handle_message_with_token(message, token).await
    }

    async fn on_authenticated_message_with_token(
        &self,
        source: NodeId,
        epoch: ConfigurationEpoch,
        token: chaapar_core::ServiceToken,
        message: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        if token.epoch != epoch {
            return Err(ChaaparError::ConsensusFailure(
                "authenticated envelope epoch does not match its service token".into(),
            ));
        }
        self.fault_manager
            .revalidate(token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        validate_authenticated_source(Some(&self.fault_manager), source, &message)?;
        if !self.fault_manager.edge_allowed(source, self.id) {
            return Err(ChaaparError::SenderRejected(format!(
                "Raft sender {source} is not an active edge"
            )));
        }
        self.handle_message_with_token(message, token).await
    }

    fn set_log_manager(&self, log: Option<Arc<LogManager<K, V>>>) {
        let _ = log;
    }

    async fn transition_epoch(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ChaaparError> {
        self.on_configuration_committed(old, new)
            .await
            .map_err(ChaaparError::from)
    }

    fn validate_recovered_state(&self, epoch: ConfigurationEpoch) -> Result<(), ChaaparError> {
        Raft::validate_recovered_state(self, epoch).map_err(ChaaparError::from)
    }

    fn requires_background_loop(&self) -> bool {
        true
    }

    fn start(&self, ctx: &ReplicationContext<K, V>) {
        if self.started.swap(true, Ordering::SeqCst) {
            return;
        }
        *self.transport.lock() = Some(ctx.transport.clone());
        *self.overlay.lock() = Some(ctx.overlay.clone());
        if let Some(configuration) = self.fault_manager.configuration() {
            self.install_configuration(&configuration);
        }
        self.reset_election_timeout();
        *self.last_heartbeat.lock() = Instant::now();
        if let Some(this) = self.self_ref.lock().upgrade() {
            let el = this.clone();
            tokio::spawn(async move {
                el.election_loop().await;
            });
            let hb = this.clone();
            tokio::spawn(async move {
                hb.heartbeat_loop().await;
            });
        }
    }

    async fn on_message(
        &self,
        msg: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.handle_message(msg).await
    }

    async fn on_message_with_token(
        &self,
        msg: ConsensusMessage<K, V>,
        token: chaapar_core::ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        self.handle_message_with_token(msg, token).await
    }

    async fn handle_put(
        &self,
        ctx: &ReplicationContext<K, V>,
        _cache: &dyn CacheBackend<Key<K>, Value<V>>,
        _log: Option<&LogManager<K, V>>,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<(), ChaaparError> {
        self.commit_put(ctx, key, value).await.map(|_| ())
    }

    async fn handle_get(
        &self,
        ctx: &ReplicationContext<K, V>,
        _cache: &dyn CacheBackend<Key<K>, Value<V>>,
        key: Key<K>,
    ) -> Result<Option<Value<V>>, ChaaparError> {
        let service_token = self.ensure_service(ctx.epoch)?;
        self.start(ctx);
        if *self.role.lock() != Role::Leader {
            return Err(ChaaparError::ConsensusFailure("not leader".into()));
        }
        if *self.active_epoch.lock() != ctx.epoch {
            return Err(ChaaparError::ConsensusFailure(
                "stale configuration epoch".into(),
            ));
        }
        let peers = self.peers();
        self.read_index(&peers, ctx.epoch).await?;
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        let value = self.cache.get(&key);
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Self::unavailable_error(error.to_string()))?;
        Ok(value)
    }
}

#[async_trait]
impl<const K: usize, const V: usize, const L: usize, const B: usize> ProtocolAdapter<K, V>
    for Raft<K, V, L, B>
{
    async fn commit_write(
        &self,
        ctx: &ReplicationContext<K, V>,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<CommittedWrite<K, V>, ProtocolError> {
        self.ensure_service(ctx.epoch)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        if *self.active_epoch.lock() != ctx.epoch {
            return Err(ProtocolError::Message("stale configuration epoch".into()));
        }
        let index = self
            .commit_put(ctx, key, value)
            .await
            .map_err(ProtocolError::from)?;
        self.fault_manager
            .revalidate(
                self.ensure_service(ctx.epoch)
                    .map_err(|error| ProtocolError::Message(error.to_string()))?,
            )
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        let id = CommitId::new(ctx.epoch, ctx.shard_for(&key), index);
        let peers = self.peers();
        let retaining_replicas = self.retaining_replicas(id.index, &peers);
        if retaining_replicas.len() < self.majority(&peers) {
            return Err(ProtocolError::Message(
                "committed operation lacks a majority retention certificate".into(),
            ));
        }
        let identity = OperationIdentity::new(
            ctx.epoch,
            ctx.shard_for(&key),
            request,
            RecoverySequence::new(self.id, index),
        );
        let operation = CommittedOperation {
            identity,
            protocol_position: ProtocolPosition::Raft {
                term: *self.current_term.lock(),
                index,
            },
            key,
            value,
        };
        let digest = operation.digest();
        let mut certificate = CommitCertificate::new(identity, digest, retaining_replicas.clone());
        for replica in retaining_replicas {
            certificate.acknowledge(RetentionAck {
                identity,
                digest,
                replica,
            });
        }
        Ok(CommittedWrite {
            certificate,
            operation,
        })
    }

    async fn read_fence(
        &self,
        ctx: &ReplicationContext<K, V>,
        _key: Key<K>,
    ) -> Result<ReadFence, ProtocolError> {
        self.ensure_service(ctx.epoch)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        if *self.role.lock() != Role::Leader {
            return Err(ProtocolError::Message("not leader".into()));
        }
        if *self.active_epoch.lock() != ctx.epoch {
            return Err(ProtocolError::Message("stale configuration epoch".into()));
        }
        let index = self
            .read_index(&self.peers(), ctx.epoch)
            .await
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        self.fault_manager
            .revalidate(
                self.ensure_service(ctx.epoch)
                    .map_err(|error| ProtocolError::Message(error.to_string()))?,
            )
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        Ok(ReadFence::at_least(CommitId::new(
            ctx.epoch,
            ctx.shard_for(&_key),
            index,
        )))
    }

    async fn on_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        self.on_configuration_committed(old, new).await
    }

    async fn on_configuration_change(
        &self,
        old: ConfigurationEpoch,
        configuration: &Configuration,
    ) -> Result<(), ProtocolError> {
        self.on_configuration_committed_with_configuration(old, configuration)
            .await
    }

    async fn rollback_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        let _append_guard = self.append_lock.lock().await;
        if *self.active_epoch.lock() == old {
            return Ok(());
        }
        if *self.active_epoch.lock() != new {
            return Err(ProtocolError::EpochTransition { old, new });
        }
        if let Err(error) = self.persist_epoch(old) {
            return Err(error.into());
        }
        *self.active_epoch.lock() = old;
        *self.leader_ready.lock() = false;
        Ok(())
    }

    async fn validate_epoch_change(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), ProtocolError> {
        if new <= old
            || *self.active_epoch.lock() != old
            || self.fault_manager.active_epoch() != old
        {
            return Err(ProtocolError::EpochTransition { old, new });
        }
        Ok(())
    }

    async fn validate_configuration_change(
        &self,
        old: ConfigurationEpoch,
        configuration: &chaapar_core::configuration::Configuration,
    ) -> Result<(), ProtocolError> {
        Raft::validate_configuration_change(self, old, configuration)
    }

    fn export_snapshot(
        &self,
        token: RecoveryToken,
        _cut: &RecoveryCut,
    ) -> Result<ProtocolSnapshot, ProtocolError> {
        self.fault_manager
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        let state = self.durable_state(
            *self.current_term.lock(),
            *self.voted_for.lock(),
            token.epoch,
        );
        let bytes = bincode::serialize(&state)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        Ok(ProtocolSnapshot {
            protocol: ProtocolKind::Raft,
            digest: checksum(&bytes),
            bytes,
        })
    }

    fn install_snapshot(
        &self,
        token: RecoveryToken,
        snapshot: &ProtocolSnapshot,
    ) -> Result<(), ProtocolError> {
        self.fault_manager
            .require_recovery()
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        self.fault_manager
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        if snapshot.protocol != ProtocolKind::Raft || snapshot.digest != checksum(&snapshot.bytes) {
            return Err(ProtocolError::Message(
                "invalid Raft recovery snapshot".into(),
            ));
        }
        let state: PersistedRaftState = bincode::deserialize(&snapshot.bytes)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        if state.active_epoch != token.epoch {
            return Err(ProtocolError::EpochTransition {
                old: state.active_epoch,
                new: token.epoch,
            });
        }
        if state.commit_index > state.log.len() as u64 || state.last_applied > state.commit_index {
            return Err(ProtocolError::Message(
                "invalid Raft recovery commit indexes".into(),
            ));
        }
        for entry in state.log.iter().take(state.commit_index as usize) {
            Self::decode_cmd(&entry.data).map_err(|error| {
                ProtocolError::Message(format!("invalid Raft recovery log entry: {error}"))
            })?;
        }
        *self.current_term.lock() = state.current_term;
        *self.voted_for.lock() = state.voted_for;
        *self.log.lock() = state.log;
        *self.commit_index.lock() = state.commit_index;
        *self.role.lock() = Role::Follower;
        *self.leader_id.lock() = None;
        *self.leader_ready.lock() = false;
        *self.last_applied.lock() = 0;
        self.apply_committed().map_err(ProtocolError::from)?;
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

    fn validate_state(
        &self,
        token: RecoveryToken,
        _target: &[RecoveryFrontier],
    ) -> Result<Vec<u8>, ProtocolError> {
        self.fault_manager
            .revalidate_recovery(token)
            .map_err(|error| ProtocolError::RecoveryPending(error.to_string()))?;
        self.validate_recovered_state(token.epoch)?;
        let state = self.durable_state(
            *self.current_term.lock(),
            *self.voted_for.lock(),
            token.epoch,
        );
        let bytes = bincode::serialize(&state)
            .map_err(|error| ProtocolError::Message(error.to_string()))?;
        Ok(checksum(&bytes).to_le_bytes().to_vec())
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
        Raft::recovery_target(self, epoch)
    }

    fn repair_inflight_operations(&self, epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        Raft::repair_inflight_operations(self, epoch)
    }

    fn validate_recovered_state(&self, epoch: ConfigurationEpoch) -> Result<(), ProtocolError> {
        Raft::validate_recovered_state(self, epoch)
    }

    fn validate_recovered_state_for_target(
        &self,
        epoch: ConfigurationEpoch,
        target: &[MaterializationProgress],
    ) -> Result<(), ProtocolError> {
        self.validate_recovered_state(epoch)?;
        let commit_index = *self.commit_index.lock();
        let last_applied = *self.last_applied.lock();
        if target.iter().any(|required| {
            required.epoch != epoch
                || required.contiguous_index > commit_index
                || required.contiguous_index > last_applied
        }) {
            return Err(ProtocolError::Message(
                "raft recovery target is not checkpointed and materialized".into(),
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
        Ok(RecoveryValidation::adapter_only())
    }
}

/* raft.rs ends here */

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{CacheBackend, CacheHandle};
    use crate::configuration::ConfigurationCoordinator;
    use crate::{CacheBackendKind, CacheFactory};
    use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
    use chaapar_core::replication::{ProtocolAdapter, ReplicationContext};
    use chaapar_core::{types::Message, Transport};
    use dashmap::DashMap;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::{mpsc, oneshot};

    const K: usize = KEY_SIZE;
    const V: usize = VALUE_SIZE;
    const L: usize = 1024;
    const B: usize = 64;
    const SHARDS: usize = 8;

    fn make_cache() -> CacheHandle<Key<K>, Value<V>> {
        CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, SHARDS)
    }

    fn prepare_candidate(raft: &Raft<K, V, L, B>) {
        *raft.role.lock() = Role::Candidate;
        *raft.voted_for.lock() = Some(raft.id);
        raft.votes_granted.lock().insert(raft.id);
    }

    struct ElectionTransport {
        manager: Arc<FaultManager>,
        sent: Arc<Mutex<Vec<Message<K, V>>>>,
    }

    struct StalledElectionTransport {
        stalled: Mutex<Option<oneshot::Sender<()>>>,
        progressed: Mutex<Option<oneshot::Sender<()>>>,
        sent: Arc<Mutex<Vec<NodeId>>>,
    }

    struct ControlledPromotionTransport {
        started: Mutex<Option<oneshot::Sender<()>>>,
        release: Mutex<Option<oneshot::Receiver<()>>>,
        fail: AtomicBool,
        sent: Arc<Mutex<Vec<Message<K, V>>>>,
    }

    struct LeaseInvalidatingCache {
        manager: Arc<FaultManager>,
        values: Mutex<HashMap<Key<K>, Value<V>>>,
    }

    impl CacheBackend<Key<K>, Value<V>> for LeaseInvalidatingCache {
        fn get(&self, key: &Key<K>) -> Option<Value<V>> {
            self.values.lock().get(key).copied()
        }

        fn put(&self, key: Key<K>, value: Value<V>) {
            self.values.lock().insert(key, value);
            self.manager.renew_lease(1);
        }
    }

    #[async_trait]
    impl Transport<K, V> for ControlledPromotionTransport {
        async fn send(
            &self,
            _target: NodeId,
            message: Message<K, V>,
        ) -> Result<(), chaapar_core::transport::TransportError> {
            let first = {
                let mut sent = self.sent.lock();
                sent.push(message);
                sent.len() == 1
            };
            if first {
                if let Some(started) = self.started.lock().take() {
                    let _ = started.send(());
                }
                let release = self.release.lock().take();
                if let Some(release) = release {
                    let _ = release.await;
                }
            }
            if self.fail.load(Ordering::Relaxed) {
                Err(chaapar_core::transport::TransportError::Network(
                    "injected promotion send failure".into(),
                ))
            } else {
                Ok(())
            }
        }

        async fn recv(&self) -> Result<Message<K, V>, chaapar_core::transport::TransportError> {
            Err(chaapar_core::transport::TransportError::Network(
                "unused".into(),
            ))
        }
    }

    #[async_trait]
    impl Transport<K, V> for StalledElectionTransport {
        async fn send(
            &self,
            target: NodeId,
            _message: Message<K, V>,
        ) -> Result<(), chaapar_core::transport::TransportError> {
            self.sent.lock().push(target);
            if target == 2 {
                if let Some(stalled) = self.stalled.lock().take() {
                    let _ = stalled.send(());
                }
                std::future::pending().await
            } else {
                if let Some(progressed) = self.progressed.lock().take() {
                    let _ = progressed.send(());
                }
                Ok(())
            }
        }

        async fn recv(&self) -> Result<Message<K, V>, chaapar_core::transport::TransportError> {
            Err(chaapar_core::transport::TransportError::Network(
                "unused".into(),
            ))
        }
    }

    #[async_trait]
    impl Transport<K, V> for ElectionTransport {
        async fn send(
            &self,
            _target: NodeId,
            message: Message<K, V>,
        ) -> Result<(), chaapar_core::transport::TransportError> {
            self.sent.lock().push(message);
            if self.sent.lock().len() == 1 {
                self.manager.renew_lease(1);
            }
            Ok(())
        }

        async fn recv(&self) -> Result<Message<K, V>, chaapar_core::transport::TransportError> {
            Err(chaapar_core::transport::TransportError::Network(
                "unused".into(),
            ))
        }
    }

    #[tokio::test]
    async fn election_cancels_after_request_vote_token_changes() {
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone());
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2, 3]);
        *raft.overlay.lock() = Some(overlay);
        *raft.transport.lock() = Some(Arc::new(ElectionTransport {
            manager,
            sent: sent.clone(),
        }));

        assert!(raft.start_election().await.is_err());
        assert!(!sent.lock().is_empty());
        assert!(sent.lock().iter().all(|message| matches!(
            message,
            Message::VersionedConsensus(ConsensusEnvelope {
                epoch: ConfigurationEpoch::ZERO,
                message: ConsensusMessage::RequestVote { .. },
            })
        )));
    }

    #[tokio::test]
    async fn stalled_first_vote_peer_does_not_block_other_peers() {
        let (stalled_tx, stalled_rx) = oneshot::channel();
        let (progressed_tx, progressed_rx) = oneshot::channel();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2, 3]);
        *raft.overlay.lock() = Some(overlay);
        *raft.transport.lock() = Some(Arc::new(StalledElectionTransport {
            stalled: Mutex::new(Some(stalled_tx)),
            progressed: Mutex::new(Some(progressed_tx)),
            sent: sent.clone(),
        }));

        let election = tokio::spawn({
            let raft = raft.clone();
            async move { raft.start_election().await }
        });
        tokio::time::timeout(Duration::from_millis(100), stalled_rx)
            .await
            .unwrap()
            .unwrap();
        assert!(raft.append_lock.try_lock().is_ok());
        tokio::time::timeout(Duration::from_millis(100), progressed_rx)
            .await
            .unwrap()
            .unwrap();

        assert!(tokio::time::timeout(Duration::from_millis(500), election)
            .await
            .unwrap()
            .unwrap()
            .is_ok());
        let mut sent = sent.lock().clone();
        sent.sort_unstable();
        assert_eq!(sent, vec![2, 3]);
    }

    #[tokio::test]
    async fn election_vote_send_is_cancelled_when_the_service_token_changes() {
        let (started_tx, started_rx) = oneshot::channel();
        let (_release_tx, release_rx) = oneshot::channel();
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone());
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2]);
        *raft.overlay.lock() = Some(overlay);
        *raft.transport.lock() = Some(Arc::new(ControlledPromotionTransport {
            started: Mutex::new(Some(started_tx)),
            release: Mutex::new(Some(release_rx)),
            fail: AtomicBool::new(false),
            sent: Arc::new(Mutex::new(Vec::new())),
        }));

        let election = tokio::spawn({
            let raft = raft.clone();
            async move { raft.start_election().await }
        });
        started_rx.await.unwrap();
        manager.fence();

        let result = tokio::time::timeout(Duration::from_millis(100), election)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            result,
            Err(ChaaparError::ConsensusFailure(message)) if message.contains("unavailable")
        ));
    }

    #[tokio::test]
    async fn fenced_background_loops_stop_instead_of_spinning() {
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone());
        let election = tokio::spawn(raft.clone().election_loop());
        let heartbeat = tokio::spawn(raft.clone().heartbeat_loop());
        manager.fence();

        tokio::time::timeout(Duration::from_millis(200), async {
            election.await.unwrap();
            heartbeat.await.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn heartbeat_sets_follower_and_term() {
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        let _ = raft
            .handle_message(ConsensusMessage::Heartbeat { from: 2, term: 3 })
            .await
            .unwrap();
        assert_eq!(*raft.current_term.lock(), 3);
        assert_eq!(*raft.role.lock(), Role::Follower);
    }

    #[tokio::test]
    async fn request_vote_granted_on_higher_term() {
        let raft = Raft::<K, V, L, B>::new(2, make_cache());
        let resp = raft
            .handle_message(ConsensusMessage::RequestVote {
                term: 5,
                candidate_id: 1,
                last_log_index: 0,
                last_log_term: 0,
            })
            .await
            .unwrap();
        match resp.first() {
            Some(ConsensusMessage::RequestVoteResponse {
                term, vote_granted, ..
            }) => {
                assert_eq!(*term, 5);
                assert!(*vote_granted);
            }
            other => panic!("unexpected response: {:?}", other),
        }
    }

    #[tokio::test]
    async fn current_term_commit_rule_is_enforced_by_advancement() {
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 2;
        raft.log.lock().extend([
            RaftEntry {
                term: 1,
                data: Raft::<K, V, L, B>::encode_noop().unwrap(),
            },
            RaftEntry {
                term: 2,
                data: Raft::<K, V, L, B>::encode_noop().unwrap(),
            },
        ]);
        raft.match_index.insert(2, 1);
        raft.match_index.insert(3, 1);
        raft.maybe_advance_commit(&[2, 3]).unwrap();
        assert_eq!(*raft.commit_index.lock(), 0);

        raft.match_index.insert(2, 2);
        raft.match_index.insert(3, 2);
        raft.maybe_advance_commit(&[2, 3]).unwrap();
        assert_eq!(*raft.commit_index.lock(), 2);
    }

    #[tokio::test]
    async fn commit_advancement_requires_a_real_majority_ack() {
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;
        raft.log.lock().push(RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_noop().unwrap(),
        });
        raft.maybe_advance_commit(&[2, 3]).unwrap();

        assert_eq!(*raft.commit_index.lock(), 0);
    }

    #[test]
    fn even_clusters_need_more_than_half_to_commit() {
        for peers in [vec![2], vec![2, 3, 4]] {
            let raft = Raft::<K, V, L, B>::new(1, make_cache());
            *raft.role.lock() = Role::Leader;
            *raft.current_term.lock() = 1;
            raft.log.lock().push(RaftEntry {
                term: 1,
                data: Raft::<K, V, L, B>::encode_noop().unwrap(),
            });
            let needed = raft.majority(&peers) - 1;
            for &peer in &peers[..needed - 1] {
                raft.match_index.insert(peer, 1);
            }
            raft.maybe_advance_commit(&peers).unwrap();
            assert_eq!(*raft.commit_index.lock(), 0);
            raft.match_index.insert(peers[needed - 1], 1);
            raft.maybe_advance_commit(&peers).unwrap();
            assert_eq!(*raft.commit_index.lock(), 1);
        }
    }

    #[tokio::test]
    async fn unchanged_append_does_not_write_a_snapshot() {
        let raft = Raft::<K, V, L, B>::new(2, make_cache());
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
        let term = *raft.current_term.lock();
        let before = raft.persist_calls.load(Ordering::Relaxed);
        let response = raft
            .handle_append_entries(term, 1, 0, 0, vec![], 0, 42, token)
            .await
            .unwrap();
        assert!(matches!(
            response.as_slice(),
            [ConsensusMessage::AppendEntriesResponse {
                success: true,
                read_id: 42,
                ..
            }]
        ));
        assert_eq!(before, raft.persist_calls.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn matching_nonempty_append_does_not_rewrite_history() {
        let raft = Raft::<K, V, L, B>::new(2, make_cache());
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
        let term = *raft.current_term.lock();
        let entry = RaftEntry {
            term,
            data: Raft::<K, V, L, B>::encode_noop().unwrap(),
        };
        let history = 2048;
        raft.log.lock().resize(history, entry.clone());
        let before = raft.persist_calls.load(Ordering::Relaxed);

        raft.handle_append_entries(
            term,
            1,
            (history - 1) as u64,
            term,
            vec![entry],
            0,
            43,
            token,
        )
        .await
        .unwrap();

        assert_eq!(raft.last_log_index(), history as u64);
        assert_eq!(before, raft.persist_calls.load(Ordering::Relaxed));
    }

    #[test]
    fn legacy_bincode_snapshot_without_tail_remains_readable() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-legacy-snapshot-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let state = PersistedRaftState {
            current_term: 7,
            voted_for: Some(3),
            log: vec![RaftEntry {
                term: 7,
                data: Raft::<K, V, L, B>::encode_noop().unwrap(),
            }],
            commit_index: 1,
            last_applied: 0,
            active_epoch: ConfigurationEpoch::ZERO,
        };
        std::fs::write(&path, bincode::serialize(&state).unwrap()).unwrap();

        let restored = Raft::<K, V, L, B>::open(2, make_cache(), &path).unwrap();
        assert_eq!(*restored.current_term.lock(), 7);
        assert_eq!(*restored.voted_for.lock(), Some(3));
        assert_eq!(restored.last_log_index(), 1);
        assert_eq!(*restored.commit_index.lock(), 1);
        drop(restored);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn appended_entry_survives_local_restart_and_is_applied() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-append-restart-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(2, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.current_term.lock() = 1;
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
        let entry = RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_put([7; K], [8; V]).unwrap(),
        };

        raft.handle_append_entries(1, 1, 0, 0, vec![entry], 1, 44, token)
            .await
            .unwrap();
        assert_eq!(raft.cache.get(&[7; K]), Some([8; V]));

        let restored = Raft::<K, V, L, B>::open(2, make_cache(), &path).unwrap();
        assert_eq!(restored.last_log_index(), 1);
        assert_eq!(*restored.commit_index.lock(), 1);
        assert_eq!(restored.cache.get(&[7; K]), Some([8; V]));
        drop(restored);
        drop(raft);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn not_written_tail_append_rolls_back_and_restart_keeps_snapshot() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-tail-not-written-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(2, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.current_term.lock() = 1;
        raft.persist_state().unwrap();
        raft.fail_persist_on_call(2);
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();

        assert!(raft
            .handle_append_entries(
                1,
                1,
                0,
                0,
                vec![RaftEntry {
                    term: 1,
                    data: Raft::<K, V, L, B>::encode_noop().unwrap(),
                }],
                0,
                46,
                token,
            )
            .await
            .is_err());
        assert_eq!(raft.last_log_index(), 0);
        let restored = Raft::<K, V, L, B>::open(2, make_cache(), &path).unwrap();
        assert_eq!(restored.last_log_index(), 0);
        drop(restored);
        drop(raft);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn indeterminate_tail_sync_failure_faults_without_rolling_back() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-tail-sync-failure-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(2, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.current_term.lock() = 1;
        raft.persist_state().unwrap();
        raft.fail_tail_sync_on_call(2);
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();

        let error = raft
            .handle_append_entries(
                1,
                1,
                0,
                0,
                vec![RaftEntry {
                    term: 1,
                    data: Raft::<K, V, L, B>::encode_noop().unwrap(),
                }],
                0,
                47,
                token,
            )
            .await
            .unwrap_err();

        assert_eq!(
            Raft::<K, V, L, B>::persistence_outcome(&error),
            Some(PersistenceOutcome::Indeterminate)
        );
        assert_eq!(raft.last_log_index(), 1);
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Faulted
        );
        drop(raft);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn truncated_tail_frame_is_discarded_on_restart() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-tail-truncated-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(2, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.current_term.lock() = 1;
        raft.persist_state().unwrap();
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
        raft.handle_append_entries(
            1,
            1,
            0,
            0,
            vec![RaftEntry {
                term: 1,
                data: Raft::<K, V, L, B>::encode_noop().unwrap(),
            }],
            0,
            48,
            token,
        )
        .await
        .unwrap();
        let first_durable_len = std::fs::metadata(&path).unwrap().len();
        raft.handle_append_entries(
            1,
            1,
            1,
            1,
            vec![RaftEntry {
                term: 1,
                data: Raft::<K, V, L, B>::encode_noop().unwrap(),
            }],
            0,
            54,
            token,
        )
        .await
        .unwrap();
        drop(raft);

        let length = std::fs::metadata(&path).unwrap().len();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(length - 2)
            .unwrap();
        let restored = Raft::<K, V, L, B>::open(2, make_cache(), &path).unwrap();
        assert_eq!(restored.last_log_index(), 1);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), first_durable_len);
        drop(restored);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn corrupt_complete_tail_frame_fails_closed_on_restart() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-tail-corrupt-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(2, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.current_term.lock() = 1;
        raft.persist_state().unwrap();
        let snapshot_len = std::fs::metadata(&path).unwrap().len() as usize;
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
        raft.handle_append_entries(
            1,
            1,
            0,
            0,
            vec![RaftEntry {
                term: 1,
                data: Raft::<K, V, L, B>::encode_noop().unwrap(),
            }],
            0,
            49,
            token,
        )
        .await
        .unwrap();
        drop(raft);

        let valid = std::fs::read(&path).unwrap();
        let mut corrupt_length = valid.clone();
        corrupt_length[snapshot_len] ^= 0x01;
        std::fs::write(&path, corrupt_length).unwrap();
        assert!(Raft::<K, V, L, B>::open(2, make_cache(), &path).is_err());

        let mut corrupt_payload = valid;
        corrupt_payload[snapshot_len + 8] ^= 0x01;
        std::fs::write(&path, corrupt_payload).unwrap();
        assert!(Raft::<K, V, L, B>::open(2, make_cache(), &path).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn full_snapshot_replacement_discards_same_base_tail() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-tail-snapshot-replace-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(2, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.current_term.lock() = 1;
        let first = RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_noop().unwrap(),
        };
        raft.log.lock().push(first.clone());
        raft.persist_state().unwrap();
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
        raft.handle_append_entries(
            1,
            1,
            1,
            1,
            vec![RaftEntry {
                term: 1,
                data: Raft::<K, V, L, B>::encode_noop().unwrap(),
            }],
            0,
            50,
            token,
        )
        .await
        .unwrap();
        assert_eq!(raft.last_log_index(), 2);

        raft.log.lock().truncate(1);
        raft.persist_state().unwrap();
        let restored = Raft::<K, V, L, B>::open(2, make_cache(), &path).unwrap();
        assert_eq!(restored.last_log_index(), 1);
        assert_eq!(restored.log_term_at(1), first.term);
        assert_eq!(restored.raft_tail.lock().bytes, 0);
        drop(restored);
        drop(raft);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn conflicting_replacement_snapshot_discards_prior_tail() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-tail-conflict-replace-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(2, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.current_term.lock() = 2;
        raft.log.lock().push(RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_noop().unwrap(),
        });
        raft.persist_state().unwrap();
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
        raft.handle_append_entries(
            2,
            1,
            1,
            1,
            vec![RaftEntry {
                term: 2,
                data: Raft::<K, V, L, B>::encode_noop().unwrap(),
            }],
            0,
            52,
            token,
        )
        .await
        .unwrap();
        assert_eq!(raft.last_log_index(), 2);

        raft.handle_append_entries(
            2,
            1,
            0,
            0,
            vec![RaftEntry {
                term: 2,
                data: Raft::<K, V, L, B>::encode_noop().unwrap(),
            }],
            0,
            53,
            token,
        )
        .await
        .unwrap();
        assert_eq!(raft.last_log_index(), 1);
        let restored = Raft::<K, V, L, B>::open(2, make_cache(), &path).unwrap();
        assert_eq!(restored.last_log_index(), 1);
        assert_eq!(restored.log_term_at(1), 2);
        drop(restored);
        drop(raft);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn tail_append_writes_only_bounded_suffix_for_long_history() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-tail-bounded-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(2, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.current_term.lock() = 1;
        let history = 4096;
        let entry = RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_noop().unwrap(),
        };
        raft.log.lock().resize(history, entry.clone());
        raft.persist_state().unwrap();
        let snapshot_len = std::fs::metadata(&path).unwrap().len();
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();

        raft.handle_append_entries(1, 1, history as u64, 1, vec![entry], 0, 51, token)
            .await
            .unwrap();

        let appended_bytes = std::fs::metadata(&path).unwrap().len() - snapshot_len;
        assert!(appended_bytes < 4096);
        assert!(snapshot_len > appended_bytes * 20);
        assert_eq!(raft.last_log_index(), history as u64 + 1);
        drop(raft);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn not_written_conflicting_append_restores_durable_suffix_on_restart() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-append-failure-restart-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(2, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.current_term.lock() = 2;
        raft.log.lock().push(RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_noop().unwrap(),
        });
        raft.persist_state().unwrap();
        raft.fail_persist_on_call(2);
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();

        let result = raft
            .handle_append_entries(
                2,
                1,
                0,
                0,
                vec![RaftEntry {
                    term: 2,
                    data: Raft::<K, V, L, B>::encode_noop().unwrap(),
                }],
                0,
                45,
                token,
            )
            .await;

        assert!(result.is_err());
        assert_eq!(raft.last_log_index(), 1);
        assert_eq!(raft.log_term_at(1), 1);
        let restored = Raft::<K, V, L, B>::open(2, make_cache(), &path).unwrap();
        assert_eq!(restored.last_log_index(), 1);
        assert_eq!(restored.log_term_at(1), 1);
        drop(restored);
        drop(raft);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    #[ignore = "local release-mode latency benchmark"]
    async fn unchanged_append_latency_by_history() {
        for history in [1, 128, 4096] {
            let raft = Raft::<K, V, L, B>::new(2, make_cache());
            let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
            let term = *raft.current_term.lock();
            raft.log.lock().resize(
                history,
                RaftEntry {
                    term,
                    data: Raft::<K, V, L, B>::encode_noop().unwrap(),
                },
            );
            let mut nanos = Vec::with_capacity(1000);
            for i in 0..1100 {
                let start = Instant::now();
                std::hint::black_box(
                    raft.handle_append_entries(term, 1, history as u64, term, vec![], 0, 0, token)
                        .await
                        .unwrap(),
                );
                if i >= 100 {
                    nanos.push(start.elapsed().as_nanos());
                }
            }
            nanos.sort_unstable();
            eprintln!(
                "empty AppendEntries history={history} p50={}ns p99={}ns",
                nanos[499], nanos[989]
            );
        }
    }

    #[tokio::test]
    #[ignore = "local release-mode durable follower benchmark"]
    async fn durable_single_append_latency_by_history() {
        for history in [1usize, 128, 4096] {
            let dir = std::env::temp_dir().join(format!(
                "chaapar-append-bench-{}-{history}",
                std::process::id()
            ));
            std::fs::create_dir(&dir).unwrap();
            let raft = Raft::<K, V, L, B>::new(2, make_cache())
                .with_storage(dir.join("state"))
                .unwrap();
            let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
            let term = *raft.current_term.lock();
            let entry = RaftEntry {
                term,
                data: Raft::<K, V, L, B>::encode_noop().unwrap(),
            };
            raft.handle_append_entries(term, 1, 0, 0, vec![entry.clone(); history], 0, 0, token)
                .await
                .unwrap();
            let mut samples = Vec::with_capacity(200);
            for i in 0..220 {
                let entries = vec![entry.clone()];
                let start = Instant::now();
                let replies = raft
                    .handle_append_entries(
                        term,
                        1,
                        (history + i) as u64,
                        term,
                        entries,
                        0,
                        0,
                        token,
                    )
                    .await
                    .unwrap();
                let ns = start.elapsed().as_nanos();
                assert!(matches!(
                    replies.as_slice(),
                    [ConsensusMessage::AppendEntriesResponse { success: true, .. }]
                ));
                if i >= 20 {
                    samples.push(ns);
                }
            }
            samples.sort_unstable();
            println!(
                "durable follower initial_history={history} append_p50_ns={} append_p99_ns={}",
                samples[99], samples[197]
            );
            drop(raft);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[tokio::test]
    async fn conflict_hint_advances_next_index_to_follower_suffix() {
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 3;
        raft.next_index.insert(2, 8);
        raft.handle_message(ConsensusMessage::AppendEntriesResponse {
            term: 3,
            success: false,
            match_index: 3,
            from: 2,
            read_id: 0,
        })
        .await
        .unwrap();
        assert_eq!(*raft.next_index.get(&2).unwrap(), 4);
    }

    #[tokio::test]
    async fn stale_term_read_ack_is_ignored() {
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 4;
        raft.read_rounds.insert(
            7,
            ReadRound {
                term: 4,
                epoch: ConfigurationEpoch::ZERO,
                acknowledgements: HashSet::from([1]),
            },
        );
        raft.handle_message(ConsensusMessage::AppendEntriesResponse {
            term: 3,
            success: true,
            match_index: 1,
            from: 2,
            read_id: 7,
        })
        .await
        .unwrap();
        assert_eq!(
            raft.read_rounds.get(&7).unwrap().acknowledgements,
            HashSet::from([1])
        );
    }

    #[tokio::test]
    async fn concurrent_read_rounds_only_accept_their_own_acknowledgements() {
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 4;
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2, 3]);
        *raft.overlay.lock() = Some(overlay);
        for read_id in [7, 8] {
            raft.read_rounds.insert(
                read_id,
                ReadRound {
                    term: 4,
                    epoch: ConfigurationEpoch::ZERO,
                    acknowledgements: HashSet::from([1]),
                },
            );
        }
        raft.handle_message(ConsensusMessage::AppendEntriesResponse {
            term: 4,
            success: true,
            match_index: 0,
            from: 2,
            read_id: 7,
        })
        .await
        .unwrap();
        assert!(raft.read_round_ready(7, &[2, 3]));
        assert!(!raft.read_round_ready(8, &[2, 3]));
    }

    #[tokio::test]
    async fn same_term_append_demotes_candidate_without_clearing_vote() {
        let raft = Raft::<K, V, L, B>::new(2, make_cache());
        *raft.role.lock() = Role::Candidate;
        *raft.current_term.lock() = 4;
        *raft.voted_for.lock() = Some(1);
        raft.handle_message(ConsensusMessage::AppendEntries {
            term: 4,
            leader_id: 3,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
            read_id: 0,
        })
        .await
        .unwrap();
        assert_eq!(*raft.role.lock(), Role::Follower);
        assert_eq!(*raft.voted_for.lock(), Some(1));
    }

    #[tokio::test]
    async fn same_term_heartbeat_preserves_persisted_vote() {
        let raft = Raft::<K, V, L, B>::new(2, make_cache());
        *raft.current_term.lock() = 4;
        *raft.voted_for.lock() = Some(1);
        raft.handle_message(ConsensusMessage::Heartbeat { from: 3, term: 4 })
            .await
            .unwrap();
        assert_eq!(*raft.voted_for.lock(), Some(1));
    }

    async fn assert_commit_waiter_cancels_after_leadership_change(message: ConsensusMessage<K, V>) {
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
        let generation = raft.commit_generation.load(Ordering::Acquire);
        let waiter = tokio::spawn({
            let raft = raft.clone();
            async move { raft.wait_for_commit(1, generation, 1, token).await }
        });
        tokio::task::yield_now().await;

        raft.handle_message(message).await.unwrap();

        let result = tokio::time::timeout(Duration::from_millis(100), waiter)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            result,
            Err(ChaaparError::ConsensusFailure(message)) if message.contains("unavailable")
        ));
    }

    #[tokio::test]
    async fn heartbeat_vote_and_append_demotion_cancel_commit_waiters() {
        assert_commit_waiter_cancels_after_leadership_change(ConsensusMessage::Heartbeat {
            from: 2,
            term: 2,
        })
        .await;
        assert_commit_waiter_cancels_after_leadership_change(ConsensusMessage::RequestVote {
            term: 2,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        })
        .await;
        assert_commit_waiter_cancels_after_leadership_change(ConsensusMessage::AppendEntries {
            term: 2,
            leader_id: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
            read_id: 0,
        })
        .await;
    }

    #[tokio::test]
    async fn vote_response_is_not_returned_after_token_revalidation_fails() {
        let manager = Arc::new(FaultManager::new(2, ConfigurationEpoch::ZERO));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(2, make_cache(), manager.clone());
        let hook_manager = manager.clone();
        raft.set_persist_hook(Arc::new(move || {
            hook_manager.renew_lease(2);
        }));
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();

        assert!(raft.handle_request_vote(1, 1, 0, 0, token).await.is_err());
    }

    #[tokio::test]
    async fn committed_log_conflicts_are_not_truncated() {
        let raft = Raft::<K, V, L, B>::new(2, make_cache());
        let first = RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_noop().unwrap(),
        };
        let second = RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_noop().unwrap(),
        };
        *raft.current_term.lock() = 1;
        raft.log.lock().extend([first.clone(), second]);
        *raft.commit_index.lock() = 1;

        assert!(raft
            .handle_message(ConsensusMessage::AppendEntries {
                term: 2,
                leader_id: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![RaftEntry {
                    term: 2,
                    data: Raft::<K, V, L, B>::encode_noop().unwrap(),
                }],
                leader_commit: 1,
                read_id: 0,
            })
            .await
            .is_err());
        assert_eq!(raft.log.lock().first(), Some(&first));
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Faulted
        );
    }

    #[tokio::test]
    async fn missing_committed_entry_faults_before_indexing_the_log() {
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        *raft.commit_index.lock() = 1;

        assert!(raft.apply_committed().is_err());
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Faulted
        );
    }

    #[tokio::test]
    async fn failed_term_persistence_does_not_change_in_memory_term() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-missing-parent-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let path = path.join("state");
        let raft = Raft::<K, V, L, B>::new(1, make_cache())
            .with_storage(&path)
            .unwrap();
        assert!(raft
            .handle_message(ConsensusMessage::Heartbeat { from: 2, term: 5 })
            .await
            .is_err());
        assert_eq!(*raft.current_term.lock(), 0);
    }

    #[tokio::test]
    async fn failed_append_persistence_rolls_back_the_in_memory_entry() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-append-missing-parent-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(1, make_cache())
            .with_storage(path.join("state"))
            .unwrap();
        *raft.role.lock() = Role::Leader;
        let transports = make_cluster(&[1]);
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport: transports.get(&1).unwrap().clone(),
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                Duration::from_secs(1),
            )),
        };
        assert!(raft.commit_put(&context, [1; K], [2; V]).await.is_err());
        assert_eq!(raft.last_log_index(), 0);
    }

    #[tokio::test]
    async fn indeterminate_append_persistence_faults_without_truncating_the_entry() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-append-indeterminate-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(1, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.role.lock() = Role::Leader;
        std::fs::create_dir(&path).unwrap();
        let transports = make_cluster(&[1]);
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport: transports.get(&1).unwrap().clone(),
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                Duration::from_secs(1),
            )),
        };

        assert!(raft.commit_put(&context, [1; K], [2; V]).await.is_err());
        assert_eq!(raft.last_log_index(), 1);
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Faulted
        );
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn failed_leadership_noop_persistence_rolls_back_leadership() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-leader-noop-failure-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(1, make_cache())
            .with_storage(&path)
            .unwrap();
        prepare_candidate(&raft);
        raft.fail_persist_on_call(1);

        assert!(raft.become_leader(&[]).await.is_err());
        assert_eq!(raft.last_log_index(), 0);
        assert_eq!(*raft.role.lock(), Role::Candidate);
        assert_eq!(*raft.leader_id.lock(), None);
        assert!(!*raft.leader_ready.lock());
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Serving
        );
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn definitive_not_written_leadership_rollback_does_not_fault_replica() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-leader-not-written-rollback-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(1, make_cache())
            .with_storage(&path)
            .unwrap();
        prepare_candidate(&raft);
        raft.fail_persist_on_calls(&[1, 2]);

        assert!(raft.become_leader(&[]).await.is_err());
        assert_eq!(raft.last_log_index(), 0);
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Serving
        );
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn leadership_promotion_faults_when_lease_changes_during_persistence() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-leader-lease-race-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone())
            .with_storage(&path)
            .unwrap();
        prepare_candidate(&raft);
        let hook_manager = manager.clone();
        raft.set_persist_hook(Arc::new(move || {
            hook_manager.renew_lease(1);
        }));

        assert!(raft.become_leader(&[]).await.is_err());
        assert_eq!(*raft.role.lock(), Role::Promoting);
        assert_eq!(*raft.leader_id.lock(), None);
        assert!(!*raft.leader_ready.lock());
        assert_eq!(raft.last_log_index(), 1);
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Faulted
        );
        let restored = Raft::<K, V, L, B>::open(1, make_cache(), &path).unwrap();
        assert_eq!(restored.last_log_index(), 1);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn leadership_promotion_rolls_back_after_initial_append_token_changes() {
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone());
        prepare_candidate(&raft);
        raft.votes_granted.lock().insert(2);
        *raft.transport.lock() = Some(Arc::new(ElectionTransport {
            manager,
            sent: sent.clone(),
        }));

        assert!(raft.become_leader(&[2]).await.is_err());
        assert_eq!(*raft.role.lock(), Role::Candidate);
        assert_eq!(*raft.leader_id.lock(), None);
        assert!(!*raft.leader_ready.lock());
        assert_eq!(raft.last_log_index(), 0);
        assert_eq!(sent.lock().len(), 1);
    }

    #[tokio::test]
    async fn promotion_does_not_append_a_concurrent_write_before_initial_send_finishes() {
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let transport = Arc::new(ControlledPromotionTransport {
            started: Mutex::new(Some(started_tx)),
            release: Mutex::new(Some(release_rx)),
            fail: AtomicBool::new(true),
            sent: sent.clone(),
        });
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        prepare_candidate(&raft);
        raft.votes_granted.lock().insert(2);
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2]);
        *raft.transport.lock() = Some(transport.clone());
        *raft.overlay.lock() = Some(overlay.clone());
        raft.started.store(true, Ordering::SeqCst);
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport: transport.clone(),
            overlay,
        };

        let promotion = tokio::spawn({
            let raft = raft.clone();
            async move { raft.become_leader(&[2]).await }
        });
        started_rx.await.unwrap();

        let write = tokio::spawn({
            let raft = raft.clone();
            async move { raft.commit_put(&context, [1; K], [2; V]).await }
        });
        let write_result = tokio::time::timeout(Duration::from_secs(1), write)
            .await
            .unwrap()
            .unwrap();
        let role_during_promotion = *raft.role.lock();
        let log_len_during_promotion = raft.last_log_index();
        let messages_during_promotion = sent.lock().len();

        release_tx.send(()).unwrap();
        assert!(promotion.await.unwrap().is_err());
        assert!(write_result.is_err());
        assert_eq!(role_during_promotion, Role::Promoting);
        assert_eq!(log_len_during_promotion, 1);
        assert_eq!(messages_during_promotion, 1);
        assert_eq!(*raft.role.lock(), Role::Candidate);
        assert_eq!(raft.last_log_index(), 0);
    }

    #[tokio::test]
    async fn heartbeat_invalidates_a_pending_promotion() {
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        *raft.role.lock() = Role::Candidate;
        *raft.current_term.lock() = 4;
        *raft.voted_for.lock() = Some(1);

        raft.handle_message(ConsensusMessage::Heartbeat { from: 2, term: 4 })
            .await
            .unwrap();

        assert_eq!(*raft.role.lock(), Role::Follower);
        assert!(raft.become_leader(&[]).await.is_err());
        assert_eq!(*raft.role.lock(), Role::Follower);
        assert_eq!(*raft.leader_id.lock(), Some(2));
    }

    #[tokio::test]
    async fn vote_response_waits_for_promotion_and_is_not_discarded_on_rollback() {
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let transport = Arc::new(ControlledPromotionTransport {
            started: Mutex::new(Some(started_tx)),
            release: Mutex::new(Some(release_rx)),
            fail: AtomicBool::new(true),
            sent: sent.clone(),
        });
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2, 3]);
        *raft.transport.lock() = Some(transport);
        *raft.overlay.lock() = Some(overlay);
        raft.started.store(true, Ordering::SeqCst);
        *raft.role.lock() = Role::Candidate;
        *raft.current_term.lock() = 1;
        *raft.voted_for.lock() = Some(1);
        raft.votes_granted.lock().insert(1);

        let first = tokio::spawn({
            let raft = raft.clone();
            async move {
                raft.handle_message(ConsensusMessage::RequestVoteResponse {
                    term: 1,
                    vote_granted: true,
                    from: 2,
                })
                .await
            }
        });
        started_rx.await.unwrap();

        let second = tokio::spawn({
            let raft = raft.clone();
            async move {
                raft.handle_message(ConsensusMessage::RequestVoteResponse {
                    term: 1,
                    vote_granted: true,
                    from: 3,
                })
                .await
            }
        });
        tokio::task::yield_now().await;
        release_tx.send(()).unwrap();

        let _ = first.await.unwrap();
        let _ = second.await.unwrap();
        assert!(raft.votes_granted.lock().contains(&3));
        assert_eq!(*raft.role.lock(), Role::Candidate);
        assert_eq!(sent.lock().len(), 2);
    }

    #[tokio::test]
    async fn promotion_failure_wakes_read_waiters() {
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let transport = Arc::new(ControlledPromotionTransport {
            started: Mutex::new(Some(started_tx)),
            release: Mutex::new(Some(release_rx)),
            fail: AtomicBool::new(false),
            sent,
        });
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2]);
        *raft.transport.lock() = Some(transport);
        *raft.overlay.lock() = Some(overlay);
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;

        let read = tokio::spawn({
            let raft = raft.clone();
            async move { raft.read_index(&[2], ConfigurationEpoch::ZERO).await }
        });
        started_rx.await.unwrap();
        raft.notify_commit_failure();
        release_tx.send(()).unwrap();

        let result = tokio::time::timeout(Duration::from_millis(100), read)
            .await
            .unwrap()
            .unwrap();
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn promotion_does_not_leave_cache_values_after_a_failed_publication() {
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let cache = Arc::new(LeaseInvalidatingCache {
            manager: manager.clone(),
            values: Mutex::new(HashMap::new()),
        });
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, cache.clone(), manager);
        prepare_candidate(&raft);
        let promotion_manager = cache.manager.clone();
        raft.set_promotion_hook(Arc::new(move || {
            promotion_manager.renew_lease(1);
        }));
        raft.log.lock().push(RaftEntry {
            term: 0,
            data: Raft::<K, V, L, B>::encode_put([9; K], [8; V]).unwrap(),
        });

        let result = raft.become_leader(&[]).await;

        assert!(result.is_err());
        assert_eq!(cache.get(&[9; K]), None);
        assert_eq!(*raft.last_applied.lock(), 0);
        assert_eq!(raft.last_log_index(), 1);
        assert_eq!(*raft.commit_index.lock(), 0);
    }

    #[tokio::test]
    async fn commit_put_does_not_reacquire_a_new_service_token_for_replication() {
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let transport = Arc::new(ControlledPromotionTransport {
            started: Mutex::new(None),
            release: Mutex::new(None),
            fail: AtomicBool::new(true),
            sent: sent.clone(),
        });
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone());
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;
        raft.set_persist_hook(Arc::new(move || {
            manager.renew_lease(1);
        }));
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2]);
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport,
            overlay,
        };

        assert!(raft.commit_put(&context, [1; K], [2; V]).await.is_err());
        assert!(sent.lock().is_empty());
    }

    #[tokio::test]
    async fn failed_promotion_restores_state_for_a_safe_retry() {
        let sent = Arc::new(Mutex::new(Vec::new()));
        let transport = Arc::new(ControlledPromotionTransport {
            started: Mutex::new(None),
            release: Mutex::new(None),
            fail: AtomicBool::new(true),
            sent: sent.clone(),
        });
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        prepare_candidate(&raft);
        raft.votes_granted.lock().insert(2);
        *raft.transport.lock() = Some(transport.clone());
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2]);
        *raft.overlay.lock() = Some(overlay);
        raft.started.store(true, Ordering::SeqCst);
        raft.log.lock().push(RaftEntry {
            term: 0,
            data: Raft::<K, V, L, B>::encode_noop().unwrap(),
        });

        assert!(raft.become_leader(&[2]).await.is_err());
        assert_eq!(*raft.role.lock(), Role::Candidate);
        assert_eq!(raft.last_log_index(), 1);
        assert_eq!(*raft.leader_id.lock(), None);

        transport.fail.store(false, Ordering::Relaxed);
        assert!(raft.become_leader(&[2]).await.is_ok());
        assert_eq!(*raft.role.lock(), Role::Leader);
        assert_eq!(*raft.leader_id.lock(), Some(1));
        assert_eq!(raft.last_log_index(), 2);
        assert_eq!(sent.lock().len(), 2);
    }

    #[tokio::test]
    async fn failed_single_node_leadership_commit_persistence_rolls_back_publication() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-single-leader-commit-failure-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(1, make_cache())
            .with_storage(&path)
            .unwrap();
        prepare_candidate(&raft);
        raft.fail_persist_on_call(2);

        assert!(raft.become_leader(&[]).await.is_err());
        assert_eq!(*raft.role.lock(), Role::Candidate);
        assert_eq!(*raft.leader_id.lock(), None);
        assert_eq!(*raft.commit_index.lock(), 0);
        assert!(!*raft.leader_ready.lock());
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Serving
        );
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn vote_persistence_failure_keeps_term_and_vote_atomic() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-vote-failure-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(1, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.current_term.lock() = 1;
        *raft.voted_for.lock() = Some(9);
        raft.persist_state().unwrap();
        raft.fail_persist_on_call(2);
        assert!(raft
            .handle_message(ConsensusMessage::RequestVote {
                term: 2,
                candidate_id: 3,
                last_log_index: 0,
                last_log_term: 0,
            })
            .await
            .is_err());
        assert_eq!(*raft.current_term.lock(), 1);
        assert_eq!(*raft.voted_for.lock(), Some(9));
        let restored = Raft::<K, V, L, B>::open(1, make_cache(), &path).unwrap();
        assert_eq!(*restored.current_term.lock(), 1);
        assert_eq!(*restored.voted_for.lock(), Some(9));
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn second_commit_persistence_failure_restores_ready_and_disk_state() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-commit-failure-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(1, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.role.lock() = Role::Leader;
        raft.persist_state().unwrap();
        raft.fail_persist_on_call(2);
        let transports = make_cluster(&[1]);
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport: transports.get(&1).unwrap().clone(),
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                Duration::from_secs(1),
            )),
        };
        assert!(raft.commit_put(&context, [1; K], [2; V]).await.is_err());
        assert_eq!(raft.last_log_index(), 0);
        assert_eq!(*raft.commit_index.lock(), 0);
        assert!(!*raft.leader_ready.lock());
        let restored = Raft::<K, V, L, B>::open(1, make_cache(), &path).unwrap();
        assert_eq!(restored.last_log_index(), 0);
        assert_eq!(*restored.commit_index.lock(), 0);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn single_node_not_written_commit_failure_is_retryable() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-single-commit-failure-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(1, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.role.lock() = Role::Leader;
        raft.persist_state().unwrap();
        raft.fail_persist_on_call(3);
        let transports = make_cluster(&[1]);
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport: transports.get(&1).unwrap().clone(),
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                Duration::from_secs(1),
            )),
        };

        assert!(raft.commit_put(&context, [3; K], [4; V]).await.is_err());
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Serving
        );
        assert_eq!(raft.last_log_index(), 1);
        assert_eq!(*raft.commit_index.lock(), 0);
        assert!(!*raft.leader_ready.lock());
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn indeterminate_single_node_commit_keeps_the_committed_entry() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-single-commit-indeterminate-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(1, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.role.lock() = Role::Leader;
        let persist_count = Arc::new(AtomicU64::new(0));
        let hook_count = persist_count.clone();
        let hook_path = path.clone();
        raft.set_persist_hook(Arc::new(move || {
            if hook_count.fetch_add(1, Ordering::Relaxed) == 1 {
                std::fs::remove_file(&hook_path).unwrap();
                std::fs::create_dir(&hook_path).unwrap();
            }
        }));
        let transports = make_cluster(&[1]);
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport: transports.get(&1).unwrap().clone(),
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                Duration::from_secs(1),
            )),
        };

        assert!(raft.commit_put(&context, [3; K], [4; V]).await.is_err());
        assert_eq!(*raft.commit_index.lock(), 1);
        assert_eq!(raft.last_log_index(), 1);
        assert_eq!(raft.cache.get(&[3; K]), Some([4; V]));
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Faulted
        );
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn multi_node_commit_persistence_failure_rolls_back_until_restart() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-multi-commit-failure-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::open(1, make_cache(), &path).unwrap();
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;
        raft.log.lock().push(RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_put([7; K], [8; V]).unwrap(),
        });
        raft.persist_state().unwrap();
        raft.match_index.insert(2, 1);
        raft.match_index.insert(3, 1);
        raft.fail_persist_on_call(2);

        assert!(raft.maybe_advance_commit(&[2, 3]).is_err());
        assert_eq!(*raft.commit_index.lock(), 0);
        assert!(!*raft.leader_ready.lock());
        assert_eq!(raft.cache.get(&[7; K]), None);

        let restored = Raft::<K, V, L, B>::open(1, make_cache(), &path).unwrap();
        assert_eq!(*restored.commit_index.lock(), 0);
        assert_eq!(restored.cache.get(&[7; K]), None);
        drop(restored);

        raft.fail_persist_on_call(0);
        raft.maybe_advance_commit(&[2, 3]).unwrap();
        assert_eq!(*raft.commit_index.lock(), 1);
        assert_eq!(raft.cache.get(&[7; K]), Some([8; V]));
        drop(raft);

        let restored = Raft::<K, V, L, B>::open(1, make_cache(), &path).unwrap();
        assert_eq!(*restored.commit_index.lock(), 1);
        assert_eq!(restored.cache.get(&[7; K]), Some([8; V]));
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn indeterminate_multi_node_commit_keeps_the_committed_entry() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-multi-commit-indeterminate-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::open(1, make_cache(), &path).unwrap();
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;
        raft.log.lock().push(RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_put([7; K], [8; V]).unwrap(),
        });
        let persist_count = Arc::new(AtomicU64::new(0));
        let hook_count = persist_count.clone();
        let hook_path = path.clone();
        raft.set_persist_hook(Arc::new(move || {
            if hook_count.fetch_add(1, Ordering::Relaxed) == 1 {
                std::fs::remove_file(&hook_path).unwrap();
                std::fs::create_dir(&hook_path).unwrap();
            }
        }));
        raft.persist_state().unwrap();
        raft.match_index.insert(2, 1);
        raft.match_index.insert(3, 1);

        assert!(raft.maybe_advance_commit(&[2, 3]).is_err());
        assert_eq!(*raft.commit_index.lock(), 1);
        assert_eq!(raft.cache.get(&[7; K]), Some([8; V]));
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Faulted
        );
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn rollback_not_written_failure_does_not_fault_replica() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-rollback-failure-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::open(1, make_cache(), &path).unwrap();
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;
        raft.log.lock().push(RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_put([7; K], [8; V]).unwrap(),
        });
        raft.persist_state().unwrap();
        raft.match_index.insert(2, 1);
        raft.match_index.insert(3, 1);
        raft.fail_persist_on_calls(&[2, 3]);

        assert!(raft.maybe_advance_commit(&[2, 3]).is_err());
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Serving
        );
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn failed_leadership_rollback_reports_indeterminate_and_preserves_durable_state() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-leadership-rollback-indeterminate-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone())
            .with_storage(&path)
            .unwrap();
        prepare_candidate(&raft);
        raft.set_promotion_hook(Arc::new({
            let manager = manager.clone();
            move || {
                manager.renew_lease(1);
            }
        }));
        raft.fail_persist_on_call(3);

        let error = raft.become_leader(&[]).await.unwrap_err();
        assert!(matches!(
            error,
            ChaaparError::PersistenceOutcome {
                outcome: PersistenceOutcome::Indeterminate,
                ..
            }
        ));
        assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Faulted);

        let restored = Raft::<K, V, L, B>::open(1, make_cache(), &path).unwrap();
        assert_eq!(restored.last_log_index(), 1);
        assert_eq!(*restored.commit_index.lock(), 1);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn apply_decode_failure_after_commit_persistence_marks_replica_unavailable() {
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;
        raft.log.lock().push(RaftEntry {
            term: 1,
            data: vec![0xff],
        });
        raft.match_index.insert(2, 1);
        raft.match_index.insert(3, 1);

        assert!(raft.maybe_advance_commit(&[2, 3]).is_err());
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Faulted
        );
        assert_eq!(*raft.last_applied.lock(), 0);
    }

    #[tokio::test]
    async fn local_fault_rejects_following_consensus_messages() {
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;
        raft.log.lock().push(RaftEntry {
            term: 1,
            data: vec![0xff],
        });
        raft.match_index.insert(2, 1);
        raft.match_index.insert(3, 1);

        assert!(raft.maybe_advance_commit(&[2, 3]).is_err());
        assert!(raft
            .handle_message(ConsensusMessage::Heartbeat { from: 2, term: 1 })
            .await
            .is_err());
    }

    #[tokio::test]
    async fn commit_waiter_is_released_when_commit_advancement_fails() {
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        let generation = raft.commit_generation.load(Ordering::Acquire);
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
        let waiter = tokio::spawn({
            let raft = raft.clone();
            async move { raft.wait_for_commit(1, generation, 0, token).await }
        });
        tokio::task::yield_now().await;
        raft.notify_commit_failure();

        let result = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .unwrap()
            .unwrap();
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn fault_manager_invalidation_releases_commit_waiter() {
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone());
        let generation = raft.commit_generation.load(Ordering::Acquire);
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
        let waiter = tokio::spawn({
            let raft = raft.clone();
            async move { raft.wait_for_commit(1, generation, 0, token).await }
        });
        tokio::task::yield_now().await;
        manager.report_local_fault(chaapar_core::LocalFault::Other("injected fault".into()));

        let result = tokio::time::timeout(Duration::from_millis(100), waiter)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(result, Err(ChaaparError::ConsensusFailure(message)) if message.contains("unavailable"))
        );
    }

    #[tokio::test]
    async fn fault_manager_invalidation_releases_read_index_waiter() {
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone());
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2]);
        *raft.transport.lock() = Some(Arc::new(ControlledPromotionTransport {
            started: Mutex::new(None),
            release: Mutex::new(None),
            fail: AtomicBool::new(false),
            sent,
        }));
        *raft.overlay.lock() = Some(overlay);
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;

        let read = tokio::spawn({
            let raft = raft.clone();
            async move { raft.read_index(&[2], ConfigurationEpoch::ZERO).await }
        });
        for _ in 0..10 {
            if !raft.read_rounds.is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        manager.report_local_fault(chaapar_core::LocalFault::Other("injected fault".into()));

        let result = tokio::time::timeout(Duration::from_millis(100), read)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(result, Err(ChaaparError::ConsensusFailure(message)) if message.contains("unavailable"))
        );
    }

    #[tokio::test]
    async fn fault_interrupts_a_blocked_read_index_send() {
        let (started_tx, started_rx) = oneshot::channel();
        let (_release_tx, release_rx) = oneshot::channel();
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone());
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2]);
        *raft.overlay.lock() = Some(overlay);
        *raft.transport.lock() = Some(Arc::new(ControlledPromotionTransport {
            started: Mutex::new(Some(started_tx)),
            release: Mutex::new(Some(release_rx)),
            fail: AtomicBool::new(false),
            sent: Arc::new(Mutex::new(Vec::new())),
        }));
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;

        let read = tokio::spawn({
            let raft = raft.clone();
            async move { raft.read_index(&[2], ConfigurationEpoch::ZERO).await }
        });
        started_rx.await.unwrap();
        manager.report_local_fault(chaapar_core::LocalFault::Other("injected fault".into()));

        let result = tokio::time::timeout(Duration::from_millis(100), read)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            result,
            Err(ChaaparError::ConsensusFailure(message)) if message.contains("unavailable")
        ));
    }

    #[tokio::test]
    async fn fenced_commit_waiter_returns_unavailable_after_commit_index_reaches_target() {
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone());
        let token = raft.ensure_service(ConfigurationEpoch::ZERO).unwrap();
        let generation = raft.commit_generation.load(Ordering::Acquire);
        let waiter = tokio::spawn({
            let raft = raft.clone();
            async move { raft.wait_for_commit(1, generation, 0, token).await }
        });
        tokio::task::yield_now().await;

        manager.fence();
        *raft.commit_index.lock() = 1;
        raft.commit_notify.notify_waiters();

        let result = tokio::time::timeout(Duration::from_millis(100), waiter)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            result,
            Err(ChaaparError::ConsensusFailure(message)) if message.contains("unavailable")
        ));
        assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Fenced);
    }

    #[tokio::test]
    async fn durable_commit_is_not_rolled_back_after_token_recheck_failure() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-durable-commit-token-race-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone())
            .with_storage(&path)
            .unwrap();
        *raft.role.lock() = Role::Leader;
        let persist_count = Arc::new(AtomicU64::new(0));
        let hook_manager = manager.clone();
        let hook_count = persist_count.clone();
        raft.set_persist_hook(Arc::new(move || {
            if hook_count.fetch_add(1, Ordering::Relaxed) == 1 {
                hook_manager.renew_lease(1);
            }
        }));
        let transports = make_cluster(&[1]);
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport: transports.get(&1).unwrap().clone(),
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                Duration::from_secs(1),
            )),
        };

        assert!(raft.commit_put(&context, [5; K], [6; V]).await.is_err());
        assert_eq!(*raft.commit_index.lock(), 1);
        assert_eq!(raft.cache.get(&[5; K]), Some([6; V]));
        assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Faulted);
        let restored = Raft::<K, V, L, B>::open(1, make_cache(), &path).unwrap();
        assert_eq!(*restored.commit_index.lock(), 1);
        assert_eq!(restored.cache.get(&[5; K]), Some([6; V]));
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn durable_promotion_uncertainty_faults_and_restart_keeps_committed_state() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-durable-promotion-uncertainty-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone())
            .with_storage(&path)
            .unwrap();
        prepare_candidate(&raft);
        let hook_manager = manager.clone();
        raft.set_promotion_hook(Arc::new(move || {
            hook_manager.renew_lease(1);
        }));
        raft.fail_persist_on_call(3);

        assert!(raft.become_leader(&[]).await.is_err());
        assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Faulted);
        assert_eq!(raft.last_log_index(), 1);
        assert_eq!(*raft.commit_index.lock(), 1);
        assert!(matches!(
            manager.acquire_service_token(ConfigurationEpoch::ZERO),
            Err(chaapar_core::FaultError::Unavailable)
        ));

        let restored = Raft::<K, V, L, B>::open(1, make_cache(), &path).unwrap();
        assert_eq!(restored.last_log_index(), 1);
        assert_eq!(*restored.commit_index.lock(), 1);
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn epoch_persistence_failure_preserves_active_epoch_and_readiness() {
        let path = std::env::temp_dir().join(format!(
            "chaapar-raft-epoch-failure-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(1, make_cache())
            .with_storage(&path)
            .unwrap();
        *raft.leader_ready.lock() = true;
        raft.persist_state().unwrap();
        let configuration = chaapar_core::configuration::Configuration::new(
            ConfigurationEpoch(7),
            vec![1],
            Default::default(),
            Default::default(),
        );
        let mut coordinator = ConfigurationCoordinator::new([1]);
        coordinator.prepare(configuration.epoch).unwrap();
        coordinator.accept(configuration.clone()).unwrap();
        coordinator.acknowledge(1).unwrap();
        let coordinator = Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        ));
        raft.fault_manager
            .begin_epoch_transition_with_coordinator(
                ConfigurationEpoch::ZERO,
                configuration.epoch,
                0,
                coordinator,
            )
            .unwrap();
        raft.fault_manager
            .prepare_successor_configuration(ConfigurationEpoch::ZERO, 0, &configuration)
            .unwrap();
        raft.fault_manager
            .commit_successor_configuration(ConfigurationEpoch::ZERO, 0, configuration)
            .await
            .unwrap();
        raft.fail_persist_on_call(2);
        let error = ProtocolAdapter::on_epoch_change(
            &*raft,
            ConfigurationEpoch::ZERO,
            ConfigurationEpoch(7),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            ProtocolError::PersistenceOutcome {
                outcome: PersistenceOutcome::NotWritten,
                ..
            }
        ));
        assert_eq!(*raft.active_epoch.lock(), ConfigurationEpoch::ZERO);
        assert!(*raft.leader_ready.lock());
        assert_eq!(
            raft.fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Recovering
        );
        let restored = Raft::<K, V, L, B>::open(1, make_cache(), &path).unwrap();
        assert_eq!(*restored.active_epoch.lock(), ConfigurationEpoch::ZERO);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn configuration_validation_rejects_corrupt_committed_state_before_activation() {
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone());
        raft.log.lock().push(RaftEntry {
            term: 1,
            data: vec![0xff],
        });
        *raft.commit_index.lock() = 1;
        let configuration = chaapar_core::configuration::Configuration::new(
            ConfigurationEpoch(1),
            vec![1],
            Default::default(),
            Default::default(),
        );

        assert_eq!(
            manager
                .validate_configuration_change(&*raft, ConfigurationEpoch::ZERO, &configuration)
                .await,
            Err(chaapar_core::FaultError::Unavailable)
        );
        assert_eq!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Faulted);
    }

    #[tokio::test]
    async fn configuration_publication_updates_raft_membership_and_overlay_before_quorum_use() {
        let manager = Arc::new(FaultManager::new(1, ConfigurationEpoch::ZERO));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(1, make_cache(), manager.clone());
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2]);
        *raft.overlay.lock() = Some(overlay.clone());
        let configuration = Configuration::new(
            ConfigurationEpoch(1),
            vec![1, 2, 3],
            Default::default(),
            Default::default(),
        )
        .with_recovery_targets([(3, Vec::new())]);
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
                generation,
                configuration.clone(),
            )
            .await
            .unwrap();

        ProtocolAdapter::on_configuration_change(&*raft, ConfigurationEpoch::ZERO, &configuration)
            .await
            .unwrap();

        assert_eq!(raft.peers(), vec![2, 3]);
        assert_eq!(overlay.out_edges(1), vec![2, 3]);
    }

    #[test]
    fn targeted_recovery_requires_the_recovery_controller_after_state_materializes() {
        let target = MaterializationProgress::new(ConfigurationEpoch(1), 0, 1);
        let manager = Arc::new(FaultManager::new(
            3,
            Configuration::new(
                ConfigurationEpoch(1),
                vec![3],
                Default::default(),
                Default::default(),
            )
            .with_recovery_targets([(3, vec![target])]),
        ));
        let raft = Raft::<K, V, L, B>::new_with_fault_manager(3, make_cache(), manager.clone());

        assert!(matches!(
            manager.admit_recovered(
                ConfigurationEpoch(1),
                RecoveryValidation::new(true, true, true, true, true),
            ),
            Err(chaapar_core::FaultError::Recovery(_))
        ));
        assert_ne!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);

        raft.log.lock().push(RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_noop().unwrap(),
        });
        *raft.commit_index.lock() = 1;
        raft.apply_committed().unwrap();

        assert!(matches!(
            manager.admit_recovered(
                ConfigurationEpoch(1),
                RecoveryValidation::new(true, true, true, true, true),
            ),
            Err(chaapar_core::FaultError::Recovery(_))
        ));
        assert_ne!(manager.lifecycle(), chaapar_core::ReplicaLifecycle::Serving);
    }

    #[tokio::test]
    async fn bare_relative_state_path_syncs_the_current_directory() {
        let path = PathBuf::from(format!(
            ".chaapar-raft-bare-path-{}-{}.state",
            std::process::id(),
            rand::random::<u64>()
        ));
        let raft = Raft::<K, V, L, B>::new(1, make_cache())
            .with_storage(&path)
            .unwrap();

        assert!(raft.persist_state().is_ok());
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn concurrent_writes_return_unique_stable_commit_ids() {
        let transports = make_cluster(&[1, 2]);
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;
        let overlay = Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
            Duration::from_secs(1),
        ));
        overlay.set_out_edges(1, vec![2]);
        let transport = transports.get(&1).unwrap().clone();
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport: transport.clone(),
            overlay: overlay.clone(),
        };
        let first = [1; K];
        let second = [2; K];
        let left = tokio::spawn({
            let raft = raft.clone();
            let context = ReplicationContext {
                node_id: context.node_id,
                epoch: context.epoch,
                shard_count: context.shard_count,
                transport: transport.clone(),
                overlay: overlay.clone(),
            };
            async move {
                ProtocolAdapter::commit_write(
                    &*raft,
                    &context,
                    ClientRequestId {
                        client: 1,
                        sequence: 1,
                    },
                    first,
                    [1; V],
                )
                .await
            }
        });
        let right = tokio::spawn({
            let raft = raft.clone();
            let context = ReplicationContext {
                node_id: context.node_id,
                epoch: context.epoch,
                shard_count: context.shard_count,
                transport: transport.clone(),
                overlay: overlay.clone(),
            };
            async move {
                ProtocolAdapter::commit_write(
                    &*raft,
                    &context,
                    ClientRequestId {
                        client: 1,
                        sequence: 2,
                    },
                    second,
                    [2; V],
                )
                .await
            }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(raft.last_log_index(), 2);
        raft.match_index.insert(2, 2);
        *raft.commit_index.lock() = 2;
        raft.commit_notify.notify_waiters();
        let (left, right) = tokio::join!(left, right,);
        let left = left.unwrap().unwrap();
        let right = right.unwrap().unwrap();
        assert_ne!(left.operation.commit_id(), right.operation.commit_id());
        assert_eq!(left.certificate.identity, left.operation.identity);
        assert_eq!(right.certificate.identity, right.operation.identity);
    }

    #[tokio::test]
    async fn read_fence_is_fresh_after_a_committed_write() {
        let transports = make_cluster(&[1]);
        let raft = Raft::<K, V, L, B>::new(1, make_cache());
        *raft.role.lock() = Role::Leader;
        *raft.current_term.lock() = 1;
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch::ZERO,
            shard_count: 1,
            transport: transports.get(&1).unwrap().clone(),
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                Duration::from_secs(1),
            )),
        };
        let committed = ProtocolAdapter::commit_write(
            &*raft,
            &context,
            ClientRequestId {
                client: 1,
                sequence: 1,
            },
            [3; K],
            [4; V],
        )
        .await
        .unwrap();
        let fence = ProtocolAdapter::read_fence(&*raft, &context, [3; K])
            .await
            .unwrap();
        assert!(fence.minimum >= committed.operation.commit_id());
    }

    #[tokio::test]
    async fn restart_restores_term_vote_and_log_state() {
        let path = std::env::temp_dir().join(format!("chaapar-raft-{}.state", std::process::id()));
        let raft = Raft::<K, V, L, B>::open(2, make_cache(), &path).unwrap();
        let response = raft
            .handle_message(ConsensusMessage::RequestVote {
                term: 5,
                candidate_id: 1,
                last_log_index: 0,
                last_log_term: 0,
            })
            .await
            .unwrap();
        assert!(matches!(
            response.first(),
            Some(ConsensusMessage::RequestVoteResponse {
                vote_granted: true,
                ..
            })
        ));
        drop(raft);
        let restored = Raft::<K, V, L, B>::open(2, make_cache(), &path).unwrap();
        assert_eq!(*restored.current_term.lock(), 5);
        assert_eq!(*restored.voted_for.lock(), Some(1));
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn append_entries_log_match_and_commit() {
        let raft = Raft::<K, V, L, B>::new(10, make_cache());
        let r = raft
            .handle_message(ConsensusMessage::AppendEntries {
                term: 1,
                leader_id: 9,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![
                    RaftEntry {
                        term: 1,
                        data: Raft::<K, V, L, B>::encode_noop().unwrap(),
                    },
                    RaftEntry {
                        term: 1,
                        data: Raft::<K, V, L, B>::encode_noop().unwrap(),
                    },
                ],
                leader_commit: 1,
                read_id: 0,
            })
            .await
            .unwrap();
        match r.first() {
            Some(ConsensusMessage::AppendEntriesResponse {
                success,
                match_index,
                ..
            }) => {
                assert!(*success);
                assert_eq!(*match_index, 2);
            }
            _ => panic!(),
        }
        assert_eq!(*raft.commit_index.lock(), 1);

        let r2 = raft
            .handle_message(ConsensusMessage::AppendEntries {
                term: 1,
                leader_id: 9,
                prev_log_index: 2,
                prev_log_term: 1,
                entries: vec![RaftEntry {
                    term: 1,
                    data: Raft::<K, V, L, B>::encode_noop().unwrap(),
                }],
                leader_commit: 3,
                read_id: 0,
            })
            .await
            .unwrap();
        match r2.first() {
            Some(ConsensusMessage::AppendEntriesResponse {
                success,
                match_index,
                ..
            }) => {
                assert!(*success);
                assert_eq!(*match_index, 3);
            }
            _ => panic!(),
        }
        assert_eq!(*raft.commit_index.lock(), 3);

        let committed_log = raft.log.lock().clone();
        let r3 = raft
            .handle_message(ConsensusMessage::AppendEntries {
                term: 2,
                leader_id: 9,
                prev_log_index: 1,
                prev_log_term: 1,
                entries: vec![
                    RaftEntry {
                        term: 2,
                        data: Raft::<K, V, L, B>::encode_noop().unwrap(),
                    },
                    RaftEntry {
                        term: 2,
                        data: Raft::<K, V, L, B>::encode_noop().unwrap(),
                    },
                ],
                leader_commit: 2,
                read_id: 0,
            })
            .await;
        assert!(r3.is_err());
        assert_eq!(*raft.log.lock(), committed_log);
        assert_eq!(*raft.commit_index.lock(), 3);
    }

    struct InMemTransport {
        _id: NodeId,
        txs: Arc<DashMap<NodeId, mpsc::Sender<Message<K, V>>>>,
        rx: tokio::sync::Mutex<mpsc::Receiver<Message<K, V>>>,
    }

    #[async_trait]
    impl Transport<K, V> for InMemTransport {
        async fn send(
            &self,
            target: NodeId,
            msg: Message<K, V>,
        ) -> Result<(), chaapar_core::transport::TransportError> {
            let tx = self
                .txs
                .get(&target)
                .map(|entry| entry.value().clone())
                .ok_or_else(|| {
                    chaapar_core::transport::TransportError::Network(format!(
                        "target {target} missing"
                    ))
                })?;
            tx.send(msg).await.map_err(|e| {
                chaapar_core::transport::TransportError::Network(format!("send failed: {e}"))
            })
        }
        async fn recv(&self) -> Result<Message<K, V>, chaapar_core::transport::TransportError> {
            let mut rx = self.rx.lock().await;
            rx.recv().await.ok_or_else(|| {
                chaapar_core::transport::TransportError::Network("channel closed".into())
            })
        }
    }

    fn make_cluster(ids: &[NodeId]) -> HashMap<NodeId, Arc<InMemTransport>> {
        let mut out = HashMap::new();
        let txs: Arc<DashMap<NodeId, mpsc::Sender<Message<K, V>>>> = Arc::new(DashMap::new());
        let mut rxs: HashMap<NodeId, mpsc::Receiver<Message<K, V>>> = HashMap::new();
        for &id in ids {
            let (tx, rx) = mpsc::channel::<Message<K, V>>(64);
            txs.insert(id, tx);
            rxs.insert(id, rx);
        }
        for &id in ids {
            let rx = rxs.remove(&id).unwrap();
            out.insert(
                id,
                Arc::new(InMemTransport {
                    _id: id,
                    txs: txs.clone(),
                    rx: tokio::sync::Mutex::new(rx),
                }),
            );
        }
        out
    }

    #[tokio::test]
    async fn leader_drive_loop_majority_commit() {
        let ids = vec![1, 2, 3];
        let transports = make_cluster(&ids);
        let leader = Raft::<K, V, L, B>::new(1, make_cache());
        let f2 = Raft::<K, V, L, B>::new(2, make_cache());
        let f3 = Raft::<K, V, L, B>::new(3, make_cache());

        *leader.current_term.lock() = 1;
        *leader.role.lock() = Role::Leader;

        leader.log.lock().push(RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_noop().unwrap(),
        });
        leader.log.lock().push(RaftEntry {
            term: 1,
            data: Raft::<K, V, L, B>::encode_noop().unwrap(),
        });
        let last_index = leader.last_log_index();

        let mut next_index: HashMap<NodeId, u64> =
            HashMap::from([(2, last_index + 1), (3, last_index + 1)]);
        let mut match_index: HashMap<NodeId, u64> = HashMap::from([(2, 0), (3, 0)]);

        for (rid, rf) in [(2u64, f2.clone()), (3u64, f3.clone())] {
            loop {
                if *match_index.get(&rid).unwrap_or(&0) >= last_index {
                    break;
                }
                let ni = *next_index.get(&rid).unwrap();
                let prev = ni - 1;
                let prev_term = leader.log_term_at(prev);
                let ents: Vec<RaftEntry> = {
                    let lg = leader.log.lock();
                    lg[(prev as usize)..].to_vec()
                };
                let msg = Message::Consensus(ConsensusMessage::AppendEntries {
                    term: 1,
                    leader_id: 1,
                    prev_log_index: prev,
                    prev_log_term: prev_term,
                    entries: ents,
                    leader_commit: *leader.commit_index.lock(),
                    read_id: 0,
                });
                transports.get(&1).unwrap().send(rid, msg).await.unwrap();
                if let Message::Consensus(c) = transports.get(&rid).unwrap().recv().await.unwrap() {
                    let out = rf.handle_message(c).await.unwrap();
                    for m in out {
                        transports
                            .get(&rid)
                            .unwrap()
                            .send(1, Message::Consensus(m))
                            .await
                            .unwrap();
                    }
                }
                if let Message::Consensus(ConsensusMessage::AppendEntriesResponse {
                    success,
                    match_index: mi,
                    ..
                }) = transports.get(&1).unwrap().recv().await.unwrap()
                {
                    if success {
                        match_index.insert(rid, mi);
                        next_index.insert(rid, mi + 1);
                    } else {
                        let e = next_index.get_mut(&rid).unwrap();
                        *e = e.saturating_sub(1).max(1);
                    }
                }
            }
        }

        let mut sorted = [*match_index.get(&2).unwrap(), *match_index.get(&3).unwrap()];
        sorted.sort();
        let quorum = sorted[0];
        *leader.commit_index.lock() = quorum;
        assert_eq!(quorum, 2);

        for peer in [2u64, 3u64] {
            let prev = { leader.log.lock().len() as u64 };
            let prev_term = leader.log_term_at(prev);
            let msg = Message::Consensus(ConsensusMessage::AppendEntries {
                term: 1,
                leader_id: 1,
                prev_log_index: prev,
                prev_log_term: prev_term,
                entries: vec![],
                leader_commit: *leader.commit_index.lock(),
                read_id: 0,
            });
            transports.get(&1).unwrap().send(peer, msg).await.unwrap();
        }
        for (rid, rf) in [(2u64, f2.clone()), (3u64, f3.clone())] {
            if let Message::Consensus(c) = transports.get(&rid).unwrap().recv().await.unwrap() {
                let out = rf.handle_message(c).await.unwrap();
                for m in out {
                    transports
                        .get(&rid)
                        .unwrap()
                        .send(1, Message::Consensus(m))
                        .await
                        .unwrap();
                }
            }
        }
        assert_eq!(*f2.commit_index.lock(), 2);
        assert_eq!(*f3.commit_index.lock(), 2);
    }
}
