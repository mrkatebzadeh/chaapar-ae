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

use crate::configuration::ConfigurationCoordinator;
use chaapar_core::checkpoint::checksum;
use chaapar_core::configuration::{Configuration, ConfigurationError};
pub use chaapar_core::fault::{
    ActiveRecovery, FaultError, FaultObservation, Lease, LocalFault, PersistenceOutcome,
    RecoveryCut, RecoveryProof, RecoverySession, RecoverySessionId, RecoverySourceGrant,
    RecoveryToken, RecoveryValidation, ReplicaLifecycle, ServiceToken,
};
use chaapar_core::replication::{
    ProtocolAdapter, ProtocolError, RecoveryArtifact, RecoveryChunk, ReplicationContext,
};
use chaapar_core::{ConfigurationEpoch, MaterializationProgress, NodeId, RecoveryFrontier};
use parking_lot::Mutex;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::runtime::{Builder, Handle, RuntimeFlavor};
use tokio::sync::Notify;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EpochTransitionPhase {
    Prepared,
    Committed,
}

#[derive(Clone, PartialEq, Eq)]
struct EpochStateSnapshot {
    lifecycle: ReplicaLifecycle,
    epoch: ConfigurationEpoch,
    lease_generation: u64,
    lease_expired: bool,
    members: BTreeSet<NodeId>,
    configuration: Option<Configuration>,
    leases: BTreeMap<NodeId, Lease>,
    adapter_approvals: BTreeSet<ConfigurationEpoch>,
}

impl EpochStateSnapshot {
    fn from_state(state: &FaultState) -> Self {
        Self {
            lifecycle: state.lifecycle,
            epoch: state.epoch,
            lease_generation: state.lease_generation,
            lease_expired: state.lease_expired,
            members: state.members.clone(),
            configuration: state.configuration.clone(),
            leases: state.leases.clone(),
            adapter_approvals: state.adapter_approvals.clone(),
        }
    }

    fn matches(&self, state: &FaultState) -> bool {
        self == &Self::from_state(state)
    }
}

#[derive(Clone)]
struct EpochTransition {
    old: ConfigurationEpoch,
    new: ConfigurationEpoch,
    generation: u64,
    adapter_approved: bool,
    recovery_approved: bool,
    phase: Option<EpochTransitionPhase>,
    committed_snapshot: Option<EpochStateSnapshot>,
    coordinator_snapshot: Option<Vec<u8>>,
    prepared_coordinator_snapshot: Option<Vec<u8>>,
    committed_coordinator_snapshot: Option<Vec<u8>>,
    prior_lifecycle: ReplicaLifecycle,
    prior_epoch: ConfigurationEpoch,
    prior_lease_generation: u64,
    prior_lease_expired: bool,
    prior_members: BTreeSet<NodeId>,
    prior_configuration: Option<Configuration>,
    prior_leases: BTreeMap<NodeId, Lease>,
    prior_adapter_approvals: BTreeSet<ConfigurationEpoch>,
}

#[derive(Debug, Clone)]
pub struct FaultManagerConfig {
    pub epoch: ConfigurationEpoch,
    pub members: BTreeSet<NodeId>,
    pub configuration: Option<Configuration>,
    pub lifecycle: ReplicaLifecycle,
}

impl From<ConfigurationEpoch> for FaultManagerConfig {
    fn from(epoch: ConfigurationEpoch) -> Self {
        Self {
            epoch,
            members: BTreeSet::new(),
            configuration: None,
            lifecycle: if epoch == ConfigurationEpoch::ZERO {
                ReplicaLifecycle::Serving
            } else {
                ReplicaLifecycle::Bootstrapping
            },
        }
    }
}

impl From<Configuration> for FaultManagerConfig {
    fn from(configuration: Configuration) -> Self {
        let lifecycle = if configuration.epoch == ConfigurationEpoch::ZERO {
            ReplicaLifecycle::Serving
        } else {
            ReplicaLifecycle::Bootstrapping
        };
        Self {
            epoch: configuration.epoch,
            members: configuration.members.iter().copied().collect(),
            configuration: Some(configuration),
            lifecycle,
        }
    }
}

struct FaultState {
    lifecycle: ReplicaLifecycle,
    epoch: ConfigurationEpoch,
    lease_generation: u64,
    lease_expired: bool,
    members: BTreeSet<NodeId>,
    configuration: Option<Configuration>,
    leases: BTreeMap<NodeId, Lease>,
    suspicions: BTreeMap<NodeId, FaultObservation>,
    coordinator: Option<Arc<Mutex<ConfigurationCoordinator>>>,
    adapter_validation_required: bool,
    adapter_approvals: BTreeSet<ConfigurationEpoch>,
    epoch_transition: Option<EpochTransition>,
    observed_recovery_targets: BTreeMap<(ConfigurationEpoch, NodeId), u64>,
    authorized_recovery_sources: BTreeMap<u128, RecoverySourceGrant>,
    issued_recovery_sources: BTreeMap<(u128, NodeId), RecoverySourceGrant>,
    active_recovery: Option<ActiveRecovery>,
}

#[derive(Debug, Clone, Copy)]
pub enum RecoveryAdvance {
    Phase(ReplicaLifecycle),
    Source(RecoveryArtifact),
}

#[derive(Debug, Clone)]
pub struct RecoveryHookEvidence {
    token: RecoveryToken,
    pub protocol_snapshot_bytes: Vec<u8>,
    pub protocol_validation_certificate: Vec<u8>,
}

impl RecoveryHookEvidence {
    pub(crate) fn token(&self) -> RecoveryToken {
        self.token
    }

    pub(crate) fn protocol_snapshot_bytes(&self) -> &[u8] {
        &self.protocol_snapshot_bytes
    }

    pub(crate) fn protocol_validation_certificate(&self) -> &[u8] {
        &self.protocol_validation_certificate
    }
}

pub trait RecoveryAdmissionArgs {
    fn admit(self, manager: &FaultManager) -> Result<(), FaultError>;
}

impl RecoveryAdmissionArgs for (ConfigurationEpoch, RecoveryValidation) {
    fn admit(self, _manager: &FaultManager) -> Result<(), FaultError> {
        Err(FaultError::Recovery(
            "RecoveryController validation required".into(),
        ))
    }
}

impl RecoveryAdmissionArgs for (RecoveryToken, RecoveryProof) {
    fn admit(self, manager: &FaultManager) -> Result<(), FaultError> {
        manager.admit_recovered_with_proof(self.0, self.1)
    }
}

impl From<ReplicaLifecycle> for RecoveryAdvance {
    fn from(phase: ReplicaLifecycle) -> Self {
        Self::Phase(phase)
    }
}

impl From<RecoveryArtifact> for RecoveryAdvance {
    fn from(artifact: RecoveryArtifact) -> Self {
        Self::Source(artifact)
    }
}

const RECOVERY_ARTIFACTS: [RecoveryArtifact; 4] = [
    RecoveryArtifact::Checkpoint,
    RecoveryArtifact::HostProgress,
    RecoveryArtifact::CommittedSuffix,
    RecoveryArtifact::ProtocolSnapshot,
];

#[derive(Clone)]
pub struct FaultManager {
    node_id: Arc<AtomicU64>,
    recovery_session: Arc<AtomicU64>,
    state: Arc<Mutex<FaultState>>,
    wake: Arc<Notify>,
}

impl Default for FaultManager {
    fn default() -> Self {
        Self::new(0, ConfigurationEpoch::ZERO)
    }
}

impl FaultManager {
    pub fn new<I>(node_id: NodeId, initial: I) -> Self
    where
        I: Into<FaultManagerConfig>,
    {
        let config = initial.into();
        let lifecycle = if !config.members.is_empty() && !config.members.contains(&node_id) {
            ReplicaLifecycle::Fenced
        } else if config.epoch != ConfigurationEpoch::ZERO {
            ReplicaLifecycle::Bootstrapping
        } else {
            config.lifecycle
        };
        let mut leases = BTreeMap::new();
        for member in &config.members {
            leases.insert(
                *member,
                Lease {
                    replica: *member,
                    epoch: config.epoch,
                    generation: 0,
                    expired: false,
                },
            );
        }
        Self {
            node_id: Arc::new(AtomicU64::new(node_id)),
            recovery_session: Arc::new(AtomicU64::new(1)),
            state: Arc::new(Mutex::new(FaultState {
                lifecycle,
                epoch: config.epoch,
                lease_generation: 0,
                lease_expired: false,
                members: config.members,
                configuration: config.configuration,
                leases,
                suspicions: BTreeMap::new(),
                coordinator: None,
                adapter_validation_required: false,
                adapter_approvals: BTreeSet::new(),
                epoch_transition: None,
                observed_recovery_targets: BTreeMap::new(),
                authorized_recovery_sources: BTreeMap::new(),
                issued_recovery_sources: BTreeMap::new(),
                active_recovery: None,
            })),
            wake: Arc::new(Notify::new()),
        }
    }

    pub fn new_recovering(node_id: NodeId, epoch: ConfigurationEpoch) -> Self {
        let manager = Self::with_members(node_id, epoch, [node_id]);
        manager.state.lock().lifecycle = ReplicaLifecycle::SelectingSources;
        if epoch == ConfigurationEpoch::ZERO {
            manager.seed_recovery_session();
        }
        manager
    }

    pub fn new_recovering_with_members(
        node_id: NodeId,
        epoch: ConfigurationEpoch,
        members: impl IntoIterator<Item = NodeId>,
    ) -> Self {
        let manager = Self::with_members(node_id, epoch, members);
        manager.state.lock().lifecycle = ReplicaLifecycle::SelectingSources;
        if epoch == ConfigurationEpoch::ZERO {
            manager.seed_recovery_session();
        }
        manager
    }

    pub fn new_bootstrapping(node_id: NodeId, epoch: ConfigurationEpoch) -> Self {
        let manager = Self::with_members(node_id, epoch, [node_id]);
        manager.state.lock().lifecycle = ReplicaLifecycle::Bootstrapping;
        manager
    }

    pub fn with_configuration(node_id: NodeId, configuration: Configuration) -> Self {
        let manager = Self::new(node_id, configuration);
        if manager.active_epoch() != ConfigurationEpoch::ZERO {
            manager.state.lock().lifecycle = ReplicaLifecycle::Bootstrapping;
        }
        manager
    }

    pub fn from_epoch(epoch: ConfigurationEpoch) -> Self {
        Self::new(0, epoch)
    }

    pub fn from_configuration(configuration: Configuration) -> Self {
        Self::with_configuration(0, configuration)
    }

    pub fn with_members(
        node_id: NodeId,
        epoch: ConfigurationEpoch,
        members: impl IntoIterator<Item = NodeId>,
    ) -> Self {
        let configuration = Configuration::new(
            epoch,
            members.into_iter().collect(),
            BTreeMap::new(),
            BTreeMap::new(),
        );
        Self::new(node_id, configuration)
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id.load(Ordering::Relaxed)
    }

    pub(crate) fn set_node_id(&self, node_id: NodeId) {
        let previous = self.node_id.swap(node_id, Ordering::Relaxed);
        if previous == node_id {
            return;
        }
        let mut state = self.state.lock();
        state.active_recovery = None;
        state.authorized_recovery_sources.clear();
        state.issued_recovery_sources.clear();
        state.lease_generation = state.lease_generation.saturating_add(1);
        if state.lifecycle == ReplicaLifecycle::Faulted {
            state.lease_expired = true;
        } else if !state.members.is_empty() && !state.members.contains(&node_id) {
            state.lifecycle = ReplicaLifecycle::Fenced;
            state.lease_expired = true;
        } else {
            if state.lifecycle.is_recovery() {
                state.lifecycle = ReplicaLifecycle::SelectingSources;
            }
            state.lease_expired = false;
            let epoch = state.epoch;
            let generation = state.lease_generation;
            state.leases.insert(
                node_id,
                Lease {
                    replica: node_id,
                    epoch,
                    generation,
                    expired: false,
                },
            );
        }
        drop(state);
        self.wake.notify_waiters();
    }

    pub fn lifecycle(&self) -> ReplicaLifecycle {
        self.state.lock().lifecycle
    }

    pub fn state(&self) -> ReplicaLifecycle {
        self.lifecycle()
    }

    pub fn is_serving(&self) -> bool {
        self.lifecycle() == ReplicaLifecycle::Serving
    }

    pub fn require_recovery(&self) -> Result<(), FaultError> {
        let changed = {
            let mut state = self.state.lock();
            match state.lifecycle {
                ReplicaLifecycle::Faulted => return Err(FaultError::Unavailable),
                ReplicaLifecycle::Fenced => return Err(FaultError::Fenced),
                ReplicaLifecycle::SelectingSources
                | ReplicaLifecycle::Transferring
                | ReplicaLifecycle::InstallingCheckpoint
                | ReplicaLifecycle::InstallingProtocolSnapshot
                | ReplicaLifecycle::RepairingProtocolState
                | ReplicaLifecycle::RebuildingCache
                | ReplicaLifecycle::Validating => false,
                ReplicaLifecycle::Bootstrapping | ReplicaLifecycle::Serving => {
                    state.lifecycle = ReplicaLifecycle::SelectingSources;
                    state.lease_generation = state.lease_generation.saturating_add(1);
                    state.authorized_recovery_sources.clear();
                    state.issued_recovery_sources.clear();
                    true
                }
            }
        };
        if changed || self.active_recovery().is_none() {
            self.seed_recovery_session();
        }
        if changed {
            self.wake.notify_waiters();
        }
        Ok(())
    }

    pub fn active_epoch(&self) -> ConfigurationEpoch {
        self.state.lock().epoch
    }

    pub fn validate_epoch_transition(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<u64, FaultError> {
        let state = self.state.lock();
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if state.epoch_transition.is_some() {
            return Err(FaultError::Transitioning);
        }
        if new <= old || state.epoch != old {
            return Err(FaultError::StaleEpoch {
                expected: old,
                active: state.epoch,
            });
        }
        Ok(state.lease_generation)
    }

    fn begin_epoch_transition_inner(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
        expected_generation: u64,
        coordinator: Option<Arc<Mutex<ConfigurationCoordinator>>>,
        approve_adapter: bool,
    ) -> Result<(), FaultError> {
        let mut state = self.state.lock();
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if state.epoch_transition.is_some() {
            return Err(FaultError::Transitioning);
        }
        if new <= old || state.epoch != old {
            return Err(FaultError::StaleEpoch {
                expected: old,
                active: state.epoch,
            });
        }
        if state.lease_generation != expected_generation {
            return Err(FaultError::StaleToken);
        }
        if approve_adapter {
            state.coordinator = coordinator;
            state.adapter_validation_required = true;
            state.adapter_approvals.insert(new);
        }
        if !state.adapter_approvals.contains(&new) {
            return Err(FaultError::Configuration(
                "adapter transition was not validated".into(),
            ));
        }
        let coordinator_snapshot = match &state.coordinator {
            Some(coordinator) => Some(
                coordinator
                    .lock()
                    .persisted()
                    .map_err(|error| FaultError::Configuration(error.to_string()))?,
            ),
            None => None,
        };
        state.epoch_transition = Some(EpochTransition {
            old,
            new,
            generation: expected_generation,
            adapter_approved: true,
            recovery_approved: false,
            phase: None,
            committed_snapshot: None,
            coordinator_snapshot,
            prepared_coordinator_snapshot: None,
            committed_coordinator_snapshot: None,
            prior_lifecycle: state.lifecycle,
            prior_epoch: state.epoch,
            prior_lease_generation: state.lease_generation,
            prior_lease_expired: state.lease_expired,
            prior_members: state.members.clone(),
            prior_configuration: state.configuration.clone(),
            prior_leases: state.leases.clone(),
            prior_adapter_approvals: state.adapter_approvals.clone(),
        });
        drop(state);
        self.wake.notify_waiters();
        Ok(())
    }

    pub(crate) fn begin_epoch_transition_with_coordinator(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
        expected_generation: u64,
        coordinator: Arc<Mutex<ConfigurationCoordinator>>,
    ) -> Result<(), FaultError> {
        self.begin_epoch_transition_inner(old, new, expected_generation, Some(coordinator), true)
    }

    pub fn epoch_transition_in_progress(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> bool {
        self.state
            .lock()
            .epoch_transition
            .as_ref()
            .is_some_and(|transition| transition.old == old && transition.new == new)
    }

    pub(crate) fn epoch_transition_phase(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Option<EpochTransitionPhase> {
        self.state
            .lock()
            .epoch_transition
            .as_ref()
            .filter(|transition| transition.old == old && transition.new == new)
            .and_then(|transition| transition.phase)
    }

    pub(crate) fn epoch_transition_committed(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> bool {
        self.epoch_transition_phase(old, new) == Some(EpochTransitionPhase::Committed)
    }

    pub(crate) fn abort_epoch_transition(&self) {
        let transition = {
            let mut state = self.state.lock();
            let transition = state.epoch_transition.clone();
            if transition
                .as_ref()
                .is_some_and(|transition| transition.phase != Some(EpochTransitionPhase::Committed))
            {
                self.invalidate_local_service_tokens(&mut state);
            }
            transition
        };
        if let Some(transition) = transition {
            if transition.phase == Some(EpochTransitionPhase::Committed) {
                let _ = self.report_local_fault(LocalFault::Other(
                    "epoch transition was canceled after FaultManager commit".into(),
                ));
                return;
            }
            self.state.lock().adapter_approvals = transition.prior_adapter_approvals.clone();
            if transition.phase == Some(EpochTransitionPhase::Prepared) {
                if let Err(error) = self.restore_coordinator_snapshot(
                    transition.prepared_coordinator_snapshot,
                    transition.coordinator_snapshot,
                ) {
                    if matches!(
                        &error,
                        FaultError::PersistenceOutcome {
                            outcome: PersistenceOutcome::NotWritten,
                            ..
                        }
                    ) {
                        let mut state = self.state.lock();
                        self.invalidate_local_service_tokens(&mut state);
                        state.lifecycle = ReplicaLifecycle::Faulted;
                        state.lease_expired = true;
                        state.epoch_transition = None;
                        drop(state);
                        self.wake.notify_waiters();
                        return;
                    }
                    let fault = match error {
                        FaultError::Faulted(message) => LocalFault::Other(message),
                        _ => LocalFault::Persistence(PersistenceOutcome::Indeterminate),
                    };
                    let _ = self.report_local_fault(fault);
                    return;
                }
            }
            self.state.lock().epoch_transition = None;
        }
        self.wake.notify_waiters();
    }

    fn invalidate_local_service_tokens(&self, state: &mut FaultState) {
        state.lease_generation = state.lease_generation.saturating_add(1);
        let epoch = state.epoch;
        let generation = state.lease_generation;
        let expired = state.lease_expired;
        state.leases.insert(
            self.node_id(),
            Lease {
                replica: self.node_id(),
                epoch,
                generation,
                expired,
            },
        );
    }

    fn restore_coordinator_snapshot(
        &self,
        expected: Option<Vec<u8>>,
        snapshot: Option<Vec<u8>>,
    ) -> Result<(), FaultError> {
        let Some(snapshot) = snapshot else {
            return Ok(());
        };
        let coordinator = self.state.lock().coordinator.clone();
        let Some(coordinator) = coordinator else {
            return Err(FaultError::Configuration(
                "persisted configuration state required".into(),
            ));
        };
        let mut coordinator = coordinator.lock();
        let current = coordinator
            .persisted()
            .map_err(|error| FaultError::Configuration(error.to_string()))?;
        if expected.as_ref() != Some(&current) {
            return Err(FaultError::Faulted(
                "epoch transition rollback raced with a concurrent coordinator change".into(),
            ));
        }
        coordinator
            .restore_persisted(&snapshot)
            .map_err(|error| match error {
                ConfigurationError::PersistenceOutcome { outcome, message } => {
                    FaultError::PersistenceOutcome { outcome, message }
                }
                ConfigurationError::Persistence(message) => FaultError::PersistenceOutcome {
                    outcome: PersistenceOutcome::Indeterminate,
                    message,
                },
                error => FaultError::Configuration(error.to_string()),
            })
    }

    pub(crate) fn finish_epoch_transition(
        &self,
        old: ConfigurationEpoch,
        new: ConfigurationEpoch,
    ) -> Result<(), FaultError> {
        let mut state = self.state.lock();
        if state.epoch != new
            || !state.epoch_transition.as_ref().is_some_and(|transition| {
                transition.old == old
                    && transition.new == new
                    && transition.phase == Some(EpochTransitionPhase::Committed)
            })
        {
            return Err(FaultError::Transitioning);
        }
        state.epoch_transition = None;
        drop(state);
        self.wake.notify_waiters();
        Ok(())
    }

    pub(crate) fn rollback_epoch_transition(&self) -> Result<(), FaultError> {
        let mut state = self.state.lock();
        let Some(transition) = state.epoch_transition.clone() else {
            drop(state);
            return Err(self.report_local_fault(LocalFault::Other(
                "epoch transition rollback marker disappeared".into(),
            )));
        };
        if transition.phase != Some(EpochTransitionPhase::Committed) {
            drop(state);
            return Err(self.report_local_fault(LocalFault::Other(
                "epoch transition rollback observed a non-committed marker".into(),
            )));
        }
        let Some(committed_snapshot) = transition.committed_snapshot.as_ref() else {
            drop(state);
            return Err(self.report_local_fault(LocalFault::Other(
                "epoch transition rollback snapshot missing".into(),
            )));
        };
        if !committed_snapshot.matches(&state) {
            state.lifecycle = ReplicaLifecycle::Faulted;
            state.lease_expired = true;
            state.lease_generation = state.lease_generation.saturating_add(1);
            state.epoch_transition = None;
            drop(state);
            self.wake.notify_waiters();
            return Err(FaultError::Faulted(
                "epoch transition rollback raced with a concurrent state change".into(),
            ));
        }

        let Some(coordinator) = state.coordinator.clone() else {
            state.lifecycle = ReplicaLifecycle::Faulted;
            state.lease_expired = true;
            state.lease_generation = state.lease_generation.saturating_add(1);
            state.epoch_transition = None;
            drop(state);
            self.wake.notify_waiters();
            return Err(FaultError::Faulted(
                "epoch transition rollback coordinator disappeared".into(),
            ));
        };
        let Some(expected_coordinator) = transition.committed_coordinator_snapshot.as_ref() else {
            state.lifecycle = ReplicaLifecycle::Faulted;
            state.lease_expired = true;
            state.lease_generation = state.lease_generation.saturating_add(1);
            state.epoch_transition = None;
            drop(state);
            self.wake.notify_waiters();
            return Err(FaultError::Faulted(
                "epoch transition rollback coordinator snapshot missing".into(),
            ));
        };
        let mut coordinator = coordinator.lock();
        let current_coordinator = match coordinator.persisted() {
            Ok(bytes) => bytes,
            Err(error) => {
                state.lifecycle = ReplicaLifecycle::Faulted;
                state.lease_expired = true;
                state.lease_generation = state.lease_generation.saturating_add(1);
                state.epoch_transition = None;
                drop(coordinator);
                drop(state);
                self.wake.notify_waiters();
                return Err(FaultError::Faulted(format!(
                    "epoch transition rollback coordinator could not be read: {error}"
                )));
            }
        };
        if current_coordinator != *expected_coordinator {
            state.lifecycle = ReplicaLifecycle::Faulted;
            state.lease_expired = true;
            state.lease_generation = state.lease_generation.saturating_add(1);
            state.epoch_transition = None;
            drop(coordinator);
            drop(state);
            self.wake.notify_waiters();
            return Err(FaultError::Faulted(
                "epoch transition rollback raced with a concurrent coordinator change".into(),
            ));
        }
        if let Some(snapshot) = transition.coordinator_snapshot.as_ref() {
            if coordinator.restore_persisted(snapshot).is_err() {
                state.lifecycle = ReplicaLifecycle::Faulted;
                state.lease_expired = true;
                state.lease_generation = state.lease_generation.saturating_add(1);
                state.epoch_transition = None;
                drop(coordinator);
                drop(state);
                self.wake.notify_waiters();
                return Err(FaultError::Faulted(
                    "epoch transition rollback coordinator restore failed".into(),
                ));
            }
        }
        drop(coordinator);

        let transition = state
            .epoch_transition
            .take()
            .expect("transition marker exists");
        state.lifecycle = transition.prior_lifecycle;
        state.epoch = transition.prior_epoch;
        state.lease_expired = transition.prior_lease_expired;
        state.members = transition.prior_members;
        state.configuration = transition.prior_configuration;
        state.leases = transition.prior_leases;
        state.adapter_approvals = transition.prior_adapter_approvals;
        state.lease_generation = state
            .lease_generation
            .max(transition.prior_lease_generation)
            .saturating_add(1);
        let epoch = state.epoch;
        let generation = state.lease_generation;
        let expired = state.lease_expired;
        state.leases.insert(
            self.node_id(),
            Lease {
                replica: self.node_id(),
                epoch,
                generation,
                expired,
            },
        );
        drop(state);
        self.wake.notify_waiters();
        Ok(())
    }

    pub(crate) fn prepare_successor_configuration(
        &self,
        expected_old: ConfigurationEpoch,
        expected_generation: u64,
        configuration: &Configuration,
    ) -> Result<(), FaultError> {
        let mut state = self.state.lock();
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if state.epoch != expected_old {
            return Err(FaultError::StaleEpoch {
                expected: expected_old,
                active: state.epoch,
            });
        }
        if state.lease_generation != expected_generation {
            return Err(FaultError::StaleToken);
        }
        if !state.epoch_transition.as_ref().is_some_and(|transition| {
            transition.old == expected_old
                && transition.new == configuration.epoch
                && transition.generation == expected_generation
                && transition.adapter_approved
                && transition.phase.is_none()
        }) {
            return Err(FaultError::Transitioning);
        }
        if !state.adapter_approvals.contains(&configuration.epoch) {
            return Err(FaultError::Configuration(
                "adapter transition was not validated".into(),
            ));
        }
        for replica in state.members.difference(
            &configuration
                .members
                .iter()
                .copied()
                .collect::<BTreeSet<_>>(),
        ) {
            if !state.leases.get(replica).is_some_and(|lease| lease.expired) {
                return Err(FaultError::Configuration(
                    "removed replica lease has not expired".into(),
                ));
            }
        }
        let coordinator = state.coordinator.clone();
        let Some(coordinator) = coordinator else {
            return Err(FaultError::Configuration(
                "persisted configuration state required".into(),
            ));
        };
        let mut coordinator = coordinator.lock();
        if !coordinator.is_restored() {
            return Err(FaultError::Configuration(
                "persisted configuration state required".into(),
            ));
        }
        coordinator
            .validate_activation(configuration)
            .map_err(|error| FaultError::Configuration(error.to_string()))?;
        if let Err(error) = coordinator.activate(configuration.clone()) {
            let persistence = match &error {
                ConfigurationError::Persistence(_) => Some(PersistenceOutcome::Indeterminate),
                ConfigurationError::PersistenceOutcome { outcome, .. } => Some(*outcome),
                _ => None,
            };
            let message = error.to_string();
            drop(coordinator);
            drop(state);
            if let Some(outcome) = persistence {
                if outcome == PersistenceOutcome::Indeterminate {
                    return Err(self.report_local_fault(LocalFault::Persistence(outcome)));
                }
                return Err(FaultError::PersistenceOutcome { outcome, message });
            }
            return Err(FaultError::Configuration(message));
        }
        let prepared_coordinator_snapshot = coordinator
            .persisted()
            .map_err(|error| FaultError::Configuration(error.to_string()))?;
        state
            .epoch_transition
            .as_mut()
            .expect("epoch transition marker disappeared while preparing")
            .prepared_coordinator_snapshot = Some(prepared_coordinator_snapshot);
        state
            .epoch_transition
            .as_mut()
            .expect("epoch transition marker disappeared while preparing")
            .phase = Some(EpochTransitionPhase::Prepared);
        Ok(())
    }

    pub fn lease_generation(&self) -> u64 {
        self.state.lock().lease_generation
    }

    pub fn members(&self) -> BTreeSet<NodeId> {
        self.state.lock().members.clone()
    }

    pub fn set_members(&self, members: impl IntoIterator<Item = NodeId>) {
        let members: BTreeSet<_> = members.into_iter().collect();
        let mut state = self.state.lock();
        if state.active_recovery.is_some() && members != state.members {
            state.active_recovery = None;
            state.authorized_recovery_sources.clear();
            state.issued_recovery_sources.clear();
            state.lifecycle = ReplicaLifecycle::Fenced;
            state.lease_expired = true;
            state.lease_generation = state.lease_generation.saturating_add(1);
            drop(state);
            self.wake.notify_waiters();
            return;
        }
        if state.configuration.is_some() || !state.members.is_empty() {
            return;
        }
        state.members = members;
        state.authorized_recovery_sources.clear();
        state.issued_recovery_sources.clear();
        state.lease_generation = state.lease_generation.saturating_add(1);
        state.lease_expired = !state.members.is_empty() && !state.members.contains(&self.node_id());
        let epoch = state.epoch;
        for member in state.members.clone() {
            state.leases.entry(member).or_insert(Lease {
                replica: member,
                epoch,
                generation: 0,
                expired: false,
            });
        }
    }

    pub fn active_members(&self) -> BTreeSet<NodeId> {
        self.members()
    }

    pub fn configuration(&self) -> Option<Configuration> {
        self.state.lock().configuration.clone()
    }

    pub fn configuration_digest(&self) -> u32 {
        let state = self.state.lock();
        configuration_digest(state.configuration.as_ref(), state.epoch, &state.members)
    }

    pub fn active_recovery(&self) -> Option<ActiveRecovery> {
        self.state.lock().active_recovery.clone()
    }

    pub fn recovery_session(&self) -> Option<RecoverySession> {
        self.active_recovery().map(|active| active.session)
    }

    pub fn recovery_source_grant(&self, source: NodeId) -> Result<RecoverySourceGrant, FaultError> {
        self.issue_recovery_source_grant(source)
    }

    fn issue_recovery_source_grant(
        &self,
        source: NodeId,
    ) -> Result<RecoverySourceGrant, FaultError> {
        let state = self.state.lock();
        let active = state
            .active_recovery
            .as_ref()
            .ok_or(FaultError::StaleRecoverySession)?;
        if state.lifecycle == ReplicaLifecycle::Faulted || state.lease_expired {
            return Err(if state.lifecycle == ReplicaLifecycle::Faulted {
                FaultError::Unavailable
            } else {
                FaultError::LeaseExpired
            });
        }
        if active.session.target_epoch != state.epoch
            || active.session.target_configuration_digest
                != configuration_digest(state.configuration.as_ref(), state.epoch, &state.members)
        {
            return Err(FaultError::StaleRecoverySession);
        }
        if !active.session.selected_sources.contains(&source)
            || (!state.members.is_empty() && !state.members.contains(&source))
        {
            return Err(FaultError::Fenced);
        }
        if state.leases.get(&source).is_some_and(|lease| lease.expired) {
            return Err(FaultError::LeaseExpired);
        }
        state
            .issued_recovery_sources
            .get(&(active.session.session_id.0, source))
            .cloned()
            .ok_or(FaultError::StaleRecoverySession)
    }

    pub fn authorize_recovery_source(&self, target: &FaultManager) -> Result<(), FaultError> {
        let grant = target.issue_recovery_source_grant(self.node_id())?;
        let mut state = self.state.lock();
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if state.lifecycle != ReplicaLifecycle::Serving {
            return Err(FaultError::for_lifecycle(state.lifecycle));
        }
        if state.lease_expired {
            return Err(FaultError::LeaseExpired);
        }
        if grant.source != self.node_id() {
            return Err(FaultError::Fenced);
        }
        if grant.epoch != state.epoch || grant.source_lease_generation != state.lease_generation {
            return Err(FaultError::StaleEpoch {
                expected: grant.epoch,
                active: state.epoch,
            });
        }
        if grant.configuration_digest
            != configuration_digest(state.configuration.as_ref(), state.epoch, &state.members)
        {
            return Err(FaultError::StaleRecoverySession);
        }
        if state.members.is_empty() {
            if grant.target != self.node_id() || grant.source != self.node_id() {
                return Err(FaultError::Fenced);
            }
        } else if !state.members.contains(&grant.target) || !state.members.contains(&grant.source) {
            return Err(FaultError::Fenced);
        }
        if let Some(existing) = state.authorized_recovery_sources.get(&grant.session_id.0) {
            if existing != &grant {
                return Err(FaultError::StaleRecoverySession);
            }
            return Ok(());
        }
        state
            .authorized_recovery_sources
            .insert(grant.session_id.0, grant);
        Ok(())
    }

    pub(crate) fn install_recovery_source_grant(
        &self,
        sender: NodeId,
        target: NodeId,
        token: RecoveryToken,
        grant: RecoverySourceGrant,
    ) -> Result<(), FaultError> {
        let mut state = self.state.lock();
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if state.lifecycle != ReplicaLifecycle::Serving {
            return Err(FaultError::for_lifecycle(state.lifecycle));
        }
        if state.lease_expired {
            return Err(FaultError::LeaseExpired);
        }
        if grant.target != target
            || sender != grant.target
            || grant.source != self.node_id()
            || grant.epoch != token.epoch
            || grant.epoch != state.epoch
            || grant.session_id != token.session_id
            || grant.lease_generation != token.lease_generation
            || grant.source_lease_generation
                != state
                    .leases
                    .get(&self.node_id())
                    .map(|lease| lease.generation)
                    .unwrap_or_default()
            || grant.configuration_digest
                != configuration_digest(state.configuration.as_ref(), state.epoch, &state.members)
            || !grant.selected_sources.contains(&self.node_id())
            || (!state.members.is_empty() && !grant.selected_sources.is_subset(&state.members))
        {
            return Err(FaultError::StaleRecoverySession);
        }
        if state.epoch_transition.is_some() {
            return Err(FaultError::Transitioning);
        }
        if let Some(existing) = state.authorized_recovery_sources.get(&grant.session_id.0) {
            if existing != &grant {
                return Err(FaultError::StaleRecoverySession);
            }
            return Ok(());
        }
        state
            .authorized_recovery_sources
            .insert(grant.session_id.0, grant);
        Ok(())
    }

    pub fn validate_recovery_envelope(
        &self,
        sender: NodeId,
        target: NodeId,
        token: RecoveryToken,
        grant: RecoverySourceGrant,
    ) -> Result<(), FaultError> {
        let state = self.state.lock();
        if let Some(active) = state.active_recovery.as_ref() {
            if active.session.recovering_replica == self.node_id() {
                if target != self.node_id() {
                    return Err(FaultError::StaleRecoverySession);
                }
                self.validate_recovery_token_locked(&state, token)?;
                return self
                    .validate_issued_recovery_grant_locked(&state, sender, target, token, &grant);
            }
        }
        self.validate_authorized_source_locked(&state, sender, target, token, &grant)
    }

    fn validate_issued_recovery_grant_locked(
        &self,
        state: &FaultState,
        sender: NodeId,
        target: NodeId,
        token: RecoveryToken,
        grant: &RecoverySourceGrant,
    ) -> Result<(), FaultError> {
        let active = state
            .active_recovery
            .as_ref()
            .ok_or(FaultError::StaleRecoverySession)?;
        let expected = state
            .issued_recovery_sources
            .get(&(token.session_id.0, sender))
            .ok_or(FaultError::StaleRecoverySession)?;
        if expected != grant
            || grant.target != target
            || grant.target != active.session.recovering_replica
            || grant.source != sender
            || grant.epoch != token.epoch
            || grant.session_id != token.session_id
            || grant.lease_generation != token.lease_generation
            || grant.configuration_digest != active.session.target_configuration_digest
            || grant.selected_sources != active.session.selected_sources
            || !grant.selected_sources.contains(&sender)
            || grant.source_lease_generation
                != state
                    .leases
                    .get(&sender)
                    .map(|lease| lease.generation)
                    .unwrap_or_default()
        {
            return Err(FaultError::StaleRecoverySession);
        }
        if state.epoch_transition.is_some() {
            return Err(FaultError::Transitioning);
        }
        Ok(())
    }

    fn validate_authorized_source_locked(
        &self,
        state: &FaultState,
        sender: NodeId,
        target: NodeId,
        token: RecoveryToken,
        grant: &RecoverySourceGrant,
    ) -> Result<(), FaultError> {
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if state.lifecycle != ReplicaLifecycle::Serving {
            return Err(FaultError::for_lifecycle(state.lifecycle));
        }
        if state.lease_expired {
            return Err(FaultError::LeaseExpired);
        }
        if grant.target != target
            || sender != grant.target
            || grant.source != self.node_id()
            || grant.epoch != token.epoch
            || grant.epoch != state.epoch
            || grant.session_id != token.session_id
            || grant.lease_generation != token.lease_generation
            || grant.source_lease_generation
                != state
                    .leases
                    .get(&self.node_id())
                    .map(|lease| lease.generation)
                    .unwrap_or_default()
            || grant.configuration_digest
                != configuration_digest(state.configuration.as_ref(), state.epoch, &state.members)
            || !grant.selected_sources.contains(&self.node_id())
            || (!state.members.is_empty() && !grant.selected_sources.is_subset(&state.members))
        {
            return Err(FaultError::StaleRecoverySession);
        }
        if state.epoch_transition.is_some() {
            return Err(FaultError::Transitioning);
        }
        Ok(())
    }

    fn issue_recovery_grants_locked(state: &mut FaultState) {
        let Some(active) = state.active_recovery.as_ref() else {
            return;
        };
        let session = active.session.clone();
        let lease_generation = state.lease_generation;
        for source in session.selected_sources.iter().copied() {
            state.issued_recovery_sources.insert(
                (session.session_id.0, source),
                RecoverySourceGrant {
                    session_id: session.session_id,
                    target: session.recovering_replica,
                    source,
                    epoch: session.target_epoch,
                    lease_generation,
                    source_lease_generation: state
                        .leases
                        .get(&source)
                        .map(|lease| lease.generation)
                        .unwrap_or_default(),
                    configuration_digest: session.target_configuration_digest,
                    selected_sources: session.selected_sources.clone(),
                },
            );
        }
    }

    fn reset_active_recovery_locked(state: &mut FaultState) {
        if let Some(active) = state.active_recovery.as_mut() {
            active.phase = ReplicaLifecycle::SelectingSources;
            active.verified_chunks.clear();
            active.verified_chunk_bytes.clear();
            active.verified_chunk_checksums.clear();
            active.cache_rebuild_bytes = None;
            active.cache_rebuild_checksum = None;
            active.installed_frontiers = None;
            active.validation_certificate = None;
            active.recovery_pins_held = false;
            active.evidence_producer_attested = false;
            active.proof = None;
            active.source_cursors.clear();
        }
        state.authorized_recovery_sources.clear();
        state.issued_recovery_sources.clear();
        state.lifecycle = ReplicaLifecycle::SelectingSources;
    }

    fn seed_recovery_session(&self) {
        let mut state = self.state.lock();
        if state.active_recovery.is_some()
            || (!state.members.is_empty() && !state.members.contains(&self.node_id()))
        {
            return;
        }
        let selected_sources = if state.members.is_empty() {
            [self.node_id()].into_iter().collect()
        } else {
            state.members.clone()
        };
        let session = RecoverySession {
            session_id: RecoverySessionId(
                self.recovery_session.fetch_add(1, Ordering::Relaxed).into(),
            ),
            target_epoch: state.epoch,
            target_configuration_digest: configuration_digest(
                state.configuration.as_ref(),
                state.epoch,
                &state.members,
            ),
            recovering_replica: self.node_id(),
            selected_sources,
            per_shard_targets: Vec::new(),
        };
        state.lease_generation = state.lease_generation.saturating_add(1);
        state.lease_expired = false;
        state.active_recovery = Some(ActiveRecovery {
            session,
            phase: ReplicaLifecycle::SelectingSources,
            verified_chunks: BTreeMap::new(),
            verified_chunk_bytes: BTreeMap::new(),
            verified_chunk_checksums: BTreeMap::new(),
            cache_rebuild_bytes: None,
            cache_rebuild_checksum: None,
            installed_frontiers: None,
            validation_certificate: None,
            recovery_pins_held: false,
            evidence_producer_attested: false,
            proof: None,
            source_cursors: BTreeMap::new(),
        });
        Self::issue_recovery_grants_locked(&mut state);
    }

    pub fn begin_recovery(&self, session: RecoverySession) -> Result<RecoveryToken, FaultError> {
        self.begin_recovery_inner(session, ReplicaLifecycle::SelectingSources)
    }

    fn begin_recovery_inner(
        &self,
        session: RecoverySession,
        phase: ReplicaLifecycle,
    ) -> Result<RecoveryToken, FaultError> {
        let mut state = self.state.lock();
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if state.lifecycle == ReplicaLifecycle::Fenced
            || (!state.members.is_empty() && !state.members.contains(&self.node_id()))
        {
            return Err(FaultError::Fenced);
        }
        if state.epoch != session.target_epoch {
            return Err(FaultError::StaleEpoch {
                expected: session.target_epoch,
                active: state.epoch,
            });
        }
        if session.recovering_replica != self.node_id() {
            return Err(FaultError::Fenced);
        }
        if session.target_configuration_digest
            != configuration_digest(state.configuration.as_ref(), state.epoch, &state.members)
        {
            return Err(FaultError::Recovery(
                "recovery session configuration digest does not match".into(),
            ));
        }
        if session.selected_sources.is_empty()
            || session.selected_sources.iter().any(|source| {
                if state.members.is_empty() {
                    *source != self.node_id()
                } else {
                    !state.members.contains(source)
                }
            })
        {
            return Err(FaultError::Recovery(
                "recovery session has no eligible sources".into(),
            ));
        }
        if state.active_recovery.is_some() {
            return Err(FaultError::Recovery(
                "a recovery session is already active".into(),
            ));
        }

        state.lease_generation = state.lease_generation.saturating_add(1);
        state.lease_expired = false;
        let lease_generation = state.lease_generation;
        let source_cursors = RECOVERY_ARTIFACTS
            .into_iter()
            .map(|artifact| (artifact, 0))
            .collect();
        state.active_recovery = Some(ActiveRecovery {
            session: session.clone(),
            phase,
            verified_chunks: BTreeMap::new(),
            verified_chunk_bytes: BTreeMap::new(),
            verified_chunk_checksums: BTreeMap::new(),
            cache_rebuild_bytes: None,
            cache_rebuild_checksum: None,
            installed_frontiers: None,
            validation_certificate: None,
            recovery_pins_held: false,
            evidence_producer_attested: false,
            proof: None,
            source_cursors,
        });
        Self::issue_recovery_grants_locked(&mut state);
        state.lifecycle = phase;
        drop(state);
        self.wake.notify_waiters();
        Ok(RecoveryToken::new(
            session.session_id,
            session.target_epoch,
            lease_generation,
        ))
    }

    pub fn select_recovery_sources(
        &self,
        token: RecoveryToken,
    ) -> Result<BTreeSet<NodeId>, FaultError> {
        let mut state = self.state.lock();
        self.validate_recovery_token_locked(&state, token)?;
        let members = state.members.clone();
        let leases = state.leases.clone();
        let active = state
            .active_recovery
            .as_mut()
            .ok_or(FaultError::Unavailable)?;
        if active.phase != ReplicaLifecycle::SelectingSources {
            return Err(FaultError::Recovery(
                "recovery sources have already been selected".into(),
            ));
        }
        let eligible: BTreeSet<_> = active
            .session
            .selected_sources
            .iter()
            .copied()
            .filter(|source| {
                (members.is_empty() || members.contains(source))
                    && leases.get(source).is_none_or(|lease| !lease.expired)
            })
            .collect();
        if eligible.is_empty() {
            return Err(FaultError::Recovery(
                "recovery session has no eligible sources".into(),
            ));
        }
        active.phase = ReplicaLifecycle::Transferring;
        Self::issue_recovery_grants_locked(&mut state);
        state.lifecycle = ReplicaLifecycle::Transferring;
        Ok(eligible)
    }

    pub fn record_recovery_chunk(
        &self,
        token: RecoveryToken,
        artifact: RecoveryArtifact,
        chunk_index: u32,
    ) -> Result<(), FaultError> {
        let mut state = self.state.lock();
        self.validate_recovery_token_locked(&state, token)?;
        let active = state
            .active_recovery
            .as_mut()
            .ok_or(FaultError::Unavailable)?;
        active.evidence_producer_attested = false;
        active
            .verified_chunks
            .entry(artifact)
            .or_default()
            .insert(chunk_index);
        Ok(())
    }

    pub fn record_recovery_chunk_with_bytes(
        &self,
        token: RecoveryToken,
        artifact: RecoveryArtifact,
        chunk_index: u32,
        bytes: Vec<u8>,
    ) -> Result<(), FaultError> {
        self.record_recovery_chunk_with_bytes_inner(token, artifact, chunk_index, bytes, false)
    }

    pub(crate) fn record_accepted_recovery_chunk_with_bytes(
        &self,
        token: RecoveryToken,
        artifact: RecoveryArtifact,
        chunk_index: u32,
        bytes: Vec<u8>,
    ) -> Result<(), FaultError> {
        self.record_recovery_chunk_with_bytes_inner(token, artifact, chunk_index, bytes, true)
    }

    fn record_recovery_chunk_with_bytes_inner(
        &self,
        token: RecoveryToken,
        artifact: RecoveryArtifact,
        chunk_index: u32,
        bytes: Vec<u8>,
        producer_owned: bool,
    ) -> Result<(), FaultError> {
        let mut state = self.state.lock();
        self.validate_recovery_token_locked(&state, token)?;
        let checksum = checksum(&bytes);
        let active = state
            .active_recovery
            .as_mut()
            .ok_or(FaultError::Unavailable)?;
        if !producer_owned {
            active.evidence_producer_attested = false;
        }
        active
            .verified_chunks
            .entry(artifact)
            .or_default()
            .insert(chunk_index);
        active
            .verified_chunk_bytes
            .entry(artifact)
            .or_default()
            .insert(chunk_index, bytes);
        active
            .verified_chunk_checksums
            .entry(artifact)
            .or_default()
            .insert(chunk_index, checksum);
        Ok(())
    }

    pub fn record_recovery_chunk_message(
        &self,
        token: RecoveryToken,
        chunk: RecoveryChunk,
    ) -> Result<(), FaultError> {
        if chunk.session_id != token.session_id
            || chunk.target_epoch != token.epoch
            || chunk.checksum != checksum(&chunk.bytes)
        {
            return Err(FaultError::IncompleteRecovery);
        }
        let state = self.state.lock();
        self.validate_issued_recovery_grant_locked(
            &state,
            chunk.source,
            self.node_id(),
            token,
            state
                .issued_recovery_sources
                .get(&(token.session_id.0, chunk.source))
                .ok_or(FaultError::StaleRecoverySession)?,
        )?;
        drop(state);
        self.record_recovery_chunk_with_bytes(token, chunk.artifact, chunk.chunk_index, chunk.bytes)
    }

    pub(crate) fn record_accepted_recovery_chunk_message(
        &self,
        sender: NodeId,
        token: RecoveryToken,
        chunk: RecoveryChunk,
    ) -> Result<(), FaultError> {
        if chunk.source != sender
            || chunk.session_id != token.session_id
            || chunk.target_epoch != token.epoch
            || chunk.checksum != checksum(&chunk.bytes)
        {
            return Err(FaultError::IncompleteRecovery);
        }
        let state = self.state.lock();
        self.validate_recovery_token_locked(&state, token)?;
        self.validate_issued_recovery_grant_locked(
            &state,
            sender,
            self.node_id(),
            token,
            state
                .issued_recovery_sources
                .get(&(token.session_id.0, sender))
                .ok_or(FaultError::StaleRecoverySession)?,
        )?;
        drop(state);
        self.record_accepted_recovery_chunk_with_bytes(
            token,
            chunk.artifact,
            chunk.chunk_index,
            chunk.bytes,
        )
    }

    pub fn record_recovery_validation(
        &self,
        token: RecoveryToken,
        certificate: Vec<u8>,
        installed_frontiers: Vec<RecoveryFrontier>,
    ) -> Result<(), FaultError> {
        self.record_recovery_validation_inner(token, certificate, installed_frontiers, false)
    }

    pub(crate) fn record_accepted_recovery_validation(
        &self,
        token: RecoveryToken,
        certificate: Vec<u8>,
        installed_frontiers: Vec<RecoveryFrontier>,
    ) -> Result<(), FaultError> {
        self.record_recovery_validation_inner(token, certificate, installed_frontiers, true)
    }

    fn record_recovery_validation_inner(
        &self,
        token: RecoveryToken,
        certificate: Vec<u8>,
        installed_frontiers: Vec<RecoveryFrontier>,
        producer_owned: bool,
    ) -> Result<(), FaultError> {
        if certificate.is_empty() {
            return Err(FaultError::IncompleteRecovery);
        }
        let mut state = self.state.lock();
        self.validate_recovery_token_locked(&state, token)?;
        let active = state
            .active_recovery
            .as_mut()
            .ok_or(FaultError::Unavailable)?;
        if !installed_frontiers_match_target(
            &active.session.per_shard_targets,
            &installed_frontiers,
        ) {
            return Err(FaultError::IncompleteRecovery);
        }
        if !producer_owned {
            active.evidence_producer_attested = false;
        } else {
            active.evidence_producer_attested = true;
        }
        active.validation_certificate = Some(certificate);
        active.installed_frontiers = Some(installed_frontiers);
        Ok(())
    }

    pub fn record_cache_rebuild_with_bytes(
        &self,
        token: RecoveryToken,
        bytes: Vec<u8>,
    ) -> Result<(), FaultError> {
        self.record_cache_rebuild_with_bytes_inner(token, bytes, false)
    }

    pub(crate) fn record_accepted_cache_rebuild_with_bytes(
        &self,
        token: RecoveryToken,
        bytes: Vec<u8>,
    ) -> Result<(), FaultError> {
        self.record_cache_rebuild_with_bytes_inner(token, bytes, true)
    }

    fn record_cache_rebuild_with_bytes_inner(
        &self,
        token: RecoveryToken,
        bytes: Vec<u8>,
        producer_owned: bool,
    ) -> Result<(), FaultError> {
        let mut state = self.state.lock();
        self.validate_recovery_token_locked(&state, token)?;
        let active = state
            .active_recovery
            .as_mut()
            .ok_or(FaultError::Unavailable)?;
        if !producer_owned {
            active.evidence_producer_attested = false;
        }
        active.cache_rebuild_checksum = Some(checksum(&bytes));
        active.cache_rebuild_bytes = Some(bytes);
        Ok(())
    }

    pub(crate) fn record_recovery_pin(&self, token: RecoveryToken) -> Result<(), FaultError> {
        let mut state = self.state.lock();
        self.validate_recovery_token_locked(&state, token)?;
        state
            .active_recovery
            .as_mut()
            .ok_or(FaultError::Unavailable)?
            .recovery_pins_held = true;
        Ok(())
    }

    pub fn advance_recovery<T>(
        &self,
        token: RecoveryToken,
        step: T,
    ) -> Result<Option<NodeId>, FaultError>
    where
        T: Into<RecoveryAdvance>,
    {
        let mut state = self.state.lock();
        self.validate_recovery_token_locked(&state, token)?;
        match step.into() {
            RecoveryAdvance::Phase(phase) => {
                if !matches!(
                    phase,
                    ReplicaLifecycle::SelectingSources
                        | ReplicaLifecycle::Transferring
                        | ReplicaLifecycle::InstallingCheckpoint
                        | ReplicaLifecycle::InstallingProtocolSnapshot
                        | ReplicaLifecycle::RepairingProtocolState
                        | ReplicaLifecycle::RebuildingCache
                        | ReplicaLifecycle::Validating
                ) {
                    return Err(FaultError::Recovery(
                        "invalid recovery lifecycle transition".into(),
                    ));
                }
                let current = state
                    .active_recovery
                    .as_ref()
                    .ok_or(FaultError::Unavailable)?
                    .phase;
                if phase == ReplicaLifecycle::SelectingSources
                    && current != ReplicaLifecycle::SelectingSources
                {
                    Self::reset_active_recovery_locked(&mut state);
                }
                let sequential = phase == current
                    || phase == ReplicaLifecycle::SelectingSources
                    || matches!(
                        (current, phase),
                        (
                            ReplicaLifecycle::SelectingSources,
                            ReplicaLifecycle::Transferring
                        ) | (
                            ReplicaLifecycle::Transferring,
                            ReplicaLifecycle::InstallingCheckpoint,
                        ) | (
                            ReplicaLifecycle::InstallingCheckpoint,
                            ReplicaLifecycle::InstallingProtocolSnapshot,
                        ) | (
                            ReplicaLifecycle::InstallingProtocolSnapshot,
                            ReplicaLifecycle::RepairingProtocolState,
                        ) | (
                            ReplicaLifecycle::RepairingProtocolState,
                            ReplicaLifecycle::RebuildingCache,
                        ) | (
                            ReplicaLifecycle::RebuildingCache,
                            ReplicaLifecycle::Validating
                        )
                    );
                if !sequential {
                    return Err(FaultError::Recovery(
                        "recovery lifecycle transition is not sequential".into(),
                    ));
                }
                if let Some(active) = state.active_recovery.as_mut() {
                    active.phase = phase;
                }
                state.lifecycle = phase;
                Ok(None)
            }
            RecoveryAdvance::Source(artifact) => {
                let members = state.members.clone();
                let leases = state.leases.clone();
                let (next, exhausted) = {
                    let active = state
                        .active_recovery
                        .as_mut()
                        .ok_or(FaultError::Unavailable)?;
                    let cursor = active.source_cursors.entry(artifact).or_default();
                    let next = active
                        .session
                        .selected_sources
                        .iter()
                        .enumerate()
                        .skip((*cursor).saturating_add(1))
                        .find(|(_, source)| {
                            (members.is_empty() || members.contains(source))
                                && leases.get(source).is_none_or(|lease| !lease.expired)
                        });
                    if let Some((index, source)) = next {
                        *cursor = index;
                        (Some(*source), false)
                    } else {
                        (None, true)
                    }
                };
                if exhausted {
                    state.active_recovery = None;
                    state.authorized_recovery_sources.clear();
                    state.issued_recovery_sources.clear();
                    state.lifecycle = ReplicaLifecycle::SelectingSources;
                    state.lease_generation = state.lease_generation.saturating_add(1);
                    drop(state);
                    self.wake.notify_waiters();
                    return Ok(None);
                }
                Ok(next)
            }
        }
    }

    pub fn invalidate_recovery(&self, target_epoch: ConfigurationEpoch) -> Result<(), FaultError> {
        let mut state = self.state.lock();
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if target_epoch < state.epoch {
            return Err(FaultError::StaleEpoch {
                expected: target_epoch,
                active: state.epoch,
            });
        }
        state.active_recovery = None;
        state.authorized_recovery_sources.clear();
        state.issued_recovery_sources.clear();
        state.epoch = target_epoch;
        if let Some(configuration) = state.configuration.as_mut() {
            configuration.epoch = target_epoch;
        }
        state.lease_generation = state.lease_generation.saturating_add(1);
        state.lease_expired = true;
        state.lifecycle = ReplicaLifecycle::SelectingSources;
        for lease in state.leases.values_mut() {
            lease.epoch = target_epoch;
            lease.generation = lease.generation.saturating_add(1);
        }
        drop(state);
        self.wake.notify_waiters();
        Ok(())
    }

    pub fn revalidate_recovery(&self, token: RecoveryToken) -> Result<(), FaultError> {
        let state = self.state.lock();
        self.validate_recovery_token_locked(&state, token)
    }

    fn validate_recovery_token_locked(
        &self,
        state: &FaultState,
        token: RecoveryToken,
    ) -> Result<(), FaultError> {
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if state.lifecycle == ReplicaLifecycle::Fenced
            || (!state.members.is_empty() && !state.members.contains(&self.node_id()))
        {
            return Err(FaultError::Fenced);
        }
        let active = state
            .active_recovery
            .as_ref()
            .ok_or(FaultError::StaleRecoverySession)?;
        if active.session.recovering_replica != self.node_id() {
            return Err(FaultError::Fenced);
        }
        if token.session_id != active.session.session_id {
            return Err(FaultError::StaleRecoverySession);
        }
        if active.session.target_configuration_digest
            != configuration_digest(state.configuration.as_ref(), state.epoch, &state.members)
        {
            return Err(FaultError::StaleRecoverySession);
        }
        if token.epoch != active.session.target_epoch || token.epoch != state.epoch {
            return Err(FaultError::StaleEpoch {
                expected: token.epoch,
                active: state.epoch,
            });
        }
        if token.lease_generation != state.lease_generation {
            return Err(FaultError::StaleToken);
        }
        if state.lease_expired {
            return Err(FaultError::LeaseExpired);
        }
        if state.epoch_transition.is_some() {
            return Err(FaultError::Transitioning);
        }
        Ok(())
    }

    pub async fn validate_configuration_change<const K: usize, const V: usize>(
        &self,
        adapter: &(dyn ProtocolAdapter<K, V> + Send + Sync),
        old: ConfigurationEpoch,
        configuration: &Configuration,
    ) -> Result<(), FaultError> {
        if let Some(previous) = self.configuration() {
            if previous.epoch != old {
                return Err(FaultError::StaleEpoch {
                    expected: old,
                    active: previous.epoch,
                });
            }
            let old_members: BTreeSet<_> = previous.members.iter().copied().collect();
            let new_members: BTreeSet<_> = configuration.members.iter().copied().collect();
            if old_members.is_empty()
                || new_members.is_empty()
                || old_members.is_disjoint(&new_members)
            {
                return Err(FaultError::Configuration(
                    "joint configuration must retain an active member overlap".into(),
                ));
            }
            for member in new_members.difference(&old_members) {
                if !configuration.recovery_targets.contains_key(member) {
                    return Err(FaultError::Recovery(format!(
                        "joining replica {member} has no recovery target"
                    )));
                }
            }
            if configuration
                .recovery_targets
                .keys()
                .any(|member| !new_members.contains(member))
            {
                return Err(FaultError::Recovery(
                    "recovery target is assigned to a non-member replica".into(),
                ));
            }
        }
        adapter
            .validate_configuration_change(old, configuration)
            .await
            .map_err(|error| self.adapter_error("configuration validation", error))
    }

    pub(crate) fn run_recovery_hooks_for_target<const K: usize, const V: usize>(
        &self,
        adapter: &(dyn ProtocolAdapter<K, V> + Send + Sync),
        epoch: ConfigurationEpoch,
        required: &[MaterializationProgress],
    ) -> Result<(u64, RecoveryValidation, RecoveryHookEvidence), FaultError> {
        block_on_recovery(self.run_session_recovery_hooks(adapter, epoch, required, false, None))
    }

    async fn run_session_recovery_hooks<const K: usize, const V: usize>(
        &self,
        adapter: &(dyn ProtocolAdapter<K, V> + Send + Sync),
        epoch: ConfigurationEpoch,
        required: &[MaterializationProgress],
        validate_frontiers: bool,
        context: Option<&ReplicationContext<K, V>>,
    ) -> Result<(u64, RecoveryValidation, RecoveryHookEvidence), FaultError> {
        adapter
            .configure_recovery_targets(required)
            .map_err(|error| self.recovery_adapter_error("recovery target configuration", error))?;
        if adapter.uses_exact_recovery_targets() && required.is_empty() {
            return Err(FaultError::RecoveryPending(
                "exact recovery requires an explicitly configured zero target".into(),
            ));
        }
        let target = adapter
            .recovery_target(epoch)
            .map_err(|error| self.recovery_adapter_error("recovery target", error))?;
        self.record_recovery_target(epoch, target);

        let (session, token, cut) = self.recovery_contract(epoch, required)?;
        self.revalidate_recovery(token)?;
        self.select_recovery_sources(token)?;
        self.advance_recovery(token, ReplicaLifecycle::InstallingCheckpoint)?;
        self.advance_recovery(token, ReplicaLifecycle::InstallingProtocolSnapshot)?;
        let snapshot = adapter
            .export_snapshot(token, &cut)
            .map_err(|error| self.recovery_adapter_error("snapshot export", error))?;
        self.revalidate_recovery(token)?;
        adapter
            .install_snapshot(token, &snapshot)
            .map_err(|error| self.recovery_adapter_error("snapshot installation", error))?;
        let active_members = self.active_members();
        self.revalidate_recovery(token)?;
        self.advance_recovery(token, ReplicaLifecycle::RepairingProtocolState)?;
        let repair = match context {
            Some(context) => {
                adapter
                    .repair_state_with_context(token, &session, &active_members, context)
                    .await
            }
            None => adapter.repair_state(token, &session, &active_members).await,
        };
        repair.map_err(|error| self.recovery_adapter_error("state repair", error))?;
        self.revalidate_recovery(token)?;
        self.advance_recovery(token, ReplicaLifecycle::RebuildingCache)?;
        self.advance_recovery(token, ReplicaLifecycle::Validating)?;
        let certificate = adapter
            .validate_state(token, &session.per_shard_targets)
            .map_err(|error| self.recovery_adapter_error("state validation", error))?;
        if certificate.is_empty() {
            return Err(FaultError::Recovery(
                "adapter returned an empty recovery certificate".into(),
            ));
        }
        let available = adapter
            .recovery_targets(epoch)
            .map_err(|error| self.recovery_adapter_error("recovery targets", error))?;
        let exact_targets = adapter.uses_exact_recovery_targets();
        let target_missing = if exact_targets {
            false
        } else {
            required
                .iter()
                .any(|progress| progress.epoch != epoch || progress.contiguous_index > target)
        };
        let frontier_missing = (exact_targets || validate_frontiers)
            && required.iter().any(|progress| {
                progress.epoch != epoch
                    || available
                        .iter()
                        .find(|candidate| {
                            candidate.epoch == epoch && candidate.shard == progress.shard
                        })
                        .is_none_or(|candidate| {
                            candidate.contiguous_index < progress.contiguous_index
                        })
            });
        if target_missing || frontier_missing {
            self.advance_recovery(token, ReplicaLifecycle::SelectingSources)?;
            return Err(FaultError::RecoveryPending(
                "adapter recovery target is not materialized".into(),
            ));
        }
        self.revalidate_recovery(token)?;
        adapter
            .activate_recovered_epoch(token, epoch)
            .map_err(|error| self.recovery_adapter_error("recovered epoch activation", error))?;
        self.revalidate_recovery(token)?;
        Ok((
            target,
            RecoveryValidation::new(false, false, false, true, false),
            RecoveryHookEvidence {
                token,
                protocol_snapshot_bytes: bincode::serialize(&snapshot)
                    .map_err(|error| FaultError::Recovery(error.to_string()))?,
                protocol_validation_certificate: certificate,
            },
        ))
    }

    fn recovery_contract(
        &self,
        epoch: ConfigurationEpoch,
        required: &[MaterializationProgress],
    ) -> Result<(RecoverySession, RecoveryToken, RecoveryCut), FaultError> {
        let mut state = self.state.lock();
        if let Some(active) = state.active_recovery.as_ref() {
            if active.session.target_epoch == epoch
                && active.session.per_shard_targets.iter().all(|frontier| {
                    required.iter().any(|progress| {
                        progress.epoch == frontier.epoch
                            && progress.shard == frontier.shard
                            && frontier.highest_observed() == progress.contiguous_index
                    })
                })
                && active.session.per_shard_targets.len() == required.len()
            {
                let token = RecoveryToken::new(
                    active.session.session_id,
                    active.session.target_epoch,
                    state.lease_generation,
                );
                let cut = RecoveryCut {
                    frontiers: active.session.per_shard_targets.clone(),
                };
                return Ok((active.session.clone(), token, cut));
            }
            if !active.session.per_shard_targets.is_empty() {
                return Err(FaultError::Recovery(
                    "active recovery session has a different target".into(),
                ));
            }
            state.active_recovery = None;
            state.authorized_recovery_sources.clear();
            state.issued_recovery_sources.clear();
            state.lease_generation = state.lease_generation.saturating_add(1);
        }
        let session_id =
            RecoverySessionId(self.recovery_session.fetch_add(1, Ordering::Relaxed).into());
        let selected_sources: BTreeSet<_> = if state.members.is_empty() {
            [self.node_id()].into_iter().collect()
        } else {
            state.members.clone()
        };
        if selected_sources.len() > 1
            && required
                .iter()
                .any(|progress| progress.contiguous_index > 0)
        {
            return Err(FaultError::Recovery(
                "multi-origin recovery requires full frontier targets".into(),
            ));
        }
        let configuration_bytes = state
            .configuration
            .as_ref()
            .and_then(|configuration| bincode::serialize(configuration).ok())
            .unwrap_or_else(|| bincode::serialize(&(epoch, &selected_sources)).unwrap_or_default());
        let mut digest = DefaultHasher::new();
        configuration_bytes.hash(&mut digest);
        let target_configuration_digest = digest.finish() as u32;
        let per_shard_targets: Vec<_> = required
            .iter()
            .map(|progress| {
                let mut frontier = RecoveryFrontier::new(
                    progress.epoch,
                    progress.shard,
                    selected_sources.iter().copied(),
                );
                if selected_sources.len() == 1 {
                    if let Some(origin) = selected_sources.iter().next().copied() {
                        frontier
                            .contiguous_by_origin
                            .insert(origin, progress.contiguous_index);
                    }
                }
                frontier
            })
            .collect();
        let session = RecoverySession {
            session_id,
            target_epoch: epoch,
            target_configuration_digest,
            recovering_replica: self.node_id(),
            selected_sources,
            per_shard_targets,
        };
        let cut = RecoveryCut {
            frontiers: session.per_shard_targets.clone(),
        };
        drop(state);
        let token = self.begin_recovery_inner(session.clone(), ReplicaLifecycle::Recovering)?;
        Ok((session, token, cut))
    }

    pub async fn admit_recovered_with_context<const K: usize, const V: usize>(
        &self,
        adapter: &(dyn ProtocolAdapter<K, V> + Send + Sync),
        context: &ReplicationContext<K, V>,
        required: &[MaterializationProgress],
        _validation: RecoveryValidation,
    ) -> Result<RecoveryHookEvidence, FaultError> {
        if context.epoch != self.active_epoch() {
            return Err(FaultError::StaleEpoch {
                expected: context.epoch,
                active: self.active_epoch(),
            });
        }
        adapter
            .configure_recovery_targets(required)
            .map_err(|error| self.recovery_adapter_error("recovery target configuration", error))?;
        if adapter.uses_exact_recovery_targets() && required.is_empty() {
            return Err(FaultError::RecoveryPending(
                "exact recovery requires an explicitly configured zero target".into(),
            ));
        }
        let (_, adapter_validation, evidence) = self
            .run_session_recovery_hooks(adapter, context.epoch, required, true, Some(context))
            .await?;
        self.revalidate_recovery(evidence.token())?;
        if !adapter_validation.adapter_validated {
            return Err(FaultError::Recovery(
                "adapter did not validate recovered state".into(),
            ));
        }
        if let Some(transition) = self.state.lock().epoch_transition.as_mut() {
            if transition.new == context.epoch
                && transition.phase == Some(EpochTransitionPhase::Committed)
            {
                transition.recovery_approved = true;
            }
        }
        Ok(evidence)
    }

    fn record_recovery_target(&self, epoch: ConfigurationEpoch, target: u64) {
        self.state
            .lock()
            .observed_recovery_targets
            .insert((epoch, self.node_id()), target);
    }

    pub fn observed_recovery_target(&self, epoch: ConfigurationEpoch) -> Option<u64> {
        self.state
            .lock()
            .observed_recovery_targets
            .get(&(epoch, self.node_id()))
            .copied()
    }

    fn adapter_error(&self, stage: &str, error: ProtocolError) -> FaultError {
        if self.lifecycle() == ReplicaLifecycle::Faulted {
            return FaultError::Unavailable;
        }
        match error {
            ProtocolError::PersistenceOutcome { outcome, message } => match outcome {
                PersistenceOutcome::Indeterminate => {
                    self.report_local_fault(LocalFault::Persistence(outcome))
                }
                _ => FaultError::PersistenceOutcome { outcome, message },
            },
            ProtocolError::LocalFault(LocalFault::Persistence(outcome)) => match outcome {
                PersistenceOutcome::NotWritten => {
                    self.reset_recovery_for_retry();
                    FaultError::PersistenceOutcome {
                        outcome,
                        message: "not written".into(),
                    }
                }
                PersistenceOutcome::Indeterminate => {
                    self.report_local_fault(LocalFault::Persistence(outcome))
                }
                PersistenceOutcome::Durable => FaultError::PersistenceOutcome {
                    outcome,
                    message: "unexpected durable recovery-hook failure".into(),
                },
            },
            ProtocolError::LocalFault(fault) => self.report_local_fault(fault),
            error => FaultError::Recovery(format!("{stage}: {error}")),
        }
    }

    fn recovery_adapter_error(&self, stage: &str, error: ProtocolError) -> FaultError {
        match error {
            ProtocolError::PersistenceOutcome { outcome, message } => match outcome {
                PersistenceOutcome::Indeterminate => {
                    self.report_local_fault(LocalFault::Persistence(outcome))
                }
                PersistenceOutcome::NotWritten => {
                    self.reset_recovery_for_retry();
                    FaultError::PersistenceOutcome { outcome, message }
                }
                PersistenceOutcome::Durable => FaultError::PersistenceOutcome { outcome, message },
            },
            ProtocolError::LocalFault(LocalFault::Persistence(outcome)) => match outcome {
                PersistenceOutcome::NotWritten => {
                    self.reset_recovery_for_retry();
                    FaultError::PersistenceOutcome {
                        outcome,
                        message: "not written".into(),
                    }
                }
                PersistenceOutcome::Indeterminate => {
                    self.report_local_fault(LocalFault::Persistence(outcome))
                }
                PersistenceOutcome::Durable => FaultError::PersistenceOutcome {
                    outcome,
                    message: "unexpected durable recovery-hook failure".into(),
                },
            },
            ProtocolError::LocalFault(fault) => self.report_local_fault(fault),
            ProtocolError::RecoveryPending(message) => {
                self.reset_recovery_for_retry();
                FaultError::RecoveryPending(message)
            }
            error => self.report_local_fault(LocalFault::Recovery(format!("{stage}: {error}"))),
        }
    }

    pub(crate) fn reset_recovery_for_retry(&self) {
        let mut state = self.state.lock();
        if state.active_recovery.is_some() {
            Self::reset_active_recovery_locked(&mut state);
        }
        drop(state);
        self.wake.notify_waiters();
    }

    pub fn edge_allowed(&self, source: NodeId, target: NodeId) -> bool {
        let state = self.state.lock();
        if let Some(configuration) = &state.configuration {
            if !configuration.edges.is_empty() {
                return configuration
                    .edges
                    .get(&source)
                    .is_some_and(|targets| targets.contains(&target));
            }
        }
        state.members.is_empty()
            || (state.members.contains(&source) && state.members.contains(&target))
    }

    pub fn is_suspected(&self, replica: NodeId) -> bool {
        self.state.lock().suspicions.contains_key(&replica)
    }

    pub fn suspicion(&self, replica: NodeId) -> Option<FaultObservation> {
        self.state.lock().suspicions.get(&replica).cloned()
    }

    pub(crate) fn require_adapter_validation(&self, required: bool) {
        self.state.lock().adapter_validation_required = required;
    }

    pub fn suspect(&self, replica: NodeId, observation: FaultObservation) {
        self.state.lock().suspicions.insert(replica, observation);
    }

    pub fn heartbeat_timeout(&self, replica: NodeId) {
        self.suspect(replica, FaultObservation::HeartbeatTimeout);
        self.expire_lease(replica);
    }

    pub fn renew(&self, replica: NodeId) -> Lease {
        self.renew_lease(replica)
    }

    pub fn expire(&self, replica: NodeId) {
        self.expire_lease(replica);
    }

    pub fn renew_lease(&self, replica: NodeId) -> Lease {
        let mut state = self.state.lock();
        let reset_recovery = state.active_recovery.is_some();
        if reset_recovery {
            Self::reset_active_recovery_locked(&mut state);
        } else {
            state.authorized_recovery_sources.clear();
            state.issued_recovery_sources.clear();
        }
        let was_expired = if replica == self.node_id() {
            state.lease_expired
        } else {
            state
                .leases
                .get(&replica)
                .is_some_and(|lease| lease.expired)
        };
        let generation = if replica == self.node_id() {
            state.lease_generation = state.lease_generation.saturating_add(1);
            if !was_expired {
                state.lease_expired = false;
            }
            state.lease_generation
        } else {
            state
                .leases
                .get(&replica)
                .map(|lease| lease.generation.saturating_add(1))
                .unwrap_or(0)
        };
        let lease = Lease {
            replica,
            epoch: state.epoch,
            generation,
            expired: replica != self.node_id() && was_expired,
        };
        state.leases.insert(replica, lease);
        if reset_recovery {
            Self::issue_recovery_grants_locked(&mut state);
        }
        drop(state);
        self.wake.notify_waiters();
        lease
    }

    pub fn expire_lease(&self, replica: NodeId) {
        let mut state = self.state.lock();
        state.authorized_recovery_sources.clear();
        state.issued_recovery_sources.clear();
        let epoch = state.epoch;
        let entry = state.leases.entry(replica).or_insert(Lease {
            replica,
            epoch,
            generation: 0,
            expired: false,
        });
        entry.expired = true;
        if replica == self.node_id() {
            state.lease_expired = true;
        }
        drop(state);
        self.wake.notify_waiters();
    }

    pub fn lease(&self, replica: NodeId) -> Option<Lease> {
        self.state.lock().leases.get(&replica).copied()
    }

    pub fn lease_expired(&self, replica: NodeId) -> bool {
        self.lease(replica).is_some_and(|lease| lease.expired)
    }

    pub fn fence(&self) {
        let mut state = self.state.lock();
        if state.lifecycle != ReplicaLifecycle::Faulted {
            state.lifecycle = ReplicaLifecycle::Fenced;
            state.lease_expired = true;
            state.lease_generation = state.lease_generation.saturating_add(1);
            state.active_recovery = None;
            state.authorized_recovery_sources.clear();
            state.issued_recovery_sources.clear();
        }
        drop(state);
        self.wake.notify_waiters();
    }

    pub fn acquire_service_token(
        &self,
        expected: ConfigurationEpoch,
    ) -> Result<ServiceToken, FaultError> {
        let state = self.state.lock();
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if state.lifecycle == ReplicaLifecycle::Fenced {
            return Err(FaultError::Fenced);
        }
        if !state.members.is_empty() && !state.members.contains(&self.node_id()) {
            return Err(FaultError::Fenced);
        }
        if state.epoch_transition.is_some() {
            return Err(FaultError::Transitioning);
        }
        if expected != state.epoch {
            return Err(FaultError::StaleEpoch {
                expected,
                active: state.epoch,
            });
        }
        if state.lifecycle != ReplicaLifecycle::Serving {
            return Err(FaultError::for_lifecycle(state.lifecycle));
        }
        if state.lease_expired {
            return Err(FaultError::LeaseExpired);
        }
        Ok(ServiceToken::new(state.epoch, state.lease_generation))
    }

    pub fn acquire_recovery_token(&self) -> Result<RecoveryToken, FaultError> {
        let state = self.state.lock();
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if state.lifecycle == ReplicaLifecycle::Fenced {
            return Err(FaultError::Fenced);
        }
        if !state.members.is_empty() && !state.members.contains(&self.node_id()) {
            return Err(FaultError::Fenced);
        }
        if state.epoch_transition.is_some() {
            return Err(FaultError::Transitioning);
        }
        let active = state
            .active_recovery
            .as_ref()
            .ok_or(FaultError::Unavailable)?;
        let token = RecoveryToken::new(
            active.session.session_id,
            active.session.target_epoch,
            state.lease_generation,
        );
        self.validate_recovery_token_locked(&state, token)?;
        Ok(token)
    }

    pub fn revalidate(&self, token: ServiceToken) -> Result<(), FaultError> {
        let state = self.state.lock();
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if state.lifecycle == ReplicaLifecycle::Fenced {
            return Err(FaultError::Fenced);
        }
        if !state.members.is_empty() && !state.members.contains(&self.node_id()) {
            return Err(FaultError::Fenced);
        }
        if state.epoch_transition.is_some() {
            return Err(FaultError::Transitioning);
        }
        if token.epoch != state.epoch {
            return Err(FaultError::StaleEpoch {
                expected: token.epoch,
                active: state.epoch,
            });
        }
        if token.lease_generation != state.lease_generation {
            return Err(FaultError::StaleToken);
        }
        if state.lifecycle != ReplicaLifecycle::Serving {
            return Err(FaultError::for_lifecycle(state.lifecycle));
        }
        if state.lease_expired {
            return Err(FaultError::LeaseExpired);
        }
        Ok(())
    }

    pub async fn wait_for_service(
        &self,
        expected: ConfigurationEpoch,
    ) -> Result<ServiceToken, FaultError> {
        loop {
            let notified = self.wake.notified();
            tokio::pin!(notified);
            match self.acquire_service_token(expected) {
                Ok(token) => return Ok(token),
                Err(FaultError::Unavailable) => return Err(FaultError::Unavailable),
                Err(FaultError::Fenced) => return Err(FaultError::Unavailable),
                Err(FaultError::StaleEpoch { expected, active }) => {
                    return Err(FaultError::StaleEpoch { expected, active })
                }
                Err(FaultError::NotServing(_)) | Err(FaultError::LeaseExpired) => {
                    notified.await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub async fn wait_for_token_change(&self, token: ServiceToken) -> Result<(), FaultError> {
        loop {
            let notified = self.wake.notified();
            tokio::pin!(notified);
            if let Err(error) = self.revalidate(token) {
                return Err(error);
            }
            notified.await;
        }
    }

    pub async fn wait_for_recovery_token_change(
        &self,
        token: RecoveryToken,
    ) -> Result<(), FaultError> {
        loop {
            let notified = self.wake.notified();
            tokio::pin!(notified);
            if let Err(error) = self.revalidate_recovery(token) {
                return Err(error);
            }
            notified.await;
        }
    }

    pub fn report_local_fault(&self, reason: LocalFault) -> FaultError {
        let message = local_fault_message(&reason);
        let mut state = self.state.lock();
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return FaultError::Unavailable;
        }
        state.lifecycle = ReplicaLifecycle::Faulted;
        state.lease_expired = true;
        state.lease_generation = state.lease_generation.saturating_add(1);
        state.epoch_transition = None;
        state.active_recovery = None;
        state.authorized_recovery_sources.clear();
        state.issued_recovery_sources.clear();
        drop(state);
        self.wake.notify_waiters();
        FaultError::Faulted(message)
    }

    pub fn handle_persistence_outcome(
        &self,
        outcome: PersistenceOutcome,
    ) -> Result<(), FaultError> {
        match outcome {
            PersistenceOutcome::Durable => Ok(()),
            PersistenceOutcome::NotWritten => Err(FaultError::PersistenceOutcome {
                outcome,
                message: "not written".into(),
            }),
            PersistenceOutcome::Indeterminate => {
                Err(self.report_local_fault(LocalFault::Persistence(outcome)))
            }
        }
    }

    pub(crate) async fn commit_successor_configuration(
        &self,
        expected_old: ConfigurationEpoch,
        expected_generation: u64,
        configuration: Configuration,
    ) -> Result<(), FaultError> {
        let mut state = self.state.lock();
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if state.epoch != expected_old {
            return Err(FaultError::StaleEpoch {
                expected: expected_old,
                active: state.epoch,
            });
        }
        if state.lease_generation != expected_generation {
            return Err(FaultError::StaleToken);
        }
        let transition = state
            .epoch_transition
            .as_ref()
            .ok_or(FaultError::Transitioning)?;
        if transition.old != expected_old
            || transition.new != configuration.epoch
            || transition.generation != expected_generation
            || !transition.adapter_approved
            || transition.phase != Some(EpochTransitionPhase::Prepared)
        {
            return Err(FaultError::Transitioning);
        }
        if configuration.epoch <= expected_old {
            return Err(FaultError::StaleEpoch {
                expected: configuration.epoch,
                active: state.epoch,
            });
        }
        if !state.adapter_approvals.contains(&configuration.epoch) {
            return Err(FaultError::Configuration(
                "adapter transition was not validated".into(),
            ));
        }
        for replica in state.members.difference(
            &configuration
                .members
                .iter()
                .copied()
                .collect::<BTreeSet<_>>(),
        ) {
            if !state.leases.get(replica).is_some_and(|lease| lease.expired) {
                return Err(FaultError::Configuration(
                    "removed replica lease has not expired".into(),
                ));
            }
        }
        let coordinator = state.coordinator.clone();
        let Some(coordinator) = coordinator else {
            return Err(FaultError::Configuration(
                "persisted configuration state required".into(),
            ));
        };
        let mut coordinator = coordinator.lock();
        if !coordinator.is_restored() {
            return Err(FaultError::Configuration(
                "persisted configuration state required".into(),
            ));
        }
        coordinator
            .validate_activation(&configuration)
            .map_err(|error| FaultError::Configuration(error.to_string()))?;
        if coordinator.active() != Some(&configuration) {
            if let Err(error) = coordinator.activate(configuration.clone()) {
                let persistence = match &error {
                    ConfigurationError::Persistence(_) => Some(PersistenceOutcome::Indeterminate),
                    ConfigurationError::PersistenceOutcome { outcome, .. } => Some(*outcome),
                    _ => None,
                };
                let message = error.to_string();
                drop(coordinator);
                drop(state);
                if let Some(outcome) = persistence {
                    if outcome == PersistenceOutcome::Indeterminate {
                        return Err(self.report_local_fault(LocalFault::Persistence(outcome)));
                    }
                    return Err(FaultError::PersistenceOutcome { outcome, message });
                }
                return Err(FaultError::Configuration(message));
            }
        }
        state.epoch = configuration.epoch;
        state.members = configuration.members.iter().copied().collect();
        state.configuration = Some(configuration.clone());
        state.active_recovery = None;
        state.authorized_recovery_sources.clear();
        state.issued_recovery_sources.clear();
        state.lease_generation = state.lease_generation.saturating_add(1);
        state.lease_expired = !state.members.contains(&self.node_id());
        state.adapter_approvals.remove(&configuration.epoch);
        let epoch = state.epoch;
        let members: Vec<_> = state.members.iter().copied().collect();
        for member in members {
            let generation = state
                .leases
                .get(&member)
                .map(|lease| lease.generation.saturating_add(1))
                .unwrap_or(0);
            state.leases.insert(
                member,
                Lease {
                    replica: member,
                    epoch,
                    generation,
                    expired: false,
                },
            );
        }
        if state.members.contains(&self.node_id()) {
            state.lifecycle = ReplicaLifecycle::Recovering;
            state.lease_expired = true;
            let generation = state.lease_generation;
            state.leases.insert(
                self.node_id(),
                Lease {
                    replica: self.node_id(),
                    epoch,
                    generation,
                    expired: false,
                },
            );
        } else {
            state.lifecycle = ReplicaLifecycle::Fenced;
        }
        let committed_snapshot = EpochStateSnapshot::from_state(&state);
        let committed_coordinator_snapshot = coordinator
            .persisted()
            .map_err(|error| FaultError::Configuration(error.to_string()))?;
        let transition = state
            .epoch_transition
            .as_mut()
            .expect("epoch transition marker disappeared while committing");
        transition.phase = Some(EpochTransitionPhase::Committed);
        transition.committed_snapshot = Some(committed_snapshot);
        transition.committed_coordinator_snapshot = Some(committed_coordinator_snapshot);
        drop(state);
        self.wake.notify_waiters();
        Ok(())
    }

    pub fn admit_recovered<A, B>(&self, first: A, second: B) -> Result<(), FaultError>
    where
        (A, B): RecoveryAdmissionArgs,
    {
        (first, second).admit(self)
    }

    fn admit_recovered_with_proof(
        &self,
        token: RecoveryToken,
        proof: RecoveryProof,
    ) -> Result<(), FaultError> {
        self.admit_recovered_with_proof_and_publication(token, proof, || Ok(()))
    }

    pub fn admit_recovered_with_publication<F>(
        &self,
        token: RecoveryToken,
        proof: RecoveryProof,
        publish: F,
    ) -> Result<(), FaultError>
    where
        F: FnOnce() -> Result<(), FaultError>,
    {
        self.admit_recovered_with_proof_and_publication(token, proof, publish)
    }

    fn admit_recovered_with_proof_and_publication<F>(
        &self,
        token: RecoveryToken,
        proof: RecoveryProof,
        publish: F,
    ) -> Result<(), FaultError>
    where
        F: FnOnce() -> Result<(), FaultError>,
    {
        let mut state = self.state.lock();
        self.validate_recovery_token_locked(&state, token)?;
        if state.lifecycle == ReplicaLifecycle::Faulted {
            return Err(FaultError::Unavailable);
        }
        if !state.members.is_empty() && !state.members.contains(&self.node_id()) {
            return Err(FaultError::Fenced);
        }
        let active = state
            .active_recovery
            .as_ref()
            .ok_or(FaultError::StaleRecoverySession)?;
        if token.session_id != active.session.session_id {
            return Err(FaultError::StaleRecoverySession);
        }
        if token.epoch != state.epoch {
            return Err(FaultError::StaleEpoch {
                expected: token.epoch,
                active: state.epoch,
            });
        }
        if token.lease_generation != state.lease_generation {
            return Err(FaultError::StaleToken);
        }
        let installed_frontiers = active.installed_frontiers.as_ref();
        let recovery_cut_digest = installed_frontiers
            .and_then(|frontiers| bincode::serialize(frontiers).ok())
            .map(|bytes| checksum(&bytes));
        let certificate_matches =
            active
                .validation_certificate
                .as_ref()
                .is_some_and(|certificate| {
                    !certificate.is_empty() && certificate == &proof.protocol_validation_certificate
                });
        if state.lifecycle != ReplicaLifecycle::Validating
            || active.phase != ReplicaLifecycle::Validating
            || proof.session_id != token.session_id
            || proof.configuration_digest != active.session.target_configuration_digest
            || !active
                .installed_frontiers
                .as_ref()
                .is_some_and(|frontiers| {
                    installed_frontiers_match_target(&active.session.per_shard_targets, frontiers)
                })
            || installed_frontiers != Some(&proof.per_shard_installed_frontiers)
            || proof.recovery_cut_digest != recovery_cut_digest.unwrap_or(u32::MAX)
            || recorded_artifact_checksum(active, RecoveryArtifact::Checkpoint)
                != Some(proof.checkpoint_digest)
            || recorded_artifact_checksum(active, RecoveryArtifact::CommittedSuffix)
                != Some(proof.committed_suffix_digest)
            || recorded_artifact_checksum(active, RecoveryArtifact::ProtocolSnapshot)
                != Some(proof.protocol_snapshot_digest)
            || active.cache_rebuild_checksum != Some(proof.cache_rebuild_digest)
            || !certificate_matches
            || !active.cache_rebuild_bytes.as_ref().is_some_and(|bytes| {
                !bytes.is_empty() && checksum(bytes) == proof.cache_rebuild_digest
            })
            || !active.recovery_pins_held
            || !active.evidence_producer_attested
            || !proof.recovery_pins_held
            || !RECOVERY_ARTIFACTS.iter().all(|artifact| {
                active.verified_chunks.get(artifact).is_some_and(|chunks| {
                    !chunks.is_empty()
                        && active
                            .verified_chunk_bytes
                            .get(artifact)
                            .is_some_and(|bytes| bytes.keys().eq(chunks.iter()))
                        && active
                            .verified_chunk_checksums
                            .get(artifact)
                            .is_some_and(|checksums| checksums.keys().eq(chunks.iter()))
                        && active
                            .verified_chunk_bytes
                            .get(artifact)
                            .is_some_and(|bytes| bytes.values().all(|chunk| !chunk.is_empty()))
                })
            })
        {
            return Err(FaultError::IncompleteRecovery);
        }
        if !matches!(
            state.lifecycle,
            ReplicaLifecycle::Bootstrapping
                | ReplicaLifecycle::SelectingSources
                | ReplicaLifecycle::Transferring
                | ReplicaLifecycle::InstallingCheckpoint
                | ReplicaLifecycle::InstallingProtocolSnapshot
                | ReplicaLifecycle::RepairingProtocolState
                | ReplicaLifecycle::RebuildingCache
                | ReplicaLifecycle::Validating
        ) {
            return Err(FaultError::Recovery(
                "replica is not awaiting recovery admission".into(),
            ));
        }
        if state.epoch_transition.as_ref().is_some_and(|transition| {
            transition.new == token.epoch
                && transition.phase == Some(EpochTransitionPhase::Committed)
                && !transition.recovery_approved
        }) {
            return Err(FaultError::RecoveryPending(
                "protocol recovery hooks were not completed".into(),
            ));
        }
        publish()?;
        state
            .active_recovery
            .as_mut()
            .expect("active recovery disappeared during admission")
            .proof = Some(proof);
        state.active_recovery = None;
        state.lifecycle = ReplicaLifecycle::Serving;
        state.lease_generation = state.lease_generation.saturating_add(1);
        let generation = state.lease_generation;
        state.leases.insert(
            self.node_id(),
            Lease {
                replica: self.node_id(),
                epoch: token.epoch,
                generation,
                expired: false,
            },
        );
        drop(state);
        self.wake.notify_waiters();
        Ok(())
    }
}

fn local_fault_message(reason: &LocalFault) -> String {
    match reason {
        LocalFault::Persistence(outcome) => format!("persistence outcome: {outcome:?}"),
        LocalFault::Decode(message)
        | LocalFault::Apply(message)
        | LocalFault::Transport(message)
        | LocalFault::Recovery(message)
        | LocalFault::Other(message) => message.clone(),
    }
}

fn configuration_digest(
    configuration: Option<&Configuration>,
    epoch: ConfigurationEpoch,
    members: &BTreeSet<NodeId>,
) -> u32 {
    let bytes = configuration
        .and_then(|configuration| bincode::serialize(configuration).ok())
        .unwrap_or_else(|| bincode::serialize(&(epoch, members)).unwrap_or_default());
    let mut digest = DefaultHasher::new();
    bytes.hash(&mut digest);
    digest.finish() as u32
}

fn recorded_artifact_checksum(active: &ActiveRecovery, artifact: RecoveryArtifact) -> Option<u32> {
    let chunks = active.verified_chunks.get(&artifact)?;
    let bytes = active.verified_chunk_bytes.get(&artifact)?;
    let checksums = active.verified_chunk_checksums.get(&artifact)?;
    if chunks.len() != bytes.len() || chunks.len() != checksums.len() {
        return None;
    }
    let mut combined = Vec::new();
    for (index, chunk) in bytes {
        if !chunks.contains(index) || checksums.get(index) != Some(&checksum(chunk)) {
            return None;
        }
        combined.extend_from_slice(chunk);
    }
    Some(checksum(&combined))
}

fn installed_frontiers_match_target(
    target: &[RecoveryFrontier],
    installed: &[RecoveryFrontier],
) -> bool {
    target.len() == installed.len()
        && target.iter().all(|expected| {
            installed.iter().find(|candidate| {
                candidate.epoch == expected.epoch && candidate.shard == expected.shard
            }) == Some(expected)
        })
}

fn block_on_recovery<F, T>(future: F) -> Result<T, FaultError>
where
    F: Future<Output = Result<T, FaultError>> + Send,
    T: Send,
{
    if let Ok(handle) = Handle::try_current() {
        return match handle.runtime_flavor() {
            RuntimeFlavor::MultiThread => tokio::task::block_in_place(|| handle.block_on(future)),
            RuntimeFlavor::CurrentThread => {
                let result = std::thread::scope(|scope| {
                    scope
                        .spawn(move || {
                            Builder::new_current_thread()
                                .enable_all()
                                .build()
                                .map_err(|error| {
                                    FaultError::Recovery(format!(
                                        "recovery runtime creation failed: {error}"
                                    ))
                                })
                                .map(|runtime| runtime.block_on(future))
                        })
                        .join()
                });
                match result {
                    Ok(result) => result.and_then(|result| result),
                    Err(_) => Err(FaultError::Recovery("recovery hook thread panicked".into())),
                }
            }
            _ => Err(FaultError::Recovery(
                "unsupported Tokio runtime flavor for recovery".into(),
            )),
        };
    }

    Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| FaultError::Recovery(format!("recovery runtime creation failed: {error}")))
        .map(|runtime| runtime.block_on(future))
        .and_then(|result| result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn changing_to_a_nonmember_wakes_recovery_token_waiters() {
        let manager =
            FaultManager::new_recovering_with_members(1, ConfigurationEpoch::ZERO, [1, 2]);
        let token = manager.acquire_recovery_token().unwrap();
        let waiter = manager.wait_for_recovery_token_change(token);

        manager.set_node_id(3);

        assert_eq!(waiter.await, Err(FaultError::Fenced));
    }

    #[test]
    fn changing_identity_does_not_unfault_a_replica() {
        let manager = FaultManager::new(1, ConfigurationEpoch::ZERO);
        manager.report_local_fault(LocalFault::Other("test fault".into()));

        manager.set_node_id(2);

        assert_eq!(manager.lifecycle(), ReplicaLifecycle::Faulted);
    }

    #[test]
    fn changing_between_members_invalidates_recovery_tokens() {
        let manager =
            FaultManager::new_recovering_with_members(1, ConfigurationEpoch::ZERO, [1, 2]);
        let token = manager.acquire_recovery_token().unwrap();

        manager.set_node_id(2);

        assert!(manager.active_recovery().is_none());
        assert_eq!(
            manager.revalidate_recovery(token),
            Err(FaultError::StaleRecoverySession)
        );
    }

    #[test]
    fn membershipless_recovery_selects_the_local_source() {
        let manager = FaultManager::new(1, ConfigurationEpoch::ZERO);
        manager.require_recovery().unwrap();
        let token = manager.acquire_recovery_token().unwrap();

        assert_eq!(
            manager.select_recovery_sources(token).unwrap(),
            BTreeSet::from([1])
        );
    }

    #[test]
    fn recovery_contract_does_not_flatten_multi_origin_frontiers() {
        let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);

        assert!(manager
            .recovery_contract(
                ConfigurationEpoch(3),
                &[MaterializationProgress::new(ConfigurationEpoch(3), 0, 7)],
            )
            .is_err());
    }

    #[test]
    fn recovery_contract_preserves_a_full_multi_origin_frontier() {
        let manager =
            FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2, 3]);
        let mut target = RecoveryFrontier::new(ConfigurationEpoch(3), 0, [2, 3]);
        target.observe(chaapar_core::RecoverySequence::new(2, 2));
        target.observe(chaapar_core::RecoverySequence::new(3, 1));
        let token = manager
            .begin_recovery(RecoverySession {
                session_id: RecoverySessionId(33),
                target_epoch: ConfigurationEpoch(3),
                target_configuration_digest: manager.configuration_digest(),
                recovering_replica: 1,
                selected_sources: [2, 3].into_iter().collect(),
                per_shard_targets: vec![target.clone()],
            })
            .unwrap();

        let (session, contract_token, cut) = manager
            .recovery_contract(
                ConfigurationEpoch(3),
                &[MaterializationProgress::new(ConfigurationEpoch(3), 0, 2)],
            )
            .unwrap();

        assert_eq!(session.per_shard_targets, vec![target.clone()]);
        assert_eq!(contract_token, token);
        assert_eq!(cut.frontiers, vec![target]);
    }

    #[test]
    fn retry_reset_discards_producer_owned_recovery_evidence() {
        let manager = FaultManager::new_recovering_with_members(1, ConfigurationEpoch(3), [1, 2]);
        let token = manager
            .begin_recovery(RecoverySession {
                session_id: RecoverySessionId(34),
                target_epoch: ConfigurationEpoch(3),
                target_configuration_digest: manager.configuration_digest(),
                recovering_replica: 1,
                selected_sources: [2].into_iter().collect(),
                per_shard_targets: Vec::new(),
            })
            .unwrap();
        manager.select_recovery_sources(token).unwrap();
        manager
            .record_recovery_chunk_with_bytes(
                token,
                RecoveryArtifact::Checkpoint,
                0,
                b"checkpoint".to_vec(),
            )
            .unwrap();
        manager
            .record_cache_rebuild_with_bytes(token, b"cache".to_vec())
            .unwrap();
        manager
            .record_recovery_validation(token, vec![1], Vec::new())
            .unwrap();
        manager.record_recovery_pin(token).unwrap();

        manager.reset_recovery_for_retry();

        let active = manager.active_recovery().unwrap();
        assert!(active.verified_chunks.is_empty());
        assert!(active.cache_rebuild_bytes.is_none());
        assert!(active.validation_certificate.is_none());
        assert!(active.installed_frontiers.is_none());
        assert!(!active.recovery_pins_held);
        assert!(active.proof.is_none());
        assert_eq!(manager.lifecycle(), ReplicaLifecycle::SelectingSources);
        assert!(manager.recovery_source_grant(2).is_err());
    }

    #[tokio::test]
    async fn commit_requires_an_active_transition_marker() {
        let manager = FaultManager::new(1, ConfigurationEpoch::ZERO);
        let configuration = Configuration::new(
            ConfigurationEpoch(1),
            vec![1],
            BTreeMap::new(),
            BTreeMap::new(),
        );

        assert!(matches!(
            manager
                .commit_successor_configuration(ConfigurationEpoch::ZERO, 0, configuration)
                .await,
            Err(FaultError::Transitioning)
        ));
    }

    #[test]
    fn not_written_transition_rollback_faults_and_stays_quarantined() {
        let dir = std::env::temp_dir().join(format!(
            "chaapar-fault-manager-not-written-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("configuration.state");
        let mut coordinator = ConfigurationCoordinator::new([1])
            .with_storage(&path)
            .unwrap();
        let configuration = Configuration::new(
            ConfigurationEpoch(1),
            vec![1],
            BTreeMap::new(),
            BTreeMap::new(),
        );
        coordinator.prepare(configuration.epoch).unwrap();
        coordinator.accept(configuration.clone()).unwrap();
        coordinator.acknowledge(1).unwrap();
        let coordinator = Arc::new(Mutex::new(coordinator));
        let manager = FaultManager::new(1, ConfigurationEpoch::ZERO);
        manager
            .begin_epoch_transition_with_coordinator(
                ConfigurationEpoch::ZERO,
                configuration.epoch,
                0,
                coordinator.clone(),
            )
            .unwrap();
        manager
            .prepare_successor_configuration(ConfigurationEpoch::ZERO, 0, &configuration)
            .unwrap();
        std::fs::remove_dir_all(&dir).unwrap();

        manager.abort_epoch_transition();

        assert_eq!(manager.lifecycle(), ReplicaLifecycle::Faulted);
        assert_eq!(
            coordinator
                .lock()
                .active()
                .map(|configuration| configuration.epoch),
            Some(configuration.epoch)
        );
        assert_eq!(
            manager.validate_epoch_transition(ConfigurationEpoch::ZERO, configuration.epoch),
            Err(FaultError::Unavailable)
        );
        assert_eq!(
            manager.acquire_service_token(ConfigurationEpoch::ZERO),
            Err(FaultError::Unavailable)
        );
    }

    #[tokio::test]
    async fn transition_marker_exposes_prepared_and_committed_phases() {
        let manager = FaultManager::new(1, ConfigurationEpoch::ZERO);
        let configuration = Configuration::new(
            ConfigurationEpoch(1),
            vec![1],
            BTreeMap::new(),
            BTreeMap::new(),
        );
        let mut coordinator = ConfigurationCoordinator::new([1]);
        coordinator.prepare(configuration.epoch).unwrap();
        coordinator.accept(configuration.clone()).unwrap();
        coordinator.acknowledge(1).unwrap();
        let coordinator = Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        ));
        manager
            .begin_epoch_transition_with_coordinator(
                ConfigurationEpoch::ZERO,
                configuration.epoch,
                0,
                coordinator,
            )
            .unwrap();
        assert_eq!(
            manager.epoch_transition_phase(ConfigurationEpoch::ZERO, ConfigurationEpoch(1)),
            None
        );
        assert!(
            !manager.epoch_transition_committed(ConfigurationEpoch::ZERO, ConfigurationEpoch(1))
        );

        manager
            .prepare_successor_configuration(ConfigurationEpoch::ZERO, 0, &configuration)
            .unwrap();
        assert_eq!(
            manager.epoch_transition_phase(ConfigurationEpoch::ZERO, ConfigurationEpoch(1)),
            Some(EpochTransitionPhase::Prepared)
        );
        manager
            .commit_successor_configuration(ConfigurationEpoch::ZERO, 0, configuration)
            .await
            .unwrap();
        assert_eq!(
            manager.epoch_transition_phase(ConfigurationEpoch::ZERO, ConfigurationEpoch(1)),
            Some(EpochTransitionPhase::Committed)
        );
    }

    #[tokio::test]
    async fn rollback_faults_instead_of_resurrecting_after_a_concurrent_fence() {
        let manager = FaultManager::new(1, ConfigurationEpoch::ZERO);
        let configuration = Configuration::new(
            ConfigurationEpoch(1),
            vec![1],
            BTreeMap::new(),
            BTreeMap::new(),
        );
        let mut coordinator = ConfigurationCoordinator::new([1]);
        coordinator.prepare(configuration.epoch).unwrap();
        coordinator.accept(configuration.clone()).unwrap();
        coordinator.acknowledge(1).unwrap();
        let coordinator = Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        ));
        manager
            .begin_epoch_transition_with_coordinator(
                ConfigurationEpoch::ZERO,
                configuration.epoch,
                0,
                coordinator,
            )
            .unwrap();
        manager
            .prepare_successor_configuration(ConfigurationEpoch::ZERO, 0, &configuration)
            .unwrap();
        manager
            .commit_successor_configuration(ConfigurationEpoch::ZERO, 0, configuration)
            .await
            .unwrap();

        manager.fence();
        assert!(matches!(
            manager.rollback_epoch_transition(),
            Err(FaultError::Faulted(_))
        ));
        assert_eq!(manager.lifecycle(), ReplicaLifecycle::Faulted);
        assert_eq!(manager.active_epoch(), ConfigurationEpoch(1));
        assert_eq!(
            manager.acquire_service_token(ConfigurationEpoch(1)),
            Err(FaultError::Unavailable)
        );
    }

    #[tokio::test]
    async fn rollback_faults_instead_of_overwriting_a_changed_coordinator() {
        let manager = FaultManager::new(1, ConfigurationEpoch::ZERO);
        let configuration = Configuration::new(
            ConfigurationEpoch(1),
            vec![1],
            BTreeMap::new(),
            BTreeMap::new(),
        );
        let mut coordinator = ConfigurationCoordinator::new([1]);
        coordinator.prepare(configuration.epoch).unwrap();
        coordinator.accept(configuration.clone()).unwrap();
        coordinator.acknowledge(1).unwrap();
        let coordinator = Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        ));
        manager
            .begin_epoch_transition_with_coordinator(
                ConfigurationEpoch::ZERO,
                configuration.epoch,
                0,
                coordinator.clone(),
            )
            .unwrap();
        manager
            .prepare_successor_configuration(ConfigurationEpoch::ZERO, 0, &configuration)
            .unwrap();
        manager
            .commit_successor_configuration(ConfigurationEpoch::ZERO, 0, configuration)
            .await
            .unwrap();
        let committed_bytes = coordinator.lock().persisted().unwrap();

        coordinator.lock().prepare(ConfigurationEpoch(3)).unwrap();
        let changed_bytes = coordinator.lock().persisted().unwrap();
        assert_ne!(committed_bytes, changed_bytes);

        assert!(matches!(
            manager.rollback_epoch_transition(),
            Err(FaultError::Faulted(_))
        ));
        assert_eq!(manager.lifecycle(), ReplicaLifecycle::Faulted);
        assert_eq!(coordinator.lock().persisted().unwrap(), changed_bytes);
    }

    #[tokio::test]
    async fn abort_faults_instead_of_overwriting_a_changed_prepared_coordinator() {
        let manager = FaultManager::new(1, ConfigurationEpoch::ZERO);
        let configuration = Configuration::new(
            ConfigurationEpoch(1),
            vec![1],
            BTreeMap::new(),
            BTreeMap::new(),
        );
        let mut coordinator = ConfigurationCoordinator::new([1]);
        coordinator.prepare(configuration.epoch).unwrap();
        coordinator.accept(configuration.clone()).unwrap();
        coordinator.acknowledge(1).unwrap();
        let coordinator = Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        ));
        manager
            .begin_epoch_transition_with_coordinator(
                ConfigurationEpoch::ZERO,
                configuration.epoch,
                0,
                coordinator.clone(),
            )
            .unwrap();
        manager
            .prepare_successor_configuration(ConfigurationEpoch::ZERO, 0, &configuration)
            .unwrap();
        coordinator.lock().prepare(ConfigurationEpoch(3)).unwrap();
        let changed_bytes = coordinator.lock().persisted().unwrap();

        manager.abort_epoch_transition();

        assert_eq!(manager.lifecycle(), ReplicaLifecycle::Faulted);
        assert_eq!(coordinator.lock().persisted().unwrap(), changed_bytes);
    }

    #[tokio::test]
    async fn rollback_invalidates_pre_transition_service_tokens() {
        let manager = FaultManager::new(1, ConfigurationEpoch::ZERO);
        let old_token = manager
            .acquire_service_token(ConfigurationEpoch::ZERO)
            .unwrap();
        let configuration = Configuration::new(
            ConfigurationEpoch(1),
            vec![1],
            BTreeMap::new(),
            BTreeMap::new(),
        );
        let mut coordinator = ConfigurationCoordinator::new([1]);
        coordinator.prepare(configuration.epoch).unwrap();
        coordinator.accept(configuration.clone()).unwrap();
        coordinator.acknowledge(1).unwrap();
        let coordinator = Arc::new(Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap(),
        ));
        manager
            .begin_epoch_transition_with_coordinator(
                ConfigurationEpoch::ZERO,
                configuration.epoch,
                0,
                coordinator,
            )
            .unwrap();
        manager
            .prepare_successor_configuration(ConfigurationEpoch::ZERO, 0, &configuration)
            .unwrap();
        manager
            .commit_successor_configuration(ConfigurationEpoch::ZERO, 0, configuration)
            .await
            .unwrap();

        manager.rollback_epoch_transition().unwrap();

        assert_eq!(manager.lifecycle(), ReplicaLifecycle::Serving);
        assert_eq!(manager.active_epoch(), ConfigurationEpoch::ZERO);
        assert_eq!(manager.revalidate(old_token), Err(FaultError::StaleToken));
    }

    #[test]
    fn not_written_persistence_is_abortable_without_faulting() {
        let manager = FaultManager::new(1, ConfigurationEpoch::ZERO);

        assert_eq!(
            manager.handle_persistence_outcome(PersistenceOutcome::NotWritten),
            Err(FaultError::PersistenceOutcome {
                outcome: PersistenceOutcome::NotWritten,
                message: "not written".into(),
            })
        );
        assert_eq!(manager.lifecycle(), ReplicaLifecycle::Serving);
    }
}
