/* configuration.rs
 *
 * Author: M.R.Siavash Katebzadeh <mr@katebzadeh.xyz>
 * Keywords: Rust
 * Version: 0.0.1
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation; either version 3 of the License, or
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

use crate::semantics::{ConfigurationEpoch, MaterializationProgress};
use crate::types::NodeId;
use crate::PersistenceOutcome;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Configuration {
    pub epoch: ConfigurationEpoch,
    pub members: Vec<NodeId>,
    pub edges: BTreeMap<NodeId, Vec<NodeId>>,
    pub coordinators: BTreeMap<u32, NodeId>,
    #[serde(default)]
    pub recovery_targets: BTreeMap<NodeId, Vec<MaterializationProgress>>,
}

impl Configuration {
    pub fn new(
        epoch: ConfigurationEpoch,
        members: Vec<NodeId>,
        edges: BTreeMap<NodeId, Vec<NodeId>>,
        coordinators: BTreeMap<u32, NodeId>,
    ) -> Self {
        Self {
            epoch,
            members,
            edges,
            coordinators,
            recovery_targets: BTreeMap::new(),
        }
    }

    pub fn with_recovery_targets(
        mut self,
        targets: impl IntoIterator<Item = (NodeId, Vec<MaterializationProgress>)>,
    ) -> Self {
        self.recovery_targets = targets.into_iter().collect();
        self
    }

    pub fn recovery_targets_for(&self, member: NodeId) -> Option<&[MaterializationProgress]> {
        self.recovery_targets.get(&member).map(Vec::as_slice)
    }

    pub fn quorum(&self) -> usize {
        self.members.len() / 2 + 1
    }

    pub fn contains(&self, node: NodeId) -> bool {
        self.members.contains(&node)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfigurationMessage {
    Prepare {
        epoch: ConfigurationEpoch,
    },
    Promise {
        epoch: ConfigurationEpoch,
        accepted: Option<Configuration>,
    },
    Accept {
        configuration: Configuration,
    },
    Accepted {
        epoch: ConfigurationEpoch,
    },
    Activate {
        configuration: Configuration,
    },
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigurationError {
    #[error("configuration epoch {0:?} is older than the promised epoch {1:?}")]
    Stale(ConfigurationEpoch, ConfigurationEpoch),
    #[error("configuration activation lacks a quorum")]
    Quorum,
    #[error("joining replica {0} has no recovery target")]
    RecoveryTarget(NodeId),
    #[error("configuration is not accepted")]
    NotAccepted,
    #[error("configuration state was not restored from durable state")]
    NotRestored,
    #[error("configuration state persistence failed: {0}")]
    Persistence(String),
    #[error("configuration state persistence failed ({outcome:?}): {message}")]
    PersistenceOutcome {
        outcome: PersistenceOutcome,
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerticalPaxosState {
    members: BTreeSet<NodeId>,
    promised: ConfigurationEpoch,
    accepted: Option<Configuration>,
    active: Option<Configuration>,
    accepted_by: BTreeSet<NodeId>,
    #[serde(default)]
    old_accepted_by: BTreeSet<NodeId>,
    #[serde(default)]
    accepted_old_members: BTreeSet<NodeId>,
}

impl VerticalPaxosState {
    pub fn new(members: impl IntoIterator<Item = NodeId>) -> Self {
        Self {
            members: members.into_iter().collect(),
            promised: ConfigurationEpoch::ZERO,
            accepted: None,
            active: None,
            accepted_by: BTreeSet::new(),
            old_accepted_by: BTreeSet::new(),
            accepted_old_members: BTreeSet::new(),
        }
    }

    pub fn promised(&self) -> ConfigurationEpoch {
        self.promised
    }

    pub fn active(&self) -> Option<&Configuration> {
        self.active.as_ref()
    }

    pub fn prepare(
        &mut self,
        epoch: ConfigurationEpoch,
    ) -> Result<ConfigurationMessage, ConfigurationError> {
        if epoch < self.promised
            || self
                .active
                .as_ref()
                .is_some_and(|active| epoch < active.epoch)
        {
            return Err(ConfigurationError::Stale(epoch, self.promised));
        }
        self.promised = epoch;
        Ok(ConfigurationMessage::Promise {
            epoch,
            accepted: self.accepted.clone(),
        })
    }

    pub fn accept(&mut self, configuration: Configuration) -> Result<(), ConfigurationError> {
        if configuration.epoch < self.promised
            || self
                .active
                .as_ref()
                .is_some_and(|active| configuration.epoch < active.epoch)
        {
            return Err(ConfigurationError::Stale(
                configuration.epoch,
                self.promised,
            ));
        }
        self.promised = configuration.epoch;
        self.accepted_old_members = self.members.clone();
        self.accepted = Some(configuration);
        self.accepted_by.clear();
        self.old_accepted_by.clear();
        Ok(())
    }

    pub fn acknowledge(&mut self, node: NodeId) {
        if self.members.contains(&node) {
            self.old_accepted_by.insert(node);
        }
        if self
            .accepted
            .as_ref()
            .is_some_and(|configuration| configuration.contains(node))
        {
            self.accepted_by.insert(node);
        }
    }

    pub fn activate(&mut self, configuration: Configuration) -> Result<(), ConfigurationError> {
        self.validate_activation(&configuration)?;
        self.members = configuration.members.iter().copied().collect();
        self.active = Some(configuration);
        Ok(())
    }

    pub fn validate_activation(
        &self,
        configuration: &Configuration,
    ) -> Result<(), ConfigurationError> {
        if self
            .active
            .as_ref()
            .is_some_and(|active| configuration.epoch < active.epoch)
        {
            return Err(ConfigurationError::Stale(
                configuration.epoch,
                self.active.as_ref().unwrap().epoch,
            ));
        }
        if self.accepted.as_ref() != Some(&configuration) {
            return Err(ConfigurationError::NotAccepted);
        }
        let old_members = if self.accepted_old_members.is_empty() {
            &self.members
        } else {
            &self.accepted_old_members
        };
        if old_members.is_empty() || configuration.members.is_empty() {
            return Err(ConfigurationError::Quorum);
        }
        if !old_members
            .iter()
            .any(|member| configuration.members.contains(member))
        {
            return Err(ConfigurationError::Quorum);
        }
        for member in configuration
            .members
            .iter()
            .copied()
            .filter(|member| !old_members.contains(member))
        {
            if !configuration.recovery_targets.contains_key(&member) {
                return Err(ConfigurationError::RecoveryTarget(member));
            }
        }
        if self.old_accepted_by.len() < old_members.len() / 2 + 1 {
            return Err(ConfigurationError::Quorum);
        }
        if self.accepted_by.len() < configuration.quorum() {
            return Err(ConfigurationError::Quorum);
        }
        Ok(())
    }

    pub fn accepts_epoch(&self, epoch: ConfigurationEpoch) -> bool {
        self.active
            .as_ref()
            .map(|active| active.epoch == epoch)
            .unwrap_or(false)
    }

    pub fn persisted(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }

    pub fn restore(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }
}

/* configuration.rs ends here */
