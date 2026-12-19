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

use chaapar_core::configuration::{Configuration, ConfigurationError, VerticalPaxosState};
use chaapar_core::{ConfigurationEpoch, NodeId, PersistenceOutcome};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

pub struct ConfigurationCoordinator {
    state: VerticalPaxosState,
    restored: bool,
    storage: Option<PathBuf>,
}

fn persistence_error(
    outcome: PersistenceOutcome,
    error: impl std::fmt::Display,
) -> ConfigurationError {
    ConfigurationError::PersistenceOutcome {
        outcome,
        message: error.to_string(),
    }
}

impl ConfigurationCoordinator {
    pub fn new(members: impl IntoIterator<Item = NodeId>) -> Self {
        Self {
            state: VerticalPaxosState::new(members),
            restored: false,
            storage: None,
        }
    }

    pub fn from_persisted(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        Ok(Self {
            state: VerticalPaxosState::restore(bytes)?,
            restored: true,
            storage: None,
        })
    }

    pub fn open(
        path: impl AsRef<Path>,
        members: impl IntoIterator<Item = NodeId>,
    ) -> Result<Self, ConfigurationError> {
        let path = path.as_ref().to_path_buf();
        if path.exists() {
            let bytes = fs::read(&path)
                .map_err(|error| ConfigurationError::Persistence(error.to_string()))?;
            let mut coordinator = Self::from_persisted(&bytes)
                .map_err(|error| ConfigurationError::Persistence(error.to_string()))?;
            coordinator.storage = Some(path);
            Ok(coordinator)
        } else {
            let mut coordinator = Self::new(members);
            coordinator.storage = Some(path);
            coordinator.persist_current()?;
            coordinator.restored = true;
            Ok(coordinator)
        }
    }

    pub fn with_storage(mut self, path: impl AsRef<Path>) -> Result<Self, ConfigurationError> {
        self.storage = Some(path.as_ref().to_path_buf());
        self.persist_current()?;
        self.restored = true;
        Ok(self)
    }

    pub fn is_restored(&self) -> bool {
        self.restored
    }

    pub fn persisted(&self) -> Result<Vec<u8>, serde_json::Error> {
        self.state.persisted()
    }

    pub fn restore_persisted(&mut self, bytes: &[u8]) -> Result<(), ConfigurationError> {
        let state = VerticalPaxosState::restore(bytes)
            .map_err(|error| ConfigurationError::Persistence(error.to_string()))?;
        self.persist(&state)?;
        self.state = state;
        self.restored = true;
        Ok(())
    }

    pub fn prepare(&mut self, epoch: ConfigurationEpoch) -> Result<(), ConfigurationError> {
        let mut candidate = self.state.clone();
        candidate.prepare(epoch).map(|_| ())?;
        self.commit(candidate)
    }

    pub fn accept(&mut self, configuration: Configuration) -> Result<(), ConfigurationError> {
        let mut candidate = self.state.clone();
        candidate.accept(configuration)?;
        self.commit(candidate)
    }

    pub fn acknowledge(&mut self, node: NodeId) -> Result<(), ConfigurationError> {
        let mut candidate = self.state.clone();
        candidate.acknowledge(node);
        self.commit(candidate)
    }

    pub fn activate(&mut self, configuration: Configuration) -> Result<(), ConfigurationError> {
        if !self.restored {
            return Err(ConfigurationError::NotRestored);
        }
        let mut candidate = self.state.clone();
        candidate.activate(configuration)?;
        self.commit(candidate)
    }

    pub fn validate_activation(
        &self,
        configuration: &Configuration,
    ) -> Result<(), ConfigurationError> {
        if !self.restored {
            return Err(ConfigurationError::NotRestored);
        }
        self.state.validate_activation(configuration)
    }

    pub fn active(&self) -> Option<&Configuration> {
        self.state.active()
    }

    pub fn accepts_epoch(&self, epoch: ConfigurationEpoch) -> bool {
        self.state.accepts_epoch(epoch)
    }

    fn commit(&mut self, candidate: VerticalPaxosState) -> Result<(), ConfigurationError> {
        self.persist(&candidate)?;
        self.state = candidate;
        Ok(())
    }

    fn persist_current(&self) -> Result<(), ConfigurationError> {
        self.persist(&self.state)
    }

    fn persist(&self, state: &VerticalPaxosState) -> Result<(), ConfigurationError> {
        let Some(path) = &self.storage else {
            return Ok(());
        };
        let bytes = state
            .persisted()
            .map_err(|error| persistence_error(PersistenceOutcome::NotWritten, error))?;
        let temporary = path.with_extension("tmp");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .map_err(|error| persistence_error(PersistenceOutcome::NotWritten, error))?;
        file.write_all(&bytes)
            .and_then(|_| file.sync_all())
            .map_err(|error| persistence_error(PersistenceOutcome::NotWritten, error))?;
        fs::rename(&temporary, path)
            .map_err(|error| persistence_error(PersistenceOutcome::Indeterminate, error))?;
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| persistence_error(PersistenceOutcome::Indeterminate, error))?;
        Ok(())
    }
}

/* configuration.rs ends here */
