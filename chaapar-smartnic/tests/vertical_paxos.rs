/* vertical_paxos.rs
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
use chaapar_core::{ConfigurationEpoch, MaterializationProgress, PersistenceOutcome};
use chaapar_smartnic::configuration::ConfigurationCoordinator;
use std::collections::BTreeMap;

fn configuration(epoch: u64) -> Configuration {
    Configuration::new(
        ConfigurationEpoch(epoch),
        vec![1, 2, 3],
        BTreeMap::new(),
        BTreeMap::new(),
    )
}

#[test]
fn coordinator_classifies_unpublished_persistence_failure() {
    let path = std::env::temp_dir()
        .join(format!("chaapar-missing-config-{}", std::process::id()))
        .join("configuration.json");
    let error = ConfigurationCoordinator::new([1]).with_storage(&path);
    assert!(matches!(
        error,
        Err(ConfigurationError::PersistenceOutcome {
            outcome: PersistenceOutcome::NotWritten,
            ..
        })
    ));
}

#[test]
fn activation_requires_a_quorum_and_fences_old_epoch() {
    let mut state = VerticalPaxosState::new([1, 2, 3]);
    state.accept(configuration(2)).unwrap();
    state.acknowledge(1);
    assert_eq!(
        state.activate(configuration(2)),
        Err(ConfigurationError::Quorum)
    );
    state.acknowledge(2);
    state.activate(configuration(2)).unwrap();
    assert!(state.accepts_epoch(ConfigurationEpoch(2)));
    assert!(!state.accepts_epoch(ConfigurationEpoch(1)));
}

#[test]
fn activation_requires_both_joint_quorums_and_membership_overlap() {
    let mut state = VerticalPaxosState::new([1, 2, 3]);
    let next = Configuration::new(
        ConfigurationEpoch(2),
        vec![1, 4, 5],
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .with_recovery_targets([(4, Vec::new()), (5, Vec::new())]);
    state.accept(next.clone()).unwrap();
    state.acknowledge(1);
    state.acknowledge(2);
    assert_eq!(state.activate(next), Err(ConfigurationError::Quorum));

    let mut disjoint = VerticalPaxosState::new([1, 2, 3]);
    let next = Configuration::new(
        ConfigurationEpoch(2),
        vec![4, 5, 6],
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .with_recovery_targets([(4, Vec::new()), (5, Vec::new()), (6, Vec::new())]);
    disjoint.accept(next.clone()).unwrap();
    disjoint.acknowledge(1);
    disjoint.acknowledge(2);
    disjoint.acknowledge(4);
    disjoint.acknowledge(5);
    assert_eq!(disjoint.activate(next), Err(ConfigurationError::Quorum));
}

#[test]
fn activation_rejects_any_joiner_without_a_recovery_target() {
    let mut state = VerticalPaxosState::new([1, 2, 3]);
    let next = Configuration::new(
        ConfigurationEpoch(2),
        vec![1, 4, 5],
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .with_recovery_targets([(
        4,
        vec![MaterializationProgress::new(ConfigurationEpoch(2), 0, 1)],
    )]);
    state.accept(next.clone()).unwrap();
    state.acknowledge(1);
    state.acknowledge(2);
    state.acknowledge(4);
    state.acknowledge(5);

    assert_eq!(
        state.activate(next),
        Err(ConfigurationError::RecoveryTarget(5))
    );
}

#[test]
fn coordinator_activation_rejects_any_joiner_without_a_recovery_target() {
    let next = Configuration::new(
        ConfigurationEpoch(2),
        vec![1, 4, 5],
        BTreeMap::new(),
        BTreeMap::new(),
    )
    .with_recovery_targets([(
        4,
        vec![MaterializationProgress::new(ConfigurationEpoch(2), 0, 1)],
    )]);
    let mut accepted = ConfigurationCoordinator::new([1, 2, 3]);
    accepted.prepare(next.epoch).unwrap();
    accepted.accept(next.clone()).unwrap();
    accepted.acknowledge(1).unwrap();
    accepted.acknowledge(2).unwrap();
    accepted.acknowledge(4).unwrap();
    accepted.acknowledge(5).unwrap();
    let mut coordinator =
        ConfigurationCoordinator::from_persisted(&accepted.persisted().unwrap()).unwrap();

    assert_eq!(
        coordinator.activate(next),
        Err(ConfigurationError::RecoveryTarget(5))
    );
}

#[test]
fn promised_and_accepted_state_round_trips_before_messages_resume() {
    let mut state = VerticalPaxosState::new([1, 2, 3]);
    state.accept(configuration(2)).unwrap();
    let persisted = state.persisted().unwrap();
    let mut restored = VerticalPaxosState::restore(&persisted).unwrap();
    assert_eq!(restored.promised(), ConfigurationEpoch(2));
    assert_eq!(
        restored.prepare(ConfigurationEpoch(1)),
        Err(ConfigurationError::Stale(
            ConfigurationEpoch(1),
            ConfigurationEpoch(2)
        ))
    );
    restored.acknowledge(1);
    restored.acknowledge(2);
    restored.activate(configuration(2)).unwrap();
    assert!(!restored.accepts_epoch(ConfigurationEpoch(1)));
}

#[test]
fn coordinator_requires_restored_acceptance_and_quorum_for_activation() {
    let mut coordinator = ConfigurationCoordinator::new([1, 2, 3]);
    let config = configuration(4);
    assert_eq!(
        coordinator.activate(config.clone()),
        Err(ConfigurationError::NotRestored)
    );
    coordinator.prepare(ConfigurationEpoch(4)).unwrap();
    coordinator.accept(config.clone()).unwrap();
    let mut restored =
        ConfigurationCoordinator::from_persisted(&coordinator.persisted().unwrap()).unwrap();
    assert_eq!(
        restored.activate(config.clone()),
        Err(ConfigurationError::Quorum)
    );
}

#[test]
fn coordinator_activate_rejects_in_memory_state_even_with_quorum() {
    let mut coordinator = ConfigurationCoordinator::new([1, 2, 3]);
    let config = configuration(5);
    coordinator.prepare(config.epoch).unwrap();
    coordinator.accept(config.clone()).unwrap();
    coordinator.acknowledge(1).unwrap();
    coordinator.acknowledge(2).unwrap();
    assert_eq!(
        coordinator.activate(config),
        Err(ConfigurationError::NotRestored)
    );
}

#[test]
fn coordinator_open_persists_mutations_before_restart() {
    let path = std::env::temp_dir().join(format!(
        "chaapar-configuration-{}-{}.state",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let config = configuration(6);
    let mut coordinator = ConfigurationCoordinator::open(&path, [1, 2, 3]).unwrap();
    coordinator.prepare(config.epoch).unwrap();
    coordinator.accept(config.clone()).unwrap();
    coordinator.acknowledge(1).unwrap();
    coordinator.acknowledge(2).unwrap();
    coordinator.activate(config.clone()).unwrap();
    drop(coordinator);

    let restored = ConfigurationCoordinator::open(&path, [1, 2, 3]).unwrap();
    assert!(restored.is_restored());
    assert!(restored.accepts_epoch(config.epoch));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn coordinator_open_supports_a_relative_persistence_path() {
    let path = format!("chaapar-relative-configuration-{}", std::process::id());
    let _ = std::fs::remove_file(&path);
    let coordinator = ConfigurationCoordinator::open(&path, [1, 2, 3]).unwrap();
    assert!(coordinator.is_restored());
    std::fs::remove_file(path).unwrap();
}
