/* committed_log.rs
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

use chaapar_core::logging::logger_for;
use chaapar_core::{
    CommitId, CommittedOperation, ConfigurationEpoch, MaterializationProgress, NodeId,
    OperationDigest, ReadFence, RecoveryCut, RecoverySessionId, RetentionAck, VersionedValue,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum LogError {
    #[error("committed log is full")]
    Full,
    #[error("commit id {0:?} is not the next contiguous operation")]
    Gap(CommitId),
    #[error("conflicting operation for commit id {0:?}")]
    Conflict(CommitId),
    #[error("retention digest does not match the committed operation")]
    DigestMismatch,
}

pub struct CommittedLog<const K: usize, const V: usize> {
    capacity: usize,
    records: VecDeque<CommittedOperation<K, V>>,
    commit_ids_nondecreasing: bool,
    next_index: BTreeMap<(ConfigurationEpoch, u32, NodeId), u64>,
    materialized: BTreeMap<(ConfigurationEpoch, u32), u64>,
    recovery_pins: BTreeMap<u64, CommitId>,
    recovery_cut_pins: BTreeMap<u128, RecoveryCut>,
    replica_materialized: BTreeMap<u64, BTreeMap<(ConfigurationEpoch, u32), u64>>,
    registered_replicas: BTreeSet<u64>,
    active_replicas: BTreeSet<u64>,
    active_replicas_configured: bool,
    local_replica: Option<u64>,
}

impl<const K: usize, const V: usize> CommittedLog<K, V> {
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "committed log capacity must be non-zero");
        Self {
            capacity,
            records: VecDeque::with_capacity(capacity),
            commit_ids_nondecreasing: true,
            next_index: BTreeMap::new(),
            materialized: BTreeMap::new(),
            recovery_pins: BTreeMap::new(),
            recovery_cut_pins: BTreeMap::new(),
            replica_materialized: BTreeMap::new(),
            registered_replicas: BTreeSet::new(),
            active_replicas: BTreeSet::new(),
            active_replicas_configured: false,
            local_replica: None,
        }
    }

    pub fn append(&mut self, operation: CommittedOperation<K, V>) -> Result<(), LogError> {
        if let Some(existing) = self
            .records
            .iter()
            .find(|record| record.identity == operation.identity)
        {
            return if existing == &operation {
                logger_for("committed_log").trace_event(
                    "append_duplicate",
                    &[
                        ("epoch", operation.identity.epoch.0.to_string()),
                        ("shard", operation.identity.shard.to_string()),
                        ("sequence", operation.identity.recovery.sequence.to_string()),
                    ],
                );
                Ok(())
            } else {
                logger_for("committed_log").warn_event(
                    "append_rejected",
                    &[
                        ("epoch", operation.identity.epoch.0.to_string()),
                        ("shard", operation.identity.shard.to_string()),
                        ("sequence", operation.identity.recovery.sequence.to_string()),
                    ],
                );
                Err(LogError::Conflict(operation.commit_id()))
            };
        }
        if self.records.len() == self.capacity {
            logger_for("committed_log").warn_event(
                "append_rejected",
                &[
                    ("epoch", operation.identity.epoch.0.to_string()),
                    ("shard", operation.identity.shard.to_string()),
                    ("sequence", operation.identity.recovery.sequence.to_string()),
                    ("count", self.records.len().to_string()),
                ],
            );
            return Err(LogError::Full);
        }
        let stream = (
            operation.identity.epoch,
            operation.identity.shard,
            operation.identity.recovery.origin,
        );
        if let Some(expected) = self.next_index.get(&stream) {
            if operation.identity.recovery.sequence != *expected {
                return Err(LogError::Gap(operation.commit_id()));
            }
        }
        self.next_index.insert(
            stream,
            operation.identity.recovery.sequence.saturating_add(1),
        );
        logger_for("committed_log").debug_event(
            "append",
            &[
                ("epoch", operation.identity.epoch.0.to_string()),
                ("shard", operation.identity.shard.to_string()),
                ("sequence", operation.identity.recovery.sequence.to_string()),
                ("count", (self.records.len() + 1).to_string()),
            ],
        );
        self.commit_ids_nondecreasing &= self
            .records
            .back()
            .is_none_or(|last| last.commit_id() <= operation.commit_id());
        self.records.push_back(operation);
        Ok(())
    }

    pub fn retain(
        &mut self,
        operation: CommittedOperation<K, V>,
        digest: OperationDigest,
        replica: NodeId,
    ) -> Result<RetentionAck, LogError> {
        if operation.digest() != digest {
            return Err(LogError::DigestMismatch);
        }
        self.append(operation.clone())?;
        Ok(RetentionAck {
            identity: operation.identity,
            digest,
            replica,
        })
    }

    pub fn append_batch(
        &mut self,
        operations: impl IntoIterator<Item = CommittedOperation<K, V>>,
    ) -> Result<(), LogError> {
        let operations: Vec<_> = operations.into_iter().collect();
        self.validate_batch(&operations)?;
        for operation in operations {
            self.append(operation)?;
        }
        Ok(())
    }

    pub fn validate_batch(&self, operations: &[CommittedOperation<K, V>]) -> Result<(), LogError> {
        let mut next_index = self.next_index.clone();
        let mut new_records = 0;
        for (position, operation) in operations.iter().enumerate() {
            if let Some(existing) = self
                .records
                .iter()
                .find(|record| record.identity == operation.identity)
            {
                if existing != operation {
                    return Err(LogError::Conflict(operation.commit_id()));
                }
                continue;
            }
            if let Some(previous) = operations[..position]
                .iter()
                .find(|previous| previous.identity == operation.identity)
            {
                if previous != operation {
                    return Err(LogError::Conflict(operation.commit_id()));
                }
                continue;
            }
            let stream = (
                operation.identity.epoch,
                operation.identity.shard,
                operation.identity.recovery.origin,
            );
            if let Some(expected) = next_index.get(&stream) {
                if operation.identity.recovery.sequence != *expected {
                    return Err(LogError::Gap(operation.commit_id()));
                }
            }
            next_index.insert(
                stream,
                operation.identity.recovery.sequence.saturating_add(1),
            );
            new_records += 1;
        }
        if self.records.len().saturating_add(new_records) > self.capacity {
            return Err(LogError::Full);
        }
        Ok(())
    }

    pub fn mark_materialized(&mut self, progress: MaterializationProgress) {
        let head = self
            .materialized
            .entry((progress.epoch, progress.shard))
            .or_insert(0);
        *head = (*head).max(progress.contiguous_index);
        if let Some(replica) = self.local_replica {
            self.mark_replica_materialized(replica, progress);
        }
        logger_for("committed_log").debug_event(
            "materialized",
            &[
                ("epoch", progress.epoch.0.to_string()),
                ("shard", progress.shard.to_string()),
                ("sequence", progress.contiguous_index.to_string()),
            ],
        );
    }

    pub fn mark_replica_materialized(&mut self, replica: u64, progress: MaterializationProgress) {
        self.registered_replicas.insert(replica);
        let head = self
            .replica_materialized
            .entry(replica)
            .or_default()
            .entry((progress.epoch, progress.shard))
            .or_insert(0);
        *head = (*head).max(progress.contiguous_index);
    }

    pub fn set_active_replicas(&mut self, replicas: impl IntoIterator<Item = u64>) {
        self.active_replicas = replicas.into_iter().collect();
        self.active_replicas_configured = true;
    }

    pub fn set_local_replica(&mut self, replica: u64) {
        self.local_replica = Some(replica);
    }

    pub fn release_replica(&mut self, replica: u64) {
        self.replica_materialized.remove(&replica);
        self.registered_replicas.remove(&replica);
        self.active_replicas.remove(&replica);
    }

    pub fn require_for_recovery(&mut self, replica: u64, id: CommitId) {
        self.recovery_pins
            .entry(replica)
            .and_modify(|current| {
                if id.precedes(*current) {
                    *current = id;
                }
            })
            .or_insert(id);
        logger_for("committed_log").trace_event(
            "recovery_pin",
            &[
                ("replica", replica.to_string()),
                ("epoch", id.epoch.0.to_string()),
                ("shard", id.shard.to_string()),
                ("sequence", id.index.to_string()),
            ],
        );
    }

    pub fn release_recovery(&mut self, replica: u64) {
        self.recovery_pins.remove(&replica);
        logger_for("committed_log")
            .trace_event("recovery_unpin", &[("replica", replica.to_string())]);
    }

    pub fn pin_recovery_cut(&mut self, session_id: RecoverySessionId, cut: &RecoveryCut) {
        self.recovery_cut_pins.insert(session_id.0, cut.clone());
    }

    pub fn release_recovery_cut(&mut self, session_id: RecoverySessionId) {
        self.recovery_cut_pins.remove(&session_id.0);
    }

    pub fn has_recovery_cut_pin(&self, session_id: RecoverySessionId) -> bool {
        self.recovery_cut_pins.contains_key(&session_id.0)
    }

    pub fn truncate(&mut self) -> usize {
        let mut removed = 0;
        while let Some(record) = self.records.front() {
            let stream = (record.identity.epoch, record.identity.shard);
            let materialized = self.materialized.get(&stream).copied().unwrap_or(0);
            let required_replicas = if !self.active_replicas_configured {
                &self.registered_replicas
            } else {
                if self.active_replicas.is_empty() {
                    break;
                }
                &self.active_replicas
            };
            let replicas_ready = required_replicas.iter().all(|replica| {
                self.replica_materialized
                    .get(replica)
                    .and_then(|progress| progress.get(&stream))
                    .copied()
                    .unwrap_or(0)
                    >= record.identity.recovery.sequence
            });
            let pinned = self.recovery_pins.values().any(|pin| {
                pin.epoch == record.identity.epoch
                    && pin.shard == record.identity.shard
                    && pin.index <= record.identity.recovery.sequence
            });
            let cut_pinned = self.recovery_cut_pins.values().any(|cut| {
                cut.frontiers.iter().any(|frontier| {
                    frontier.epoch == record.identity.epoch
                        && frontier.shard == record.identity.shard
                        && frontier
                            .contiguous_by_origin
                            .contains_key(&record.identity.recovery.origin)
                })
            });
            if materialized < record.identity.recovery.sequence
                || !replicas_ready
                || pinned
                || cut_pinned
            {
                break;
            }
            self.records.pop_front();
            removed += 1;
        }
        if self.records.is_empty() {
            self.commit_ids_nondecreasing = true;
        }
        if removed > 0 {
            logger_for("committed_log").debug_event("truncate", &[("count", removed.to_string())]);
        }
        removed
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub fn materialized_index(&self, epoch: chaapar_core::ConfigurationEpoch, shard: u32) -> u64 {
        self.materialized.get(&(epoch, shard)).copied().unwrap_or(0)
    }

    pub fn iter(&self) -> impl Iterator<Item = &CommittedOperation<K, V>> {
        self.records.iter()
    }

    pub fn get_at_least(
        &self,
        key: &chaapar_core::Key<K>,
        fence: ReadFence,
    ) -> Option<VersionedValue<V>> {
        let record = if self.commit_ids_nondecreasing {
            self.records
                .iter()
                .rev()
                .find(|record| record.key == *key && fence.allows(record.commit_id()))
        } else {
            self.records
                .iter()
                .filter(|record| record.key == *key && fence.allows(record.commit_id()))
                .max_by_key(|record| record.commit_id())
        };
        record.map(|record| VersionedValue::new(record.commit_id(), record.value))
    }

    pub fn latest_for_key(&self, key: &chaapar_core::Key<K>) -> Option<VersionedValue<V>> {
        let record = if self.commit_ids_nondecreasing {
            self.records.iter().rev().find(|record| record.key == *key)
        } else {
            self.records
                .iter()
                .filter(|record| record.key == *key)
                .max_by_key(|record| record.commit_id())
        };
        record.map(|record| VersionedValue::new(record.commit_id(), record.value))
    }

    pub fn materialized_progress(&self) -> BTreeMap<(ConfigurationEpoch, u32), u64> {
        self.materialized.clone()
    }

    pub fn replica_materialized_covers(
        &self,
        replica: u64,
        targets: &[MaterializationProgress],
    ) -> bool {
        targets.iter().all(|target| {
            self.replica_materialized
                .get(&replica)
                .and_then(|progress| progress.get(&(target.epoch, target.shard)))
                .copied()
                .unwrap_or(0)
                >= target.contiguous_index
        })
    }

    pub(crate) fn unmaterialized(&self) -> impl Iterator<Item = &CommittedOperation<K, V>> {
        self.records.iter().filter(|op| {
            op.identity.recovery.sequence
                > self.materialized_index(op.identity.epoch, op.identity.shard)
        })
    }

    pub fn suffix_after(
        &self,
        progress: &BTreeMap<(ConfigurationEpoch, u32), u64>,
    ) -> Vec<CommittedOperation<K, V>> {
        let suffix: Vec<_> = self
            .records
            .iter()
            .filter(|record| {
                record.identity.recovery.sequence
                    > progress
                        .get(&(record.identity.epoch, record.identity.shard))
                        .copied()
                        .unwrap_or(0)
            })
            .cloned()
            .collect();
        logger_for("committed_log")
            .trace_event("suffix_lookup", &[("count", suffix.len().to_string())]);
        suffix
    }
}

/* committed_log.rs ends here */
