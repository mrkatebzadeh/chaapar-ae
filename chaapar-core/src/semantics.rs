/* semantics.rs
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

use crate::types::{Key, NodeId, Value};
use ahash::AHasher;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};

pub fn shard_for_key<const K: usize>(key: &Key<K>, shard_count: usize) -> u32 {
    let mut hasher = AHasher::default();
    key.hash(&mut hasher);
    (hasher.finish() as usize % shard_count.max(1)) as u32
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ConfigurationEpoch(pub u64);

impl ConfigurationEpoch {
    pub const ZERO: Self = Self(0);

    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CommitId {
    pub epoch: ConfigurationEpoch,
    pub shard: u32,
    pub index: u64,
}

impl CommitId {
    pub const fn new(epoch: ConfigurationEpoch, shard: u32, index: u64) -> Self {
        Self {
            epoch,
            shard,
            index,
        }
    }

    pub fn precedes(self, other: Self) -> bool {
        self.epoch == other.epoch && self.shard == other.shard && self.index < other.index
    }

    pub fn same_stream(self, other: Self) -> bool {
        self.epoch == other.epoch && self.shard == other.shard
    }
}

/// Allocates commit indexes independently for every epoch/shard stream.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitIndexAllocator {
    #[serde(default)]
    streams: BTreeSet<(ConfigurationEpoch, u32)>,
    #[serde(default)]
    next: BTreeMap<(ConfigurationEpoch, u32), u64>,
}

impl CommitIndexAllocator {
    pub fn register_stream(&mut self, epoch: ConfigurationEpoch, shard: u32) {
        self.streams.insert((epoch, shard));
    }

    pub fn allocate(&mut self, epoch: ConfigurationEpoch, shard: u32) -> CommitId {
        self.register_stream(epoch, shard);
        let next = self.next.entry((epoch, shard)).or_insert(1);
        let index = (*next).max(1);
        *next = index.saturating_add(1);
        CommitId::new(epoch, shard, index)
    }

    pub fn observe(&mut self, id: CommitId) {
        if id.index == 0 {
            return;
        }
        self.register_stream(id.epoch, id.shard);
        let next = self.next.entry((id.epoch, id.shard)).or_insert(1);
        *next = (*next).max(id.index.saturating_add(1));
    }

    pub fn next_index(&self, epoch: ConfigurationEpoch, shard: u32) -> u64 {
        self.next.get(&(epoch, shard)).copied().unwrap_or(1)
    }

    pub fn targets(&self, epoch: ConfigurationEpoch) -> Vec<MaterializationProgress> {
        let mut shards: BTreeSet<u32> = self
            .streams
            .iter()
            .filter_map(|(target_epoch, shard)| (*target_epoch == epoch).then_some(*shard))
            .collect();
        shards.extend(
            self.next
                .keys()
                .filter_map(|(target_epoch, shard)| (*target_epoch == epoch).then_some(*shard)),
        );
        shards
            .into_iter()
            .map(|shard| {
                MaterializationProgress::new(
                    epoch,
                    shard,
                    self.next
                        .get(&(epoch, shard))
                        .copied()
                        .unwrap_or(1)
                        .saturating_sub(1),
                )
            })
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ClientRequestId {
    pub client: u64,
    pub sequence: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ProtocolPosition {
    Raft {
        term: u64,
        index: u64,
    },
    MultiPaxos {
        ballot: u64,
        slot: u64,
    },
    MultiPaxosNoop {
        ballot: u64,
        slot: u64,
    },
    Zab {
        epoch: u64,
        zxid: u64,
    },
    Craq {
        chain_epoch: u64,
        version: u64,
    },
    Hermes {
        membership_epoch: u64,
        timestamp: u64,
        writer: NodeId,
    },
}

impl ProtocolPosition {
    pub fn precedes_same_protocol(self, other: Self) -> Option<bool> {
        match (self, other) {
            (
                Self::Raft {
                    term: left_term,
                    index: left_index,
                },
                Self::Raft {
                    term: right_term,
                    index: right_index,
                },
            ) => Some((left_term, left_index) < (right_term, right_index)),
            (
                Self::MultiPaxos {
                    ballot: left_ballot,
                    slot: left_slot,
                },
                Self::MultiPaxos {
                    ballot: right_ballot,
                    slot: right_slot,
                },
            ) => Some((left_ballot, left_slot) < (right_ballot, right_slot)),
            (
                Self::MultiPaxosNoop {
                    ballot: left_ballot,
                    slot: left_slot,
                },
                Self::MultiPaxosNoop {
                    ballot: right_ballot,
                    slot: right_slot,
                },
            ) => Some((left_ballot, left_slot) < (right_ballot, right_slot)),
            (
                Self::Zab {
                    epoch: left_epoch,
                    zxid: left_zxid,
                },
                Self::Zab {
                    epoch: right_epoch,
                    zxid: right_zxid,
                },
            ) => Some((left_epoch, left_zxid) < (right_epoch, right_zxid)),
            (
                Self::Craq {
                    chain_epoch: left_epoch,
                    version: left_version,
                },
                Self::Craq {
                    chain_epoch: right_epoch,
                    version: right_version,
                },
            ) => Some((left_epoch, left_version) < (right_epoch, right_version)),
            (
                Self::Hermes {
                    membership_epoch: left_epoch,
                    timestamp: left_timestamp,
                    writer: left_writer,
                },
                Self::Hermes {
                    membership_epoch: right_epoch,
                    timestamp: right_timestamp,
                    writer: right_writer,
                },
            ) => Some(
                (left_epoch, left_timestamp, left_writer)
                    < (right_epoch, right_timestamp, right_writer),
            ),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RecoverySequence {
    pub origin: NodeId,
    pub sequence: u64,
}

impl RecoverySequence {
    pub const fn new(origin: NodeId, sequence: u64) -> Self {
        Self { origin, sequence }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OperationIdentity {
    pub epoch: ConfigurationEpoch,
    pub shard: u32,
    pub request: ClientRequestId,
    pub recovery: RecoverySequence,
}

impl OperationIdentity {
    pub const fn new(
        epoch: ConfigurationEpoch,
        shard: u32,
        request: ClientRequestId,
        recovery: RecoverySequence,
    ) -> Self {
        Self {
            epoch,
            shard,
            request,
            recovery,
        }
    }

    pub const fn commit_id(self) -> CommitId {
        CommitId::new(self.epoch, self.shard, self.recovery.sequence)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OperationDigest(pub u32);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoverySequenceAllocator {
    pub origin: NodeId,
    pub next_by_stream: BTreeMap<(ConfigurationEpoch, u32), u64>,
}

impl RecoverySequenceAllocator {
    pub const fn new(origin: NodeId) -> Self {
        Self {
            origin,
            next_by_stream: BTreeMap::new(),
        }
    }

    pub fn allocate(&mut self, epoch: ConfigurationEpoch, shard: u32) -> RecoverySequence {
        let next = self.next_by_stream.entry((epoch, shard)).or_insert(1);
        let sequence = (*next).max(1);
        *next = sequence.saturating_add(1);
        RecoverySequence::new(self.origin, sequence)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryFrontier {
    pub epoch: ConfigurationEpoch,
    pub shard: u32,
    pub contiguous_by_origin: BTreeMap<NodeId, u64>,
    pub known_holes: BTreeSet<RecoverySequence>,
    #[serde(default)]
    observed: BTreeSet<RecoverySequence>,
}

impl RecoveryFrontier {
    pub fn new(
        epoch: ConfigurationEpoch,
        shard: u32,
        configured_origins: impl IntoIterator<Item = NodeId>,
    ) -> Self {
        Self {
            epoch,
            shard,
            contiguous_by_origin: configured_origins
                .into_iter()
                .map(|origin| (origin, 0))
                .collect(),
            known_holes: BTreeSet::new(),
            observed: BTreeSet::new(),
        }
    }

    pub fn observe(&mut self, sequence: RecoverySequence) {
        if sequence.sequence == 0 {
            return;
        }

        let contiguous = self
            .contiguous_by_origin
            .entry(sequence.origin)
            .or_insert(0);
        if sequence.sequence <= *contiguous {
            self.known_holes.remove(&sequence);
            return;
        }

        for candidate in (*contiguous + 1)..sequence.sequence {
            let candidate = RecoverySequence::new(sequence.origin, candidate);
            if !self.observed.contains(&candidate) {
                self.known_holes.insert(candidate);
            }
        }
        self.known_holes.remove(&sequence);
        self.observed.insert(sequence);

        let mut next = contiguous.saturating_add(1);
        while self
            .observed
            .remove(&RecoverySequence::new(sequence.origin, next))
        {
            self.known_holes
                .remove(&RecoverySequence::new(sequence.origin, next));
            *contiguous = next;
            next = next.saturating_add(1);
        }
    }

    pub fn contiguous(&self, origin: NodeId) -> u64 {
        self.contiguous_by_origin.get(&origin).copied().unwrap_or(0)
    }

    pub fn covers(&self, sequence: RecoverySequence) -> bool {
        sequence.sequence > 0 && self.contiguous(sequence.origin) >= sequence.sequence
    }

    pub fn highest_observed(&self) -> u64 {
        self.contiguous_by_origin
            .values()
            .copied()
            .chain(self.known_holes.iter().map(|sequence| sequence.sequence))
            .chain(self.observed.iter().map(|sequence| sequence.sequence))
            .max()
            .unwrap_or(0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionedValue<const V: usize> {
    pub commit: CommitId,
    #[serde(with = "crate::types::serde_byte_array")]
    pub value: Value<V>,
}

impl<const V: usize> VersionedValue<V> {
    pub const fn new(commit: CommitId, value: Value<V>) -> Self {
        Self { commit, value }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedOperation<const K: usize, const V: usize> {
    pub identity: OperationIdentity,
    pub protocol_position: ProtocolPosition,
    #[serde(with = "crate::types::serde_byte_array")]
    pub key: Key<K>,
    #[serde(with = "crate::types::serde_byte_array")]
    pub value: Value<V>,
}

impl<const K: usize, const V: usize> CommittedOperation<K, V> {
    pub const fn commit_id(&self) -> CommitId {
        self.identity.commit_id()
    }

    pub fn digest(&self) -> OperationDigest {
        let encoded = bincode::serialize(self).expect("committed operation must be serializable");
        OperationDigest(crc32fast::hash(&encoded))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionAck {
    pub identity: OperationIdentity,
    pub digest: OperationDigest,
    pub replica: NodeId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitCertificate {
    pub identity: OperationIdentity,
    pub digest: OperationDigest,
    pub required_replicas: BTreeSet<NodeId>,
    pub acknowledgments: BTreeMap<NodeId, RetentionAck>,
}

impl CommitCertificate {
    pub fn new(
        identity: OperationIdentity,
        digest: OperationDigest,
        required_replicas: impl IntoIterator<Item = NodeId>,
    ) -> Self {
        Self {
            identity,
            digest,
            required_replicas: required_replicas.into_iter().collect(),
            acknowledgments: BTreeMap::new(),
        }
    }

    pub fn accepts(&self, acknowledgment: &RetentionAck) -> bool {
        self.required_replicas.contains(&acknowledgment.replica)
            && acknowledgment.identity == self.identity
            && acknowledgment.digest == self.digest
    }

    pub fn acknowledge(&mut self, acknowledgment: RetentionAck) -> bool {
        if !self.accepts(&acknowledgment) {
            return false;
        }
        self.acknowledgments
            .insert(acknowledgment.replica, acknowledgment);
        true
    }

    pub fn is_complete(&self) -> bool {
        !self.required_replicas.is_empty()
            && self.required_replicas.iter().all(|replica| {
                self.acknowledgments
                    .get(replica)
                    .is_some_and(|acknowledgment| {
                        acknowledgment.replica == *replica && self.accepts(acknowledgment)
                    })
            })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadFence {
    pub minimum: CommitId,
}

impl ReadFence {
    pub const fn at_least(minimum: CommitId) -> Self {
        Self { minimum }
    }

    pub fn allows(self, candidate: CommitId) -> bool {
        candidate.epoch == self.minimum.epoch
            && candidate.shard == self.minimum.shard
            && candidate.index >= self.minimum.index
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterializationProgress {
    pub epoch: ConfigurationEpoch,
    pub shard: u32,
    pub contiguous_index: u64,
}

impl MaterializationProgress {
    pub const fn new(epoch: ConfigurationEpoch, shard: u32, contiguous_index: u64) -> Self {
        Self {
            epoch,
            shard,
            contiguous_index,
        }
    }

    pub fn covers(self, id: CommitId) -> bool {
        self.epoch == id.epoch && self.shard == id.shard && self.contiguous_index >= id.index
    }
}

pub fn exact_materialization_progress(
    epoch: ConfigurationEpoch,
    configured_shards: impl IntoIterator<Item = u32>,
    operations: impl IntoIterator<Item = CommitId>,
) -> Vec<MaterializationProgress> {
    let mut indexes: BTreeMap<u32, BTreeSet<u64>> = BTreeMap::new();
    let mut shards: BTreeSet<u32> = configured_shards.into_iter().collect();
    for operation in operations {
        if operation.epoch != epoch || operation.index == 0 {
            continue;
        }
        shards.insert(operation.shard);
        indexes
            .entry(operation.shard)
            .or_default()
            .insert(operation.index);
    }
    shards
        .into_iter()
        .map(|shard| {
            let mut next = 1;
            for index in indexes.get(&shard).into_iter().flatten() {
                if *index != next {
                    break;
                }
                next = next.saturating_add(1);
            }
            MaterializationProgress::new(epoch, shard, next.saturating_sub(1))
        })
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecoveryState {
    Recovering,
    Serving,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryMetadata {
    pub state: RecoveryState,
    pub target: Vec<MaterializationProgress>,
}

impl RecoveryMetadata {
    pub fn recovering(target: Vec<MaterializationProgress>) -> Self {
        Self {
            state: RecoveryState::Recovering,
            target,
        }
    }

    pub fn ready(&self, progress: &[MaterializationProgress]) -> bool {
        self.target.iter().all(|target| {
            progress.iter().any(|current| {
                current.epoch == target.epoch
                    && current.shard == target.shard
                    && current.contiguous_index >= target.contiguous_index
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_ids_are_ordered_only_within_epoch_and_shard() {
        let a = CommitId::new(ConfigurationEpoch(4), 2, 8);
        let b = CommitId::new(ConfigurationEpoch(4), 2, 9);
        assert!(a.precedes(b));
        assert!(!a.precedes(CommitId::new(ConfigurationEpoch(5), 2, 10)));
        assert!(!a.precedes(CommitId::new(ConfigurationEpoch(4), 3, 10)));
    }

    #[test]
    fn read_fence_accepts_only_sufficient_versions() {
        let fence = ReadFence::at_least(CommitId::new(ConfigurationEpoch(3), 1, 7));
        assert!(fence.allows(CommitId::new(ConfigurationEpoch(3), 1, 7)));
        assert!(fence.allows(CommitId::new(ConfigurationEpoch(3), 1, 8)));
        assert!(!fence.allows(CommitId::new(ConfigurationEpoch(3), 1, 6)));
        assert!(!fence.allows(CommitId::new(ConfigurationEpoch(2), 1, 99)));
    }

    #[test]
    fn commit_index_allocator_is_independent_per_shard() {
        let mut allocator = CommitIndexAllocator::default();
        assert_eq!(allocator.allocate(ConfigurationEpoch(1), 0).index, 1);
        assert_eq!(allocator.allocate(ConfigurationEpoch(1), 1).index, 1);
        assert_eq!(allocator.allocate(ConfigurationEpoch(1), 0).index, 2);
    }

    #[test]
    fn commit_index_allocator_keeps_configured_zero_progress_streams() {
        let mut allocator = CommitIndexAllocator::default();
        allocator.register_stream(ConfigurationEpoch(1), 3);
        assert_eq!(
            allocator.targets(ConfigurationEpoch(1)),
            vec![MaterializationProgress::new(ConfigurationEpoch(1), 3, 0)]
        );
    }

    #[test]
    fn exact_progress_ignores_old_epochs_and_stops_at_gaps() {
        let progress = exact_materialization_progress(
            ConfigurationEpoch(2),
            [0, 1],
            [
                CommitId::new(ConfigurationEpoch(1), 0, 99),
                CommitId::new(ConfigurationEpoch(2), 0, 1),
                CommitId::new(ConfigurationEpoch(2), 0, 3),
                CommitId::new(ConfigurationEpoch(2), 1, 1),
            ],
        );
        assert_eq!(
            progress,
            vec![
                MaterializationProgress::new(ConfigurationEpoch(2), 0, 1),
                MaterializationProgress::new(ConfigurationEpoch(2), 1, 1),
            ]
        );
    }
}

/* semantics.rs ends here */
