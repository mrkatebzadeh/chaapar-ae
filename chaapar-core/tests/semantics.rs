/* semantics.rs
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

use chaapar_core::semantics::{
    CommitId, ConfigurationEpoch, ProtocolPosition, ReadFence, RecoveryFrontier, RecoverySequence,
    RecoverySequenceAllocator,
};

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
fn frontier_advances_only_over_contiguous_sequences_per_origin() {
    let epoch = ConfigurationEpoch(7);
    let mut frontier = RecoveryFrontier::new(epoch, 3, [1, 2]);
    frontier.observe(RecoverySequence::new(1, 1));
    frontier.observe(RecoverySequence::new(1, 3));
    assert_eq!(frontier.contiguous(1), 1);
    assert!(frontier.known_holes.contains(&RecoverySequence::new(1, 2)));
    assert_eq!(frontier.contiguous(2), 0);
    frontier.observe(RecoverySequence::new(1, 2));
    assert_eq!(frontier.contiguous(1), 3);
    assert!(frontier.known_holes.is_empty());
    assert!(frontier.covers(RecoverySequence::new(1, 3)));
    assert!(!frontier.covers(RecoverySequence::new(2, 1)));
}

#[test]
fn recovery_sequence_allocator_is_independent_per_epoch_and_shard() {
    let mut allocator = RecoverySequenceAllocator::new(7);
    assert_eq!(
        allocator.allocate(ConfigurationEpoch(1), 0),
        RecoverySequence::new(7, 1)
    );
    assert_eq!(
        allocator.allocate(ConfigurationEpoch(1), 1),
        RecoverySequence::new(7, 1)
    );
    assert_eq!(
        allocator.allocate(ConfigurationEpoch(1), 0),
        RecoverySequence::new(7, 2)
    );
}

#[test]
fn protocol_positions_are_incomparable_across_protocols() {
    let earlier = ProtocolPosition::Raft { term: 1, index: 1 };
    let later = ProtocolPosition::Raft { term: 1, index: 2 };
    let paxos = ProtocolPosition::MultiPaxos { ballot: 1, slot: 1 };
    assert_eq!(earlier.precedes_same_protocol(later), Some(true));
    assert_eq!(later.precedes_same_protocol(earlier), Some(false));
    assert_eq!(earlier.precedes_same_protocol(paxos), None);
}
