// Copyright (C) 2026 M.R. Siavash Katebzadeh <mr@katebzadeh.xyz>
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

use chaapar_core::waverunner_protocol::WaverunnerOperation;
use chaapar_smartnic::waverunner::state::{WaverunnerAction, WaverunnerShard};

const K: usize = 8;
const V: usize = 47;

fn shard() -> WaverunnerShard<K, V> {
    WaverunnerShard::new(2, 1, 1, vec![1, 2, 3], 4)
}

fn put(request_id: u64) -> WaverunnerOperation<K, V> {
    WaverunnerOperation::Put {
        request_id,
        key: [request_id as u8; K],
        value: [9; V],
    }
}

#[test]
fn allocates_sequential_per_shard_indexes() {
    let mut shard = shard();
    let first = shard.allocate_index(put(1));
    let second = shard.allocate_index(put(2));

    assert_eq!(first.index, 1);
    assert_eq!(first.prev_log_index, 0);
    assert_eq!(second.index, 2);
    assert_eq!(second.prev_log_index, 1);
    assert_eq!(shard.last_log_index, 2);
    assert_eq!(shard.pending.len(), 2);
}

#[test]
fn majority_requires_two_of_three_replicas() {
    assert_eq!(shard().majority(), 2);
}

#[test]
fn first_follower_ack_commits_after_local_append() {
    let mut shard = shard();
    shard.allocate_index(put(1));

    assert!(shard.record_ack(2, 4, 1, 1));
    assert_eq!(shard.commit_index, 1);
    assert!(shard.pending.is_empty());
    assert!(!shard.record_ack(2, 4, 1, 1));
}

#[test]
fn stale_ack_is_ignored_without_advancing_match_index() {
    let mut shard = shard();
    shard.allocate_index(put(1));

    assert!(!shard.record_ack(2, 3, 1, 1));
    assert_eq!(shard.commit_index, 0);
    assert_eq!(shard.match_index.get(&2), Some(&0));
}

#[test]
fn previous_index_rejection_requests_software_fallback() {
    let mut shard = shard();
    shard.allocate_index(put(1));

    assert_eq!(
        shard.record_reject(2, 4, 1, 1),
        WaverunnerAction::SoftwareFallback { follower: 2 }
    );
}

#[test]
fn stale_request_ack_and_reject_are_ignored() {
    let mut shard = shard();
    shard.allocate_index(put(1));
    shard.allocate_index(put(2));

    assert!(!shard.record_ack(2, 4, 1, 2));
    assert_eq!(shard.commit_index, 0);
    assert_eq!(shard.record_reject(2, 4, 1, 2), WaverunnerAction::Noop);
    assert_eq!(shard.record_reject(2, 4, 2, 1), WaverunnerAction::Noop);
}
