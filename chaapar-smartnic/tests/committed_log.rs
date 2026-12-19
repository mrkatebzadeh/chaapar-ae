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

use chaapar_core::{
    ClientRequestId, CommitId, CommittedOperation, ConfigurationEpoch, MaterializationProgress,
    OperationIdentity, ProtocolPosition, ReadFence, RecoveryCut, RecoveryFrontier,
    RecoverySequence, RecoverySessionId, VersionedValue,
};
use chaapar_smartnic::committed_log::{CommittedLog, LogError};
use std::collections::BTreeMap;

fn operation(index: u64) -> CommittedOperation<8, 47> {
    CommittedOperation {
        identity: OperationIdentity::new(
            ConfigurationEpoch(1),
            0,
            ClientRequestId {
                client: 1,
                sequence: index,
            },
            RecoverySequence::new(1, index),
        ),
        protocol_position: ProtocolPosition::Raft { term: 1, index },
        key: index.to_le_bytes(),
        value: [index as u8; 47],
    }
}

fn operation_in_stream(
    epoch: u64,
    origin: u64,
    sequence: u64,
    key: [u8; 8],
    value: u8,
) -> CommittedOperation<8, 47> {
    CommittedOperation {
        identity: OperationIdentity::new(
            ConfigurationEpoch(epoch),
            0,
            ClientRequestId {
                client: origin,
                sequence,
            },
            RecoverySequence::new(origin, sequence),
        ),
        protocol_position: ProtocolPosition::Raft {
            term: 1,
            index: sequence,
        },
        key,
        value: [value; 47],
    }
}

fn progress(index: u64) -> MaterializationProgress {
    MaterializationProgress::new(ConfigurationEpoch(1), 0, index)
}

#[test]
fn cannot_truncate_before_materialization_and_recovery_release() {
    let mut log = CommittedLog::<8, 47>::new(8);
    let op = operation(1);
    log.append(op.clone()).unwrap();
    log.mark_materialized(progress(1));
    log.require_for_recovery(9, op.commit_id());
    assert_eq!(log.truncate(), 0);
    log.release_recovery(9);
    assert_eq!(log.truncate(), 1);
}

#[test]
fn recovery_cut_pin_blocks_truncation_until_release() {
    let mut log = CommittedLog::<8, 47>::new(8);
    let op = operation(1);
    log.append(op).unwrap();
    log.mark_materialized(progress(1));
    let cut = RecoveryCut {
        frontiers: vec![RecoveryFrontier::new(ConfigurationEpoch(1), 0, [1])],
    };
    log.pin_recovery_cut(RecoverySessionId(31), &cut);

    assert_eq!(log.truncate(), 0);
    log.release_recovery_cut(RecoverySessionId(31));
    assert_eq!(log.truncate(), 1);
}

#[test]
fn truncation_waits_for_all_active_replica_progress() {
    let mut log = CommittedLog::<8, 47>::new(8);
    let op = operation(1);
    log.append(op).unwrap();
    log.mark_materialized(progress(1));
    log.mark_replica_materialized(2, progress(0));
    assert_eq!(log.truncate(), 0);
    log.mark_replica_materialized(2, progress(1));
    assert_eq!(log.truncate(), 1);
}

#[test]
fn empty_active_membership_does_not_fall_back_to_registered_progress() {
    let mut log = CommittedLog::<8, 47>::new(8);
    log.append(operation(1)).unwrap();
    log.mark_materialized(progress(1));
    log.mark_replica_materialized(2, progress(1));
    log.set_active_replicas([]);
    assert_eq!(log.truncate(), 0);
}

#[test]
fn active_membership_blocks_truncation_until_each_member_reports_progress() {
    let mut log = CommittedLog::<8, 47>::new(8);
    log.append(operation(1)).unwrap();
    log.mark_materialized(progress(1));
    log.set_active_replicas([1, 2, 3]);
    log.mark_replica_materialized(1, progress(1));
    log.mark_replica_materialized(2, progress(1));
    assert_eq!(log.truncate(), 0);
    log.mark_replica_materialized(3, progress(1));
    assert_eq!(log.truncate(), 1);
}

#[test]
fn released_replica_no_longer_blocks_truncation() {
    let mut log = CommittedLog::<8, 47>::new(8);
    log.append(operation(1)).unwrap();
    log.mark_materialized(progress(1));
    log.set_active_replicas([1, 2]);
    log.mark_replica_materialized(1, progress(1));
    log.release_replica(2);
    assert_eq!(log.truncate(), 1);
}

#[test]
fn full_log_backpressures_instead_of_overwriting() {
    let mut log = CommittedLog::<8, 47>::new(1);
    log.append(operation(1)).unwrap();
    assert_eq!(log.append(operation(2)), Err(LogError::Full));
}

#[test]
fn suffix_after_progress_is_retained_for_retry() {
    let mut log = CommittedLog::<8, 47>::new(8);
    log.append(operation(1)).unwrap();
    log.append(operation(2)).unwrap();
    let mut progress = BTreeMap::new();
    progress.insert((ConfigurationEpoch(1), 0), 1);

    let suffix = log.suffix_after(&progress);

    assert_eq!(suffix.len(), 1);
    assert_eq!(suffix[0].identity.recovery.sequence, 2);
}

#[test]
fn suffix_after_progress_includes_each_epoch_once() {
    let mut log = CommittedLog::<8, 47>::new(8);
    let mut epoch_two = operation(1);
    epoch_two.identity = OperationIdentity::new(
        ConfigurationEpoch(2),
        0,
        epoch_two.identity.request,
        RecoverySequence::new(1, 1),
    );
    log.append(operation(1)).unwrap();
    log.append(epoch_two).unwrap();

    let mut progress = BTreeMap::new();
    progress.insert((ConfigurationEpoch(1), 0), 1);
    let suffix = log.suffix_after(&progress);

    assert_eq!(suffix.len(), 1);
    assert_eq!(suffix[0].identity.epoch, ConfigurationEpoch(2));
}

#[test]
fn fenced_read_uses_full_commit_id_across_epochs() {
    let mut log = CommittedLog::<8, 47>::new(8);
    let key = [7; 8];
    let mut old = operation(9);
    old.key = key;
    old.identity = OperationIdentity::new(
        ConfigurationEpoch(1),
        0,
        old.identity.request,
        RecoverySequence::new(1, 9),
    );
    let mut new = old.clone();
    new.identity = OperationIdentity::new(
        ConfigurationEpoch(2),
        0,
        new.identity.request,
        RecoverySequence::new(1, 1),
    );
    new.value = [8; 47];
    log.append(old).unwrap();
    log.append(new.clone()).unwrap();

    let value = log
        .get_at_least(
            &key,
            ReadFence::at_least(CommitId::new(ConfigurationEpoch(2), 0, 0)),
        )
        .unwrap();

    assert_eq!(value.commit, new.commit_id());
    assert_eq!(value.value, new.value);
}

#[test]
fn ordered_lookup_preserves_fences_and_newest_equal_commit_ties() {
    let mut log = CommittedLog::<8, 47>::new(8);
    let key = [7; 8];
    let first = operation_in_stream(1, 1, 1, key, 1);
    let second = operation_in_stream(1, 1, 2, key, 2);
    let tied_newest = operation_in_stream(1, 2, 2, key, 3);
    log.append(first).unwrap();
    log.append(second).unwrap();
    log.append(tied_newest.clone()).unwrap();

    let value = log
        .get_at_least(
            &key,
            ReadFence::at_least(CommitId::new(ConfigurationEpoch(1), 0, 2)),
        )
        .unwrap();
    assert_eq!(value.commit, tied_newest.commit_id());
    assert_eq!(value.value, tied_newest.value);
    assert_eq!(log.latest_for_key(&key), Some(value));
    assert!(log
        .get_at_least(
            &key,
            ReadFence::at_least(CommitId::new(ConfigurationEpoch(1), 0, 3)),
        )
        .is_none());
}

#[test]
fn backward_commit_ids_across_origins_and_epochs_keep_max_by_key_semantics() {
    let mut log = CommittedLog::<8, 47>::new(8);
    let key = [9; 8];
    let highest = operation_in_stream(2, 1, 4, key, 1);
    let backward_origin = operation_in_stream(2, 2, 1, key, 2);
    let backward_epoch = operation_in_stream(1, 3, 99, key, 3);
    log.append(highest.clone()).unwrap();
    log.append(backward_origin).unwrap();
    log.append(backward_epoch).unwrap();

    assert_eq!(
        log.latest_for_key(&key).unwrap().commit,
        highest.commit_id()
    );
    let fenced = log
        .get_at_least(
            &key,
            ReadFence::at_least(CommitId::new(ConfigurationEpoch(2), 0, 0)),
        )
        .unwrap();
    assert_eq!(fenced.commit, highest.commit_id());
    assert_eq!(fenced.value, highest.value);
}

#[test]
#[ignore = "release-only microbenchmark; see test name for invocation"]
fn ignored_release_lookup_benchmark() {
    use std::hint::black_box;
    use std::time::Instant;

    let mut log = CommittedLog::<8, 47>::new(4096);
    let hot_key = [u8::MAX; 8];
    for index in 1u64..=4096 {
        let key = if index % 32 == 0 || index == 4096 {
            hot_key
        } else {
            index.to_le_bytes()
        };
        log.append(operation_in_stream(1, 1, index, key, index as u8))
            .unwrap();
    }
    let fence = ReadFence::at_least(CommitId::new(ConfigurationEpoch(1), 0, 0));
    let old_result = log
        .iter()
        .filter(|record| record.key == hot_key && fence.allows(record.commit_id()))
        .max_by_key(|record| record.commit_id())
        .map(|record| VersionedValue::new(record.commit_id(), record.value));
    assert_eq!(log.get_at_least(&hot_key, fence), old_result);

    let iterations = 20_000;
    let start = Instant::now();
    for _ in 0..iterations {
        black_box(
            log.iter()
                .filter(|record| record.key == hot_key && fence.allows(record.commit_id()))
                .max_by_key(|record| record.commit_id())
                .map(|record| VersionedValue::new(record.commit_id(), record.value)),
        );
    }
    let old_elapsed = start.elapsed();

    let start = Instant::now();
    for _ in 0..iterations {
        black_box(log.get_at_least(&hot_key, fence));
    }
    let new_elapsed = start.elapsed();
    eprintln!(
        "{iterations} recent-hot-key lookups: old max_by_key={old_elapsed:?}, ordered reverse lookup={new_elapsed:?}"
    );
}
