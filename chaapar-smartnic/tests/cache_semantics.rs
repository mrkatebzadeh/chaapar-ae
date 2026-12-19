/* cache_semantics.rs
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

use chaapar_core::{ClientRequestId, CommitId, ConfigurationEpoch, ReadFence, VersionedValue};
use chaapar_smartnic::cache::{
    CacheError, CacheLookup, VersionedCache, VersionedCacheFactory, VersionedCacheHandle,
};
use chaapar_smartnic::cachetable::VersionedCacheTable;
use std::sync::{Arc, Barrier};

fn concurrent_begin_preserves_the_winner<C>(cache: Arc<C>)
where
    C: chaapar_smartnic::cache::VersionedCacheBackend<8, 47> + 'static + ?Sized,
{
    let key = [9; 8];
    let epoch = ConfigurationEpoch(9);
    let requests = [
        ClientRequestId {
            client: 1,
            sequence: 1,
        },
        ClientRequestId {
            client: 2,
            sequence: 1,
        },
    ];
    let barrier = Arc::new(Barrier::new(3));
    let results = std::thread::scope(|scope| {
        let handles = requests.map(|request| {
            let cache = cache.clone();
            let barrier = barrier.clone();
            scope.spawn(move || {
                barrier.wait();
                (request, cache.begin_write_owned(key, epoch, request))
            })
        });
        barrier.wait();
        handles.map(|handle| handle.join().unwrap())
    });

    let winner = results
        .iter()
        .find(|(_, result)| result.is_ok())
        .map(|(request, _)| *request)
        .expect("one concurrent writer must win");
    assert_eq!(
        results
            .iter()
            .filter(|(_, result)| matches!(result, Err(CacheError::Pending)))
            .count(),
        1
    );
    cache
        .commit_write_owned(
            key,
            VersionedValue::new(CommitId::new(epoch, 0, 1), [9; 47]),
            winner,
        )
        .expect("the rejected writer must not replace the winner");
}

#[test]
fn pending_and_fence_checks_are_explicit() {
    let cache = VersionedCache::<8, 47>::default();
    let key = [1; 8];
    let epoch = ConfigurationEpoch(2);
    let old = CommitId::new(epoch, 0, 6);
    let required = CommitId::new(epoch, 0, 7);
    cache.begin_write(key, epoch).unwrap();
    assert!(matches!(
        cache.get_at_least(&key, ReadFence::at_least(old)),
        CacheLookup::Pending
    ));
    cache
        .commit_write(key, VersionedValue::new(required, [7; 47]))
        .unwrap();
    assert!(matches!(
        cache.get_at_least(&key, ReadFence::at_least(required)),
        CacheLookup::Hit(_)
    ));
    assert!(matches!(
        cache.get_at_least(&key, ReadFence::at_least(CommitId::new(epoch, 0, 8))),
        CacheLookup::Miss
    ));
}

#[test]
fn stale_commit_is_rejected_without_overwriting_newer_value() {
    let cache = VersionedCache::<8, 47>::default();
    let key = [2; 8];
    let epoch = ConfigurationEpoch(2);
    let newer = VersionedValue::new(CommitId::new(epoch, 0, 8), [8; 47]);
    let stale = VersionedValue::new(CommitId::new(epoch, 0, 7), [7; 47]);

    cache.begin_write(key, epoch).unwrap();
    cache.commit_write(key, newer).unwrap();
    cache.begin_write(key, epoch).unwrap();
    assert_eq!(
        cache.commit_write(key, stale),
        Err(CacheError::StaleVersion)
    );
    assert_eq!(
        cache.get_at_least(&key, ReadFence::at_least(newer.commit)),
        CacheLookup::Hit(newer)
    );
}

#[test]
fn epoch_mismatch_leaves_pending_write_for_cleanup() {
    let cache = VersionedCache::<8, 47>::default();
    let key = [3; 8];
    let epoch = ConfigurationEpoch(3);
    cache.begin_write(key, epoch).unwrap();

    assert_eq!(
        cache.commit_write(
            key,
            VersionedValue::new(CommitId::new(ConfigurationEpoch(4), 0, 1), [1; 47]),
        ),
        Err(CacheError::EpochMismatch)
    );
    assert_eq!(
        cache.get_at_least(&key, ReadFence::at_least(CommitId::new(epoch, 0, 0))),
        CacheLookup::Pending
    );
}

#[test]
fn abort_removes_pending_marker() {
    let cache = VersionedCache::<8, 47>::default();
    let key = [4; 8];
    let epoch = ConfigurationEpoch(4);
    cache.begin_write(key, epoch).unwrap();
    cache.abort_write(&key, epoch);

    assert_eq!(
        cache.get_at_least(&key, ReadFence::at_least(CommitId::new(epoch, 0, 0))),
        CacheLookup::Miss
    );
    assert!(cache.begin_write(key, epoch).is_ok());
}

#[test]
fn factory_returns_a_versioned_cache_handle() {
    let cache: VersionedCacheHandle<8, 47> = VersionedCacheFactory::build::<8, 47, 64, 4>(2);
    let key = [5; 8];
    let commit = CommitId::new(ConfigurationEpoch(5), 0, 1);
    cache.begin_write(key, commit.epoch).unwrap();
    cache
        .commit_write(key, VersionedValue::new(commit, [5; 47]))
        .unwrap();
    assert_eq!(
        cache.get_at_least(&key, ReadFence::at_least(commit)),
        CacheLookup::Hit(VersionedValue::new(commit, [5; 47]))
    );
}

#[test]
fn concurrent_begin_does_not_replace_versioned_cache_owner() {
    concurrent_begin_preserves_the_winner(Arc::new(VersionedCache::<8, 47>::default()));
}

#[test]
fn concurrent_begin_does_not_replace_sharded_cache_owner() {
    let cache: VersionedCacheHandle<8, 47> = VersionedCacheFactory::build::<8, 47, 64, 4>(1);
    concurrent_begin_preserves_the_winner(cache);
}

#[test]
fn circular_cache_generation_invalidates_evicted_versions() {
    let cache: VersionedCacheHandle<8, 47> = VersionedCacheFactory::build::<8, 47, 4, 1>(1);
    for index in 0..8u64 {
        let key = index.to_le_bytes();
        let commit = CommitId::new(ConfigurationEpoch(6), 0, index + 1);
        cache.begin_write(key, commit.epoch).unwrap();
        cache
            .commit_write(key, VersionedValue::new(commit, [index as u8; 47]))
            .unwrap();
    }

    assert_eq!(
        cache.get_at_least(
            &0u64.to_le_bytes(),
            ReadFence::at_least(CommitId::new(ConfigurationEpoch(6), 0, 1)),
        ),
        CacheLookup::Miss
    );
    assert!(matches!(
        cache.get_at_least(
            &7u64.to_le_bytes(),
            ReadFence::at_least(CommitId::new(ConfigurationEpoch(6), 0, 8)),
        ),
        CacheLookup::Hit(_)
    ));
}

#[test]
fn circular_overwrite_invalidates_version_metadata_without_losing_pending_state() {
    let mut cache = VersionedCacheTable::<8, 47, 4, 1>::new();
    let key = 0u64.to_le_bytes();
    let epoch = ConfigurationEpoch(8);
    let first = ClientRequestId {
        client: 1,
        sequence: 1,
    };
    cache.begin(key, epoch, first).unwrap();
    cache
        .commit(
            key,
            VersionedValue::new(CommitId::new(epoch, 0, 1), [1; 47]),
            first,
        )
        .unwrap();
    let second = ClientRequestId {
        client: 2,
        sequence: 1,
    };
    cache.begin(key, epoch, second).unwrap();
    for index in 1..=8u64 {
        let other = index.to_le_bytes();
        let request = ClientRequestId {
            client: 3,
            sequence: index,
        };
        cache.begin(other, epoch, request).unwrap();
        cache
            .commit(
                other,
                VersionedValue::new(CommitId::new(epoch, 0, index + 1), [index as u8; 47]),
                request,
            )
            .unwrap();
    }
    assert!(cache.generation() >= 9);
    assert!(matches!(
        cache.get(&key, ReadFence::at_least(CommitId::new(epoch, 0, 1))),
        CacheLookup::Miss
    ));
    let replacement = ClientRequestId {
        client: 4,
        sequence: 1,
    };
    cache.begin(key, epoch, replacement).unwrap();
    cache
        .commit(
            key,
            VersionedValue::new(CommitId::new(epoch, 0, 20), [20; 47]),
            replacement,
        )
        .unwrap();
    assert!(matches!(
        cache.get(&key, ReadFence::at_least(CommitId::new(epoch, 0, 20))),
        CacheLookup::Hit(_)
    ));
}

#[test]
fn unrelated_insert_does_not_invalidate_pending_metadata() {
    let mut cache = VersionedCacheTable::<8, 47, 4, 1>::new();
    let epoch = ConfigurationEpoch(9);
    let key_a = 10u64.to_le_bytes();
    let key_b = 11u64.to_le_bytes();
    let request_a = ClientRequestId {
        client: 10,
        sequence: 1,
    };
    cache.begin(key_a, epoch, request_a).unwrap();
    let request_b = ClientRequestId {
        client: 11,
        sequence: 1,
    };
    cache.begin(key_b, epoch, request_b).unwrap();
    cache
        .commit(
            key_b,
            VersionedValue::new(CommitId::new(epoch, 0, 1), [11; 47]),
            request_b,
        )
        .unwrap();
    assert!(matches!(
        cache.get(&key_a, ReadFence::at_least(CommitId::new(epoch, 0, 0))),
        CacheLookup::Pending
    ));
}
