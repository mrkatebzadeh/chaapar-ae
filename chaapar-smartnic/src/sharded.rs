/* sharded.rs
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

use crate::cache::{CacheBackend, CacheError, CacheLookup, VersionedCacheBackend};
use crate::cachetable::{CacheValue, VersionedCacheTable, VersionedCacheTableError};
use crate::CacheTable;
use chaapar_core::{ClientRequestId, ConfigurationEpoch, Key, ReadFence, VersionedValue};
use parking_lot::Mutex;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

pub struct ShardedCache<K, V, const L: usize, const B: usize>
where
    K: CacheValue + Hash + Eq + PartialEq + Clone,
    V: CacheValue + Clone,
{
    shards: Vec<Mutex<CacheTable<K, V, L, B>>>, // per-shard lock; avoids global contention
}

pub struct VersionedShardedCache<const K: usize, const V: usize, const L: usize, const B: usize> {
    shards: Vec<Mutex<VersionedShard<K, V, L, B>>>,
}

struct VersionedShard<const K: usize, const V: usize, const L: usize, const B: usize> {
    values: VersionedCacheTable<K, V, L, B>,
}

impl<const K: usize, const V: usize, const L: usize, const B: usize>
    VersionedShardedCache<K, V, L, B>
{
    pub fn new(num_shards: usize) -> Arc<Self> {
        let shards = (0..num_shards.max(1))
            .map(|_| {
                Mutex::new(VersionedShard {
                    values: VersionedCacheTable::new(),
                })
            })
            .collect();
        Arc::new(Self { shards })
    }

    fn shard_index(&self, key: &Key<K>) -> usize {
        chaapar_core::shard_for_key(key, self.shards.len()) as usize
    }
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> VersionedCacheBackend<K, V>
    for VersionedShardedCache<K, V, L, B>
{
    fn begin_write(&self, key: Key<K>, epoch: ConfigurationEpoch) -> Result<(), CacheError> {
        let mut shard = self.shards[self.shard_index(&key)].lock();
        shard
            .values
            .begin(
                key,
                epoch,
                ClientRequestId {
                    client: 0,
                    sequence: 0,
                },
            )
            .map_err(map_table_error)
    }

    fn commit_write(&self, key: Key<K>, value: VersionedValue<V>) -> Result<(), CacheError> {
        let mut shard = self.shards[self.shard_index(&key)].lock();
        shard
            .values
            .commit(
                key,
                value,
                ClientRequestId {
                    client: 0,
                    sequence: 0,
                },
            )
            .map_err(map_table_error)
    }

    fn abort_write(&self, key: &Key<K>, epoch: ConfigurationEpoch) {
        let mut shard = self.shards[self.shard_index(key)].lock();
        shard.values.abort(
            key,
            epoch,
            ClientRequestId {
                client: 0,
                sequence: 0,
            },
        );
    }

    fn get_at_least(&self, key: &Key<K>, fence: ReadFence) -> CacheLookup<V> {
        let shard = self.shards[self.shard_index(key)].lock();
        shard.values.get(key, fence)
    }

    fn install_snapshot(&self, entries: &[(Key<K>, VersionedValue<V>)]) -> Result<(), CacheError> {
        let mut grouped: Vec<Vec<(Key<K>, VersionedValue<V>)>> =
            (0..self.shards.len()).map(|_| Vec::new()).collect();
        for entry in entries {
            grouped[self.shard_index(&entry.0)].push(*entry);
        }
        let mut guards = self
            .shards
            .iter()
            .map(|shard| shard.lock())
            .collect::<Vec<_>>();
        for (guard, entries) in guards.iter_mut().zip(&grouped) {
            guard
                .values
                .validate_snapshot(entries)
                .map_err(map_table_error)?;
        }
        for (guard, entries) in guards.iter_mut().zip(&grouped) {
            guard.values.install_snapshot_unchecked(entries);
        }
        Ok(())
    }

    fn begin_write_owned(
        &self,
        key: Key<K>,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) -> Result<(), CacheError> {
        let mut shard = self.shards[self.shard_index(&key)].lock();
        shard
            .values
            .begin(key, epoch, request)
            .map_err(map_table_error)
    }

    fn commit_write_owned(
        &self,
        key: Key<K>,
        value: VersionedValue<V>,
        request: ClientRequestId,
    ) -> Result<(), CacheError> {
        let mut shard = self.shards[self.shard_index(&key)].lock();
        shard
            .values
            .commit(key, value, request)
            .map_err(map_table_error)
    }

    fn abort_write_owned(&self, key: &Key<K>, epoch: ConfigurationEpoch, request: ClientRequestId) {
        let mut shard = self.shards[self.shard_index(key)].lock();
        shard.values.abort(key, epoch, request);
    }
}

fn map_table_error(error: VersionedCacheTableError) -> CacheError {
    match error {
        VersionedCacheTableError::Pending => CacheError::Pending,
        VersionedCacheTableError::MissingPending => CacheError::MissingPending,
        VersionedCacheTableError::EpochMismatch => CacheError::EpochMismatch,
        VersionedCacheTableError::StaleVersion => CacheError::StaleVersion,
    }
}

impl<K, V, const L: usize, const B: usize> ShardedCache<K, V, L, B>
where
    K: CacheValue + Hash + Eq + PartialEq + Clone,
    V: CacheValue + Clone,
{
    pub fn new(num_shards: usize) -> Arc<Self> {
        let shards = (0..num_shards)
            .map(|_| Mutex::new(CacheTable::new()))
            .collect();
        Arc::new(Self { shards })
    }

    #[inline]
    fn shard_index(&self, key: &K) -> usize {
        let mut hasher = ahash::AHasher::default();
        key.hash(&mut hasher);
        (hasher.finish() as usize) % self.shards.len()
    }

    pub fn get(&self, key: &K) -> Option<V> {
        let idx = self.shard_index(key);
        let shard = &self.shards[idx];
        shard.lock().get(key)
    }

    pub fn put(&self, key: K, value: V) {
        let idx = self.shard_index(&key);
        let shard = &self.shards[idx];
        shard.lock().put(key, value)
    }

    pub fn remove(&self, key: &K) {
        let idx = self.shard_index(key);
        let shard = &self.shards[idx];
        shard.lock().invalid(key)
    }
}

impl<K, V, const L: usize, const B: usize> CacheBackend<K, V> for ShardedCache<K, V, L, B>
where
    K: CacheValue + Hash + Eq + PartialEq + Clone + Copy + Send + Sync,
    V: CacheValue + Clone + Copy + Send + Sync + std::fmt::Debug,
{
    fn get(&self, key: &K) -> Option<V> {
        ShardedCache::get(self, key)
    }

    fn put(&self, key: K, value: V) {
        ShardedCache::put(self, key, value);
    }

    fn remove(&self, key: &K) {
        ShardedCache::remove(self, key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_to_correct_shards() {
        let cache = ShardedCache::<u64, u64, 4, 32>::new(8);
        cache.put(1, 11);
        cache.put(2, 22);
        cache.put(3, 33);

        assert_eq!(cache.get(&1).unwrap(), 11);
        assert_eq!(cache.get(&2).unwrap(), 22);
        assert_eq!(cache.get(&3).unwrap(), 33);
    }
}

/* sharded.rs ends here */
