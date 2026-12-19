/* cache.rs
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

use crate::cachetable::CacheValue;
use crate::sharded::{ShardedCache, VersionedShardedCache};
use chaapar_core::logging::logger_for;
use chaapar_core::{ClientRequestId, ConfigurationEpoch, Key, ReadFence, VersionedValue};
use dashmap::DashMap;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::str::FromStr;
use std::sync::Arc;
use thiserror::Error;

pub trait CacheBackend<K, V>: Send + Sync
where
    K: CacheValue + Hash + Eq + Clone + Copy + Send + Sync,
    V: CacheValue + Clone + Copy + Send + Sync + std::fmt::Debug,
{
    fn get(&self, key: &K) -> Option<V>;
    fn put(&self, key: K, value: V);
    fn remove(&self, _key: &K) {}
}

pub type CacheHandle<K, V> = Arc<dyn CacheBackend<K, V> + Send + Sync>;

impl<K, V> CacheBackend<K, V> for CacheHandle<K, V>
where
    K: CacheValue + Hash + Eq + Clone + Copy + Send + Sync,
    V: CacheValue + Clone + Copy + Send + Sync + std::fmt::Debug,
{
    fn get(&self, key: &K) -> Option<V> {
        (**self).get(key)
    }

    fn put(&self, key: K, value: V) {
        (**self).put(key, value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheLookup<const V: usize> {
    Hit(VersionedValue<V>),
    Pending,
    Miss,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CacheError {
    #[error("a write is already pending for the key")]
    Pending,
    #[error("no matching pending write exists")]
    MissingPending,
    #[error("write epoch does not match the pending epoch")]
    EpochMismatch,
    #[error("version is older than the cached value")]
    StaleVersion,
    #[error("object is too large for the cache arena")]
    ObjectTooLarge,
    #[error("atomic cache installation is unsupported")]
    SnapshotUnsupported,
}

pub trait VersionedCacheBackend<const K: usize, const V: usize>: Send + Sync {
    fn begin_write(&self, key: Key<K>, epoch: ConfigurationEpoch) -> Result<(), CacheError>;
    fn commit_write(&self, key: Key<K>, value: VersionedValue<V>) -> Result<(), CacheError>;
    fn abort_write(&self, key: &Key<K>, epoch: ConfigurationEpoch);
    fn get_at_least(&self, key: &Key<K>, fence: ReadFence) -> CacheLookup<V>;

    fn install_snapshot(&self, _entries: &[(Key<K>, VersionedValue<V>)]) -> Result<(), CacheError> {
        Err(CacheError::SnapshotUnsupported)
    }

    fn begin_write_owned(
        &self,
        key: Key<K>,
        epoch: ConfigurationEpoch,
        _request: ClientRequestId,
    ) -> Result<(), CacheError> {
        self.begin_write(key, epoch)
    }

    fn commit_write_owned(
        &self,
        key: Key<K>,
        value: VersionedValue<V>,
        _request: ClientRequestId,
    ) -> Result<(), CacheError> {
        self.commit_write(key, value)
    }

    fn abort_write_owned(
        &self,
        key: &Key<K>,
        epoch: ConfigurationEpoch,
        _request: ClientRequestId,
    ) {
        self.abort_write(key, epoch)
    }
}

pub type VersionedCacheHandle<const K: usize, const V: usize> =
    Arc<dyn VersionedCacheBackend<K, V> + Send + Sync>;

#[derive(Debug, Default)]
pub struct VersionedCache<const K: usize, const V: usize> {
    values: Mutex<HashMap<Key<K>, VersionedValue<V>>>,
    pending: Mutex<HashMap<Key<K>, (ConfigurationEpoch, ClientRequestId)>>,
}

impl<const K: usize, const V: usize> VersionedCache<K, V> {
    pub fn from_snapshot(entries: &[(Key<K>, VersionedValue<V>)]) -> Result<Self, CacheError> {
        let cache = Self::default();
        <Self as VersionedCacheBackend<K, V>>::install_snapshot(&cache, entries)?;
        Ok(cache)
    }

    pub fn begin_write(&self, key: Key<K>, epoch: ConfigurationEpoch) -> Result<(), CacheError> {
        <Self as VersionedCacheBackend<K, V>>::begin_write(self, key, epoch)
    }

    pub fn begin_write_owned(
        &self,
        key: Key<K>,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) -> Result<(), CacheError> {
        let mut pending = self.pending.lock();
        if pending.contains_key(&key) {
            return Err(CacheError::Pending);
        }
        pending.insert(key, (epoch, request));
        Ok(())
    }

    pub fn commit_write(&self, key: Key<K>, value: VersionedValue<V>) -> Result<(), CacheError> {
        <Self as VersionedCacheBackend<K, V>>::commit_write(self, key, value)
    }

    pub fn commit_write_owned(
        &self,
        key: Key<K>,
        value: VersionedValue<V>,
        request: ClientRequestId,
    ) -> Result<(), CacheError> {
        let mut pending = self.pending.lock();
        let pending_epoch = pending
            .get(&key)
            .copied()
            .ok_or(CacheError::MissingPending)?;
        if pending_epoch.0 != value.commit.epoch {
            return Err(CacheError::EpochMismatch);
        }
        if pending_epoch.1 != request {
            return Err(CacheError::MissingPending);
        }
        let stale = self
            .values
            .lock()
            .get(&key)
            .is_some_and(|current| current.commit > value.commit);
        if stale {
            pending.remove(&key);
            return Err(CacheError::StaleVersion);
        }
        pending.remove(&key);
        drop(pending);
        let mut values = self.values.lock();
        if values
            .get(&key)
            .is_some_and(|current| current.commit > value.commit)
        {
            logger_for("cache").debug_event("write_commit", &[("result", "stale".to_owned())]);
            return Err(CacheError::StaleVersion);
        }
        values.insert(key, value);
        logger_for("cache").trace_event("write_commit", &[("result", "accepted".to_owned())]);
        Ok(())
    }

    pub fn abort_write(&self, key: &Key<K>, epoch: ConfigurationEpoch) {
        <Self as VersionedCacheBackend<K, V>>::abort_write(self, key, epoch)
    }

    pub fn abort_write_owned(
        &self,
        key: &Key<K>,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) {
        let mut pending = self.pending.lock();
        if pending
            .get(key)
            .is_some_and(|current| current.0 == epoch && current.1 == request)
        {
            pending.remove(key);
        }
    }

    pub fn get_at_least(&self, key: &Key<K>, fence: ReadFence) -> CacheLookup<V> {
        <Self as VersionedCacheBackend<K, V>>::get_at_least(self, key, fence)
    }
}

impl<const K: usize, const V: usize> VersionedCacheBackend<K, V> for VersionedCache<K, V> {
    fn begin_write(&self, key: Key<K>, epoch: ConfigurationEpoch) -> Result<(), CacheError> {
        let mut pending = self.pending.lock();
        if pending.contains_key(&key) {
            return Err(CacheError::Pending);
        }
        pending.insert(
            key,
            (
                epoch,
                ClientRequestId {
                    client: 0,
                    sequence: 0,
                },
            ),
        );
        Ok(())
    }

    fn commit_write(&self, key: Key<K>, value: VersionedValue<V>) -> Result<(), CacheError> {
        let mut pending = self.pending.lock();
        let pending_epoch = pending
            .get(&key)
            .copied()
            .ok_or(CacheError::MissingPending)?;
        if pending_epoch.0 != value.commit.epoch {
            return Err(CacheError::EpochMismatch);
        }
        let stale = self
            .values
            .lock()
            .get(&key)
            .is_some_and(|current| current.commit > value.commit);
        if stale {
            pending.remove(&key);
            return Err(CacheError::StaleVersion);
        }
        pending.remove(&key);
        drop(pending);
        let mut values = self.values.lock();
        values.insert(key, value);
        Ok(())
    }

    fn abort_write(&self, key: &Key<K>, epoch: ConfigurationEpoch) {
        let mut pending = self.pending.lock();
        if pending.get(key).is_some_and(|current| current.0 == epoch) {
            pending.remove(key);
        }
        logger_for("cache").trace_event("write_abort", &[("epoch", epoch.0.to_string())]);
    }

    fn get_at_least(&self, key: &Key<K>, fence: ReadFence) -> CacheLookup<V> {
        if self.pending.lock().contains_key(key) {
            logger_for("cache").trace_event("lookup", &[("result", "pending".to_owned())]);
            return CacheLookup::Pending;
        }
        let result = self
            .values
            .lock()
            .get(key)
            .copied()
            .filter(|value| fence.allows(value.commit))
            .map(CacheLookup::Hit)
            .unwrap_or(CacheLookup::Miss);
        logger_for("cache").trace_event(
            "lookup",
            &[(
                "result",
                match &result {
                    CacheLookup::Hit(_) => "hit",
                    CacheLookup::Pending => "pending",
                    CacheLookup::Miss => "miss",
                }
                .to_owned(),
            )],
        );
        result
    }

    fn install_snapshot(&self, entries: &[(Key<K>, VersionedValue<V>)]) -> Result<(), CacheError> {
        let pending = self.pending.lock();
        if entries.iter().any(|(key, _)| pending.contains_key(key)) {
            return Err(CacheError::Pending);
        }
        let mut values = self.values.lock();
        if entries.iter().any(|(key, value)| {
            values
                .get(key)
                .is_some_and(|current| current.commit > value.commit)
        }) {
            return Err(CacheError::StaleVersion);
        }
        for (key, value) in entries {
            values.insert(*key, *value);
        }
        Ok(())
    }

    fn begin_write_owned(
        &self,
        key: Key<K>,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) -> Result<(), CacheError> {
        VersionedCache::begin_write_owned(self, key, epoch, request)
    }

    fn commit_write_owned(
        &self,
        key: Key<K>,
        value: VersionedValue<V>,
        request: ClientRequestId,
    ) -> Result<(), CacheError> {
        VersionedCache::commit_write_owned(self, key, value, request)
    }

    fn abort_write_owned(&self, key: &Key<K>, epoch: ConfigurationEpoch, request: ClientRequestId) {
        VersionedCache::abort_write_owned(self, key, epoch, request)
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct NoCache<const K: usize, const V: usize>;

impl<const K: usize, const V: usize> CacheBackend<[u8; K], [u8; V]> for NoCache<K, V> {
    fn get(&self, _key: &[u8; K]) -> Option<[u8; V]> {
        logger_for("cache").trace_event(
            "lookup",
            &[
                ("backend", "none".to_owned()),
                ("result", "miss".to_owned()),
            ],
        );
        None
    }

    fn put(&self, _key: [u8; K], _value: [u8; V]) {
        logger_for("cache").trace_event("insert", &[("backend", "none".to_owned())]);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CacheBackendKind {
    #[default]
    CacheTable,
    DashMap,
}

impl CacheBackendKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            CacheBackendKind::CacheTable => "cachetable",
            CacheBackendKind::DashMap => "dashmap",
        }
    }
}

impl fmt::Display for CacheBackendKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Error)]
pub enum CacheBackendParseError {
    #[error("unknown cache backend '{0}'")]
    Unknown(String),
}

impl FromStr for CacheBackendKind {
    type Err = CacheBackendParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "cachetable" | "table" | "default" => Ok(CacheBackendKind::CacheTable),
            "dashmap" => Ok(CacheBackendKind::DashMap),
            other => Err(CacheBackendParseError::Unknown(other.to_string())),
        }
    }
}

pub struct CacheFactory;

pub struct VersionedCacheFactory;

impl VersionedCacheFactory {
    pub fn build<const K: usize, const V: usize, const L: usize, const B: usize>(
        shards: usize,
    ) -> VersionedCacheHandle<K, V> {
        VersionedShardedCache::<K, V, L, B>::new(shards)
    }
}

impl CacheFactory {
    pub fn build<K, V, const L: usize, const B: usize>(
        kind: CacheBackendKind,
        shards: usize,
    ) -> CacheHandle<K, V>
    where
        K: CacheValue + Hash + Eq + Clone + Copy + Send + Sync + 'static,
        V: CacheValue + Clone + Copy + Send + Sync + std::fmt::Debug + 'static,
    {
        match kind {
            CacheBackendKind::CacheTable => ShardedCache::<K, V, L, B>::new(shards),
            CacheBackendKind::DashMap => Arc::new(DashMapCache::<K, V>::default()),
        }
    }
}

pub struct DashMapCache<K, V>
where
    K: CacheValue + Hash + Eq + Clone + Copy + Send + Sync,
    V: CacheValue + Clone + Copy + Send + Sync + std::fmt::Debug,
{
    inner: DashMap<K, V>,
}

impl<K, V> Default for DashMapCache<K, V>
where
    K: CacheValue + Hash + Eq + Clone + Copy + Send + Sync,
    V: CacheValue + Clone + Copy + Send + Sync + std::fmt::Debug,
{
    fn default() -> Self {
        Self {
            inner: DashMap::new(),
        }
    }
}

impl<K, V> CacheBackend<K, V> for DashMapCache<K, V>
where
    K: CacheValue + Hash + Eq + Clone + Copy + Send + Sync,
    V: CacheValue + Clone + Copy + Send + Sync + std::fmt::Debug,
{
    fn get(&self, key: &K) -> Option<V> {
        let value = self.inner.get(key).map(|entry| *entry.value());
        logger_for("cache").trace_event(
            "lookup",
            &[
                ("backend", "dashmap".to_owned()),
                (
                    "result",
                    if value.is_some() { "hit" } else { "miss" }.to_owned(),
                ),
            ],
        );
        value
    }

    fn put(&self, key: K, value: V) {
        self.inner.insert(key, value);
        logger_for("cache").trace_event("insert", &[("backend", "dashmap".to_owned())]);
    }

    fn remove(&self, key: &K) {
        self.inner.remove(key);
        logger_for("cache").trace_event("remove", &[]);
    }
}
