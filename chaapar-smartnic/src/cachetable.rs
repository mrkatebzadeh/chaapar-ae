/* cachetable.rs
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

use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::simd::{cmp::SimdPartialEq, u8x16};
use thiserror::Error;
use wyhash2::WyHash;

use chaapar_core::{ClientRequestId, ConfigurationEpoch, Key, ReadFence, VersionedValue};

const WAYS: usize = 16;

pub trait CacheValue {
    fn zeroed() -> Self;
}

impl CacheValue for u64 {
    fn zeroed() -> Self {
        0
    }
}

impl<const N: usize> CacheValue for [u8; N] {
    fn zeroed() -> Self {
        [0u8; N]
    }
}

impl<const V: usize> CacheValue for chaapar_core::VersionedValue<V> {
    fn zeroed() -> Self {
        Self::new(
            chaapar_core::CommitId::new(chaapar_core::ConfigurationEpoch::ZERO, 0, 0),
            [0; V],
        )
    }
}

#[derive(Clone, Debug)]
struct LogItem<K, V> {
    key: K,
    value: V,
    generation: u64,
}

impl<K: CacheValue, V: CacheValue> Default for LogItem<K, V> {
    fn default() -> Self {
        Self {
            key: K::zeroed(),
            value: V::zeroed(),
            generation: 0,
        }
    }
}

#[derive(Debug, Clone, Copy)]
#[repr(C)]
struct Set {
    fingers: u8x16,
    valid_mask: u16,
    _padding: u16,
    next: usize,
    pointers: [u32; WAYS],
}

impl Default for Set {
    fn default() -> Self {
        Self {
            fingers: u8x16::splat(0),
            valid_mask: 0,
            _padding: 0,
            next: 0,
            pointers: [0; WAYS],
        }
    }
}

const LANE_MASKS: [u8x16; WAYS] = {
    let mut masks = [u8x16::splat(0); WAYS];
    let mut i = 0;
    while i < WAYS {
        let mut arr = [0u8; WAYS];
        arr[i] = 0xFF;
        masks[i] = u8x16::from_array(arr);
        i += 1;
    }
    masks
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub struct ObjectHeader {
    pub total_len: u32,
    pub key_len: u16,
    pub value_len: u32,
    pub commit: chaapar_core::CommitId,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjectRef {
    pub offset: u32,
    pub generation: u64,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ObjectArenaError {
    #[error("object is too large for the arena")]
    ObjectTooLarge,
}

#[derive(Debug)]
struct ArenaObject {
    header: ObjectHeader,
    key: Vec<u8>,
    value: Vec<u8>,
}

#[derive(Debug)]
pub struct ObjectArena {
    capacity: u32,
    used: u32,
    next_offset: u32,
    generation: u64,
    objects: VecDeque<(ObjectRef, ArenaObject)>,
}

impl ObjectArena {
    pub fn new(capacity: u32) -> Self {
        assert!(capacity > 0, "object arena capacity must be non-zero");
        Self {
            capacity,
            used: 0,
            next_offset: 0,
            generation: 0,
            objects: VecDeque::new(),
        }
    }

    pub fn append(
        &mut self,
        key: &[u8],
        value: &[u8],
        commit: chaapar_core::CommitId,
    ) -> Result<ObjectRef, ObjectArenaError> {
        let total_len = (std::mem::size_of::<ObjectHeader>() + key.len() + value.len()) as u64;
        if total_len > self.capacity as u64 || key.len() > u16::MAX as usize {
            return Err(ObjectArenaError::ObjectTooLarge);
        }
        let total_len = total_len as u32;
        while self.used + total_len > self.capacity {
            if let Some((_, old)) = self.objects.pop_front() {
                self.used = self.used.saturating_sub(old.header.total_len);
            }
        }
        let reference = ObjectRef {
            offset: self.next_offset,
            generation: self.generation,
        };
        self.next_offset = (self.next_offset + total_len) % self.capacity;
        self.generation = self.generation.saturating_add(1);
        self.used += total_len;
        self.objects.push_back((
            reference,
            ArenaObject {
                header: ObjectHeader {
                    total_len,
                    key_len: key.len() as u16,
                    value_len: value.len() as u32,
                    commit,
                    generation: reference.generation,
                },
                key: key.to_vec(),
                value: value.to_vec(),
            },
        ));
        Ok(reference)
    }

    pub fn get(&self, reference: ObjectRef) -> Option<(&[u8], &[u8], chaapar_core::CommitId)> {
        self.objects
            .iter()
            .find(|(current, _)| *current == reference)
            .map(|(_, object)| {
                (
                    object.key.as_slice(),
                    object.value.as_slice(),
                    object.header.commit,
                )
            })
    }
}

impl Set {
    #[inline]
    fn next_slot(&mut self) -> usize {
        if self.valid_mask != u16::MAX {
            let inv_mask = !self.valid_mask;
            let slot = inv_mask.trailing_zeros() as usize;
            if slot < WAYS {
                return slot;
            }
        }

        let slot = self.next;
        self.next = (self.next + 1) % WAYS;
        slot
    }

    #[inline]
    fn set_finger(&mut self, slot: usize, value: u8) {
        let value_vec = u8x16::splat(value);
        let mask = LANE_MASKS[slot];
        self.fingers = (self.fingers & !mask) | (value_vec & mask);
    }

    #[inline]
    fn candidates(&self, finger: u8) -> u16 {
        let simd_finger = u8x16::splat(finger);
        let cmp_mask = self.fingers.simd_eq(simd_finger).to_bitmask();
        (cmp_mask as u16) & self.valid_mask
    }

    #[cfg(test)]
    #[inline]
    fn probe(&self, finger: u8) -> Option<usize> {
        let candidates = self.candidates(finger);
        (candidates != 0).then(|| candidates.trailing_zeros() as usize)
    }
}

struct InnerCache<K, V, const L: usize, const B: usize> {
    sets: [Set; B],
    log: Vec<LogItem<K, V>>,
    set_mask: usize,
    log_mask: usize,
    log_head: usize,
    generation: u64,
}

impl<K, V, const L: usize, const B: usize> InnerCache<K, V, L, B>
where
    K: CacheValue + Hash + Eq + PartialEq + Clone,
    V: CacheValue + Clone,
{
    fn new() -> Self {
        assert!(B.is_power_of_two(), "set count must be a power of two");
        assert!(L.is_power_of_two(), "log size must be a power of two");

        Self {
            sets: [Set::default(); B],
            log: vec![LogItem::default(); L],
            set_mask: B - 1,
            log_mask: L - 1,
            log_head: 0,
            generation: 0,
        }
    }

    #[inline]
    fn hash_key(&self, key: &K) -> (usize, u8) {
        let mut hasher = WyHash::with_seed(0);
        key.hash(&mut hasher);
        let h = hasher.finish();
        let set = (h as usize) & self.set_mask;
        let finger = (h & 0xFF) as u8;
        (set, finger)
    }

    #[cfg(test)]
    #[inline]
    fn probe(&self, key: &K) -> (usize, u8, Option<usize>) {
        let (set, finger) = self.hash_key(key);
        (set, finger, self.sets[set].probe(finger))
    }

    fn find_slot(&self, key: &K, set: usize, finger: u8) -> Option<usize> {
        let mut candidates = self.sets[set].candidates(finger);
        while candidates != 0 {
            let slot = candidates.trailing_zeros() as usize;
            let offset = self.sets[set].pointers[slot] as usize;
            if self.log[offset].key == *key {
                return Some(slot);
            }
            candidates &= candidates - 1;
        }
        None
    }

    #[inline]
    fn invalid(&mut self, key: &K) {
        let (set, finger) = self.hash_key(key);
        if let Some(slot) = self.find_slot(key, set, finger) {
            self.sets[set].valid_mask &= !(1 << slot);
        }
    }

    fn invalid_offset(&mut self, offset: usize) {
        for set in &mut self.sets {
            let mut candidates = set.valid_mask;
            while candidates != 0 {
                let slot = candidates.trailing_zeros() as usize;
                if set.pointers[slot] as usize == offset {
                    set.valid_mask &= !(1 << slot);
                }
                candidates &= candidates - 1;
            }
        }
    }

    fn insert(&mut self, key: K, value: V) {
        let (set, finger) = self.hash_key(&key);
        let slot = self.find_slot(&key, set, finger);
        let log_pos = self.log_head;
        self.invalid_offset(log_pos);
        let slot = slot.unwrap_or_else(|| self.sets[set].next_slot());
        self.sets[set].set_finger(slot, finger);
        self.sets[set].valid_mask |= 1 << slot;
        self.sets[set].pointers[slot] = log_pos as u32;
        let generation = self.generation.saturating_add(1);
        self.log[log_pos] = LogItem {
            key,
            value,
            generation,
        };
        self.log_head = (log_pos + 1) & self.log_mask;
        self.generation = generation;
    }

    fn get(&self, key: &K) -> Option<V> {
        let (set, finger) = self.hash_key(key);
        let slot = self.find_slot(key, set, finger)?;
        if (self.sets[set].valid_mask & (1 << slot)) == 0 {
            return None;
        }
        let log_pos = self.sets[set].pointers[slot] as usize;
        Some(self.log[log_pos].value.clone())
    }

    fn object_generation(&self, key: &K) -> Option<u64> {
        let (set, finger) = self.hash_key(key);
        let slot = self.find_slot(key, set, finger)?;
        if (self.sets[set].valid_mask & (1 << slot)) == 0 {
            return None;
        }
        let log_pos = self.sets[set].pointers[slot] as usize;
        Some(self.log[log_pos].generation)
    }
}

pub struct CacheTable<K, V, const L: usize, const B: usize>
where
    K: CacheValue + Hash + Eq + PartialEq + Clone,
    V: CacheValue + Clone,
{
    inner: InnerCache<K, V, L, B>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum VersionedCacheTableError {
    Pending,
    MissingPending,
    EpochMismatch,
    StaleVersion,
}

#[derive(Clone, Copy)]
struct PendingMetadata {
    epoch: ConfigurationEpoch,
    request: ClientRequestId,
    generation: Option<u64>,
}

pub struct VersionedCacheTable<const K: usize, const V: usize, const L: usize, const B: usize> {
    values: CacheTable<Key<K>, VersionedValue<V>, L, B>,
    pending: HashMap<Key<K>, PendingMetadata>,
}

impl<const K: usize, const V: usize, const L: usize, const B: usize>
    VersionedCacheTable<K, V, L, B>
{
    pub fn new() -> Self {
        Self {
            values: CacheTable::new(),
            pending: HashMap::new(),
        }
    }

    pub fn begin(
        &mut self,
        key: Key<K>,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) -> Result<(), VersionedCacheTableError> {
        self.invalidate_stale_metadata();
        if self.pending.contains_key(&key) {
            return Err(VersionedCacheTableError::Pending);
        }
        self.pending.insert(
            key,
            PendingMetadata {
                epoch,
                request,
                generation: self.values.object_generation(&key),
            },
        );
        Ok(())
    }

    pub fn commit(
        &mut self,
        key: Key<K>,
        value: VersionedValue<V>,
        request: ClientRequestId,
    ) -> Result<(), VersionedCacheTableError> {
        self.invalidate_stale_metadata();
        let pending = *self
            .pending
            .get(&key)
            .ok_or(VersionedCacheTableError::MissingPending)?;
        if pending.request != request {
            return Err(VersionedCacheTableError::MissingPending);
        }
        if pending.epoch != value.commit.epoch {
            return Err(VersionedCacheTableError::EpochMismatch);
        }
        if self
            .values
            .get(&key)
            .is_some_and(|current| current.commit > value.commit)
        {
            self.pending.remove(&key);
            return Err(VersionedCacheTableError::StaleVersion);
        }
        self.pending.remove(&key);
        self.values.put(key, value);
        Ok(())
    }

    pub fn abort(&mut self, key: &Key<K>, epoch: ConfigurationEpoch, request: ClientRequestId) {
        self.invalidate_stale_metadata();
        if self
            .pending
            .get(key)
            .is_some_and(|pending| pending.epoch == epoch && pending.request == request)
        {
            self.pending.remove(key);
        }
    }

    pub fn get(&self, key: &Key<K>, fence: ReadFence) -> crate::cache::CacheLookup<V> {
        if self
            .pending
            .get(key)
            .is_some_and(|pending| pending.generation == self.values.object_generation(key))
        {
            return crate::cache::CacheLookup::Pending;
        }
        self.values
            .get(key)
            .filter(|value| fence.allows(value.commit))
            .map(crate::cache::CacheLookup::Hit)
            .unwrap_or(crate::cache::CacheLookup::Miss)
    }

    pub fn validate_snapshot(
        &mut self,
        entries: &[(Key<K>, VersionedValue<V>)],
    ) -> Result<(), VersionedCacheTableError> {
        self.invalidate_stale_metadata();
        if entries
            .iter()
            .any(|(key, _)| self.pending.contains_key(key))
        {
            return Err(VersionedCacheTableError::Pending);
        }
        if entries.iter().any(|(key, value)| {
            self.values
                .get(key)
                .is_some_and(|current| current.commit > value.commit)
        }) {
            return Err(VersionedCacheTableError::StaleVersion);
        }
        Ok(())
    }

    pub fn install_snapshot_unchecked(&mut self, entries: &[(Key<K>, VersionedValue<V>)]) {
        for (key, value) in entries {
            self.values.put(*key, *value);
        }
    }

    pub fn generation(&self) -> u64 {
        self.values.generation()
    }

    fn invalidate_stale_metadata(&mut self) {
        self.pending
            .retain(|key, pending| pending.generation == self.values.object_generation(key));
    }
}

impl<K, V, const L: usize, const B: usize> CacheTable<K, V, L, B>
where
    K: CacheValue + Hash + Eq + PartialEq + Clone,
    V: CacheValue + Clone,
{
    pub fn new() -> Self {
        Self {
            inner: InnerCache::new(),
        }
    }

    pub fn get(&self, key: &K) -> Option<V> {
        self.inner.get(key)
    }

    pub fn put(&mut self, key: K, value: V) {
        self.inner.insert(key, value);
    }

    pub fn invalid(&mut self, key: &K) {
        self.inner.invalid(key);
    }

    pub fn generation(&self) -> u64 {
        self.inner.generation
    }

    pub fn object_generation(&self, key: &K) -> Option<u64> {
        self.inner.object_generation(key)
    }
}

impl<K, V, const L: usize, const B: usize> Default for CacheTable<K, V, L, B>
where
    K: CacheValue + Hash + Eq + PartialEq + Clone,
    V: CacheValue + Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_match_and_update() {
        let mut cache = CacheTable::<u64, u64, 4, 32>::new();
        cache.put(10, 1);
        cache.put(20, 2);

        assert_eq!(cache.get(&10).unwrap(), 1);
        assert_eq!(cache.get(&20).unwrap(), 2);

        cache.put(10, 11);
        assert_eq!(cache.get(&10).unwrap(), 11);
    }

    #[test]
    fn eviction_fifo_within_set() {
        let mut cache = CacheTable::<u64, u64, 64, 1>::new();
        for i in 0..(WAYS as u64 + 8) {
            cache.put(i, i + 1);
        }
        assert_eq!(cache.get(&(WAYS as u64 + 7)), Some(WAYS as u64 + 8));
    }

    #[test]
    fn fingerprint_collision_checks_full_key() {
        let mut cache = InnerCache::<[u8; 8], chaapar_core::VersionedValue<47>, 64, 1>::new();
        let mut first = None;
        let mut second = None;
        for n in 0u64..10_000 {
            let key = n.to_le_bytes();
            let (_, finger, _) = cache.probe(&key);
            if let Some((previous, previous_finger)) = first {
                if previous_finger == finger && previous != key {
                    second = Some(key);
                    break;
                }
            } else {
                first = Some((key, finger));
            }
        }
        let (a, _) = first.expect("collision candidate");
        let b = second.expect("collision candidate");
        cache.insert(
            a,
            chaapar_core::VersionedValue::new(
                chaapar_core::CommitId::new(chaapar_core::ConfigurationEpoch(1), 0, 1),
                [1; 47],
            ),
        );
        cache.insert(
            b,
            chaapar_core::VersionedValue::new(
                chaapar_core::CommitId::new(chaapar_core::ConfigurationEpoch(1), 0, 2),
                [2; 47],
            ),
        );
        assert_eq!(cache.get(&a).unwrap().value, [1; 47]);
        assert_eq!(cache.get(&b).unwrap().value, [2; 47]);
    }

    #[test]
    fn object_arena_supports_variable_values_and_rejects_oversize() {
        let mut arena = ObjectArena::new(128);
        let commit = chaapar_core::CommitId::new(chaapar_core::ConfigurationEpoch(1), 0, 1);
        let reference = arena.append(b"key", b"short", commit).unwrap();
        assert_eq!(arena.get(reference).unwrap().0, b"key");
        assert_eq!(arena.get(reference).unwrap().1, b"short");
        assert_eq!(
            arena.append(&[0; 64], &[0; 64], commit),
            Err(ObjectArenaError::ObjectTooLarge)
        );
    }
}

/* cachetable.rs ends here */
