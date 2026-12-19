/* pending.rs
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

use chaapar_core::{ClientRequestId, ConfigurationEpoch};
use parking_lot::Mutex;
use std::collections::{hash_map::Entry, HashMap};
use std::hash::Hash;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct PendingWrite {
    pub epoch: ConfigurationEpoch,
    pub request: ClientRequestId,
    pub started: Instant,
    state: PendingToken,
}

#[derive(Debug, Clone)]
pub struct PendingToken {
    state: Arc<AtomicU8>,
}

pub struct SideEffectPermit {
    state: Arc<AtomicU8>,
}

impl PendingToken {
    fn new() -> Self {
        Self {
            state: Arc::new(AtomicU8::new(0)),
        }
    }

    pub fn side_effect(&self) -> Option<SideEffectPermit> {
        self.state
            .compare_exchange(0, 2, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| SideEffectPermit {
                state: self.state.clone(),
            })
    }

    fn expire(&self) {
        let _ = self
            .state
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Relaxed);
        let _ = self
            .state
            .compare_exchange(2, 3, Ordering::AcqRel, Ordering::Relaxed);
    }

    pub fn is_active(&self) -> bool {
        self.state.load(Ordering::Acquire) == 0
    }
}

impl Drop for SideEffectPermit {
    fn drop(&mut self) {
        let _ = self
            .state
            .compare_exchange(2, 0, Ordering::AcqRel, Ordering::Relaxed);
        let _ = self
            .state
            .compare_exchange(3, 1, Ordering::AcqRel, Ordering::Relaxed);
    }
}

pub struct PendingWrites<K> {
    entries: Mutex<HashMap<K, PendingWrite>>,
}

impl<K> Default for PendingWrites<K> {
    fn default() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
        }
    }
}

impl<K> PendingWrites<K>
where
    K: Eq + Hash + Copy,
{
    pub fn begin(&self, key: K, epoch: ConfigurationEpoch) -> bool {
        self.begin_with_request(
            key,
            epoch,
            ClientRequestId {
                client: 0,
                sequence: 0,
            },
        )
    }

    pub fn begin_with_request(
        &self,
        key: K,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) -> bool {
        self.begin_with_request_token(key, epoch, request).is_some()
    }

    pub fn begin_with_request_token(
        &self,
        key: K,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) -> Option<PendingToken> {
        let token = PendingToken::new();
        let mut entries = self.entries.lock();
        match entries.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(PendingWrite {
                    epoch,
                    request,
                    started: Instant::now(),
                    state: token.clone(),
                });
                Some(token)
            }
            Entry::Occupied(_) => None,
        }
    }

    pub fn commit(&self, key: &K, epoch: ConfigurationEpoch) -> bool {
        let mut entries = self.entries.lock();
        entries
            .get(key)
            .is_some_and(|pending| pending.epoch == epoch)
            && entries.remove(key).is_some()
    }

    pub fn abort(&self, key: &K, epoch: ConfigurationEpoch) -> bool {
        self.commit(key, epoch)
    }

    pub fn owns(&self, key: &K, epoch: ConfigurationEpoch, request: ClientRequestId) -> bool {
        self.entries
            .lock()
            .get(key)
            .is_some_and(|pending| pending.epoch == epoch && pending.request == request)
    }

    pub fn token(
        &self,
        key: &K,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) -> Option<PendingToken> {
        self.entries
            .lock()
            .get(key)
            .filter(|pending| pending.epoch == epoch && pending.request == request)
            .map(|pending| pending.state.clone())
    }

    pub fn abort_request(
        &self,
        key: &K,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) -> bool {
        let mut entries = self.entries.lock();
        if entries
            .get(key)
            .is_some_and(|pending| pending.epoch == epoch && pending.request == request)
        {
            entries.remove(key).is_some()
        } else {
            false
        }
    }

    pub fn expire_entries(&self, now: Instant, timeout: Duration) -> Vec<(K, PendingWrite)> {
        let mut entries = self.entries.lock();
        let expired: Vec<(K, PendingWrite)> = entries
            .iter()
            .filter(|(_, pending)| now.duration_since(pending.started) >= timeout)
            .map(|(key, pending)| (*key, pending.clone()))
            .collect();
        for (_, pending) in &expired {
            pending.state.expire();
        }
        entries.retain(|_, pending| now.duration_since(pending.started) < timeout);
        expired
    }

    pub fn expire(&self, now: Instant, timeout: Duration) -> usize {
        self.expire_entries(now, timeout).len()
    }

    pub fn epoch_change(&self, epoch: ConfigurationEpoch) -> usize {
        self.epoch_change_entries(epoch).len()
    }

    pub fn epoch_change_entries(&self, epoch: ConfigurationEpoch) -> Vec<(K, PendingWrite)> {
        let mut entries = self.entries.lock();
        let removed: Vec<(K, PendingWrite)> = entries
            .iter()
            .filter(|(_, pending)| pending.epoch < epoch)
            .map(|(key, pending)| (*key, pending.clone()))
            .collect();
        for (_, pending) in &removed {
            pending.state.expire();
        }
        entries.retain(|_, pending| pending.epoch >= epoch);
        removed
    }

    pub fn contains(&self, key: &K) -> bool {
        self.entries.lock().contains_key(key)
    }

    pub fn len(&self) -> usize {
        self.entries.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.lock().is_empty()
    }
}

/* pending.rs ends here */
