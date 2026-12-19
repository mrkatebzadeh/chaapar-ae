/* log_manager.rs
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

use crate::committed_log::{CommittedLog, LogError};
use crate::fault_manager::FaultManager;
use chaapar_core::logging::logger_for;
use chaapar_core::types::Op;
use chaapar_core::{
    shard_for_key, ClientRequestId, CommittedOperation, ConfigurationEpoch, Key, LocalFault,
    MaterializationProgress, OperationIdentity, PersistenceOutcome, ProtocolPosition, ReadFence,
    RecoverySequence, Value, VersionedValue,
};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{self, Duration, Instant};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogRecord<const K: usize, const V: usize> {
    pub index: u64,
    pub term: u64,
    pub op: Op,
    pub key: Key<K>,
    pub value: Option<Value<V>>,
}

#[derive(Debug)]
pub struct PerShardLog<const K: usize, const V: usize> {
    buf: Vec<Option<LogRecord<K, V>>>,
    cap: usize,
    start_idx: u64,
    head: usize,
    len: usize,
    committed: u64,
}

impl<const K: usize, const V: usize> PerShardLog<K, V> {
    pub fn with_capacity(capacity: usize, start_idx: u64) -> Self {
        Self {
            buf: vec![None; capacity],
            cap: capacity,
            start_idx,
            head: 0,
            len: 0,
            committed: start_idx,
        }
    }

    #[inline]
    fn phys(&self, index: u64) -> Option<usize> {
        if index < self.start_idx {
            return None;
        }
        let offset = (index - self.start_idx) as usize;
        if offset >= self.cap {
            return None;
        }
        Some((self.head + self.cap + (offset + self.cap - self.len) % self.cap) % self.cap)
    }

    pub fn append(&mut self, term: u64, op: Op, key: Key<K>, value: Option<Value<V>>) -> u64 {
        let index = self.start_idx + self.len as u64;
        let rec = LogRecord {
            index,
            term,
            op,
            key,
            value,
        };
        self.buf[self.head] = Some(rec);
        self.head = (self.head + 1) % self.cap;
        if self.len < self.cap {
            self.len += 1;
        } else {
            self.start_idx += 1;
        }
        index
    }

    pub fn get(&self, index: u64) -> Option<&LogRecord<K, V>> {
        let pos = self.phys(index)?;
        self.buf[pos].as_ref()
    }

    pub fn mark_committed(&mut self, idx: u64) {
        if idx > self.committed {
            self.committed = idx;
        }
    }

    pub fn committed(&self) -> u64 {
        self.committed
    }

    pub fn truncate_until(&mut self, upto: u64) {
        if upto <= self.start_idx {
            return;
        }
        let remove = (upto - self.start_idx) as usize;
        let remove = remove.min(self.len);
        if remove == 0 {
            return;
        }
        self.start_idx += remove as u64;
        self.len -= remove;
    }

    pub fn latest_committed_put_value(&self, key: &Key<K>) -> Option<Value<V>> {
        let committed = self.committed;
        let mut best_idx = 0u64;
        let mut best: Option<Value<V>> = None;
        for rec in self.buf.iter().filter_map(|r| r.as_ref()) {
            if rec.index > committed {
                continue;
            }
            if rec.op != Op::Put {
                continue;
            }
            if &rec.key != key {
                continue;
            }
            if rec.index >= best_idx {
                if let Some(v) = rec.value {
                    best_idx = rec.index;
                    best = Some(v);
                }
            }
        }
        best
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use tokio::sync::RwLock;
    use tokio::time::Instant;

    const K: usize = 2;
    const V: usize = 2;

    #[test]
    fn append_wrap_and_truncate() {
        let mut log = PerShardLog::<K, V>::with_capacity(4, 1);
        let i1 = log.append(1, Op::Put, *b"a1", Some(*b"11"));
        let i2 = log.append(1, Op::Put, *b"b2", Some(*b"22"));
        let i3 = log.append(1, Op::Put, *b"c3", Some(*b"33"));
        let i4 = log.append(1, Op::Put, *b"d4", Some(*b"44"));
        assert_eq!((i1, i2, i3, i4), (1, 2, 3, 4));
        assert_eq!(log.get(2).unwrap().key, *b"b2");

        let i5 = log.append(2, Op::Put, *b"e5", Some(*b"55"));
        assert_eq!(i5, 5);
        assert!(log.get(1).is_none());
        assert!(log.get(2).is_some());

        log.mark_committed(3);
        assert_eq!(log.committed(), 3);
        log.truncate_until(3);
        assert!(log.get(2).is_none());
        assert!(log.get(3).is_some());
    }

    #[tokio::test]
    async fn async_writeback_batches_to_sink() {
        #[derive(Clone)]
        struct MemSink(Arc<RwLock<HashMap<Key<K>, Value<V>>>>);
        #[async_trait::async_trait]
        impl WriteSink<K, V> for MemSink {
            async fn put(&self, key: Key<K>, value: Value<V>) {
                let mut g = self.0.write().await;
                g.insert(key, value);
            }
        }

        let sink = MemSink(Arc::new(RwLock::new(HashMap::new())));
        let lm = LogManager::<K, V>::new(
            2,
            128,
            8,
            Duration::from_millis(5),
            Arc::new(sink.clone()),
            None,
        );
        for i in 0..25u16 {
            let key = i.to_le_bytes();
            let value = i.to_le_bytes();
            lm.submit_put(key, value).await.unwrap();
        }

        let start = Instant::now();
        loop {
            let g = sink.0.read().await;
            if g.len() >= 25 {
                break;
            }
            drop(g);
            if start.elapsed() > Duration::from_secs(2) {
                panic!("timeout waiting for writeback");
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn full_batch_flushes_without_waiting_for_timeout() {
        #[derive(Clone)]
        struct CountingSink(Arc<std::sync::atomic::AtomicUsize>);
        #[async_trait::async_trait]
        impl WriteSink<K, V> for CountingSink {
            async fn put(&self, _key: Key<K>, _value: Value<V>) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }

        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let lm = LogManager::<K, V>::new(
            1,
            16,
            2,
            Duration::from_millis(500),
            Arc::new(CountingSink(count.clone())),
            None,
        );
        lm.submit_put(*b"a1", *b"11").await.unwrap();
        lm.submit_put(*b"b2", *b"22").await.unwrap();

        tokio::time::timeout(Duration::from_millis(200), async {
            while count.load(std::sync::atomic::Ordering::SeqCst) < 2 {
                time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("full batch waited for the timeout");
    }

    #[tokio::test]
    async fn partial_batch_flushes_after_timeout() {
        #[derive(Clone)]
        struct CountingSink(Arc<std::sync::atomic::AtomicUsize>);
        #[async_trait::async_trait]
        impl WriteSink<K, V> for CountingSink {
            async fn put(&self, _key: Key<K>, _value: Value<V>) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }

        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let lm = LogManager::<K, V>::new(
            1,
            16,
            2,
            Duration::from_millis(100),
            Arc::new(CountingSink(count.clone())),
            None,
        );
        lm.submit_put(*b"a1", *b"11").await.unwrap();
        assert!(lm.oldest_unmaterialized_age(0).is_some());
        time::sleep(Duration::from_millis(25)).await;
        assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 0);
        tokio::time::timeout(Duration::from_millis(300), async {
            while count.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("partial batch did not flush after timeout");
        lm.flush().await;
        assert_eq!(lm.oldest_unmaterialized_age(0), None);
    }

    #[tokio::test]
    async fn async_writeback_calls_apply_hook() {
        #[derive(Clone)]
        struct MemSink(Arc<RwLock<HashMap<Key<K>, Value<V>>>>);
        #[async_trait::async_trait]
        impl WriteSink<K, V> for MemSink {
            async fn put(&self, key: Key<K>, value: Value<V>) {
                let mut g = self.0.write().await;
                g.insert(key, value);
            }
        }

        #[derive(Clone)]
        struct MemApply(Arc<RwLock<HashMap<Key<K>, Value<V>>>>);
        #[async_trait::async_trait]
        impl ApplyHook<K, V> for MemApply {
            async fn apply_put(&self, key: Key<K>, value: Value<V>) {
                let mut g = self.0.write().await;
                g.insert(key, value);
            }
        }

        let sink = MemSink(Arc::new(RwLock::new(HashMap::new())));
        let apply = MemApply(Arc::new(RwLock::new(HashMap::new())));
        let lm = LogManager::<K, V>::new(
            2,
            128,
            4,
            Duration::from_millis(5),
            Arc::new(sink.clone()),
            Some(Arc::new(apply.clone())),
        );
        for i in 0..12u16 {
            let key = i.to_le_bytes();
            let value = i.to_le_bytes();
            lm.submit_put(key, value).await.unwrap();
        }

        let start = Instant::now();
        loop {
            let gs = sink.0.read().await;
            let ga = apply.0.read().await;
            if gs.len() >= 12 && ga.len() >= 12 {
                break;
            }
            drop(gs);
            drop(ga);
            if start.elapsed() > Duration::from_secs(2) {
                panic!("timeout waiting for sink/apply");
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn replica_progress_wakes_truncation() {
        #[derive(Clone)]
        struct MemSink(Arc<std::sync::atomic::AtomicUsize>);

        #[async_trait::async_trait]
        impl WriteSink<K, V> for MemSink {
            async fn put(&self, _key: Key<K>, _value: Value<V>) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }

        let applied = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let lm = LogManager::<K, V>::new(
            1,
            8,
            1,
            Duration::from_millis(5),
            Arc::new(MemSink(applied.clone())),
            None,
        );
        lm.set_active_replicas([2]);
        lm.retain_committed(CommittedOperation {
            identity: OperationIdentity::new(
                ConfigurationEpoch::ZERO,
                0,
                ClientRequestId {
                    client: 1,
                    sequence: 1,
                },
                RecoverySequence::new(0, 1),
            ),
            protocol_position: ProtocolPosition::Raft { term: 0, index: 1 },
            key: [1; K],
            value: [2; V],
        })
        .await
        .unwrap();

        tokio::time::timeout(Duration::from_secs(1), async {
            while applied.load(std::sync::atomic::Ordering::Relaxed) == 0 {
                time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();

        lm.mark_replica_materialized(
            2,
            MaterializationProgress {
                epoch: ConfigurationEpoch::ZERO,
                shard: 0,
                contiguous_index: 1,
            },
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            while lm.retained_len(0) != 0 {
                time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    }
}

#[async_trait::async_trait]
pub trait WriteSink<const K: usize, const V: usize>: Send + Sync {
    async fn put(&self, _key: Key<K>, _value: Value<V>) {}

    async fn put_batch(&self, items: Vec<(Key<K>, Value<V>)>) {
        for (k, v) in items {
            self.put(k, v).await;
        }
    }

    async fn apply_batch(
        &self,
        operations: &[CommittedOperation<K, V>],
    ) -> Result<Vec<MaterializationProgress>, HostApplyError> {
        self.put_batch(
            operations
                .iter()
                .map(|operation| (operation.key, operation.value))
                .collect(),
        )
        .await;
        Ok(progress_for(operations))
    }
}

#[derive(Clone, Debug, thiserror::Error)]
#[error("host apply failed: {0}")]
pub struct HostApplyError(pub String);

#[async_trait::async_trait]
impl<const K: usize, const V: usize> WriteSink<K, V> for chaapar_host::DatastoreClient<K, V> {
    async fn put(&self, key: Key<K>, value: Value<V>) {
        let _ = <chaapar_host::DatastoreClient<K, V> as chaapar_host::Datastore<K, V>>::put(
            self, key, value,
        )
        .await;
    }

    async fn put_batch(&self, items: Vec<(Key<K>, Value<V>)>) {
        let _ = chaapar_host::DatastoreClient::<K, V>::put_batch(self, items).await;
    }

    async fn apply_batch(
        &self,
        operations: &[CommittedOperation<K, V>],
    ) -> Result<Vec<MaterializationProgress>, HostApplyError> {
        chaapar_host::DatastoreClient::<K, V>::apply_batch(self, operations.to_vec())
            .await
            .map_err(|error| HostApplyError(error.to_string()))?;
        Ok(progress_for(operations))
    }
}

#[async_trait::async_trait]
impl<const K: usize, const V: usize> WriteSink<K, V>
    for chaapar_host::unix_backend::UnixDatastoreClient<K, V>
{
    async fn put(&self, key: Key<K>, value: Value<V>) {
        let _ =
            chaapar_host::unix_backend::UnixDatastoreClient::<K, V>::put(self, key, value).await;
    }

    async fn apply_batch(
        &self,
        operations: &[CommittedOperation<K, V>],
    ) -> Result<Vec<MaterializationProgress>, HostApplyError> {
        chaapar_host::unix_backend::UnixDatastoreClient::<K, V>::put_batch(
            self,
            operations
                .iter()
                .map(|operation| (operation.key, operation.value))
                .collect(),
        )
        .await
        .map_err(|error| HostApplyError(error.to_string()))?;
        Ok(progress_for(operations))
    }
}

#[async_trait::async_trait]
pub trait ApplyHook<const K: usize, const V: usize>: Send + Sync {
    async fn apply_put(&self, key: Key<K>, value: Value<V>);
}

pub struct LogManager<const K: usize, const V: usize> {
    shards: usize,
    retained: Vec<Arc<Mutex<CommittedLog<K, V>>>>,
    txs: Vec<mpsc::Sender<()>>,
    _apply: Option<Arc<dyn ApplyHook<K, V>>>,
    next_indices: Vec<Arc<Mutex<u64>>>,
    watermarks: Vec<Arc<Mutex<bool>>>,
    errors: Vec<Arc<Mutex<Option<HostApplyError>>>>,
    pending_since: Vec<Arc<Mutex<VecDeque<(ConfigurationEpoch, u32, u64, Instant)>>>>,
    fault_manager: Arc<Mutex<Option<Arc<FaultManager>>>>,
    high_watermark: usize,
    low_watermark: usize,
}

impl<const K: usize, const V: usize> LogManager<K, V> {
    pub fn new(
        num_shards: usize,
        log_capacity: usize,
        batch_size: usize,
        batch_timeout: Duration,
        sink: Arc<dyn WriteSink<K, V>>,
        apply: Option<Arc<dyn ApplyHook<K, V>>>,
    ) -> Arc<Self> {
        Self::new_with_watermarks(
            num_shards,
            log_capacity,
            batch_size,
            batch_timeout,
            log_capacity,
            log_capacity / 2,
            sink,
            apply,
        )
    }

    pub fn new_with_watermarks(
        num_shards: usize,
        log_capacity: usize,
        batch_size: usize,
        batch_timeout: Duration,
        high_watermark: usize,
        low_watermark: usize,
        sink: Arc<dyn WriteSink<K, V>>,
        apply: Option<Arc<dyn ApplyHook<K, V>>>,
    ) -> Arc<Self> {
        assert!(num_shards > 0, "log manager needs at least one shard");
        assert!(batch_size > 0, "writeback batch size must be non-zero");
        assert!(high_watermark > 0 && high_watermark <= log_capacity);
        assert!(low_watermark < high_watermark);
        let retained: Vec<Arc<Mutex<CommittedLog<K, V>>>> = (0..num_shards)
            .map(|_| Arc::new(Mutex::new(CommittedLog::new(log_capacity))))
            .collect();
        let next_indices: Vec<Arc<Mutex<u64>>> =
            (0..num_shards).map(|_| Arc::new(Mutex::new(1))).collect();
        let mut txs = Vec::with_capacity(num_shards);
        let watermarks = (0..num_shards)
            .map(|_| Arc::new(Mutex::new(false)))
            .collect::<Vec<_>>();
        let errors = (0..num_shards)
            .map(|_| Arc::new(Mutex::new(None)))
            .collect::<Vec<_>>();
        let pending_since = (0..num_shards)
            .map(|_| Arc::new(Mutex::new(VecDeque::new())))
            .collect::<Vec<_>>();
        let fault_manager: Arc<Mutex<Option<Arc<FaultManager>>>> = Arc::new(Mutex::new(None));
        for shard in 0..num_shards {
            let retained_log = retained[shard].clone();
            let watermark = watermarks[shard].clone();
            let error_state = errors[shard].clone();
            let pending_timestamps = pending_since[shard].clone();
            let (tx, mut rx) = mpsc::channel::<()>(log_capacity);
            txs.push(tx);
            let sink = sink.clone();
            let apply = apply.clone();
            let fault_manager = fault_manager.clone();
            tokio::spawn(async move {
                'worker: loop {
                    retained_log.lock().truncate();
                    if retained_log.lock().unmaterialized().next().is_none() {
                        if rx.recv().await.is_none() {
                            break;
                        }
                        continue;
                    }
                    let deadline = pending_timestamps
                        .lock()
                        .front()
                        .map(|(_, _, _, since)| *since + batch_timeout)
                        .unwrap_or_else(|| Instant::now() + batch_timeout);
                    loop {
                        let pending = retained_log
                            .lock()
                            .unmaterialized()
                            .take(batch_size)
                            .count();
                        if pending >= batch_size {
                            break;
                        }
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            break;
                        }
                        match time::timeout(remaining, rx.recv()).await {
                            Ok(Some(())) => {}
                            Ok(None) => break 'worker,
                            Err(_) => break,
                        }
                    }
                    loop {
                        retained_log.lock().truncate();
                        let progress = {
                            let log = retained_log.lock();
                            log.unmaterialized()
                                .take(batch_size)
                                .cloned()
                                .collect::<Vec<_>>()
                        };
                        if progress.is_empty() {
                            break;
                        }
                        match sink.apply_batch(&progress).await {
                            Ok(markers) => match verified_progress(&progress, &markers) {
                                Ok(covered) => {
                                    *error_state.lock() = None;
                                    {
                                        let mut timestamps = pending_timestamps.lock();
                                        timestamps.retain(|(epoch, shard, sequence, _)| {
                                            !markers.iter().any(|marker| {
                                                marker.epoch == *epoch
                                                    && marker.shard == *shard
                                                    && marker.contiguous_index >= *sequence
                                            })
                                        });
                                    }
                                    let below_low = {
                                        let mut log = retained_log.lock();
                                        for marker in markers {
                                            log.mark_materialized(marker);
                                        }
                                        let _ = log.truncate();
                                        log.len() < low_watermark
                                    };
                                    if below_low {
                                        *watermark.lock() = false;
                                    }
                                    if let Some(h) = &apply {
                                        for (operation, covered) in progress.iter().zip(covered) {
                                            if covered {
                                                h.apply_put(operation.key, operation.value).await;
                                            }
                                        }
                                    }
                                    break;
                                }
                                Err(error) => {
                                    *error_state.lock() = Some(error);
                                    if let Some(manager) = fault_manager.lock().clone() {
                                        manager.report_local_fault(LocalFault::Persistence(
                                            PersistenceOutcome::Indeterminate,
                                        ));
                                    }
                                    time::sleep(Duration::from_millis(10)).await;
                                }
                            },
                            Err(error) => {
                                *error_state.lock() = Some(error);
                                if let Some(manager) = fault_manager.lock().clone() {
                                    manager.report_local_fault(LocalFault::Persistence(
                                        PersistenceOutcome::Indeterminate,
                                    ));
                                }
                                time::sleep(Duration::from_millis(10)).await;
                            }
                        }
                    }
                }
            });
        }
        Arc::new(Self {
            shards: num_shards,
            retained,
            txs,
            _apply: apply,
            next_indices,
            watermarks,
            errors,
            pending_since,
            fault_manager,
            high_watermark,
            low_watermark,
        })
    }

    pub fn set_fault_manager(&self, fault_manager: Arc<FaultManager>) {
        *self.fault_manager.lock() = Some(fault_manager);
    }

    pub fn shard_count(&self) -> usize {
        self.shards
    }

    pub fn set_active_replicas(&self, replicas: impl IntoIterator<Item = u64>) {
        let replicas: Vec<_> = replicas.into_iter().collect();
        for retained in &self.retained {
            retained
                .lock()
                .set_active_replicas(replicas.iter().copied());
        }
        self.wake_workers();
    }

    pub fn set_local_replica(&self, replica: u64) {
        for retained in &self.retained {
            retained.lock().set_local_replica(replica);
        }
        self.wake_workers();
    }

    pub fn mark_replica_materialized(&self, replica: u64, progress: MaterializationProgress) {
        let shard = progress.shard as usize;
        if let Some(retained) = self.retained.get(shard) {
            retained.lock().mark_replica_materialized(replica, progress);
        }
        self.wake_workers();
    }

    pub fn replica_materialized_covers(
        &self,
        replica: u64,
        targets: &[MaterializationProgress],
    ) -> bool {
        targets.iter().all(|target| {
            self.retained
                .get(target.shard as usize)
                .is_some_and(|log| log.lock().replica_materialized_covers(replica, &[*target]))
        })
    }

    pub fn release_replica(&self, replica: u64) {
        for retained in &self.retained {
            retained.lock().release_replica(replica);
        }
        self.wake_workers();
    }

    fn wake_workers(&self) {
        for tx in &self.txs {
            let _ = tx.try_send(());
        }
    }

    pub fn get_at_least(&self, key: &Key<K>, fence: ReadFence) -> Option<VersionedValue<V>> {
        let shard = self.shard_for(key);
        self.retained[shard].lock().get_at_least(key, fence)
    }

    #[inline]
    fn shard_for(&self, key: &Key<K>) -> usize {
        shard_for_key(key, self.shards) as usize
    }

    pub async fn submit_put(&self, key: Key<K>, value: Value<V>) -> Result<(), ()> {
        let shard = self.shard_for(&key);
        {
            let mut next = self.next_indices[shard].lock();
            let index = *next;
            let operation = CommittedOperation {
                identity: OperationIdentity::new(
                    ConfigurationEpoch::ZERO,
                    shard as u32,
                    ClientRequestId {
                        client: 0,
                        sequence: index,
                    },
                    RecoverySequence::new(0, index),
                ),
                protocol_position: ProtocolPosition::Raft { term: 0, index },
                key,
                value,
            };
            self.append(shard, operation.clone()).map_err(|_| ())?;
            *next = index.saturating_add(1);
        }
        self.txs[shard].send(()).await.map_err(|_| ())
    }

    pub async fn retain_committed(
        &self,
        operation: CommittedOperation<K, V>,
    ) -> Result<(), LogError> {
        let shard = operation.identity.shard as usize;
        if shard >= self.shards {
            return Err(LogError::Gap(operation.commit_id()));
        }
        self.append(shard, operation.clone())?;
        {
            let mut next = self.next_indices[shard].lock();
            if operation.identity.epoch == ConfigurationEpoch::ZERO {
                *next = (*next).max(operation.identity.recovery.sequence.saturating_add(1));
            }
        }
        self.txs[shard].send(()).await.map_err(|_| LogError::Full)
    }

    fn append(&self, shard: usize, operation: CommittedOperation<K, V>) -> Result<(), LogError> {
        let mut log = self.retained[shard].lock();
        let mut blocked = self.watermarks[shard].lock();
        if *blocked {
            if log.len() >= self.low_watermark {
                return Err(LogError::Full);
            }
            *blocked = false;
        }
        if log.len() >= self.high_watermark {
            *blocked = true;
            return Err(LogError::Full);
        }
        let len = log.len();
        let id = operation.identity;
        log.append(operation)?;
        if log.len() > len && id.recovery.sequence > log.materialized_index(id.epoch, id.shard) {
            self.pending_since[shard].lock().push_back((
                id.epoch,
                id.shard,
                id.recovery.sequence,
                Instant::now(),
            ));
        }
        Ok(())
    }

    pub fn committed_put_for_key(&self, key: &Key<K>) -> Option<Value<V>> {
        let shard = self.shard_for(key);
        logger_for("log_manager").trace_event("lookup", &[("shard", shard.to_string())]);
        self.retained[shard]
            .lock()
            .latest_for_key(key)
            .map(|value| value.value)
    }

    pub fn retained_len(&self, shard: usize) -> usize {
        self.retained[shard].lock().len()
    }

    pub fn materialized_index(&self, shard: usize) -> u64 {
        self.materialized_index_at(ConfigurationEpoch::ZERO, shard)
    }

    pub fn materialized_index_at(&self, epoch: ConfigurationEpoch, shard: usize) -> u64 {
        self.retained[shard]
            .lock()
            .materialized_index(epoch, shard as u32)
    }

    pub fn last_error(&self, shard: usize) -> Option<HostApplyError> {
        self.errors[shard].lock().clone()
    }

    pub fn oldest_unmaterialized_age(&self, shard: usize) -> Option<Duration> {
        self.pending_since[shard]
            .lock()
            .front()
            .map(|(_, _, _, since)| since.elapsed())
    }

    pub async fn flush(&self) {
        let pending_before = self
            .retained
            .iter()
            .map(|log| log.lock().len())
            .sum::<usize>();
        while self.retained.iter().any(|log| !log.lock().is_empty()) {
            time::sleep(Duration::from_millis(1)).await;
        }
        logger_for("log_manager").debug_event(
            "flush",
            &[
                ("pending_before", pending_before.to_string()),
                ("pending_after", "0".to_owned()),
            ],
        );
    }
}

fn verified_progress<const K: usize, const V: usize>(
    operations: &[CommittedOperation<K, V>],
    markers: &[MaterializationProgress],
) -> Result<Vec<bool>, HostApplyError> {
    for marker in markers {
        let stream = operations.iter().filter(|operation| {
            operation.identity.epoch == marker.epoch && operation.identity.shard == marker.shard
        });
        let stream: Vec<_> = stream.collect();
        let Some(first) = stream.first() else {
            return Err(HostApplyError("host returned unrelated progress".into()));
        };
        let max_index = stream.last().unwrap().identity.recovery.sequence;
        if marker.contiguous_index < first.identity.recovery.sequence
            || marker.contiguous_index > max_index
        {
            return Err(HostApplyError("host returned invalid progress".into()));
        }
        for index in first.identity.recovery.sequence..=marker.contiguous_index {
            if !stream
                .iter()
                .any(|operation| operation.identity.recovery.sequence == index)
            {
                return Err(HostApplyError(
                    "host returned non-contiguous progress".into(),
                ));
            }
        }
    }
    if markers.is_empty() {
        return Err(HostApplyError(
            "host omitted materialization progress".into(),
        ));
    }
    Ok(operations
        .iter()
        .map(|operation| {
            markers.iter().any(|marker| {
                marker.epoch == operation.identity.epoch
                    && marker.shard == operation.identity.shard
                    && marker.contiguous_index >= operation.identity.recovery.sequence
            })
        })
        .collect())
}

fn progress_for<const K: usize, const V: usize>(
    operations: &[CommittedOperation<K, V>],
) -> Vec<MaterializationProgress> {
    let mut progress: std::collections::BTreeMap<(ConfigurationEpoch, u32), u64> =
        std::collections::BTreeMap::new();
    for operation in operations {
        progress
            .entry((operation.identity.epoch, operation.identity.shard))
            .and_modify(|head| *head = (*head).max(operation.identity.recovery.sequence))
            .or_insert(operation.identity.recovery.sequence);
    }
    progress
        .into_iter()
        .map(
            |((epoch, shard), contiguous_index)| MaterializationProgress {
                epoch,
                shard,
                contiguous_index,
            },
        )
        .collect()
}

/* log_manager.rs ends here */
