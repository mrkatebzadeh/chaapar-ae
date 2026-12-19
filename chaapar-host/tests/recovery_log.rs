/* recovery_log.rs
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

use async_trait::async_trait;
use chaapar_core::{
    ClientRequestId, CommittedOperation, ConfigurationEpoch, OperationIdentity, ProtocolPosition,
    RecoverySequence,
};
use chaapar_host::manager::DurableManager;
use chaapar_host::recovery_log::RecoveryLog;
use chaapar_host::{Datastore, DatastoreError, InMemoryDatastore};
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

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

#[tokio::test]
#[ignore = "release-mode latency benchmark; run with --release --ignored --nocapture"]
async fn durable_manager_get_apply_latency_by_history_size() {
    const HISTORY_SIZES: [u64; 4] = [16, 64, 256, 512];
    const SAMPLES: u64 = 100;
    const GET_WARMUPS: u64 = 5;

    fn percentile(samples: &mut [u128], percentile: usize) -> u128 {
        samples.sort_unstable();
        let rank = (samples.len() * percentile).div_ceil(100).max(1);
        samples[rank - 1]
    }

    println!("initial_history,get_p50_ns,get_p99_ns,apply_p50_ns,apply_p99_ns");
    for history_size in HISTORY_SIZES {
        let dir = tempfile::tempdir().unwrap();
        let datastore = Arc::new(InMemoryDatastore::<8, 47>::new());
        let manager =
            DurableManager::open(dir.path().join("host-recovery.log"), datastore).unwrap();
        manager
            .apply_batch((1..=history_size).map(operation).collect())
            .await
            .unwrap();

        let get_key = operation(history_size).key;
        for _ in 0..GET_WARMUPS {
            assert_eq!(
                manager.get(&get_key).await.unwrap(),
                Some(operation(history_size).value)
            );
        }
        let mut get_samples = Vec::with_capacity(SAMPLES as usize);
        for _ in 0..SAMPLES {
            let started = Instant::now();
            let result = manager.get(&get_key).await;
            get_samples.push(started.elapsed().as_nanos());
            assert_eq!(result.unwrap(), Some(operation(history_size).value));
        }

        let mut apply_samples = Vec::with_capacity(SAMPLES as usize);
        for index in history_size + 1..=history_size + SAMPLES {
            let started = Instant::now();
            let result = manager.apply_batch(vec![operation(index)]).await;
            apply_samples.push(started.elapsed().as_nanos());
            result.unwrap();
        }

        println!(
            "{history_size},{},{},{},{}",
            percentile(&mut get_samples, 50),
            percentile(&mut get_samples, 99),
            percentile(&mut apply_samples, 50),
            percentile(&mut apply_samples, 99),
        );
    }
}

#[tokio::test]
async fn replay_discards_torn_tail_and_preserves_complete_records() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("host-recovery.log");
    let mut log = RecoveryLog::<8, 47>::open(&path).unwrap();
    log.append(&operation(1)).unwrap();
    let complete_len = std::fs::metadata(&path).unwrap().len();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(&[0x01, 0x02, 0x03])
        .unwrap();
    let replayed = RecoveryLog::<8, 47>::open(&path).unwrap().replay().unwrap();
    assert_eq!(replayed.operations.len(), 1);
    assert_eq!(std::fs::metadata(&path).unwrap().len(), complete_len);
}

#[tokio::test]
async fn checksum_failure_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("host-recovery.log");
    let mut log = RecoveryLog::<8, 47>::open(&path).unwrap();
    log.append(&operation(1)).unwrap();
    let mut bytes = std::fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 0xff;
    std::fs::write(&path, bytes).unwrap();
    assert!(RecoveryLog::<8, 47>::open(&path).unwrap().replay().is_err());
}

#[tokio::test]
async fn duplicate_commit_id_is_applied_once() {
    let dir = tempfile::tempdir().unwrap();
    let datastore = Arc::new(InMemoryDatastore::<8, 47>::new());
    let manager =
        DurableManager::open(dir.path().join("host-recovery.log"), datastore.clone()).unwrap();
    let op = operation(1);
    manager.apply_batch(vec![op.clone(), op]).await.unwrap();
    assert_eq!(manager.datastore_put_count(), 1);
    assert_eq!(
        datastore.get(&1u64.to_le_bytes()).await.unwrap(),
        Some([1; 47])
    );
}

#[tokio::test]
async fn duplicate_commit_id_with_different_payload_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let datastore = Arc::new(InMemoryDatastore::<8, 47>::new());
    let manager = DurableManager::open(dir.path().join("host-recovery.log"), datastore).unwrap();
    let mut conflicting = operation(1);
    conflicting.value[0] = 9;

    manager.apply_batch(vec![operation(1)]).await.unwrap();
    let error = manager.apply_batch(vec![conflicting]).await.unwrap_err();
    assert!(error.to_string().contains("conflicting commit id"));
}

#[tokio::test]
async fn out_of_order_batch_is_applied_in_commit_order() {
    let dir = tempfile::tempdir().unwrap();
    let datastore = Arc::new(InMemoryDatastore::<8, 47>::new());
    let manager =
        DurableManager::open(dir.path().join("host-recovery.log"), datastore.clone()).unwrap();

    manager
        .apply_batch(vec![operation(3), operation(1), operation(2)])
        .await
        .unwrap();
    assert_eq!(manager.datastore_put_count(), 3);
    assert_eq!(
        datastore.get(&3u64.to_le_bytes()).await.unwrap(),
        Some([3; 47])
    );
}

#[tokio::test]
async fn progress_is_independent_per_epoch_and_shard() {
    let dir = tempfile::tempdir().unwrap();
    let datastore = Arc::new(InMemoryDatastore::<8, 47>::new());
    let manager = DurableManager::open(dir.path().join("host-recovery.log"), datastore).unwrap();
    let mut shard_one = operation(1);
    shard_one.identity = OperationIdentity::new(
        ConfigurationEpoch(1),
        1,
        shard_one.identity.request,
        RecoverySequence::new(1, 1),
    );
    let mut epoch_two = operation(1);
    epoch_two.identity = OperationIdentity::new(
        ConfigurationEpoch(2),
        0,
        epoch_two.identity.request,
        RecoverySequence::new(1, 1),
    );

    let progress = manager
        .apply_batch(vec![shard_one, epoch_two])
        .await
        .unwrap();
    assert_eq!(progress.len(), 2);
    assert!(progress.iter().any(|entry| {
        entry.epoch == ConfigurationEpoch(1) && entry.shard == 1 && entry.contiguous_index == 1
    }));
    assert!(progress.iter().any(|entry| {
        entry.epoch == ConfigurationEpoch(2) && entry.shard == 0 && entry.contiguous_index == 1
    }));
}

#[tokio::test]
async fn restart_replays_durable_progress_without_reapplying() {
    let dir = tempfile::tempdir().unwrap();
    let datastore = Arc::new(InMemoryDatastore::<8, 47>::new());
    let path = dir.path().join("host-recovery.log");
    let op = operation(1);
    let manager = DurableManager::open(&path, datastore.clone()).unwrap();
    manager.apply_batch(vec![op.clone()]).await.unwrap();
    drop(manager);

    let restarted = DurableManager::open(&path, datastore.clone()).unwrap();
    restarted.apply_batch(vec![op]).await.unwrap();
    assert_eq!(restarted.datastore_put_count(), 0);
    assert_eq!(
        datastore.get(&1u64.to_le_bytes()).await.unwrap(),
        Some([1; 47])
    );
}

struct FailOnce {
    inner: InMemoryDatastore<8, 47>,
    fail: AtomicBool,
}

#[async_trait]
impl Datastore<8, 47> for FailOnce {
    async fn get(&self, key: &[u8; 8]) -> Result<Option<[u8; 47]>, DatastoreError> {
        self.inner.get(key).await
    }

    async fn put(&self, key: [u8; 8], value: [u8; 47]) -> Result<(), DatastoreError> {
        if self.fail.swap(false, Ordering::AcqRel) {
            return Err(DatastoreError::Remote("temporary failure".into()));
        }
        self.inner.put(key, value).await
    }
}

#[tokio::test]
async fn failed_apply_is_retryable_and_log_reads_hide_host_lag() {
    let dir = tempfile::tempdir().unwrap();
    let datastore = Arc::new(FailOnce {
        inner: InMemoryDatastore::new(),
        fail: AtomicBool::new(true),
    });
    let manager =
        DurableManager::open(dir.path().join("host-recovery.log"), datastore.clone()).unwrap();
    let op = operation(1);

    assert!(manager.apply_batch(vec![op.clone()]).await.is_err());
    assert_eq!(manager.get(&op.key).await.unwrap(), Some(op.value));
    manager.apply_batch(Vec::new()).await.unwrap();
    assert_eq!(manager.datastore_put_count(), 1);
    assert_eq!(datastore.get(&op.key).await.unwrap(), Some(op.value));
}
