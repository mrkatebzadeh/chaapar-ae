/* host_materialization.rs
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
    ClientRequestId, CommittedOperation, ConfigurationEpoch, MaterializationProgress,
    OperationIdentity, ProtocolPosition, RecoverySequence,
};
use chaapar_smartnic::log_manager::{HostApplyError, LogManager, WriteSink};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use tokio::time::Duration;

struct FailUntil {
    failures: AtomicUsize,
    allowed: AtomicBool,
}

#[async_trait]
impl WriteSink<8, 47> for FailUntil {
    async fn apply_batch(
        &self,
        operations: &[CommittedOperation<8, 47>],
    ) -> Result<Vec<MaterializationProgress>, HostApplyError> {
        if !self.allowed.load(Ordering::Acquire) {
            self.failures.fetch_add(1, Ordering::Relaxed);
            return Err(HostApplyError("host unavailable".into()));
        }
        Ok(operations
            .iter()
            .map(|operation| MaterializationProgress {
                epoch: operation.identity.epoch,
                shard: operation.identity.shard,
                contiguous_index: operation.identity.recovery.sequence,
            })
            .collect())
    }

    async fn put(&self, _key: [u8; 8], _value: [u8; 47]) {}
}

#[tokio::test]
async fn failed_host_batch_remains_retained_and_backpressures() {
    let sink = Arc::new(FailUntil {
        failures: AtomicUsize::new(0),
        allowed: AtomicBool::new(false),
    });
    let manager = LogManager::new(1, 8, 1, Duration::from_millis(1), sink.clone(), None);
    manager.submit_put([1; 8], [2; 47]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(manager.materialized_index(0), 0);
    assert_eq!(manager.retained_len(0), 1);
    assert_eq!(
        manager.last_error(0).unwrap().to_string(),
        "host apply failed: host unavailable"
    );
    sink.allowed.store(true, Ordering::Release);
    manager.flush().await;
    assert_eq!(manager.materialized_index(0), 1);
}

#[tokio::test]
async fn nonzero_epoch_materializes_once_and_flushes() {
    let sink = Arc::new(FailUntil {
        failures: AtomicUsize::new(0),
        allowed: AtomicBool::new(true),
    });
    let manager = LogManager::new(1, 8, 1, Duration::from_millis(1), sink.clone(), None);
    manager
        .retain_committed(CommittedOperation {
            identity: OperationIdentity::new(
                ConfigurationEpoch(2),
                0,
                ClientRequestId {
                    client: 1,
                    sequence: 1,
                },
                RecoverySequence::new(1, 1),
            ),
            protocol_position: ProtocolPosition::Raft { term: 2, index: 1 },
            key: [11; 8],
            value: [12; 47],
        })
        .await
        .unwrap();

    manager.flush().await;

    assert_eq!(manager.retained_len(0), 0);
    assert_eq!(sink.failures.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn retention_is_visible_before_host_materialization() {
    let sink = Arc::new(FailUntil {
        failures: AtomicUsize::new(0),
        allowed: AtomicBool::new(false),
    });
    let manager = LogManager::new(1, 8, 8, Duration::from_secs(1), sink, None);

    manager.submit_put([3; 8], [4; 47]).await.unwrap();

    assert_eq!(manager.retained_len(0), 1);
    assert_eq!(manager.materialized_index(0), 0);
}

#[tokio::test]
async fn high_watermark_rejects_until_materialization_reaches_low_watermark() {
    let sink = Arc::new(FailUntil {
        failures: AtomicUsize::new(0),
        allowed: AtomicBool::new(false),
    });
    let manager = LogManager::new_with_watermarks(
        1,
        8,
        1,
        Duration::from_millis(1),
        3,
        1,
        sink.clone(),
        None,
    );

    for index in 0..3u8 {
        manager.submit_put([index; 8], [index; 47]).await.unwrap();
    }
    assert!(manager.submit_put([9; 8], [9; 47]).await.is_err());

    sink.allowed.store(true, Ordering::Release);
    manager.flush().await;
    manager.submit_put([9; 8], [9; 47]).await.unwrap();
}

struct InvalidProgress {
    attempts: AtomicUsize,
    valid: AtomicBool,
}

#[async_trait]
impl WriteSink<8, 47> for InvalidProgress {
    async fn apply_batch(
        &self,
        operations: &[CommittedOperation<8, 47>],
    ) -> Result<Vec<MaterializationProgress>, HostApplyError> {
        if !self.valid.load(Ordering::Acquire) {
            self.attempts.fetch_add(1, Ordering::Relaxed);
            return Ok(vec![MaterializationProgress::new(
                operations[0].identity.epoch,
                operations[0].identity.shard,
                operations[0].identity.recovery.sequence + 1,
            )]);
        }
        Ok(vec![MaterializationProgress::new(
            operations[0].identity.epoch,
            operations[0].identity.shard,
            operations[0].identity.recovery.sequence,
        )])
    }

    async fn put(&self, _key: [u8; 8], _value: [u8; 47]) {}
}

#[tokio::test]
async fn invalid_host_progress_does_not_drop_retained_records() {
    let sink = Arc::new(InvalidProgress {
        attempts: AtomicUsize::new(0),
        valid: AtomicBool::new(false),
    });
    let manager = LogManager::new(1, 8, 1, Duration::from_millis(1), sink.clone(), None);
    manager.submit_put([5; 8], [6; 47]).await.unwrap();

    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(manager.materialized_index(0), 0);
    assert_eq!(manager.retained_len(0), 1);
    sink.valid.store(true, Ordering::Release);
    manager.flush().await;
    assert_eq!(manager.materialized_index(0), 1);
}

struct PartialProgress {
    attempts: AtomicUsize,
}

struct RecordingSink {
    indexes: Mutex<Vec<u64>>,
}

#[async_trait]
impl WriteSink<8, 47> for RecordingSink {
    async fn apply_batch(
        &self,
        operations: &[CommittedOperation<8, 47>],
    ) -> Result<Vec<MaterializationProgress>, HostApplyError> {
        self.indexes.lock().unwrap().extend(
            operations
                .iter()
                .map(|operation| operation.identity.recovery.sequence),
        );
        Ok(operations
            .iter()
            .map(|operation| {
                MaterializationProgress::new(
                    operation.identity.epoch,
                    operation.identity.shard,
                    operation.identity.recovery.sequence,
                )
            })
            .collect())
    }
}

#[tokio::test]
async fn nonzero_progress_is_queryable_by_epoch() {
    let sink = Arc::new(FailUntil {
        failures: AtomicUsize::new(0),
        allowed: AtomicBool::new(true),
    });
    let manager = LogManager::new(1, 8, 1, Duration::from_millis(1), sink, None);
    manager
        .retain_committed(CommittedOperation {
            identity: OperationIdentity::new(
                ConfigurationEpoch(3),
                0,
                ClientRequestId {
                    client: 2,
                    sequence: 4,
                },
                RecoverySequence::new(1, 4),
            ),
            protocol_position: ProtocolPosition::Raft { term: 3, index: 4 },
            key: [13; 8],
            value: [14; 47],
        })
        .await
        .unwrap();
    manager.flush().await;

    assert_eq!(manager.materialized_index_at(ConfigurationEpoch(3), 0), 4);
}

#[tokio::test]
async fn nonzero_retention_does_not_advance_normal_epoch_zero_indexes() {
    let sink = Arc::new(RecordingSink {
        indexes: Mutex::new(Vec::new()),
    });
    let manager = LogManager::new(1, 8, 1, Duration::from_millis(1), sink.clone(), None);
    manager
        .retain_committed(CommittedOperation {
            identity: OperationIdentity::new(
                ConfigurationEpoch(4),
                0,
                ClientRequestId {
                    client: 3,
                    sequence: 99,
                },
                RecoverySequence::new(1, 99),
            ),
            protocol_position: ProtocolPosition::Raft { term: 4, index: 99 },
            key: [15; 8],
            value: [16; 47],
        })
        .await
        .unwrap();
    manager.submit_put([17; 8], [18; 47]).await.unwrap();
    manager.flush().await;

    assert_eq!(sink.indexes.lock().unwrap().as_slice(), &[99, 1]);
}

#[async_trait]
impl WriteSink<8, 47> for PartialProgress {
    async fn apply_batch(
        &self,
        operations: &[CommittedOperation<8, 47>],
    ) -> Result<Vec<MaterializationProgress>, HostApplyError> {
        let last = if self.attempts.fetch_add(1, Ordering::Relaxed) == 0 {
            &operations[0]
        } else {
            operations.last().unwrap()
        };
        Ok(vec![MaterializationProgress::new(
            last.identity.epoch,
            last.identity.shard,
            last.identity.recovery.sequence,
        )])
    }

    async fn put(&self, _key: [u8; 8], _value: [u8; 47]) {}
}

#[tokio::test]
async fn retry_scans_retained_suffix_after_partial_progress() {
    let sink = Arc::new(PartialProgress {
        attempts: AtomicUsize::new(0),
    });
    let manager = LogManager::new(1, 8, 2, Duration::from_millis(1), sink.clone(), None);
    manager.submit_put([7; 8], [8; 47]).await.unwrap();
    manager.submit_put([9; 8], [10; 47]).await.unwrap();

    manager.flush().await;

    assert_eq!(manager.materialized_index(0), 2);
    assert!(sink.attempts.load(Ordering::Relaxed) >= 2);
}
