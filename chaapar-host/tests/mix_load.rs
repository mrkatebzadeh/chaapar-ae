// Offline release-mode workload benchmark; ignored by default.
// Run with: cargo test --offline --release -p chaapar-host --lib --test mix_load -- --ignored --nocapture

use async_trait::async_trait;
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::{
    ClientRequestId, CommittedOperation, ConfigurationEpoch, Key, OperationIdentity,
    ProtocolPosition, RecoverySequence, Value,
};
use chaapar_host::datastore::DatastoreError;
use chaapar_host::manager::DurableManager;
use chaapar_host::{Datastore, InMemoryDatastore};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::sleep_until;

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;
const RUN_FOR: Duration = Duration::from_secs(1);
const RATES: [u64; 3] = [100, 500, 1_000];
const KEY_COUNT: u64 = 1_024;
const SLOW_WRITE_EVERY: u64 = 50;
const SLOW_WRITE_FOR: Duration = Duration::from_millis(20);

struct SlowWriteDatastore {
    inner: InMemoryDatastore<K, V>,
    writes: AtomicU64,
}

#[async_trait]
impl Datastore<K, V> for SlowWriteDatastore {
    async fn get(&self, key: &Key<K>) -> Result<Option<Value<V>>, DatastoreError> {
        self.inner.get(key).await
    }

    async fn put(&self, key: Key<K>, value: Value<V>) -> Result<(), DatastoreError> {
        if self.writes.fetch_add(1, Ordering::Relaxed) % SLOW_WRITE_EVERY == 0 {
            tokio::time::sleep(SLOW_WRITE_FOR).await;
        }
        self.inner.put(key, value).await
    }
}

#[derive(Clone, Copy)]
enum Mix {
    ReadOnly,
    Read90Write10,
    WriteHeavy,
}

impl Mix {
    fn name(self) -> &'static str {
        match self {
            Self::ReadOnly => "read-only",
            Self::Read90Write10 => "90/10 GET/PUT",
            Self::WriteHeavy => "write-heavy(20/80 GET/PUT)",
        }
    }

    fn is_put(self, sequence: u64) -> bool {
        match self {
            Self::ReadOnly => false,
            Self::Read90Write10 => sequence % 10 == 9,
            Self::WriteHeavy => sequence % 10 >= 2,
        }
    }
}

#[derive(Clone, Copy)]
enum Operation {
    Get,
    Put,
}

struct Sample {
    operation: Operation,
    actual_to_response: Duration,
    offered_to_completion: Duration,
}

fn key(sequence: u64) -> Key<K> {
    let mut key = [0; K];
    let bytes = sequence.to_le_bytes();
    let len = K.min(bytes.len());
    key[..len].copy_from_slice(&bytes[..len]);
    key
}

fn value(sequence: u64) -> Value<V> {
    let mut value = [0; V];
    let bytes = sequence.to_le_bytes();
    let len = V.min(bytes.len());
    value[..len].copy_from_slice(&bytes[..len]);
    value
}

fn put_operation(sequence: u64, key: Key<K>, value: Value<V>) -> CommittedOperation<K, V> {
    CommittedOperation {
        identity: OperationIdentity::new(
            ConfigurationEpoch(1),
            0,
            ClientRequestId {
                client: 1,
                sequence,
            },
            RecoverySequence::new(1, sequence),
        ),
        protocol_position: ProtocolPosition::Raft {
            term: 1,
            index: sequence,
        },
        key,
        value,
    }
}

fn p99(samples: impl Iterator<Item = Duration>) -> Option<Duration> {
    let mut samples: Vec<_> = samples.collect();
    if samples.is_empty() {
        return None;
    }
    samples.sort_unstable();
    Some(samples[((samples.len() - 1) * 99) / 100])
}

async fn run_case(mix: Mix, offered_rate: u64) {
    let inner = InMemoryDatastore::<K, V>::new();
    for i in 0..KEY_COUNT {
        inner.put(key(i), value(i)).await.unwrap();
    }
    let datastore = Arc::new(SlowWriteDatastore {
        inner,
        writes: AtomicU64::new(0),
    });
    let dir = tempfile::tempdir().unwrap();
    let manager = DurableManager::open(dir.path().join("host-recovery.log"), datastore).unwrap();
    let samples = Arc::new(Mutex::new(Vec::new()));
    let (put_tx, mut put_rx) = mpsc::unbounded_channel::<(Instant, u64, Key<K>, Value<V>)>();

    let writer_manager = Arc::clone(&manager);
    let writer_samples = Arc::clone(&samples);
    let writer: JoinHandle<()> = tokio::spawn(async move {
        while let Some((offered_at, write_sequence, key, value)) = put_rx.recv().await {
            let actual_start = Instant::now();
            writer_manager
                .apply_batch(vec![put_operation(write_sequence, key, value)])
                .await
                .expect("durable apply failed");
            let completed_at = Instant::now();
            writer_samples.lock().unwrap().push(Sample {
                operation: Operation::Put,
                actual_to_response: completed_at.duration_since(actual_start),
                offered_to_completion: completed_at.duration_since(offered_at),
            });
        }
    });

    let start = Instant::now();
    let period = Duration::from_secs_f64(1.0 / offered_rate as f64);
    let mut sequence = 0u64;
    let mut put_sequence = 0u64;
    let mut get_tasks: Vec<JoinHandle<()>> = Vec::new();

    loop {
        let due = start + period.mul_f64(sequence as f64);
        if due >= start + RUN_FOR {
            break;
        }
        sleep_until(tokio::time::Instant::from_std(due)).await;
        let current_key = key(sequence % KEY_COUNT);
        if mix.is_put(sequence) {
            put_sequence += 1;
            put_tx
                .send((due, put_sequence, current_key, value(sequence)))
                .unwrap();
        } else {
            let manager = Arc::clone(&manager);
            let samples = Arc::clone(&samples);
            get_tasks.push(tokio::spawn(async move {
                let actual_start = Instant::now();
                assert!(
                    manager
                        .get(&current_key)
                        .await
                        .expect("durable get failed")
                        .is_some(),
                    "seeded read missed"
                );
                let completed_at = Instant::now();
                samples.lock().unwrap().push(Sample {
                    operation: Operation::Get,
                    actual_to_response: completed_at.duration_since(actual_start),
                    offered_to_completion: completed_at.duration_since(due),
                });
            }));
        }
        sequence += 1;
    }

    let offered = sequence;
    drop(put_tx);
    for task in get_tasks {
        task.await.unwrap();
    }
    writer.await.unwrap();
    let elapsed = start.elapsed();
    let samples = samples.lock().unwrap();
    let completed_gets = samples
        .iter()
        .filter(|sample| matches!(sample.operation, Operation::Get))
        .count();
    let completed_puts = samples.len() - completed_gets;
    let get_actual_p99 = p99(samples
        .iter()
        .filter(|sample| matches!(sample.operation, Operation::Get))
        .map(|sample| sample.actual_to_response));
    let put_actual_p99 = p99(samples
        .iter()
        .filter(|sample| matches!(sample.operation, Operation::Put))
        .map(|sample| sample.actual_to_response));
    let get_offered_completion_p99 = p99(samples
        .iter()
        .filter(|sample| matches!(sample.operation, Operation::Get))
        .map(|sample| sample.offered_to_completion));
    let put_offered_completion_p99 = p99(samples
        .iter()
        .filter(|sample| matches!(sample.operation, Operation::Put))
        .map(|sample| sample.offered_to_completion));

    println!(
        "mix={} offered={} req/s offered_ops={} completed={} wall_s={:.3} completed/s={:.1} GET={:.1}/s GET_actual_to_response_p99_us={} GET_offered_to_completion_p99_us={} PUT={:.1}/s PUT_actual_to_response_p99_us={} PUT_offered_to_completion_p99_us={}",
        mix.name(),
        offered_rate,
        offered,
        samples.len(),
        elapsed.as_secs_f64(),
        samples.len() as f64 / elapsed.as_secs_f64(),
        completed_gets as f64 / elapsed.as_secs_f64(),
        get_actual_p99.map_or_else(|| "n/a".to_owned(), |p| p.as_micros().to_string()),
        get_offered_completion_p99
            .map_or_else(|| "n/a".to_owned(), |p| p.as_micros().to_string()),
        completed_puts as f64 / elapsed.as_secs_f64(),
        put_actual_p99.map_or_else(|| "n/a".to_owned(), |p| p.as_micros().to_string()),
        put_offered_completion_p99
            .map_or_else(|| "n/a".to_owned(), |p| p.as_micros().to_string()),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "offline release workload benchmark"]
async fn controlled_release_workloads() {
    for mix in [Mix::ReadOnly, Mix::Read90Write10, Mix::WriteHeavy] {
        for rate in RATES {
            run_case(mix, rate).await;
        }
    }
}
