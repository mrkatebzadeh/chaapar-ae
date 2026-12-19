/* ycsb.rs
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

use chaapar_client::{Workload, WorkloadKind};
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::{ConfigurationEpoch, Key, NodeId, Transport, Value};
use chaapar_smartnic::controller::ConsistencyControllerDyn;
use chaapar_smartnic::{
    Craq, CraqConfig, FaultManager, Hermes, MultiPaxos, MultiPaxosConfig, Raft, ShardedCache,
    TcpTransport, VersionedCacheFactory, Zab, ZabConfig,
};
use criterion::{criterion_group, criterion_main, BatchSize, Criterion, Throughput};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use tokio::runtime::Runtime;

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;
const B: usize = 256;
const L: usize = B * 16;

fn fault_manager(node_id: NodeId) -> Arc<FaultManager> {
    Arc::new(FaultManager::new(node_id, ConfigurationEpoch::ZERO))
}

async fn make_tcp_cluster(ids: &[NodeId]) -> HashMap<NodeId, Arc<TcpTransport<K, V>>> {
    let mut transports = HashMap::new();
    let mut addrs = HashMap::new();
    for &id in ids {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let (transport, bound) = TcpTransport::<K, V>::bind(id, addr)
            .await
            .expect("bind tcp transport");
        transports.insert(id, transport);
        addrs.insert(id, bound);
    }
    for (&id, transport) in transports.iter() {
        for (&peer_id, &peer_addr) in addrs.iter() {
            if peer_id != id {
                transport.add_peer(peer_id, peer_addr).await;
            }
        }
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    transports
}

struct BenchEnv {
    rt: Runtime,
    ctrl: Arc<ConsistencyControllerDyn<K, V, L, B>>,
    transport: Arc<dyn Transport<K, V> + Send + Sync>,
    peers: Arc<Vec<NodeId>>,
}

static HERMES_ENV: LazyLock<BenchEnv> = LazyLock::new(|| {
    let rt = Runtime::new().expect("tokio runtime");
    let ids = vec![1u64, 2u64, 3u64];
    let transports = rt.block_on(make_tcp_cluster(&ids));
    let t1 = transports.get(&1).unwrap().clone();
    let t2 = transports.get(&2).unwrap().clone();
    let t3 = transports.get(&3).unwrap().clone();

    let cache1 = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);
    let cache2 = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);
    let cache3 = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);

    let h1 = Hermes::<K, V, L, B>::new(1, cache1.clone());
    let h2 = Hermes::<K, V, L, B>::new(2, cache2.clone());
    let h3 = Hermes::<K, V, L, B>::new(3, cache3.clone());

    rt.block_on(async {
        tokio::spawn(chaapar_smartnic::run_replication_loop::<K, V, L, B>(
            h2.clone(),
            t2.clone(),
            fault_manager(2),
        ));
        tokio::spawn(chaapar_smartnic::run_replication_loop::<K, V, L, B>(
            h3.clone(),
            t3.clone(),
            fault_manager(3),
        ));
    });

    let ctrl = Arc::new(ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        h1.clone(),
        h1,
        VersionedCacheFactory::build::<K, V, L, B>(4),
        None,
    ));
    ctrl.overlay.set_out_edges(1, vec![2, 3]);

    BenchEnv {
        rt,
        ctrl,
        transport: t1,
        peers: Arc::new(vec![2, 3]),
    }
});

static CRAQ_ENV: LazyLock<BenchEnv> = LazyLock::new(|| {
    let rt = Runtime::new().expect("tokio runtime");
    let ids = vec![1u64, 2u64, 3u64];
    let transports = rt.block_on(make_tcp_cluster(&ids));
    let t1 = transports.get(&1).unwrap().clone();
    let t2 = transports.get(&2).unwrap().clone();
    let t3 = transports.get(&3).unwrap().clone();

    let cache1 = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);
    let cache2 = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);
    let cache3 = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);

    let c1 = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 1,
            head_id: 1,
            tail_id: 3,
            predecessor_id: None,
            successor_id: Some(2),
        },
        t1.clone(),
        cache1.clone(),
    );
    let c2 = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 2,
            head_id: 1,
            tail_id: 3,
            predecessor_id: Some(1),
            successor_id: Some(3),
        },
        t2.clone(),
        cache2.clone(),
    );
    let c3 = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 3,
            head_id: 1,
            tail_id: 3,
            predecessor_id: Some(2),
            successor_id: None,
        },
        t3.clone(),
        cache3.clone(),
    );

    rt.block_on(async {
        tokio::spawn(chaapar_smartnic::run_replication_loop::<K, V, L, B>(
            c1.clone(),
            t1.clone(),
            fault_manager(1),
        ));
        tokio::spawn(chaapar_smartnic::run_replication_loop::<K, V, L, B>(
            c2.clone(),
            t2.clone(),
            fault_manager(2),
        ));
        tokio::spawn(chaapar_smartnic::run_replication_loop::<K, V, L, B>(
            c3.clone(),
            t3.clone(),
            fault_manager(3),
        ));
    });

    let cache = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);
    let ctrl = Arc::new(ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        c1.clone(),
        c1,
        VersionedCacheFactory::build::<K, V, L, B>(4),
        None,
    ));

    BenchEnv {
        rt,
        ctrl,
        transport: t1,
        peers: Arc::new(vec![2, 3]),
    }
});

static RAFT_ENV: LazyLock<BenchEnv> = LazyLock::new(|| {
    let rt = Runtime::new().expect("tokio runtime");
    let cache = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);
    let raft = Raft::<K, V, L, B>::new(1, cache.clone());
    let ctrl = Arc::new(ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        raft.clone(),
        raft,
        VersionedCacheFactory::build::<K, V, L, B>(4),
        None,
    ));
    let transport = rt.block_on(async {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        TcpTransport::<K, V>::bind(1, addr)
            .await
            .expect("bind raft tcp transport")
            .0
    });
    let transport: Arc<dyn Transport<K, V> + Send + Sync> = transport;
    BenchEnv {
        rt,
        ctrl,
        transport,
        peers: Arc::new(vec![]),
    }
});

static ZAB_ENV: LazyLock<BenchEnv> = LazyLock::new(|| {
    let rt = Runtime::new().expect("tokio runtime");
    let ids = vec![1u64, 2u64, 3u64];
    let transports = rt.block_on(make_tcp_cluster(&ids));
    let t1 = transports.get(&1).unwrap().clone();
    let t2 = transports.get(&2).unwrap().clone();
    let t3 = transports.get(&3).unwrap().clone();

    let cache1 = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);
    let cache2 = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);
    let cache3 = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);

    let z1 = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 1,
            leader_id: 1,
        },
        cache1.clone(),
    );
    let z2 = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 2,
            leader_id: 1,
        },
        cache2.clone(),
    );
    let z3 = Zab::<K, V, L, B>::new(
        ZabConfig {
            node_id: 3,
            leader_id: 1,
        },
        cache3.clone(),
    );

    rt.block_on(async {
        tokio::spawn(chaapar_smartnic::run_replication_loop::<K, V, L, B>(
            z1.clone(),
            t1.clone(),
            fault_manager(1),
        ));
        tokio::spawn(chaapar_smartnic::run_replication_loop::<K, V, L, B>(
            z2.clone(),
            t2.clone(),
            fault_manager(2),
        ));
        tokio::spawn(chaapar_smartnic::run_replication_loop::<K, V, L, B>(
            z3.clone(),
            t3.clone(),
            fault_manager(3),
        ));
    });

    let mut ctrl = ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        z1.clone(),
        z1,
        VersionedCacheFactory::build::<K, V, L, B>(4),
        None,
    );
    ctrl.node_id = 1;
    ctrl.overlay.set_out_edges(1, vec![2, 3]);
    let ctrl = Arc::new(ctrl);

    BenchEnv {
        rt,
        ctrl,
        transport: t1,
        peers: Arc::new(vec![2, 3]),
    }
});

static MULTIPAXOS_ENV: LazyLock<BenchEnv> = LazyLock::new(|| {
    let rt = Runtime::new().expect("tokio runtime");
    let ids = vec![1u64, 2u64, 3u64];
    let transports = rt.block_on(make_tcp_cluster(&ids));
    let t1 = transports.get(&1).unwrap().clone();
    let t2 = transports.get(&2).unwrap().clone();
    let t3 = transports.get(&3).unwrap().clone();

    let cache1 = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);
    let cache2 = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);
    let cache3 = ShardedCache::<Key<K>, Value<V>, L, B>::new(4);

    let m1 = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 1,
            leader_id: 1,
            ballot: 1,
        },
        cache1.clone(),
    );
    let m2 = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 2,
            leader_id: 1,
            ballot: 1,
        },
        cache2.clone(),
    );
    let m3 = MultiPaxos::<K, V, L, B>::new(
        MultiPaxosConfig {
            node_id: 3,
            leader_id: 1,
            ballot: 1,
        },
        cache3.clone(),
    );

    rt.block_on(async {
        tokio::spawn(chaapar_smartnic::run_replication_loop::<K, V, L, B>(
            m1.clone(),
            t1.clone(),
            fault_manager(1),
        ));
        tokio::spawn(chaapar_smartnic::run_replication_loop::<K, V, L, B>(
            m2.clone(),
            t2.clone(),
            fault_manager(2),
        ));
        tokio::spawn(chaapar_smartnic::run_replication_loop::<K, V, L, B>(
            m3.clone(),
            t3.clone(),
            fault_manager(3),
        ));
    });

    let mut ctrl = ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        m1.clone(),
        m1,
        VersionedCacheFactory::build::<K, V, L, B>(4),
        None,
    );
    ctrl.node_id = 1;
    ctrl.overlay.set_out_edges(1, vec![2, 3]);
    let ctrl = Arc::new(ctrl);

    BenchEnv {
        rt,
        ctrl,
        transport: t1,
        peers: Arc::new(vec![2, 3]),
    }
});

fn workload(kind: WorkloadKind) -> Workload<K, V> {
    let keyspace = 100_000;
    let value_size = 128;
    Workload::<K, V>::from_kind(kind, keyspace, value_size, 42)
}

fn bench_put_latency(c: &mut Criterion, name: &str, env: &'static BenchEnv, kind: WorkloadKind) {
    let mut group = c.benchmark_group(name);
    let wl = Mutex::new(workload(kind));
    group.bench_function("put_latency", |b| {
        b.iter_batched(
            || (),
            |_| {
                let mut guard = wl.lock().unwrap();
                let key = guard.gen_key();
                let val = guard.gen_value();
                let _ = env
                    .rt
                    .block_on(env.ctrl.handle_put(key, val, &env.transport, &env.peers));
            },
            BatchSize::SmallInput,
        )
    });
    group.finish();
}

fn bench_get_latency(c: &mut Criterion, name: &str, env: &'static BenchEnv, kind: WorkloadKind) {
    let mut group = c.benchmark_group(name);
    let wl = Mutex::new(workload(kind));
    group.bench_function("get_latency", |b| {
        b.iter_batched(
            || (),
            |_| {
                let mut guard = wl.lock().unwrap();
                let key = guard.gen_key();
                let _ = env
                    .rt
                    .block_on(env.ctrl.handle_get(key, &env.transport, &env.peers));
            },
            BatchSize::SmallInput,
        )
    });
    group.finish();
}

async fn run_workload_ops(
    env: &'static BenchEnv,
    mut wl: Workload<K, V>,
    ops: usize,
    concurrency: usize,
) {
    let sem = Arc::new(tokio::sync::Semaphore::new(concurrency));
    let mut handles = Vec::with_capacity(ops);
    for _ in 0..ops {
        let permit = sem.clone().acquire_owned().await.unwrap();
        let is_read = wl.next_is_read();
        let key = wl.gen_key();
        let val = if is_read { [0u8; V] } else { wl.gen_value() };
        let ctrl = env.ctrl.clone();
        let transport = env.transport.clone();
        let peers = env.peers.clone();
        handles.push(tokio::spawn(async move {
            if is_read {
                let _ = ctrl.handle_get(key, &transport, &peers).await;
            } else {
                let _ = ctrl.handle_put(key, val, &transport, &peers).await;
            }
            drop(permit);
        }));
    }
    for h in handles {
        let _ = h.await;
    }
}

fn bench_workload_throughput(
    c: &mut Criterion,
    name: &str,
    env: &'static BenchEnv,
    kind: WorkloadKind,
) {
    let mut group = c.benchmark_group(name);
    let ops = 1000usize;
    let concurrency = 64usize;
    group.throughput(Throughput::Elements(ops as u64));
    group.bench_function("throughput", |b| {
        b.iter_batched(
            || workload(kind),
            |wl| {
                env.rt.block_on(run_workload_ops(env, wl, ops, concurrency));
            },
            BatchSize::LargeInput,
        )
    });
    group.finish();
}

async fn run_put_ops(
    env: &'static BenchEnv,
    mut wl: Workload<K, V>,
    ops: usize,
    concurrency: usize,
) {
    let sem = Arc::new(tokio::sync::Semaphore::new(concurrency));
    let mut handles = Vec::with_capacity(ops);
    for _ in 0..ops {
        let permit = sem.clone().acquire_owned().await.unwrap();
        let key = wl.gen_key();
        let val = wl.gen_value();
        let ctrl = env.ctrl.clone();
        let transport = env.transport.clone();
        let peers = env.peers.clone();
        handles.push(tokio::spawn(async move {
            let _ = ctrl.handle_put(key, val, &transport, &peers).await;
            drop(permit);
        }));
    }
    for h in handles {
        let _ = h.await;
    }
}

async fn run_get_ops(
    env: &'static BenchEnv,
    mut wl: Workload<K, V>,
    ops: usize,
    concurrency: usize,
) {
    let sem = Arc::new(tokio::sync::Semaphore::new(concurrency));
    let mut handles = Vec::with_capacity(ops);
    for _ in 0..ops {
        let permit = sem.clone().acquire_owned().await.unwrap();
        let key = wl.gen_key();
        let ctrl = env.ctrl.clone();
        let transport = env.transport.clone();
        let peers = env.peers.clone();
        handles.push(tokio::spawn(async move {
            let _ = ctrl.handle_get(key, &transport, &peers).await;
            drop(permit);
        }));
    }
    for h in handles {
        let _ = h.await;
    }
}

fn bench_get_throughput_across_protocols(c: &mut Criterion) {
    let mut group = c.benchmark_group("get_throughput");
    let ops = 2000usize;
    let concurrency = 64usize;
    group.throughput(Throughput::Elements(ops as u64));

    let cases: [(&str, &BenchEnv); 5] = [
        ("hermes", &HERMES_ENV),
        ("craq", &CRAQ_ENV),
        ("raft", &RAFT_ENV),
        ("zab", &ZAB_ENV),
        ("multipaxos", &MULTIPAXOS_ENV),
    ];

    for (name, env) in cases {
        group.bench_function(name, |b| {
            b.iter_batched(
                || {
                    // Prefill keys to make subsequent gets more representative
                    let wl = workload(WorkloadKind::B);
                    env.rt
                        .block_on(run_put_ops(env, wl.clone(), ops, concurrency));
                    wl
                },
                |wl| {
                    env.rt.block_on(run_get_ops(env, wl, ops, concurrency));
                },
                BatchSize::LargeInput,
            )
        });
    }
    group.finish();
}

fn bench_put_throughput_across_protocols(c: &mut Criterion) {
    let mut group = c.benchmark_group("put_throughput");
    let ops = 2000usize;
    let concurrency = 64usize;
    group.throughput(Throughput::Elements(ops as u64));

    let cases: [(&str, &BenchEnv); 5] = [
        ("hermes", &HERMES_ENV),
        ("craq", &CRAQ_ENV),
        ("raft", &RAFT_ENV),
        ("zab", &ZAB_ENV),
        ("multipaxos", &MULTIPAXOS_ENV),
    ];

    for (name, env) in cases {
        group.bench_function(name, |b| {
            b.iter_batched(
                || workload(WorkloadKind::A),
                |wl| {
                    env.rt.block_on(run_put_ops(env, wl, ops, concurrency));
                },
                BatchSize::LargeInput,
            )
        });
    }
    group.finish();
}

fn bench_protocol(c: &mut Criterion, label: &str, env: &'static BenchEnv) {
    for (kind_label, kind) in [
        ("workload_a", WorkloadKind::A),
        ("workload_b", WorkloadKind::B),
        ("workload_c", WorkloadKind::C),
    ] {
        let prefix = format!("{label}_{kind_label}");
        bench_put_latency(c, &format!("{prefix}_put"), env, kind);
        bench_get_latency(c, &format!("{prefix}_get"), env, kind);
        bench_workload_throughput(c, &format!("{prefix}_mix"), env, kind);
    }
}

fn bench_all_protocols(c: &mut Criterion) {
    bench_protocol(c, "hermes", &HERMES_ENV);
    bench_protocol(c, "craq", &CRAQ_ENV);
    bench_protocol(c, "raft", &RAFT_ENV);
    bench_protocol(c, "zab", &ZAB_ENV);
    bench_protocol(c, "multipaxos", &MULTIPAXOS_ENV);
}

criterion_group!(
    benches,
    bench_all_protocols,
    bench_get_throughput_across_protocols,
    bench_put_throughput_across_protocols
);
criterion_main!(benches);

/* ycsb.rs ends here */
