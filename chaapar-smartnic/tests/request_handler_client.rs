/* request_handler_client.rs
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

use std::net::TcpListener as StdTcpListener;
use std::sync::Arc;

use chaapar_client::{
    net::{ClientBuilder, NetKind, Proto},
    routing::ReplicaSelector,
};
use chaapar_smartnic::recovery::RecoveryController;
use chaapar_smartnic::{
    controller::ConsistencyControllerDyn, request_handler::RequestHandler, CacheBackendKind,
    CacheFactory, CacheHandle, Craq, CraqConfig, Hermes, Raft, VersionedCache, Zab, ZabConfig,
};

use async_trait::async_trait;
use chaapar_core::{
    transport::{ReceivedMessage, Transport, TransportError},
    types::Message,
    ConfigurationEpoch, NodeId,
};
use chaapar_smartnic::FaultManager;
use dashmap::DashMap;
use std::collections::HashMap;
use tokio::sync::mpsc;

use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;
const L: usize = 1024;
const B: usize = 64;
const SHARDS: usize = 8;

fn cache() -> CacheHandle<chaapar_core::Key<K>, chaapar_core::Value<V>> {
    CacheFactory::build::<chaapar_core::Key<K>, chaapar_core::Value<V>, L, B>(
        CacheBackendKind::CacheTable,
        SHARDS,
    )
}

fn key_from_str(s: &str) -> chaapar_core::Key<K> {
    let mut key = [0u8; K];
    let bytes = s.as_bytes();
    let len = bytes.len().min(K);
    key[..len].copy_from_slice(&bytes[..len]);
    key
}

fn value_from_str(s: &str) -> chaapar_core::Value<V> {
    let mut value = [0u8; V];
    let bytes = s.as_bytes();
    let len = bytes.len().min(V);
    value[..len].copy_from_slice(&bytes[..len]);
    value
}

fn fault_manager(node_id: NodeId) -> Arc<FaultManager> {
    Arc::new(FaultManager::new(node_id, ConfigurationEpoch::ZERO))
}

fn free_port() -> u16 {
    let l = StdTcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

fn cfg_for(bind: &str, proto: &str) -> chaapar_smartnic::config::Config {
    let mut cfg = chaapar_smartnic::config::Config::default();
    cfg.network.bind = Some(bind.to_string());
    cfg.client_protocol = Some(proto.to_string());
    cfg
}

// In-memory replication transport shared by servers
struct InMemTransport {
    id: NodeId,
    txs: Arc<DashMap<NodeId, mpsc::Sender<(NodeId, Message<K, V>)>>>,
    rx: tokio::sync::Mutex<mpsc::Receiver<(NodeId, Message<K, V>)>>,
}

#[async_trait]
impl Transport<K, V> for InMemTransport {
    async fn send(&self, target: NodeId, msg: Message<K, V>) -> Result<(), TransportError> {
        let tx = self
            .txs
            .get(&target)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| TransportError::Network(format!("target {target} missing")))?;
        tx.send((self.id, msg))
            .await
            .map_err(|e| TransportError::Network(format!("send failed: {e}")))
    }
    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        let mut rx = self.rx.lock().await;
        rx.recv()
            .await
            .map(|(_, message)| message)
            .ok_or_else(|| TransportError::Network(format!("rx closed for {}", self.id)))
    }

    async fn recv_authenticated(&self) -> Result<ReceivedMessage<K, V>, TransportError> {
        let mut rx = self.rx.lock().await;
        let (source, message) = rx
            .recv()
            .await
            .ok_or_else(|| TransportError::Network(format!("rx closed for {}", self.id)))?;
        Ok(ReceivedMessage { source, message })
    }
}

fn make_cluster(ids: &[NodeId]) -> HashMap<NodeId, Arc<InMemTransport>> {
    let mut out = HashMap::new();
    let txs: Arc<DashMap<NodeId, mpsc::Sender<(NodeId, Message<K, V>)>>> = Arc::new(DashMap::new());
    let mut rxs: HashMap<NodeId, mpsc::Receiver<(NodeId, Message<K, V>)>> = HashMap::new();
    for &id in ids {
        let (tx, rx) = mpsc::channel::<(NodeId, Message<K, V>)>(128);
        txs.insert(id, tx);
        rxs.insert(id, rx);
    }
    for &id in ids {
        let rx = rxs.remove(&id).unwrap();
        out.insert(
            id,
            Arc::new(InMemTransport {
                id,
                txs: txs.clone(),
                rx: tokio::sync::Mutex::new(rx),
            }),
        );
    }
    out
}

//

#[tokio::test]
async fn request_handler_tcp_json_basic() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let cache = cache();
    let server = RequestHandler::<K, V, L, B>::new(cache);
    let cfg = cfg_for(&addr, "json");
    tokio::spawn(async move {
        let _ = server.serve_with_config(&cfg).await;
    });
    // small delay for bind
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let client = ClientBuilder::<K, V>::new(
        NetKind::Tcp,
        Proto::Json,
        vec![addr.clone()],
        ReplicaSelector::Any,
    )
    .build()
    .await
    .unwrap();
    client
        .put(key_from_str("k"), value_from_str("v"))
        .await
        .unwrap();
    let out = client.get(&key_from_str("k")).await.unwrap();
    assert_eq!(out.unwrap()[..1], *b"v");
}

#[tokio::test]
async fn request_handler_tcp_bincode_basic() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let cache = cache();
    let server = RequestHandler::<K, V, L, B>::new(cache);
    let cfg = cfg_for(&addr, "bincode");
    tokio::spawn(async move {
        let _ = server.serve_with_config(&cfg).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let client = ClientBuilder::<K, V>::new(
        NetKind::Tcp,
        Proto::Bincode,
        vec![addr.clone()],
        ReplicaSelector::Any,
    )
    .build()
    .await
    .unwrap();
    client
        .put(key_from_str("k"), value_from_str("v"))
        .await
        .unwrap();
    let out = client.get(&key_from_str("k")).await.unwrap();
    assert_eq!(out.unwrap()[..1], *b"v");
}

#[cfg(unix)]
#[tokio::test]
async fn request_handler_unix_json_and_bincode_framing() {
    for (client_proto, proto) in [("json", Proto::Json), ("bincode", Proto::Bincode)] {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "chaapar-request-handler-{}-{unique}.sock",
            std::process::id()
        ));
        let path = path.to_string_lossy().into_owned();
        let server = RequestHandler::<K, V, L, B>::new(cache());
        let mut cfg = cfg_for(&path, client_proto);
        cfg.network.protocol = Some("unix".to_string());
        let server_task = tokio::spawn(async move {
            let _ = server.serve_with_config(&cfg).await;
        });

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while !std::path::Path::new(&path).exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("Unix client socket should be bound");

        let client = ClientBuilder::<K, V>::new(
            NetKind::Unix,
            proto,
            vec![path.clone()],
            ReplicaSelector::Any,
        )
        .build()
        .await
        .unwrap();
        client
            .put(key_from_str("unix-key"), value_from_str("v"))
            .await
            .unwrap();
        let out = client.get(&key_from_str("unix-key")).await.unwrap();
        assert_eq!(out.unwrap()[..1], *b"v", "client protocol: {client_proto}");

        drop(client);
        server_task.abort();
        let _ = server_task.await;
        let _ = std::fs::remove_file(path);
    }
}

#[tokio::test]
async fn request_handler_craq_two_server_chain() {
    let ids = vec![1u64, 2u64];
    let transports = make_cluster(&ids);
    let t1 = transports.get(&1).unwrap().clone();
    let t2 = transports.get(&2).unwrap().clone();
    // replication contexts are internal to controllers; no direct use here

    let cache1 = cache();
    let cache2 = cache();

    let c1 = Craq::<K, V, L, B>::new(
        CraqConfig {
            node_id: 1,
            head_id: 1,
            tail_id: 2,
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
            tail_id: 2,
            predecessor_id: Some(1),
            successor_id: None,
        },
        t2.clone(),
        cache2.clone(),
    );

    // Run replication loops for both nodes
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

    // Server1 with controller for node 1
    let mut ctrl1 = ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        c1.clone(),
        c1.clone(),
        Arc::new(VersionedCache::default()),
        None,
    );
    ctrl1.node_id = 1;
    let peers1 = Arc::new(vec![2u64]);
    let h1 = RequestHandler::<K, V, L, B>::with_controller(
        cache1.clone(),
        Arc::new(ctrl1),
        t1.clone(),
        peers1,
        None,
    );

    // Server2 with controller for node 2
    let mut ctrl2 = ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        c2.clone(),
        c2.clone(),
        Arc::new(VersionedCache::default()),
        None,
    );
    ctrl2.node_id = 2;
    let peers2 = Arc::new(vec![1u64]);
    let h2 = RequestHandler::<K, V, L, B>::with_controller(
        cache2.clone(),
        Arc::new(ctrl2),
        t2.clone(),
        peers2,
        None,
    );

    let port1 = free_port();
    let addr1 = format!("127.0.0.1:{port1}");
    let cfg1 = cfg_for(&addr1, "bincode");
    tokio::spawn(async move {
        let _ = h1.serve_with_config(&cfg1).await;
    });
    let port2 = free_port();
    let addr2 = format!("127.0.0.1:{port2}");
    let cfg2 = cfg_for(&addr2, "bincode");
    tokio::spawn(async move {
        let _ = h2.serve_with_config(&cfg2).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;

    let c_cli1 = ClientBuilder::<K, V>::new(
        NetKind::Tcp,
        Proto::Bincode,
        vec![addr1.clone()],
        ReplicaSelector::Any,
    )
    .build()
    .await
    .unwrap();
    let c_cli2 = ClientBuilder::<K, V>::new(
        NetKind::Tcp,
        Proto::Bincode,
        vec![addr2.clone()],
        ReplicaSelector::Any,
    )
    .build()
    .await
    .unwrap();

    c_cli1
        .put(key_from_str("k"), value_from_str("v"))
        .await
        .unwrap();
    let v1 = c_cli1.get(&key_from_str("k")).await.unwrap();
    let v2 = c_cli2.get(&key_from_str("k")).await.unwrap();
    assert_eq!(v1.unwrap()[..1], *b"v");
    assert_eq!(v2.unwrap()[..1], *b"v");
}

#[tokio::test]
async fn request_handler_raft_single_server() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let cache = cache();
    let raft = Raft::<K, V, L, B>::new(1, cache.clone());
    let mut ctrl = ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        raft.clone(),
        raft,
        Arc::new(VersionedCache::default()),
        None,
    );
    ctrl.node_id = 1;
    let tr: Arc<dyn Transport<K, V> + Send + Sync> = Arc::new(InMemTransport {
        id: 1,
        txs: Arc::new(DashMap::new()),
        rx: tokio::sync::Mutex::new(mpsc::channel::<(NodeId, Message<K, V>)>(1).1),
    });
    let h = RequestHandler::<K, V, L, B>::with_controller(
        cache,
        Arc::new(ctrl),
        tr,
        Arc::new(vec![]),
        None,
    );
    let cfg = cfg_for(&addr, "json");
    tokio::spawn(async move {
        let _ = h.serve_with_config(&cfg).await;
    });
    // allow Raft election on single-node
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;

    let client = ClientBuilder::<K, V>::new(
        NetKind::Tcp,
        Proto::Json,
        vec![addr.clone()],
        ReplicaSelector::Any,
    )
    .build()
    .await
    .unwrap();
    client
        .put(key_from_str("k"), value_from_str("v"))
        .await
        .unwrap();
    let out = client.get(&key_from_str("k")).await.unwrap();
    assert_eq!(out.unwrap()[..1], *b"v");
}

#[tokio::test]
async fn request_handler_hermes_leader_with_followers() {
    // 1 leader server; followers run only replication loop to ack invalidates
    let ids = vec![1u64, 2u64, 3u64];
    let transports = make_cluster(&ids);
    let t1 = transports.get(&1).unwrap().clone();
    let t2 = transports.get(&2).unwrap().clone();
    let t3 = transports.get(&3).unwrap().clone();

    let h2 = Hermes::<K, V, L, B>::new(2, cache());
    let h3 = Hermes::<K, V, L, B>::new(3, cache());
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

    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let cache = cache();
    let h1 = Hermes::<K, V, L, B>::new(1, cache.clone());
    let mut ctrl = ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        h1.clone(),
        h1,
        Arc::new(VersionedCache::default()),
        None,
    );
    ctrl.node_id = 1;
    // set out edges to 2 and 3 so leader sends invalidates
    ctrl.overlay.set_out_edges(1, vec![2, 3]);
    let handler = RequestHandler::<K, V, L, B>::with_controller(
        cache,
        Arc::new(ctrl),
        t1.clone(),
        Arc::new(vec![2, 3]),
        None,
    );

    let cfg = cfg_for(&addr, "bincode");
    tokio::spawn(async move {
        let _ = handler.serve_with_config(&cfg).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;

    let client = ClientBuilder::<K, V>::new(
        NetKind::Tcp,
        Proto::Bincode,
        vec![addr.clone()],
        ReplicaSelector::Any,
    )
    .build()
    .await
    .unwrap();
    client
        .put(key_from_str("k"), value_from_str("v"))
        .await
        .unwrap();
    let out = client.get(&key_from_str("k")).await.unwrap();
    assert_eq!(out.unwrap()[..1], *b"v");
}

#[tokio::test]
async fn request_handler_zab_leader_and_follower() {
    let ids = vec![1u64, 2u64];
    let transports = make_cluster(&ids);
    let t1 = transports.get(&1).unwrap().clone();
    let t2 = transports.get(&2).unwrap().clone();

    let port1 = free_port();
    let addr1 = format!("127.0.0.1:{port1}");
    let port2 = free_port();
    let addr2 = format!("127.0.0.1:{port2}");

    let cache1 = cache();
    let cache2 = cache();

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

    let mut ctrl1 = ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        z1.clone(),
        z1,
        Arc::new(VersionedCache::default()),
        None,
    );
    ctrl1.node_id = 1;
    ctrl1.overlay.set_out_edges(1, vec![2]);
    let mut ctrl2 = ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        z2.clone(),
        z2,
        Arc::new(VersionedCache::default()),
        None,
    );
    ctrl2.node_id = 2;

    let h1 = RequestHandler::<K, V, L, B>::with_controller(
        cache1.clone(),
        Arc::new(ctrl1),
        t1.clone(),
        Arc::new(vec![2]),
        None,
    );
    let h2 = RequestHandler::<K, V, L, B>::with_controller(
        cache2.clone(),
        Arc::new(ctrl2),
        t2.clone(),
        Arc::new(vec![1]),
        None,
    );

    let cfg1 = cfg_for(&addr1, "bincode");
    tokio::spawn(async move {
        let _ = h1.serve_with_config(&cfg1).await;
    });
    let cfg2 = cfg_for(&addr2, "bincode");
    tokio::spawn(async move {
        let _ = h2.serve_with_config(&cfg2).await;
    });

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    let client = ClientBuilder::<K, V>::new(
        NetKind::Tcp,
        Proto::Bincode,
        vec![addr1.clone()],
        ReplicaSelector::Any,
    )
    .build()
    .await
    .unwrap();
    client
        .put(key_from_str("k"), value_from_str("v"))
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(cache2.get(&key_from_str("k")).unwrap()[..1], *b"v");
}

#[tokio::test]
async fn request_handler_drops_client_writes_during_recovery() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let cache = cache();
    let manager = Arc::new(FaultManager::new_recovering(1, ConfigurationEpoch::ZERO));
    let recovery = Arc::new(RecoveryController::new_with_fault_manager(
        Vec::new(),
        manager,
    ));
    let server = RequestHandler::<K, V, L, B>::new(cache.clone()).with_recovery(recovery);
    let cfg = cfg_for(&addr, "bincode");
    tokio::spawn(async move {
        let _ = server.serve_with_config(&cfg).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let client = ClientBuilder::<K, V>::new(
        NetKind::Tcp,
        Proto::Bincode,
        vec![addr],
        ReplicaSelector::Any,
    )
    .build()
    .await
    .unwrap();
    assert!(client
        .put(key_from_str("recovery"), value_from_str("blocked"))
        .await
        .is_err());
    assert_eq!(cache.get(&key_from_str("recovery")), None);
}

/* request_handler_client.rs ends here */
