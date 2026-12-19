/* tcp_cluster_end_to_end.rs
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

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

use chaapar_client::net::{ClientBuilder, NetKind, Proto};
use chaapar_client::ReplicaSelector;
use chaapar_core::net::host::HostProtocol;
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::{Key, Value};
use chaapar_host::datastore::InMemoryDatastore;
use chaapar_host::manager;
use chaapar_smartnic::controller::ConsistencyControllerDyn;
use chaapar_smartnic::log_manager::LogManager;
use chaapar_smartnic::request_handler::RequestHandler;
use chaapar_smartnic::{
    CacheBackendKind, CacheFactory, CacheHandle, MultiPaxos, MultiPaxosConfig, TcpTransport,
    VersionedCache,
};

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;

const B: usize = 64;
const L: usize = 1024;
const SHARDS: usize = 8;

fn cache() -> CacheHandle<Key<K>, Value<V>> {
    CacheFactory::build::<Key<K>, Value<V>, L, B>(CacheBackendKind::CacheTable, SHARDS)
}

fn key_from_str(s: &str) -> Key<K> {
    let mut key = [0u8; K];
    let bytes = s.as_bytes();
    let len = bytes.len().min(K);
    key[..len].copy_from_slice(&bytes[..len]);
    key
}

fn value_from_str(s: &str) -> Value<V> {
    let mut value = [0u8; V];
    let bytes = s.as_bytes();
    let len = bytes.len().min(V);
    value[..len].copy_from_slice(&bytes[..len]);
    value
}

fn cfg_tcp(bind: SocketAddr) -> chaapar_smartnic::config::Config {
    let mut cfg = chaapar_smartnic::config::Config::default();
    cfg.network.protocol = Some("tcp".to_string());
    cfg.network.bind = Some(bind.to_string());
    cfg.client_protocol = Some("bincode".to_string());
    cfg
}

#[tokio::test]
async fn three_replicas_three_datastore_managers_one_client_tcp() {
    // Start 3 datastore managers (one per replica)
    let ds_addrs = {
        let mut addrs = Vec::new();
        for _ in 0..3 {
            let ds = Arc::new(InMemoryDatastore::<K, V>::new());
            let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
            let local = manager::serve::<K, V>(bind, HostProtocol::Tcp, ds)
                .await
                .unwrap();
            addrs.push(local);
        }
        addrs
    };

    // Bind replication transports and fully connect peers
    let repl_binds: Vec<(u64, Arc<TcpTransport<K, V>>, SocketAddr)> = {
        let mut out = Vec::new();
        for node_id in 1u64..=3u64 {
            let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
            let (t, local) = TcpTransport::<K, V>::bind(node_id, bind).await.unwrap();
            out.push((node_id, t, local));
        }
        for (id, t, _) in out.iter() {
            for (peer_id, _, peer_addr) in out.iter() {
                if peer_id != id {
                    t.add_peer(*peer_id, *peer_addr).await;
                }
            }
        }
        out
    };

    // Start 3 controllers (each with its own local datastore manager) using MultiPaxos
    let mut replica_addrs = Vec::new();
    for (idx, ds_addr) in ds_addrs.iter().copied().enumerate() {
        let node_id = (idx as u64) + 1;
        let (_, repl_t, _) = repl_binds.iter().find(|(id, _, _)| *id == node_id).unwrap();

        let cache = cache();
        let proto = MultiPaxos::<K, V, L, B>::new(
            MultiPaxosConfig {
                node_id,
                leader_id: 1,
                ballot: 1,
            },
            cache.clone(),
        );

        // Log manager -> local datastore manager (TCP)
        let ds_client = Arc::new(chaapar_host::DatastoreClient::<K, V>::new(
            ds_addr.to_string(),
        ));
        let sink: Arc<dyn chaapar_smartnic::log_manager::WriteSink<K, V>> = ds_client.clone();
        let lm =
            LogManager::<K, V>::new(2, 256, 8, std::time::Duration::from_millis(1), sink, None);

        let mut ctrl = ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
            proto.clone(),
            proto,
            Arc::new(VersionedCache::default()),
            Some(lm),
        );
        ctrl.node_id = node_id;
        // follower set for leader
        let peers: Vec<u64> = (1u64..=3u64).filter(|x| *x != node_id).collect();
        ctrl.overlay.set_out_edges(node_id, peers.clone());

        let handler = RequestHandler::<K, V, L, B>::with_controller(
            cache,
            Arc::new(ctrl),
            repl_t.clone(),
            Arc::new(peers),
            Some(ds_client),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client_addr = listener.local_addr().unwrap();
        drop(listener);
        replica_addrs.push(client_addr.to_string());

        let cfg = cfg_tcp(client_addr);
        tokio::spawn(async move {
            let _ = handler.serve_with_config(&cfg).await;
        });
    }

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // One client talks TCP/bincode
    let leader_addr = replica_addrs[0].clone();
    let leader_client = ClientBuilder::<K, V>::new(
        NetKind::Tcp,
        Proto::Bincode,
        vec![leader_addr],
        ReplicaSelector::Any,
    )
    .build()
    .await
    .unwrap();

    leader_client
        .put(key_from_str("k"), value_from_str("v"))
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Validate reads from each replica over TCP
    for addr in replica_addrs {
        let c = ClientBuilder::<K, V>::new(
            NetKind::Tcp,
            Proto::Bincode,
            vec![addr],
            ReplicaSelector::Any,
        )
        .build()
        .await
        .unwrap();
        let got = c.get(&key_from_str("k")).await.unwrap();
        assert_eq!(got.unwrap()[..1], *b"v");
    }
}

/* tcp_cluster_end_to_end.rs ends here */
