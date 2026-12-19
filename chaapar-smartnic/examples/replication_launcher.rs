/* replication_launcher.rs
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

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use chaapar_core::net::{rdma::RdmaTransport, tcp::TcpTransport, udp::UdpTransport};
use chaapar_core::{
    logging::{init, logger_for, Level},
    params::{KEY_SIZE, VALUE_SIZE},
    types::{Key, Value},
    ConfigurationEpoch, Transport,
};
use chaapar_smartnic::{
    cache::{CacheBackendKind, CacheFactory, VersionedCacheFactory},
    controller::ConsistencyControllerDyn,
    run_replication_loop_with_fault_manager, AppConfig, FaultManager, Hermes, NetProtocol,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    const K: usize = KEY_SIZE;
    const V: usize = VALUE_SIZE;
    const B: usize = 256;
    const L: usize = B * 16;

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

    init(Level::Info);

    // Node id and config
    let cfg = AppConfig::load_from(Some("chaapar.toml"));
    let my_id: u64 = cfg.node_id();
    let coord_id: u64 = cfg.coordinator_id();

    // Build replication transport
    let bind: SocketAddr = cfg
        .replication_bind()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
    enum LocalTransport {
        Tcp(Arc<TcpTransport<K, V>>),
        Udp(Arc<UdpTransport<K, V>>),
        Rdma(Arc<RdmaTransport<K, V>>),
    }
    let (t_any, local) = match cfg.replication_transport() {
        NetProtocol::Tcp => {
            let (t, a) = TcpTransport::<K, V>::bind(my_id, bind).await?;
            (LocalTransport::Tcp(t), a)
        }
        NetProtocol::Udp => {
            let (t, a) = UdpTransport::<K, V>::bind(my_id, bind).await?;
            (LocalTransport::Udp(t), a)
        }
        NetProtocol::Rdma => {
            let (t, a) = RdmaTransport::<K, V>::bind(my_id, bind).await?;
            (LocalTransport::Rdma(t), a)
        }
        _ => {
            logger_for("repl").warn("Unsupported replication transport; defaulting to UDP");
            let (t, a) = UdpTransport::<K, V>::bind(my_id, bind).await?;
            (LocalTransport::Udp(t), a)
        }
    };
    logger_for("repl").info(format!("replication bound at {local}"));

    // Add peers from config (explicit ids preferred, otherwise sequential)
    let mut peer_ids: Vec<u64> = Vec::new();
    let peers = cfg.replication_peers();
    if !peers.is_empty() {
        for p in peers {
            if let Ok(addr) = p.addr.parse::<SocketAddr>() {
                match &t_any {
                    LocalTransport::Tcp(t) => t.add_peer(p.id, addr).await,
                    LocalTransport::Udp(t) => t.add_peer(p.id, addr).await,
                    LocalTransport::Rdma(t) => t.add_peer(p.id, addr).await,
                }
                peer_ids.push(p.id);
            }
        }
    } else {
        for (i, p) in cfg.replication_peer_addrs().iter().enumerate() {
            let pid = (i as u64) + 2;
            if let Ok(addr) = p.parse::<SocketAddr>() {
                match &t_any {
                    LocalTransport::Tcp(t) => t.add_peer(pid, addr).await,
                    LocalTransport::Udp(t) => t.add_peer(pid, addr).await,
                    LocalTransport::Rdma(t) => t.add_peer(pid, addr).await,
                }
                peer_ids.push(pid);
            }
        }
    }

    // Hermes protocol and controller for cache path
    let cache = CacheFactory::build::<chaapar_core::Key<K>, chaapar_core::Value<V>, L, B>(
        CacheBackendKind::CacheTable,
        4,
    );
    let h = Hermes::<K, V, L, B>::new(my_id, cache.clone());
    let ctrl = Arc::new(ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        h.clone(),
        h.clone(),
        VersionedCacheFactory::build::<K, V, L, B>(4),
        None,
    ));

    // Spawn follower loop for nodes that are not the coordinator
    if my_id != coord_id {
        let h2 = h.clone();
        match t_any {
            LocalTransport::Tcp(t) => {
                tokio::spawn(run_replication_loop_with_fault_manager::<K, V, L, B>(
                    h2.clone(),
                    t,
                    Arc::new(FaultManager::new(my_id, ConfigurationEpoch::ZERO)),
                ))
            }
            LocalTransport::Udp(t) => {
                tokio::spawn(run_replication_loop_with_fault_manager::<K, V, L, B>(
                    h2.clone(),
                    t,
                    Arc::new(FaultManager::new(my_id, ConfigurationEpoch::ZERO)),
                ))
            }
            LocalTransport::Rdma(t) => {
                tokio::spawn(run_replication_loop_with_fault_manager::<K, V, L, B>(
                    h2,
                    t,
                    Arc::new(FaultManager::new(my_id, ConfigurationEpoch::ZERO)),
                ))
            }
        };
        // Sleep so this follower stays alive
        loop {
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    } else {
        // Coordinator performs a demo PUT via controller/protocol
        logger_for("demo").info("coordinator propose_put key=co-demo value=v1");
        let demo_key = key_from_str("co-demo");
        let demo_value = value_from_str("v1");
        match &t_any {
            LocalTransport::Tcp(t) => {
                let t_any: std::sync::Arc<dyn Transport<K, V> + Send + Sync> = t.clone();
                ctrl.handle_put(demo_key, demo_value, &t_any, &peer_ids)
                    .await?
            }
            LocalTransport::Udp(t) => {
                let t_any: std::sync::Arc<dyn Transport<K, V> + Send + Sync> = t.clone();
                ctrl.handle_put(demo_key, demo_value, &t_any, &peer_ids)
                    .await?
            }
            LocalTransport::Rdma(t) => {
                let t_any: std::sync::Arc<dyn Transport<K, V> + Send + Sync> = t.clone();
                ctrl.handle_put(demo_key, demo_value, &t_any, &peer_ids)
                    .await?
            }
        }
        logger_for("demo").info(format!("coordinator cache get= {:?}", cache.get(&demo_key)));
    }

    Ok(())
}

/* replication_launcher.rs ends here */
