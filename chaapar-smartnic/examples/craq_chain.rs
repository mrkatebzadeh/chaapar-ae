/* craq_chain.rs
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

use chaapar_core::logging::{init, logger_for, Level};
use chaapar_core::net::{rdma::RdmaTransport, tcp::TcpTransport, udp::UdpTransport};
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::Transport;
use chaapar_smartnic::{
    cache::{CacheBackendKind, CacheFactory, VersionedCacheFactory},
    controller::ConsistencyControllerDyn,
    Craq, CraqConfig, NetProtocol, RequestHandler,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    const K: usize = KEY_SIZE;
    const V: usize = VALUE_SIZE;
    const B: usize = 256;
    const L: usize = B * 16;

    init(Level::Info);

    let cfg = chaapar_smartnic::AppConfig::load_from(Some("chaapar.toml"));
    let node_id = cfg.node_id();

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
            let (t, a) = TcpTransport::<K, V>::bind(node_id, bind).await?;
            (LocalTransport::Tcp(t), a)
        }
        NetProtocol::Udp => {
            let (t, a) = UdpTransport::<K, V>::bind(node_id, bind).await?;
            (LocalTransport::Udp(t), a)
        }
        NetProtocol::Rdma => {
            let (t, a) = RdmaTransport::<K, V>::bind(node_id, bind).await?;
            (LocalTransport::Rdma(t), a)
        }
        _ => {
            logger_for("repl").warn("Unsupported replication transport; defaulting to UDP");
            let (t, a) = UdpTransport::<K, V>::bind(node_id, bind).await?;
            (LocalTransport::Udp(t), a)
        }
    };
    logger_for("repl").info(format!("replication bound at {local}"));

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
            let pid = (i as u64) + 1;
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

    let head_id = cfg.craq_head_id().ok_or("missing craq.head_id in config")?;
    let tail_id = cfg.craq_tail_id().ok_or("missing craq.tail_id in config")?;

    let craq_cfg = CraqConfig {
        node_id,
        head_id,
        tail_id,
        predecessor_id: cfg.craq_predecessor_id(),
        successor_id: cfg.craq_successor_id(),
    };

    let transport: Arc<dyn Transport<K, V> + Send + Sync> = match t_any {
        LocalTransport::Tcp(t) => t,
        LocalTransport::Udp(t) => t,
        LocalTransport::Rdma(t) => t,
    };
    let cache = CacheFactory::build::<chaapar_core::Key<K>, chaapar_core::Value<V>, L, B>(
        CacheBackendKind::CacheTable,
        4,
    );
    let craq = Craq::<K, V, L, B>::new(craq_cfg, transport.clone(), cache.clone());
    let ctrl = Arc::new(ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        craq.clone(),
        craq,
        VersionedCacheFactory::build::<K, V, L, B>(4),
        None,
    ));
    let rh = RequestHandler::<K, V, L, B>::with_controller(
        cache,
        ctrl,
        transport,
        Arc::new(peer_ids),
        None,
    );
    rh.serve_with_config(&cfg).await
}

/* craq_chain.rs ends here */
