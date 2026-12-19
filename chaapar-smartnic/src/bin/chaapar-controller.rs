/* chaapar-controller.rs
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

use chaapar_core::logging::{init, level_from_verbosity, logger_for};
use chaapar_core::net::host::HostClientConfig;
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::transport::Transport;
use chaapar_host::datastore::Datastore as HostDatastore;
use chaapar_smartnic::config::ExecutionMode;
use chaapar_smartnic::controller::ConsistencyControllerDyn;
use chaapar_smartnic::log_manager::LogManager;
use chaapar_smartnic::request_handler::RequestHandler;
use chaapar_smartnic::waverunner::follower::WaverunnerFollower;
use chaapar_smartnic::waverunner::host_channel::WaverunnerHostClient;
use chaapar_smartnic::waverunner::ingress::{run_replica_dispatch, WaverunnerAckRouter};
use chaapar_smartnic::waverunner::leader::WaverunnerLeader;
use chaapar_smartnic::waverunner::request_handler::WaverunnerRequestHandler;
use chaapar_smartnic::waverunner::state::WaverunnerShard;
use chaapar_smartnic::{
    AppConfig, CacheBackendKind, CacheFactory, Craq, CraqConfig, Hermes, NetProtocol, Raft,
    VersionedCacheFactory,
};
use chaapar_smartnic::{MultiPaxos, MultiPaxosConfig};
use chaapar_smartnic::{Zab, ZabConfig};
use clap::{ArgAction, Parser};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;

// Cache table parameters (compile-time).
const B: usize = 4096;
const L: usize = B * 16;

#[derive(Parser, Debug)]
#[command(version, about = "Chaapar controller", long_about = None)]
struct Args {
    /// Path to controller config TOML
    #[arg(short, long, default_value = "controller.toml")]
    config: String,

    /// Verbosity level (increase with -v)
    #[arg(short = 'v', action = ArgAction::Count)]
    verbose: u8,

    /// Disable the replication layer and treat all puts as committed immediately
    #[arg(long, action = ArgAction::SetTrue)]
    disable_replication: bool,

    /// Disable caching inside the controller
    #[arg(long, action = ArgAction::SetTrue)]
    disable_cache: bool,

    /// Override cache backend (cachetable | dashmap)
    #[arg(long, value_name = "BACKEND")]
    cache_backend: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args = Args::parse();
    let disable_replication = args.disable_replication;
    let disable_cache = args.disable_cache;
    init(level_from_verbosity(args.verbose));
    let mut cfg = AppConfig::load_from_file(&args.config)?;
    if let Some(ref backend_name) = args.cache_backend {
        let backend = CacheBackendKind::from_str(backend_name)
            .map_err(Box::<dyn std::error::Error + Send + Sync>::from)?;
        cfg.set_cache_backend(backend);
    }
    if cfg.mode == Some(ExecutionMode::Waverunner) {
        return run_waverunner(cfg).await;
    }
    let node_id = cfg.node_id();

    let shards: usize = cfg.cache_shards();
    let backend_kind = cfg.cache_backend();
    let cache = CacheFactory::build::<chaapar_core::Key<K>, chaapar_core::Value<V>, L, B>(
        backend_kind,
        shards,
    );
    logger_for("cache").info_event(
        "backend_selected",
        &[
            ("backend", backend_kind.to_string()),
            ("shards", shards.to_string()),
        ],
    );

    let ds_addr = cfg.datastore_manager_addr();
    let ds_transport = cfg.datastore_manager_transport();
    let ds_client_cfg = HostClientConfig::new(ds_addr.clone(), ds_transport);
    logger_for("datastore").info_event(
        "manager_configured",
        &[
            ("address", ds_addr.clone()),
            ("transport", format!("{ds_transport:?}")),
        ],
    );
    let ds =
        Arc::new(chaapar_host::DatastoreClient::<K, V>::connect_with_config(ds_client_cfg).await?);
    let ds_dyn: Arc<dyn HostDatastore<K, V> + Send + Sync> = ds.clone();

    // Log manager handles asynchronous batched writeback to host datastore manager.
    let log_capacity: usize = cfg.log_capacity();
    let batch_size: usize = cfg.log_batch_size();
    let batch_timeout_ms: u64 = cfg.log_batch_timeout_ms();
    let sink: Arc<dyn chaapar_smartnic::log_manager::WriteSink<K, V>> = ds.clone();
    let lm = LogManager::<K, V>::new(
        shards,
        log_capacity,
        batch_size,
        Duration::from_millis(batch_timeout_ms),
        sink,
        None,
    );
    logger_for("log_manager").info_event(
        "configured",
        &[
            ("shards", shards.to_string()),
            ("capacity", log_capacity.to_string()),
            ("batch_size", batch_size.to_string()),
            ("batch_timeout_ms", batch_timeout_ms.to_string()),
        ],
    );

    let handler = if disable_replication {
        logger_for("main").info_event(
            "controller_start",
            &[
                ("node", node_id.to_string()),
                ("mode", "standalone".to_owned()),
                ("address", cfg.bind()),
                ("role", "controller".to_owned()),
            ],
        );
        RequestHandler::<K, V, L, B>::with_writeback_and_datastore(
            cache.clone(),
            lm,
            ds_dyn.clone(),
        )
    } else {
        // Build replication transport (replica-to-replica plane)
        let bind: SocketAddr = cfg
            .replication_bind()
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0));

        enum Repl {
            Tcp(Arc<chaapar_smartnic::TcpTransport<K, V>>),
            Udp(Arc<chaapar_smartnic::UdpTransport<K, V>>),
            #[cfg(feature = "rdma")]
            Rdma(Arc<chaapar_core::net::rdma::RdmaTransport<K, V>>),
        }

        let (repl, repl_local) = match cfg.replication_transport() {
            NetProtocol::Tcp => {
                let (t, a) = chaapar_smartnic::TcpTransport::<K, V>::bind(node_id, bind).await?;
                (Repl::Tcp(t), a)
            }
            NetProtocol::Udp => {
                let (t, a) = chaapar_smartnic::UdpTransport::<K, V>::bind(node_id, bind).await?;
                (Repl::Udp(t), a)
            }
            NetProtocol::Rdma => {
                #[cfg(feature = "rdma")]
                {
                    let (t, a) =
                        chaapar_core::net::rdma::RdmaTransport::<K, V>::bind(node_id, bind).await?;
                    (Repl::Rdma(t), a)
                }
                #[cfg(not(feature = "rdma"))]
                {
                    return Err(
                        "replication transport rdma requires chaapar-smartnic feature 'rdma'"
                            .into(),
                    );
                }
            }
            _ => {
                let (t, a) = chaapar_smartnic::UdpTransport::<K, V>::bind(node_id, bind).await?;
                (Repl::Udp(t), a)
            }
        };
        logger_for("repl").info_event(
            "replication_bound",
            &[
                ("address", repl_local.to_string()),
                ("node", node_id.to_string()),
                ("role", "controller".to_owned()),
            ],
        );

        // Add peers and build peer id list
        let mut peer_ids: Vec<u64> = Vec::new();
        let peers = cfg.replication_peers();
        if !peers.is_empty() {
            for p in peers {
                if p.id == node_id {
                    continue;
                }
                let addr = match p.addr.parse::<SocketAddr>() {
                    Ok(a) => a,
                    Err(error) => {
                        logger_for("repl").warn_event(
                            "peer_rejected",
                            &[
                                ("node", p.id.to_string()),
                                ("address", p.addr.clone()),
                                ("error", error.to_string()),
                            ],
                        );
                        continue;
                    }
                };
                match &repl {
                    Repl::Tcp(t) => t.add_peer(p.id, addr).await,
                    Repl::Udp(t) => t.add_peer(p.id, addr).await,
                    #[cfg(feature = "rdma")]
                    Repl::Rdma(t) => t.add_peer(p.id, addr).await,
                }
                peer_ids.push(p.id);
            }
        } else {
            // Fallback: infer ids from order (1..N+1). Use with care.
            for (i, p) in cfg.replication_peer_addrs().iter().enumerate() {
                let pid = (i as u64) + 1;
                if pid == node_id {
                    continue;
                }
                let addr = match p.parse::<SocketAddr>() {
                    Ok(a) => a,
                    Err(error) => {
                        logger_for("repl").warn_event(
                            "peer_rejected",
                            &[
                                ("node", pid.to_string()),
                                ("address", p.clone()),
                                ("error", error.to_string()),
                            ],
                        );
                        continue;
                    }
                };
                match &repl {
                    Repl::Tcp(t) => t.add_peer(pid, addr).await,
                    Repl::Udp(t) => t.add_peer(pid, addr).await,
                    #[cfg(feature = "rdma")]
                    Repl::Rdma(t) => t.add_peer(pid, addr).await,
                }
                peer_ids.push(pid);
            }
        }
        peer_ids.sort_unstable();
        peer_ids.dedup();
        if peer_ids.is_empty() {
            logger_for("repl").info_event("peers_configured", &[("count", "0".to_owned())]);
        } else {
            logger_for("repl")
                .info_event("peers_configured", &[("count", peer_ids.len().to_string())]);
        }

        // Instantiate protocol engine
        let proto_name = cfg.replication_protocol();
        let (proto, adapter, peers_for_handler): (
            Arc<dyn chaapar_smartnic::ReplicationEngine<K, V, L, B> + Send + Sync>,
            Arc<dyn chaapar_core::ProtocolAdapter<K, V> + Send + Sync>,
            Arc<Vec<u64>>,
        ) = match proto_name.as_str() {
            "craq" => {
                let head_id = cfg.craq_head_id().unwrap_or(1);
                let tail_id = cfg.craq_tail_id().unwrap_or(head_id);
                let pred = cfg
                    .craq_predecessor_id()
                    .and_then(|x| if x == 0 { None } else { Some(x) });
                let succ = cfg
                    .craq_successor_id()
                    .and_then(|x| if x == 0 { None } else { Some(x) });
                let tr: Arc<dyn chaapar_core::Transport<K, V> + Send + Sync> = match &repl {
                    Repl::Tcp(t) => t.clone(),
                    Repl::Udp(t) => t.clone(),
                    #[cfg(feature = "rdma")]
                    Repl::Rdma(t) => t.clone(),
                };
                let craq = Craq::<K, V, L, B>::new(
                    CraqConfig {
                        node_id,
                        head_id,
                        tail_id,
                        predecessor_id: pred,
                        successor_id: succ,
                    },
                    tr,
                    cache.clone(),
                );
                let engine: Arc<dyn chaapar_smartnic::ReplicationEngine<K, V, L, B> + Send + Sync> =
                    craq.clone();
                let adapter: Arc<dyn chaapar_core::ProtocolAdapter<K, V> + Send + Sync> = craq;
                (engine, adapter, Arc::new(peer_ids.clone()))
            }
            "raft" => {
                let raft = Raft::<K, V, L, B>::new(node_id, cache.clone());
                let engine: Arc<dyn chaapar_smartnic::ReplicationEngine<K, V, L, B> + Send + Sync> =
                    raft.clone();
                let adapter: Arc<dyn chaapar_core::ProtocolAdapter<K, V> + Send + Sync> = raft;
                (engine, adapter, Arc::new(peer_ids.clone()))
            }
            "zab" => {
                let leader_id = cfg.zab_leader_id();
                let zab = Zab::<K, V, L, B>::new(ZabConfig { node_id, leader_id }, cache.clone());
                if node_id == leader_id {
                    // filled below via overlay
                }
                let engine: Arc<dyn chaapar_smartnic::ReplicationEngine<K, V, L, B> + Send + Sync> =
                    zab.clone();
                let adapter: Arc<dyn chaapar_core::ProtocolAdapter<K, V> + Send + Sync> = zab;
                (engine, adapter, Arc::new(peer_ids.clone()))
            }
            "multipaxos" => {
                let leader_id = cfg.multipaxos_leader_id();
                let ballot = cfg.multipaxos_ballot();
                let mp = MultiPaxos::<K, V, L, B>::new(
                    MultiPaxosConfig {
                        node_id,
                        leader_id,
                        ballot,
                    },
                    cache.clone(),
                );
                let engine: Arc<dyn chaapar_smartnic::ReplicationEngine<K, V, L, B> + Send + Sync> =
                    mp.clone();
                let adapter: Arc<dyn chaapar_core::ProtocolAdapter<K, V> + Send + Sync> = mp;
                (engine, adapter, Arc::new(peer_ids.clone()))
            }
            _ => {
                let hermes = Hermes::<K, V, L, B>::new(node_id, cache.clone());
                let engine: Arc<dyn chaapar_smartnic::ReplicationEngine<K, V, L, B> + Send + Sync> =
                    hermes.clone();
                let adapter: Arc<dyn chaapar_core::ProtocolAdapter<K, V> + Send + Sync> = hermes;
                (engine, adapter, Arc::new(peer_ids.clone()))
            }
        };

        let versioned = VersionedCacheFactory::build::<K, V, L, B>(cfg.cache_shards());
        let mut ctrl = ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
            proto,
            adapter,
            versioned,
            Some(lm),
        );
        ctrl.set_node_id(node_id);
        if proto_name == "hermes"
            || proto_name == "raft"
            || proto_name == "zab"
            || proto_name == "multipaxos"
        {
            ctrl.overlay.set_out_edges(node_id, peer_ids.clone());
        }

        let tr_any: Arc<dyn chaapar_core::Transport<K, V> + Send + Sync> = match repl {
            Repl::Tcp(t) => t,
            Repl::Udp(t) => t,
            #[cfg(feature = "rdma")]
            Repl::Rdma(t) => t,
        };

        logger_for("main").info_event(
            "controller_start",
            &[
                ("node", node_id.to_string()),
                ("protocol", proto_name.clone()),
                ("address", cfg.bind()),
                ("role", "controller".to_owned()),
            ],
        );

        RequestHandler::<K, V, L, B>::with_controller(
            cache,
            Arc::new(ctrl),
            tr_any,
            peers_for_handler,
            Some(ds_dyn.clone()),
        )
    };
    let handler = handler
        .with_shards(cfg.cache_shards())
        .with_cache_enabled(!disable_cache);
    handler.serve_with_config(&cfg).await
}

async fn run_waverunner(cfg: AppConfig) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let spec = cfg
        .waverunner
        .clone()
        .ok_or("Waverunner mode requires a [waverunner] section")?;
    let node_id = spec.node_id;
    let replica_transport: Arc<dyn Transport<K, V> + Send + Sync> = match spec.transport.as_str() {
        "udp" => build_udp_transport(&spec).await?,
        "bf3-dpdk" => build_dpdk_transport(&spec).await?,
        other => return Err(format!("unsupported Waverunner transport {other}").into()),
    };
    logger_for("waverunner").info(format!(
        "replication transport={} node_id={}",
        spec.transport, node_id
    ));

    let mut replica_ids: Vec<_> = spec.peers.iter().map(|peer| peer.id).collect();
    if !replica_ids.contains(&node_id) {
        replica_ids.push(node_id);
    }
    replica_ids.sort_unstable();
    replica_ids.dedup();

    let mut leader_channels = Vec::with_capacity(spec.shard_count);
    let mut follower_channels = Vec::with_capacity(spec.shard_count);
    let host_addr: SocketAddr = spec.host_bind.parse()?;
    for _ in 0..spec.shard_count {
        leader_channels.push(Arc::new(Mutex::new(
            WaverunnerHostClient::connect(host_addr, spec.host_channel_capacity).await?,
        )));
        follower_channels.push(Arc::new(Mutex::new(
            WaverunnerHostClient::connect(host_addr, spec.host_channel_capacity).await?,
        )));
    }

    let states: Vec<_> = spec
        .leader_by_shard
        .iter()
        .enumerate()
        .map(|(shard, leader_id)| {
            WaverunnerShard::new(shard as u32, node_id, *leader_id, replica_ids.clone(), 1)
        })
        .collect();
    let follower_states = states.clone();
    let (ack_router, ack_senders) = WaverunnerAckRouter::new(spec.shard_count, 1024);
    let leader = Arc::new(WaverunnerLeader::new(
        states,
        replica_transport.clone(),
        ack_router,
        leader_channels,
    ));
    let follower = Arc::new(WaverunnerFollower::new(follower_states, follower_channels));
    follower.spawn_response_drains();
    tokio::spawn(async move {
        if let Err(error) =
            run_replica_dispatch(replica_transport, follower, ack_senders, spec.shard_count).await
        {
            logger_for("waverunner")
                .error_event("replica_dispatch_stopped", &[("error", error.to_string())]);
        }
    });

    let handler = Arc::new(WaverunnerRequestHandler::new(
        node_id,
        spec.leader_by_shard,
        leader,
    )?);
    let client_bind: SocketAddr = spec.client_bind.parse()?;
    let client_addr = handler
        .serve_tcp(client_bind, cfg.client_proto() == "bincode")
        .await?;
    logger_for("waverunner").info_event(
        "client_endpoint_bound",
        &[("address", client_addr.to_string())],
    );
    std::future::pending::<()>().await;
    Ok(())
}

async fn build_udp_transport(
    spec: &chaapar_smartnic::config::Waverunner,
) -> Result<Arc<dyn Transport<K, V> + Send + Sync>, Box<dyn std::error::Error + Send + Sync>> {
    let replication_bind: SocketAddr = spec.replication_bind.parse()?;
    let (transport, local_addr) =
        chaapar_smartnic::UdpTransport::<K, V>::bind(spec.node_id, replication_bind).await?;
    for peer in &spec.peers {
        if peer.id == spec.node_id {
            continue;
        }
        transport
            .add_peer(peer.id, peer.addr.parse::<SocketAddr>()?)
            .await;
    }
    logger_for("waverunner").info(format!("UDP replication bound at {local_addr}"));
    Ok(transport)
}

#[cfg(feature = "bf3-dpdk")]
async fn build_dpdk_transport(
    spec: &chaapar_smartnic::config::Waverunner,
) -> Result<Arc<dyn Transport<K, V> + Send + Sync>, Box<dyn std::error::Error + Send + Sync>> {
    let settings = spec
        .dpdk
        .as_ref()
        .ok_or("transport=bf3-dpdk requires a [waverunner.dpdk] section")?;
    let transport = chaapar_smartnic::waverunner::DpdkTransport::<K, V>::start(
        spec.node_id,
        spec.shard_count as u32,
        settings,
    )
    .await?;
    Ok(transport)
}

#[cfg(not(feature = "bf3-dpdk"))]
async fn build_dpdk_transport(
    _spec: &chaapar_smartnic::config::Waverunner,
) -> Result<Arc<dyn Transport<K, V> + Send + Sync>, Box<dyn std::error::Error + Send + Sync>> {
    Err("bf3-dpdk requires chaapar-smartnic feature 'bf3-dpdk'".into())
}

/* chaapar-controller.rs ends here */
