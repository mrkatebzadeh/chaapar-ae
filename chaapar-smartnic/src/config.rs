/* config.rs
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

use crate::cache::CacheBackendKind;
use chaapar_core::net::adaptor::NetProtocol;
use chaapar_core::net::host::HostProtocol;
use serde::Deserialize;
use std::collections::BTreeSet;
use std::str::FromStr;

#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionMode {
    Chaapar,
    Waverunner,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Waverunner {
    pub shard_count: usize,
    pub node_id: u64,
    pub peers: Vec<Peer>,
    pub leader_by_shard: Vec<u64>,
    pub replication_bind: String,
    pub host_bind: String,
    pub client_bind: String,
    pub transport: String,
    pub host_channel_capacity: usize,
    #[serde(default)]
    pub dpdk: Option<DpdkSettings>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Config {
    pub network: Network,
    pub client_protocol: Option<String>,
    pub replication: Option<Replication>,
    pub cache: Option<Cache>,
    pub datastore_manager: Option<DatastoreManager>,
    pub log: Option<Log>,
    pub craq: Option<Craq>,
    pub zab: Option<Zab>,
    pub multipaxos: Option<MultiPaxos>,
    pub node_id: Option<u64>,
    pub coordinator_id: Option<u64>,
    pub mode: Option<ExecutionMode>,
    pub waverunner: Option<Waverunner>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Network {
    pub protocol: Option<String>,
    pub bind: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Replication {
    pub protocol: Option<String>,
    pub transport: Option<String>,
    pub bind: Option<String>,
    pub peers: Option<Vec<Peer>>,
    pub peer_addrs: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Cache {
    pub shards: Option<usize>,
    pub backend: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct DatastoreManager {
    pub addr: Option<String>,
    pub transport: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Log {
    pub capacity: Option<usize>,
    pub batch_size: Option<usize>,
    pub batch_timeout_ms: Option<u64>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Peer {
    pub id: u64,
    pub addr: String,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct DpdkSettings {
    pub port_id: u16,
    pub rx_queue: u16,
    pub tx_queue: u16,
    pub queue_count: u16,
    pub rx_desc: u16,
    pub tx_desc: u16,
    pub mbuf_count: u32,
    pub mbuf_cache_size: u32,
    pub mtu: u16,
    pub eal_args: Vec<String>,
    pub peer_macs: Vec<DpdkPeer>,
}

impl Default for DpdkSettings {
    fn default() -> Self {
        Self {
            port_id: 0,
            rx_queue: 0,
            tx_queue: 0,
            queue_count: 1,
            rx_desc: 1024,
            tx_desc: 1024,
            mbuf_count: 8192,
            mbuf_cache_size: 256,
            mtu: 1500,
            eal_args: vec!["chaapar-controller".into()],
            peer_macs: Vec::new(),
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct DpdkPeer {
    pub id: u64,
    pub mac: String,
}

impl DpdkPeer {
    pub fn mac_bytes(&self) -> Result<[u8; 6], String> {
        let octets: Vec<_> = self.mac.split(':').collect();
        if octets.len() != 6 {
            return Err(format!(
                "peer {} MAC must contain six colon-separated octets",
                self.id
            ));
        }

        let mut mac = [0u8; 6];
        for (index, octet) in octets.iter().enumerate() {
            if octet.len() != 2 {
                return Err(format!(
                    "peer {} MAC octet {} must contain two hexadecimal digits",
                    self.id, index
                ));
            }
            mac[index] = u8::from_str_radix(octet, 16).map_err(|_| {
                format!(
                    "peer {} MAC octet {} is not valid hexadecimal",
                    self.id, index
                )
            })?;
        }
        Ok(mac)
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct Craq {
    pub head_id: Option<u64>,
    pub tail_id: Option<u64>,
    pub predecessor_id: Option<u64>,
    pub successor_id: Option<u64>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Zab {
    pub leader_id: Option<u64>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct MultiPaxos {
    pub leader_id: Option<u64>,
    pub ballot: Option<u64>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            network: Network {
                protocol: Some("tcp".into()),
                bind: Some("127.0.0.1:4000".into()),
            },
            client_protocol: Some("json".into()),
            replication: None,
            cache: None,
            datastore_manager: None,
            log: None,
            craq: None,
            zab: None,
            multipaxos: None,
            node_id: None,
            coordinator_id: Some(1),
            mode: None,
            waverunner: None,
        }
    }
}

/* config.rs ends here */

impl Config {
    pub fn load_from(path: Option<&str>) -> Self {
        if let Some(p) = path {
            match std::fs::read_to_string(p) {
                Ok(s) => match toml::from_str::<Config>(&s) {
                    Ok(cfg) if cfg.validate().is_ok() => cfg,
                    _ => Config::default(),
                },
                Err(_) => Config::default(),
            }
        } else {
            Config::default()
        }
    }

    pub fn load_from_file(path: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let s = std::fs::read_to_string(path)?;
        let cfg = toml::from_str::<Config>(&s)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.mode != Some(ExecutionMode::Waverunner) {
            return Ok(());
        }

        let Some(waverunner) = self.waverunner.as_ref() else {
            return Err(ConfigError::Invalid(
                "mode=Waverunner requires a [waverunner] section".into(),
            ));
        };
        if waverunner.shard_count == 0 {
            return Err(ConfigError::Invalid("shard_count must be positive".into()));
        }
        if waverunner.leader_by_shard.len() != waverunner.shard_count {
            return Err(ConfigError::Invalid(
                "leader_by_shard must contain one leader per shard".into(),
            ));
        }
        if waverunner.host_channel_capacity < 2 {
            return Err(ConfigError::Invalid(
                "host_channel_capacity must be at least 2".into(),
            ));
        }
        if !matches!(waverunner.transport.as_str(), "udp" | "bf3-dpdk") {
            return Err(ConfigError::Invalid(
                "transport must be udp or bf3-dpdk".into(),
            ));
        }

        let peer_ids: BTreeSet<_> = waverunner.peers.iter().map(|peer| peer.id).collect();
        if peer_ids.len() != waverunner.peers.len() {
            return Err(ConfigError::Invalid(
                "peers must have unique node IDs".into(),
            ));
        }
        let mut replica_ids = peer_ids;
        replica_ids.insert(waverunner.node_id);
        if replica_ids.len() != 3 {
            return Err(ConfigError::Invalid(
                "Waverunner requires exactly three replica IDs".into(),
            ));
        }
        if waverunner
            .leader_by_shard
            .iter()
            .any(|leader| !replica_ids.contains(leader))
        {
            return Err(ConfigError::Invalid(
                "every shard leader must be a configured replica".into(),
            ));
        }

        if waverunner.transport == "bf3-dpdk" {
            if waverunner.shard_count > 64 {
                return Err(ConfigError::Invalid(
                    "shard_count must be at most 64 for Waverunner DPDK flows".into(),
                ));
            }
            let Some(dpdk) = waverunner.dpdk.as_ref() else {
                return Err(ConfigError::Invalid(
                    "transport=bf3-dpdk requires a [waverunner.dpdk] section".into(),
                ));
            };
            if dpdk.queue_count == 0 {
                return Err(ConfigError::Invalid(
                    "DPDK queue_count must be greater than zero".into(),
                ));
            }
            if dpdk.rx_queue >= dpdk.queue_count || dpdk.tx_queue >= dpdk.queue_count {
                return Err(ConfigError::Invalid(
                    "DPDK queue id is outside queue_count".into(),
                ));
            }
            if dpdk.eal_args.is_empty() {
                return Err(ConfigError::Invalid(
                    "DPDK eal_args must contain at least one argument".into(),
                ));
            }
            if dpdk.mtu == 0 {
                return Err(ConfigError::Invalid(
                    "DPDK mtu must be greater than zero (it is the payload MTU)".into(),
                ));
            }
            if dpdk.mtu as usize > u16::MAX as usize - 14 {
                return Err(ConfigError::Invalid(
                    "DPDK mtu plus the Ethernet header must fit in a u16 frame length".into(),
                ));
            }

            let mut mac_ids = BTreeSet::new();
            let mut mac_values = BTreeSet::new();
            for peer in &dpdk.peer_macs {
                if !mac_ids.insert(peer.id) {
                    return Err(ConfigError::Invalid(
                        "DPDK peer_macs must have unique node IDs".into(),
                    ));
                }
                let mac = peer.mac_bytes().map_err(ConfigError::Invalid)?;
                if !mac_values.insert(mac) {
                    return Err(ConfigError::Invalid(
                        "DPDK peer_macs must have unique MAC bytes".into(),
                    ));
                }
                if !replica_ids.contains(&peer.id) {
                    return Err(ConfigError::Invalid(format!(
                        "DPDK peer MAC is configured for unknown node {}",
                        peer.id
                    )));
                }
            }
            for peer in &waverunner.peers {
                if peer.id != waverunner.node_id && !mac_ids.contains(&peer.id) {
                    return Err(ConfigError::Invalid(format!(
                        "missing DPDK MAC for remote peer {}",
                        peer.id
                    )));
                }
            }
        }
        Ok(())
    }
    pub fn net_protocol(&self) -> NetProtocol {
        match self.network.protocol.as_deref() {
            Some("tcp") | None => NetProtocol::Tcp,
            Some("udp") => NetProtocol::Udp,
            Some("unix") => NetProtocol::Unix,
            Some("rdma") => NetProtocol::Rdma,
            Some(_) => NetProtocol::Tcp,
        }
    }
    pub fn bind(&self) -> String {
        self.network
            .bind
            .clone()
            .unwrap_or_else(|| "127.0.0.1:4000".into())
    }
    pub fn client_proto(&self) -> String {
        self.client_protocol
            .clone()
            .unwrap_or_else(|| "json".into())
    }
    pub fn replication_transport(&self) -> NetProtocol {
        match self
            .replication
            .as_ref()
            .and_then(|r| r.transport.as_deref())
        {
            Some("tcp") | None => NetProtocol::Tcp,
            Some("udp") => NetProtocol::Udp,
            Some("unix") => NetProtocol::Unix,
            Some("rdma") => NetProtocol::Rdma,
            Some(_) => NetProtocol::Tcp,
        }
    }
    pub fn replication_bind(&self) -> Option<String> {
        self.replication.as_ref().and_then(|r| r.bind.clone())
    }
    pub fn replication_protocol(&self) -> String {
        self.replication
            .as_ref()
            .and_then(|r| r.protocol.clone())
            .unwrap_or_else(|| "hermes".into())
    }
    pub fn replication_peers(&self) -> Vec<Peer> {
        self.replication
            .as_ref()
            .and_then(|r| r.peers.clone())
            .unwrap_or_default()
    }
    pub fn replication_peer_addrs(&self) -> Vec<String> {
        self.replication
            .as_ref()
            .and_then(|r| r.peer_addrs.clone())
            .unwrap_or_default()
    }
    pub fn craq_head_id(&self) -> Option<u64> {
        self.craq.as_ref().and_then(|c| c.head_id)
    }
    pub fn craq_tail_id(&self) -> Option<u64> {
        self.craq.as_ref().and_then(|c| c.tail_id)
    }
    pub fn craq_predecessor_id(&self) -> Option<u64> {
        self.craq.as_ref().and_then(|c| c.predecessor_id)
    }
    pub fn craq_successor_id(&self) -> Option<u64> {
        self.craq.as_ref().and_then(|c| c.successor_id)
    }

    pub fn zab_leader_id(&self) -> u64 {
        self.zab
            .as_ref()
            .and_then(|z| z.leader_id)
            .unwrap_or_else(|| self.coordinator_id())
    }

    pub fn multipaxos_leader_id(&self) -> u64 {
        self.multipaxos
            .as_ref()
            .and_then(|m| m.leader_id)
            .unwrap_or_else(|| self.coordinator_id())
    }

    pub fn multipaxos_ballot(&self) -> u64 {
        self.multipaxos.as_ref().and_then(|m| m.ballot).unwrap_or(1)
    }

    pub fn cache_shards(&self) -> usize {
        self.cache.as_ref().and_then(|c| c.shards).unwrap_or(8)
    }

    pub fn cache_backend(&self) -> CacheBackendKind {
        self.cache
            .as_ref()
            .and_then(|c| c.backend.as_deref())
            .and_then(|name| CacheBackendKind::from_str(name).ok())
            .unwrap_or_default()
    }

    pub fn set_cache_backend(&mut self, backend: CacheBackendKind) {
        let backend_name = backend.as_str().to_string();
        match self.cache.as_mut() {
            Some(cache) => cache.backend = Some(backend_name),
            None => {
                self.cache = Some(Cache {
                    shards: None,
                    backend: Some(backend_name),
                });
            }
        }
    }

    pub fn datastore_manager_addr(&self) -> String {
        self.datastore_manager
            .as_ref()
            .and_then(|d| d.addr.clone())
            .unwrap_or_else(|| "127.0.0.1:7777".to_string())
    }

    pub fn datastore_manager_transport(&self) -> HostProtocol {
        match self
            .datastore_manager
            .as_ref()
            .and_then(|d| d.transport.as_deref())
        {
            Some("rdma") => HostProtocol::rdma(self.node_id()),
            _ => HostProtocol::Tcp,
        }
    }

    pub fn log_capacity(&self) -> usize {
        self.log.as_ref().and_then(|l| l.capacity).unwrap_or(1024)
    }

    pub fn log_batch_size(&self) -> usize {
        self.log.as_ref().and_then(|l| l.batch_size).unwrap_or(32)
    }

    pub fn log_batch_timeout_ms(&self) -> u64 {
        self.log
            .as_ref()
            .and_then(|l| l.batch_timeout_ms)
            .unwrap_or(1)
    }
    pub fn node_id(&self) -> u64 {
        self.node_id.unwrap_or(1)
    }
    pub fn coordinator_id(&self) -> u64 {
        self.coordinator_id.unwrap_or(1)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("invalid Waverunner configuration: {0}")]
    Invalid(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parse_config_toml() {
        let s = r#"
            [network]
            protocol = "unix"
            bind = "/tmp/chaapar.sock"
            client_protocol = "bincode"
            [replication]
            protocol = "craq"
            transport = "udp"
            bind = "127.0.0.1:5001"
            peer_addrs = ["127.0.0.1:5002", "127.0.0.1:5003"]
            [craq]
            head_id = 1
            tail_id = 3
            predecessor_id = 0
            successor_id = 2
            [zab]
            leader_id = 1
            [multipaxos]
            leader_id = 1
            ballot = 7
        "#;
        let cfg: Config = toml::from_str(s).unwrap();
        assert!(matches!(cfg.net_protocol(), NetProtocol::Unix));
        assert_eq!(cfg.bind(), "/tmp/chaapar.sock");
        assert_eq!(cfg.client_proto(), "json");
        assert!(matches!(cfg.replication_transport(), NetProtocol::Udp));
        assert_eq!(cfg.replication_bind().as_deref(), Some("127.0.0.1:5001"));
        assert_eq!(cfg.replication_peer_addrs().len(), 2);
        assert_eq!(cfg.replication_protocol(), "craq");
        assert_eq!(cfg.craq_head_id(), Some(1));
        assert_eq!(cfg.craq_tail_id(), Some(3));
        assert_eq!(cfg.zab_leader_id(), 1);
        assert_eq!(cfg.multipaxos_leader_id(), 1);
        assert_eq!(cfg.multipaxos_ballot(), 7);
        assert_eq!(cfg.cache_backend(), CacheBackendKind::CacheTable);
    }

    #[test]
    fn cache_backend_override() {
        let mut cfg = Config::default();
        assert!(matches!(cfg.cache_backend(), CacheBackendKind::CacheTable));
        cfg.set_cache_backend(CacheBackendKind::DashMap);
        assert!(matches!(cfg.cache_backend(), CacheBackendKind::DashMap));
    }

    #[test]
    fn node_id_prefers_explicit_over_env() {
        let mut cfg = Config {
            node_id: Some(7),
            ..Default::default()
        };
        assert_eq!(cfg.node_id(), 7);

        cfg.node_id = None;
        assert_eq!(cfg.node_id(), 1);
    }

    fn valid_waverunner_config(transport: &str) -> Config {
        toml::from_str(&format!(
            r#"
                mode = "Waverunner"
                [network]
                protocol = "tcp"
                bind = "127.0.0.1:4101"
                [waverunner]
                shard_count = 8
                node_id = 1
                peers = [
                    {{ id = 1, addr = "127.0.0.1:5101" }},
                    {{ id = 2, addr = "127.0.0.1:5102" }},
                    {{ id = 3, addr = "127.0.0.1:5103" }},
                ]
                leader_by_shard = [1, 2, 3, 1, 2, 3, 1, 2]
                replication_bind = "127.0.0.1:5101"
                host_bind = "127.0.0.1:6101"
                client_bind = "127.0.0.1:4101"
                transport = "{transport}"
                host_channel_capacity = 4096
            "#
        ))
        .expect("valid Waverunner config")
    }

    fn valid_dpdk_config() -> Config {
        let mut cfg = valid_waverunner_config("bf3-dpdk");
        let mut dpdk = DpdkSettings::default();
        dpdk.peer_macs = vec![
            DpdkPeer {
                id: 2,
                mac: "02:00:00:00:00:02".into(),
            },
            DpdkPeer {
                id: 3,
                mac: "02:00:00:00:00:03".into(),
            },
        ];
        cfg.waverunner.as_mut().unwrap().dpdk = Some(dpdk);
        cfg
    }

    #[test]
    fn valid_waverunner_config_is_accepted() {
        let cfg = valid_waverunner_config("udp");
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn waverunner_config_rejects_wrong_leader_count() {
        let mut cfg = valid_waverunner_config("udp");
        cfg.waverunner.as_mut().unwrap().leader_by_shard.pop();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn waverunner_config_rejects_duplicate_node_ids() {
        let mut cfg = valid_waverunner_config("udp");
        cfg.waverunner.as_mut().unwrap().peers[2].id = 2;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn waverunner_config_rejects_unsupported_transport() {
        let cfg = valid_waverunner_config("tcp");
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn valid_dpdk_section_is_accepted() {
        let dpdk: DpdkSettings = toml::from_str(
            r#"
                port_id = 1
                rx_queue = 0
                tx_queue = 1
                queue_count = 2
                rx_desc = 512
                tx_desc = 512
                mbuf_count = 4096
                mbuf_cache_size = 128
                mtu = 1500
                eal_args = ["chaapar-controller", "--file-prefix", "test"]
                peer_macs = [
                    { id = 2, mac = "02:00:00:00:00:02" },
                    { id = 3, mac = "02:00:00:00:00:03" },
                ]
            "#,
        )
        .expect("valid DPDK section");
        let mut cfg = valid_waverunner_config("bf3-dpdk");
        cfg.waverunner.as_mut().unwrap().dpdk = Some(dpdk);
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.waverunner.unwrap().dpdk.unwrap().queue_count, 2);
    }

    #[test]
    fn dpdk_transport_requires_settings() {
        let cfg = valid_waverunner_config("bf3-dpdk");
        assert!(matches!(
            cfg.validate(),
            Err(ConfigError::Invalid(message)) if message.contains("requires a [waverunner.dpdk] section")
        ));
    }

    #[test]
    fn dpdk_config_rejects_duplicate_peer_ids() {
        let mut cfg = valid_dpdk_config();
        cfg.waverunner
            .as_mut()
            .unwrap()
            .dpdk
            .as_mut()
            .unwrap()
            .peer_macs[1]
            .id = 2;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn dpdk_config_rejects_duplicate_mac_bytes() {
        let mut cfg = valid_dpdk_config();
        cfg.waverunner
            .as_mut()
            .unwrap()
            .dpdk
            .as_mut()
            .unwrap()
            .peer_macs[1]
            .mac = "02:00:00:00:00:02".into();
        assert!(matches!(
            cfg.validate(),
            Err(ConfigError::Invalid(message)) if message.contains("unique MAC")
        ));
    }

    #[test]
    fn dpdk_config_rejects_invalid_mac_text() {
        let mut cfg = valid_dpdk_config();
        cfg.waverunner
            .as_mut()
            .unwrap()
            .dpdk
            .as_mut()
            .unwrap()
            .peer_macs[0]
            .mac = "not-a-mac".into();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn dpdk_config_requires_each_remote_peer_mac() {
        let mut cfg = valid_dpdk_config();
        cfg.waverunner
            .as_mut()
            .unwrap()
            .dpdk
            .as_mut()
            .unwrap()
            .peer_macs
            .pop();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn dpdk_config_rejects_queue_outside_queue_count() {
        let mut cfg = valid_dpdk_config();
        cfg.waverunner
            .as_mut()
            .unwrap()
            .dpdk
            .as_mut()
            .unwrap()
            .rx_queue = 1;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn dpdk_config_rejects_zero_queues() {
        let mut cfg = valid_dpdk_config();
        cfg.waverunner
            .as_mut()
            .unwrap()
            .dpdk
            .as_mut()
            .unwrap()
            .queue_count = 0;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn dpdk_config_rejects_more_than_64_shards() {
        let mut cfg = valid_dpdk_config();
        let waverunner = cfg.waverunner.as_mut().unwrap();
        waverunner.shard_count = 65;
        waverunner.leader_by_shard = (0..65).map(|index| [1, 2, 3][index % 3]).collect();
        assert!(cfg.validate().is_err());
    }
}
