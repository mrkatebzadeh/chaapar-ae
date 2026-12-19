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

use chaapar_core::net::host::HostProtocol;
use serde::Deserialize;
use std::collections::HashMap;
use std::net::SocketAddr;

#[derive(Debug, Deserialize, Clone)]
pub struct DatastoreManagerConfig {
    pub bind: String,
    pub protocol: Option<String>,
    pub recovery_log: Option<String>,
    pub node_id: Option<u64>,
    pub unix_socket: Option<String>,
    pub backend: Backend,
}

#[derive(Debug, Deserialize, Clone)]
pub struct Backend {
    pub kind: String,
    #[serde(default)]
    pub redis_url: Option<String>,
    #[serde(default)]
    pub memcached_url: Option<String>,
    #[serde(default)]
    pub pd_url: Option<String>,
}

impl Backend {
    pub fn options_map(&self) -> HashMap<String, String> {
        let mut opts = HashMap::new();

        if let Some(url) = &self.redis_url {
            opts.insert("redis_url".into(), url.clone());
        }
        if let Some(url) = &self.memcached_url {
            opts.insert("memcached_url".into(), url.clone());
        }
        if let Some(url) = &self.pd_url {
            opts.insert("pd_url".into(), url.clone());
        }
        opts
    }
}

impl DatastoreManagerConfig {
    pub fn load_from(path: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let s = std::fs::read_to_string(path)?;
        let cfg = toml::from_str::<DatastoreManagerConfig>(&s)?;
        Ok(cfg)
    }

    pub fn bind_addr(&self) -> Result<SocketAddr, Box<dyn std::error::Error + Send + Sync>> {
        Ok(self.bind.parse()?)
    }

    pub fn transport(&self) -> HostProtocol {
        match self.protocol.as_deref() {
            Some("rdma") => HostProtocol::rdma(self.node_id.unwrap_or(0)),
            _ => HostProtocol::Tcp,
        }
    }
}

/* config.rs ends here */
