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

use serde::Deserialize;

#[derive(Debug, Deserialize, Clone)]
pub struct ClientConfig {
    pub mode: Option<String>,            // "Waverunner" for fixed shard leaders
    pub network: Option<String>,         // "tcp" | "udp" | "unix"
    pub client_protocol: Option<String>, // "json" | "bincode"
    pub replicas: Vec<String>,           // addresses or unix paths
    pub shards: Option<usize>,           // one endpoint per shard
    pub shard_leaders: Option<Vec<String>>, // Waverunner leader endpoint per shard
    pub epoch: Option<u64>,              // expected configuration epoch
    pub selector: Option<String>,        // "any" | "round_robin" | "all"
    pub workload: WorkloadConf,
    pub concurrency: Option<usize>, // number of concurrent tasks
    pub duration_secs: Option<u64>, // run duration
}

#[derive(Debug, Deserialize, Clone)]
pub struct WorkloadConf {
    pub kind: String, // "A" | "B" | "C"
    pub keyspace: Option<u64>,
    pub value_size: Option<usize>,
    pub read_pct: Option<u8>, // override percentages if provided
    pub write_pct: Option<u8>,
    pub distribution: Option<String>, // "uniform" | "zipfian" | "latest"
}

impl ClientConfig {
    pub fn load_from(path: &str) -> Self {
        let s = std::fs::read_to_string(path).expect("failed to read client config");
        toml::from_str::<ClientConfig>(&s).expect("invalid client config")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_from_parses_config() {
        let dir = std::env::temp_dir();
        let path = dir.join(format!("client_cfg_{}.toml", std::process::id()));
        let toml = r#"
mode = "Waverunner"
replicas = ["127.0.0.1:9000"]
shard_leaders = ["127.0.0.1:9100"]

[workload]
kind = "A"
keyspace = 1000
value_size = 8
"#;
        std::fs::write(&path, toml.as_bytes()).expect("write temp config");
        let cfg = ClientConfig::load_from(path.to_str().unwrap());
        assert_eq!(cfg.replicas.len(), 1);
        assert_eq!(cfg.mode.as_deref(), Some("Waverunner"));
        assert_eq!(cfg.shard_leaders.as_ref().unwrap().len(), 1);
        assert_eq!(cfg.workload.kind, "A");
        assert_eq!(cfg.workload.keyspace, Some(1000));
        assert_eq!(cfg.workload.value_size, Some(8));
        let _ = std::fs::remove_file(path);
    }
}

/* config.rs ends here */
