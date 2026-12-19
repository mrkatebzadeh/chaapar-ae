/* hermes_two_node.rs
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
};

use chaapar_core::logging::{init, logger_for, Level};
use chaapar_core::net::tcp::TcpTransport;
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::{ConfigurationEpoch, Transport};
use chaapar_smartnic::{
    cache::{CacheBackendKind, CacheFactory, VersionedCacheFactory},
    controller::ConsistencyControllerDyn,
    run_replication_loop_with_fault_manager, FaultManager, Hermes,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    const K: usize = KEY_SIZE;
    const V: usize = VALUE_SIZE;
    const B: usize = 256;
    const L: usize = B * 16;

    init(Level::Info);

    // Build transports for two nodes
    let addr1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let (t1, a1) = TcpTransport::<K, V>::bind(1, addr1).await?;
    let addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let (t2, a2) = TcpTransport::<K, V>::bind(2, addr2).await?;
    t1.add_peer(2, a2).await;
    t2.add_peer(1, a1).await;

    // Small delay to ensure connections are established
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Caches
    let cache1 = CacheFactory::build::<chaapar_core::Key<K>, chaapar_core::Value<V>, L, B>(
        CacheBackendKind::CacheTable,
        4,
    );
    let cache2 = CacheFactory::build::<chaapar_core::Key<K>, chaapar_core::Value<V>, L, B>(
        CacheBackendKind::CacheTable,
        4,
    );

    // Protocols
    let h1 = Hermes::<K, V, L, B>::new(1, cache1.clone());
    let h2 = Hermes::<K, V, L, B>::new(2, cache2.clone());

    // Controllers
    let c1 = Arc::new(ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        h1.clone(),
        h1,
        VersionedCacheFactory::build::<K, V, L, B>(4),
        None,
    ));
    let _c2 = Arc::new(ConsistencyControllerDyn::<K, V, L, B>::new_versioned(
        h2.clone(),
        h2.clone(),
        VersionedCacheFactory::build::<K, V, L, B>(4),
        None,
    ));

    tokio::spawn(run_replication_loop_with_fault_manager::<K, V, L, B>(
        h2,
        t2.clone(),
        Arc::new(FaultManager::new(2, ConfigurationEpoch::ZERO)),
    ));

    // Node 1 performs a PUT using Hermes invalidation to node 2
    logger_for("demo").info("node1: propose_put key=demo value=v1");
    let t1_any: Arc<dyn Transport<K, V> + Send + Sync> = t1.clone();
    let mut key = [0u8; K];
    key[..4].copy_from_slice(b"demo");
    let mut val = [0u8; V];
    val[..2].copy_from_slice(b"v1");
    c1.handle_put(key, val, &t1_any, &[2]).await?;
    logger_for("demo").info(format!("node1 cache get= {:?}", cache1.get(&key)));

    // Demonstrate a GET via controller (Hermes propose_get is a no-op, read from cache)
    let _ = c1.handle_get(key, &t1_any, &[2]).await?;
    logger_for("demo").info("demo complete");

    Ok(())
}

/* hermes_two_node.rs ends here */
