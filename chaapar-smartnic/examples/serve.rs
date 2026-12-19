/* serve.rs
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

use chaapar_core::logging::{init, logger_for, Level};
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_smartnic::{
    cache::{CacheBackendKind, CacheFactory},
    log_manager::LogManager,
    request_handler::RequestHandler,
    AppConfig,
};
use std::env;
use std::sync::Arc;
use tokio::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    const K: usize = KEY_SIZE;
    const V: usize = VALUE_SIZE;
    const B: usize = 4096;
    const L: usize = B * 16;

    // Prefer env-based levels; fallback to Info
    init(Level::Info);
    let cache = CacheFactory::build::<chaapar_core::Key<K>, chaapar_core::Value<V>, L, B>(
        CacheBackendKind::CacheTable,
        8,
    );

    let ds_addr =
        env::var("CHAAPAR_DATASTORE_MANAGER_ADDR").unwrap_or_else(|_| "127.0.0.1:7777".to_string());
    let ds = Arc::new(chaapar_host::DatastoreClient::<K, V>::new(ds_addr));
    let sink: Arc<dyn chaapar_smartnic::log_manager::WriteSink<K, V>> = ds.clone();
    let wb = LogManager::<K, V>::new(8, 1024, 32, Duration::from_millis(1), sink, None);
    let rh = RequestHandler::<K, V, L, B>::with_writeback_and_datastore(cache, wb, ds);
    logger_for("main").info("starting server");
    // Load config if present (chaapar.toml), otherwise default
    let cfg = AppConfig::load_from(Some("chaapar.toml"));
    rh.serve_with_config(&cfg).await
}

/* serve.rs ends here */
