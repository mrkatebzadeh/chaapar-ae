/* backends.rs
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

use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use std::time::Duration;

#[tokio::main]
async fn main() {
    const K: usize = KEY_SIZE;
    const V: usize = VALUE_SIZE;

    println!("Chaapar Host Datastore Backend Demo");
    println!(
        "CHAAPAR_DATASTORE = {:?}",
        std::env::var("CHAAPAR_DATASTORE").ok()
    );
    println!("REDIS_URL = {:?}", std::env::var("REDIS_URL").ok());
    println!("MEMCACHED_URL = {:?}", std::env::var("MEMCACHED_URL").ok());

    match chaapar_host::datastore::from_env::<K, V>().await {
        Ok(ds) => {
            let mut key = [0u8; K];
            key[..8].copy_from_slice(b"example-");
            let mut val = [0u8; V];
            val[..13].copy_from_slice(b"example-value");
            match ds.put(key, val).await {
                Ok(()) => println!("PUT ok"),
                Err(e) => {
                    eprintln!("PUT failed: {e}");
                    return;
                }
            }
            // Small delay to account for networked backends
            tokio::time::sleep(Duration::from_millis(10)).await;
            match ds.get(&key).await {
                Ok(Some(v)) => println!("GET ok: {:?}", String::from_utf8_lossy(&v[..13])),
                Ok(None) => println!("GET miss"),
                Err(e) => eprintln!("GET failed: {e}"),
            }
        }
        Err(e) => eprintln!("Failed to initialize datastore: {e}"),
    }
}

/* backends.rs ends here */
