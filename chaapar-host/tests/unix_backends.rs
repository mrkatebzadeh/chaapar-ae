/* unix_backends.rs
 *
 * Author: M.R.Siavash Katebzadeh <mr@katebzadeh.xyz>
 * Keywords: Rust
 * Version: 0.0.1
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation; either version 3 of the License, or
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

use chaapar_host::unix_backend::{spawn_unix_backend, UnixDatastoreClient};
use chaapar_host::InMemoryDatastore;
use std::sync::Arc;

#[tokio::test]
async fn in_memory_backend_roundtrips_over_unix_socket() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("backend.sock");
    let server = spawn_unix_backend(&path, Arc::new(InMemoryDatastore::<8, 47>::new()))
        .await
        .unwrap();
    let client = UnixDatastoreClient::<8, 47>::connect(&path).await.unwrap();
    client.put([1; 8], [2; 47]).await.unwrap();
    assert_eq!(client.get(&[1; 8]).await.unwrap(), Some([2; 47]));
    server.shutdown().await;
}
