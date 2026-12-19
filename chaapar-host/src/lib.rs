/* lib.rs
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

pub mod checkpoint;
pub mod config;
pub mod datastore;
pub mod manager;
pub mod recovery_log;
pub mod remote;
pub mod unix_backend;
pub mod waverunner_manager;

pub use datastore::{
    from_backend_config, from_backend_options, from_env, BackendOptions, Datastore, DatastoreError,
    DynDatastore, InMemoryDatastore, MemcachedDatastore, RedisDatastore, TiKvDatastore,
};

pub use remote::DatastoreClient;

/* lib.rs ends here */
