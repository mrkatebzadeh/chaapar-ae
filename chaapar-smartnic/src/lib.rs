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

#![feature(portable_simd)]

pub mod cache;
pub mod cachetable;
pub mod committed_log;
pub mod config;
pub mod configuration;
pub mod consensus;
pub mod controller;
pub mod fault_manager;
pub mod log_manager;
pub mod pending;
pub mod recovery;
pub mod request_handler;
pub mod sharded;
pub mod waverunner;

pub use cache::{
    CacheBackend, CacheBackendKind, CacheError, CacheFactory, CacheHandle, CacheLookup, NoCache,
    VersionedCache, VersionedCacheBackend, VersionedCacheFactory, VersionedCacheHandle,
};
pub use cachetable::CacheTable;
pub use chaapar_core::net::adaptor::{NetAdaptor, NetAdaptorAny, NetProtocol};
pub use chaapar_core::net::{tcp::TcpTransport, udp::UdpTransport};
pub use config::Config as AppConfig;
pub use consensus::{
    consensus_origin, run_replication_loop, run_replication_loop_with_fault_manager,
    versioned_consensus, Craq, CraqConfig, Hermes, MultiPaxos, MultiPaxosConfig, Raft,
    ReplicationEngine, Zab, ZabConfig,
};
pub use fault_manager::FaultManager;
pub use request_handler::RequestHandler;
pub use sharded::ShardedCache;

/* lib.rs ends here */
