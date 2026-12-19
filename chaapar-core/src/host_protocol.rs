/* host_protocol.rs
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

use crate::semantics::{CommittedOperation, MaterializationProgress};
use crate::types::{Key, Value};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvPair<const K: usize, const V: usize> {
    #[serde(with = "crate::types::serde_byte_array")]
    pub key: Key<K>,
    #[serde(with = "crate::types::serde_byte_array")]
    pub value: Value<V>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HostRequest<const K: usize, const V: usize> {
    Get {
        request_id: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
    },
    Put {
        request_id: u64,
        #[serde(with = "crate::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "crate::types::serde_byte_array")]
        value: Value<V>,
    },
    PutBatch {
        request_id: u64,
        items: Vec<KvPair<K, V>>,
    },
    ApplyBatch {
        request_id: u64,
        operations: Vec<CommittedOperation<K, V>>,
    },
    Ping {
        request_id: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HostResponse<const K: usize, const V: usize> {
    Get {
        request_id: u64,
        #[serde(with = "crate::types::serde_option_byte_array")]
        value: Option<Value<V>>,
    },
    GetError {
        request_id: u64,
        error: String,
    },
    Put {
        request_id: u64,
        ok: bool,
        err: Option<String>,
    },
    PutBatch {
        request_id: u64,
        ok: bool,
        err: Option<String>,
    },
    Applied {
        request_id: u64,
        progress: Vec<MaterializationProgress>,
    },
    ApplyError {
        request_id: u64,
        error: String,
    },
    Pong {
        request_id: u64,
    },
}

/* host_protocol.rs ends here */
