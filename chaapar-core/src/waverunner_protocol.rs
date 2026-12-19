// Copyright (C) 2026 M.R. Siavash Katebzadeh <mr@katebzadeh.xyz>
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

use crate::types::{Key, NodeId, Value};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WaverunnerOperation<const K: usize, const V: usize> {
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaverunnerAppend<const K: usize, const V: usize> {
    pub shard: u32,
    pub term: u64,
    pub leader_id: NodeId,
    pub index: u64,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub leader_commit: u64,
    pub operation: WaverunnerOperation<K, V>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WaverunnerReplicaMessage<const K: usize, const V: usize> {
    Append(WaverunnerAppend<K, V>),
    AppendAck {
        shard: u32,
        term: u64,
        follower_id: NodeId,
        match_index: u64,
        request_id: u64,
    },
    AppendReject {
        shard: u32,
        term: u64,
        follower_id: NodeId,
        match_index: u64,
        append_index: u64,
        request_id: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WaverunnerHostEvent<const K: usize, const V: usize> {
    Append(WaverunnerAppend<K, V>),
    Commit { shard: u32, commit_index: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WaverunnerHostResponse<const V: usize> {
    GetResult {
        request_id: u64,
        append_index: u64,
        #[serde(with = "crate::types::serde_option_byte_array")]
        value: Option<Value<V>>,
    },
    HostError {
        request_id: u64,
        append_index: u64,
        message: String,
    },
}
