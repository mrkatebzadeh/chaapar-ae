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

use super::host_channel::WaverunnerHostClient;
use super::leader::WaverunnerError;
use super::state::WaverunnerShard;
use chaapar_core::waverunner_protocol::{
    WaverunnerAppend, WaverunnerHostEvent, WaverunnerOperation, WaverunnerReplicaMessage,
};
use std::sync::Arc;
use tokio::sync::Mutex;

pub struct WaverunnerFollower<const K: usize, const V: usize> {
    shards: Vec<Mutex<WaverunnerShard<K, V>>>,
    host_channels: Vec<Arc<Mutex<WaverunnerHostClient<K, V>>>>,
}

impl<const K: usize, const V: usize> WaverunnerFollower<K, V> {
    pub fn new(
        shards: Vec<WaverunnerShard<K, V>>,
        host_channels: Vec<Arc<Mutex<WaverunnerHostClient<K, V>>>>,
    ) -> Self {
        Self {
            shards: shards.into_iter().map(Mutex::new).collect(),
            host_channels,
        }
    }

    pub fn spawn_response_drains(&self) {
        let _ = self.spawn_response_drains_with_handles();
    }

    pub fn spawn_response_drains_with_handles(&self) -> Vec<tokio::task::JoinHandle<()>> {
        let mut drains = Vec::with_capacity(self.host_channels.len());
        for channel in &self.host_channels {
            let channel = channel.clone();
            drains.push(tokio::spawn(async move {
                loop {
                    let response = {
                        let channel = channel.lock().await;
                        channel.recv()
                    }
                    .await;
                    if response.is_err() {
                        break;
                    }
                }
            }));
        }
        drains
    }

    pub async fn handle_append(
        &self,
        shard: u32,
        append: WaverunnerAppend<K, V>,
    ) -> Result<WaverunnerReplicaMessage<K, V>, WaverunnerError> {
        let index = shard as usize;
        let state_mutex = self
            .shards
            .get(index)
            .ok_or(WaverunnerError::InvalidShard(shard))?;
        let host_channel = self
            .host_channels
            .get(index)
            .ok_or(WaverunnerError::InvalidShard(shard))?;
        let mut state = state_mutex.lock().await;
        let follower_id = state.node_id;

        if append.leader_id != state.leader_id || append.term < state.current_term {
            return Ok(reject(&state, &append));
        }

        let duplicate =
            append.index == state.last_log_index && append.prev_log_index + 1 == append.index;
        if !duplicate
            && (append.prev_log_index != state.last_log_index
                || append.prev_log_term != state.last_log_term
                || append.index != state.last_log_index + 1)
        {
            return Ok(reject(&state, &append));
        }

        if !duplicate {
            if host_channel
                .lock()
                .await
                .send(WaverunnerHostEvent::Append(append.clone()))
                .await
                .is_err()
            {
                return Ok(reject(&state, &append));
            }
            state.current_term = append.term;
            state.last_log_index = append.index;
            state.last_log_term = append.term;
            state.pending.insert(append.index, append.operation.clone());
            state.match_index.insert(follower_id, append.index);
        }

        let should_commit = append.leader_commit > state.commit_index;
        let commit_index = append.leader_commit.min(append.index);
        drop(state);
        if should_commit {
            if host_channel
                .lock()
                .await
                .send(WaverunnerHostEvent::Commit {
                    shard: append.shard,
                    commit_index,
                })
                .await
                .is_err()
            {
                return Ok(WaverunnerReplicaMessage::AppendReject {
                    shard: append.shard,
                    term: append.term,
                    follower_id,
                    match_index: append.index.saturating_sub(1),
                    append_index: append.index,
                    request_id: operation_request_id(&append.operation),
                });
            }
            state_mutex.lock().await.apply_commit(commit_index);
        }

        Ok(WaverunnerReplicaMessage::AppendAck {
            shard: append.shard,
            term: append.term,
            follower_id,
            match_index: append.index,
            request_id: operation_request_id(&append.operation),
        })
    }
}

fn reject<const K: usize, const V: usize>(
    state: &WaverunnerShard<K, V>,
    append: &WaverunnerAppend<K, V>,
) -> WaverunnerReplicaMessage<K, V> {
    WaverunnerReplicaMessage::AppendReject {
        shard: state.shard,
        term: state.current_term,
        follower_id: state.node_id,
        match_index: state.last_log_index,
        append_index: append.index,
        request_id: operation_request_id(&append.operation),
    }
}

fn operation_request_id<const K: usize, const V: usize>(
    operation: &WaverunnerOperation<K, V>,
) -> u64 {
    match operation {
        WaverunnerOperation::Get { request_id, .. }
        | WaverunnerOperation::Put { request_id, .. } => *request_id,
    }
}
