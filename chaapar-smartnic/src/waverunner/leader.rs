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

use super::host_channel::{WaverunnerHostClient, WaverunnerHostError};
use super::ingress::WaverunnerAckRouter;
use super::response_router::WaverunnerResponseBroker;
use super::state::{WaverunnerAction, WaverunnerShard};
use chaapar_core::transport::{Transport, TransportError};
use chaapar_core::types::{ClientResponse, Key, Message, NodeId, Value};
use chaapar_core::waverunner_protocol::{
    WaverunnerHostEvent, WaverunnerOperation, WaverunnerReplicaMessage,
};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{Mutex, MutexGuard};
use tokio::time::timeout;

const WAVERUNNER_OPERATION_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Debug, Error)]
pub enum WaverunnerError {
    #[error("invalid Waverunner shard {0}")]
    InvalidShard(u32),
    #[error("node {node_id} is not leader for shard {shard}; leader is {leader_id}")]
    NotLeader {
        shard: u32,
        node_id: NodeId,
        leader_id: NodeId,
    },
    #[error("Waverunner operation timed out for shard {shard}, request {request_id}")]
    Timeout { shard: u32, request_id: u64 },
    #[error("Waverunner shard {0} is unavailable after an unresolved append")]
    Unavailable(u32),
    #[error("Waverunner host channel failed: {0}")]
    Host(#[from] WaverunnerHostError),
    #[error("Waverunner replica transport failed: {0}")]
    Transport(#[from] TransportError),
    #[error("Waverunner follower {0} rejected the append")]
    SoftwareFallback(NodeId),
}

pub struct WaverunnerLeader<const K: usize, const V: usize> {
    shards: Vec<Mutex<WaverunnerShard<K, V>>>,
    operation_locks: Vec<Mutex<()>>,
    replica_transport: Arc<dyn Transport<K, V> + Send + Sync>,
    ack_router: WaverunnerAckRouter<K, V>,
    host_channels: Vec<Arc<Mutex<WaverunnerHostClient<K, V>>>>,
    response_brokers: Vec<WaverunnerResponseBroker<K, V>>,
}

impl<const K: usize, const V: usize> WaverunnerLeader<K, V> {
    pub fn new(
        shards: Vec<WaverunnerShard<K, V>>,
        replica_transport: Arc<dyn Transport<K, V> + Send + Sync>,
        ack_router: WaverunnerAckRouter<K, V>,
        host_channels: Vec<Arc<Mutex<WaverunnerHostClient<K, V>>>>,
    ) -> Self {
        let shard_count = shards.len();
        let response_brokers = host_channels
            .iter()
            .map(|channel| WaverunnerResponseBroker::spawn(channel.clone()))
            .collect();
        Self {
            shards: shards.into_iter().map(Mutex::new).collect(),
            operation_locks: (0..shard_count).map(|_| Mutex::new(())).collect(),
            replica_transport,
            ack_router,
            host_channels,
            response_brokers,
        }
    }

    pub async fn handle_client_put(
        &self,
        shard: u32,
        request_id: u64,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<(), WaverunnerError> {
        let _operation = self.lock_operation(shard).await?;
        let (_, commit_index) = self
            .replicate_to_majority(
                shard,
                request_id,
                WaverunnerOperation::Put {
                    request_id,
                    key,
                    value,
                },
            )
            .await?;
        self.send_commit(shard, commit_index).await
    }

    pub async fn handle_client_get(
        &self,
        shard: u32,
        request_id: u64,
        key: Key<K>,
    ) -> Result<ClientResponse<V>, WaverunnerError> {
        let _operation = self.lock_operation(shard).await?;
        let (append_index, commit_index) = self
            .replicate_to_majority(
                shard,
                request_id,
                WaverunnerOperation::Get { request_id, key },
            )
            .await?;
        let response = self
            .response_brokers
            .get(shard as usize)
            .ok_or(WaverunnerError::InvalidShard(shard))?
            .register(request_id, append_index)
            .await;
        self.send_commit(shard, commit_index).await?;
        match timeout(WAVERUNNER_OPERATION_TIMEOUT, response).await {
            Ok(Ok(Ok(response))) => Ok(response),
            Ok(Ok(Err(error))) => Err(WaverunnerError::Host(error)),
            Ok(Err(_)) => Err(WaverunnerError::Host(WaverunnerHostError::Closed)),
            Err(_) => Err(WaverunnerError::Timeout { shard, request_id }),
        }
    }

    async fn lock_operation(&self, shard: u32) -> Result<MutexGuard<'_, ()>, WaverunnerError> {
        let operation_lock = self
            .operation_locks
            .get(shard as usize)
            .ok_or(WaverunnerError::InvalidShard(shard))?;
        Ok(operation_lock.lock().await)
    }

    async fn replicate_to_majority(
        &self,
        shard: u32,
        request_id: u64,
        operation: WaverunnerOperation<K, V>,
    ) -> Result<(u64, u64), WaverunnerError> {
        let shard_index = shard as usize;
        let state_mutex = self
            .shards
            .get(shard_index)
            .ok_or(WaverunnerError::InvalidShard(shard))?;
        let host_channel = self
            .host_channels
            .get(shard_index)
            .ok_or(WaverunnerError::InvalidShard(shard))?;

        let (append, followers) = {
            let mut state = state_mutex.lock().await;
            if !state.is_leader() {
                return Err(WaverunnerError::NotLeader {
                    shard,
                    node_id: state.node_id,
                    leader_id: state.leader_id,
                });
            }
            if state.unavailable {
                return Err(WaverunnerError::Unavailable(shard));
            }
            let append = state.allocate_index(operation);
            if let Err(error) = host_channel
                .lock()
                .await
                .send(WaverunnerHostEvent::Append(append.clone()))
                .await
            {
                state.rollback_allocation(append.index);
                return Err(error.into());
            }
            (append, state.peers.clone())
        };

        for follower in followers {
            if follower == append.leader_id {
                continue;
            }
            if let Err(error) = self
                .replica_transport
                .send(
                    follower,
                    Message::Waverunner(WaverunnerReplicaMessage::Append(append.clone())),
                )
                .await
            {
                self.mark_unavailable(shard).await;
                return Err(error.into());
            }
        }

        loop {
            let acknowledgement =
                match timeout(WAVERUNNER_OPERATION_TIMEOUT, self.ack_router.recv(shard)).await {
                    Ok(Ok(acknowledgement)) => acknowledgement,
                    Ok(Err(error)) => {
                        self.mark_unavailable(shard).await;
                        return Err(error.into());
                    }
                    Err(_) => {
                        self.mark_unavailable(shard).await;
                        return Err(WaverunnerError::Timeout { shard, request_id });
                    }
                };
            match acknowledgement {
                Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
                    shard: ack_shard,
                    term,
                    follower_id,
                    match_index,
                    request_id: ack_request_id,
                }) if ack_shard == shard
                    && ack_request_id == request_id
                    && match_index == append.index =>
                {
                    let mut state = state_mutex.lock().await;
                    if state.record_ack(follower_id, term, ack_request_id, match_index) {
                        return Ok((append.index, state.commit_index));
                    }
                }
                Message::Waverunner(WaverunnerReplicaMessage::AppendReject {
                    shard: reject_shard,
                    term,
                    follower_id,
                    append_index: rejected_append_index,
                    request_id: reject_request_id,
                    ..
                }) if reject_shard == shard
                    && reject_request_id == request_id
                    && rejected_append_index == append.index =>
                {
                    if matches!(
                        state_mutex.lock().await.record_reject(
                            follower_id,
                            term,
                            reject_request_id,
                            rejected_append_index,
                        ),
                        WaverunnerAction::SoftwareFallback { .. }
                    ) {
                        self.mark_unavailable(shard).await;
                        return Err(WaverunnerError::SoftwareFallback(follower_id));
                    }
                }
                _ => {}
            }
        }
    }

    async fn send_commit(&self, shard: u32, commit_index: u64) -> Result<(), WaverunnerError> {
        let host_channel = self
            .host_channels
            .get(shard as usize)
            .ok_or(WaverunnerError::InvalidShard(shard))?;
        let result = host_channel
            .lock()
            .await
            .send(WaverunnerHostEvent::Commit {
                shard,
                commit_index,
            })
            .await;
        if result.is_err() {
            self.mark_unavailable(shard).await;
        }
        result.map_err(WaverunnerError::from)
    }

    async fn mark_unavailable(&self, shard: u32) {
        if let Some(state) = self.shards.get(shard as usize) {
            state.lock().await.mark_unavailable();
        }
    }
}
