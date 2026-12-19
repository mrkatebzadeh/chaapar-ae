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

use super::follower::WaverunnerFollower;
use super::request_handler::waverunner_shard_for;
use chaapar_core::logging::logger_for;
use chaapar_core::transport::{ReceivedMessage, Transport, TransportError};
use chaapar_core::types::Message;
use chaapar_core::waverunner_protocol::{WaverunnerOperation, WaverunnerReplicaMessage};
use std::sync::Arc;
use tokio::sync::{broadcast, Mutex};

pub struct WaverunnerAckRouter<const K: usize, const V: usize> {
    receivers: Vec<Mutex<broadcast::Receiver<Message<K, V>>>>,
}

impl<const K: usize, const V: usize> WaverunnerAckRouter<K, V> {
    pub fn new(
        shard_count: usize,
        capacity: usize,
    ) -> (Self, Vec<broadcast::Sender<Message<K, V>>>) {
        let mut receivers = Vec::with_capacity(shard_count);
        let mut senders = Vec::with_capacity(shard_count);
        for _ in 0..shard_count {
            let (sender, receiver) = broadcast::channel(capacity.max(1));
            senders.push(sender);
            receivers.push(Mutex::new(receiver));
        }
        (Self { receivers }, senders)
    }

    pub async fn recv(&self, shard: u32) -> Result<Message<K, V>, TransportError> {
        let receiver = self
            .receivers
            .get(shard as usize)
            .ok_or_else(|| TransportError::Network(format!("invalid Waverunner shard {shard}")))?;
        match receiver.lock().await.recv().await {
            Ok(message) => Ok(message),
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                Err(TransportError::Network(format!(
                    "Waverunner acknowledgement queue for shard {shard} overflow/backpressure: dropped {skipped} messages"
                )))
            }
            Err(broadcast::error::RecvError::Closed) => Err(TransportError::Network(format!(
                "Waverunner acknowledgement queue for shard {shard} closed"
            ))),
        }
    }
}

pub async fn run_replica_dispatch<const K: usize, const V: usize>(
    transport: Arc<dyn Transport<K, V> + Send + Sync>,
    follower: Arc<WaverunnerFollower<K, V>>,
    acknowledgements: Vec<broadcast::Sender<Message<K, V>>>,
    shard_count: usize,
) -> Result<(), TransportError> {
    loop {
        let ReceivedMessage { source, message } = match transport.recv_authenticated().await {
            Ok(received) => received,
            Err(TransportError::Recoverable(error)) => {
                logger_for("waverunner").warn(format!(
                    "discarding recoverable replica transport traffic: {error}"
                ));
                continue;
            }
            Err(error) => return Err(error),
        };
        match message {
            Message::Waverunner(WaverunnerReplicaMessage::Append(append)) => {
                if append.leader_id != source {
                    logger_for("waverunner").warn(format!(
                        "discarding append with source {source} claiming leader {}",
                        append.leader_id
                    ));
                    continue;
                }
                let shard = match &append.operation {
                    WaverunnerOperation::Get { key, .. } | WaverunnerOperation::Put { key, .. } => {
                        waverunner_shard_for(key, shard_count)
                    }
                };
                if shard != append.shard {
                    logger_for("waverunner").warn(format!(
                        "discarding append with shard {} for key-hash shard {shard}",
                        append.shard
                    ));
                    continue;
                }
                let result = follower
                    .handle_append(shard, append.clone())
                    .await
                    .map_err(|error| TransportError::Network(error.to_string()))?;
                transport
                    .send(append.leader_id, Message::Waverunner(result))
                    .await?;
            }
            Message::Waverunner(acknowledgement @ WaverunnerReplicaMessage::AppendAck { .. })
            | Message::Waverunner(
                acknowledgement @ WaverunnerReplicaMessage::AppendReject { .. },
            ) => {
                let follower_id = match &acknowledgement {
                    WaverunnerReplicaMessage::AppendAck { follower_id, .. }
                    | WaverunnerReplicaMessage::AppendReject { follower_id, .. } => *follower_id,
                    WaverunnerReplicaMessage::Append(_) => unreachable!(),
                };
                if source != follower_id {
                    logger_for("waverunner").warn(format!(
                        "discarding acknowledgement from source {source} claiming follower {follower_id}"
                    ));
                    continue;
                }
                let shard = match &acknowledgement {
                    WaverunnerReplicaMessage::AppendAck { shard, .. }
                    | WaverunnerReplicaMessage::AppendReject { shard, .. } => *shard,
                    WaverunnerReplicaMessage::Append(_) => unreachable!(),
                };
                let Some(sender) = acknowledgements.get(shard as usize) else {
                    logger_for("waverunner").warn(format!(
                        "discarding acknowledgement for invalid Waverunner shard {shard}"
                    ));
                    continue;
                };
                let _ = sender.send(Message::Waverunner(acknowledgement));
            }
            _ => {}
        }
    }
}
