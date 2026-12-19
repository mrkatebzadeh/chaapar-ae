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

use super::leader::{WaverunnerError, WaverunnerLeader};
use chaapar_core::framing::{read_frame, write_frame};
use chaapar_core::logging::logger_for;
use chaapar_core::types::{ClientRequest, ClientResponse, Key, Message, NodeId, Op, Status};
use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::sync::Arc;
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

pub fn waverunner_shard_for<const K: usize>(key: &Key<K>, shard_count: usize) -> u32 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut hasher);
    (hasher.finish() as usize % shard_count.max(1)) as u32
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseSource {
    HostApplication,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckPoint {
    MajorityNicCommit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaverunnerPathMetadata {
    shard_count: usize,
}

impl WaverunnerPathMetadata {
    pub fn for_shards(shard_count: usize) -> Self {
        Self {
            shard_count: shard_count.max(1),
        }
    }

    pub fn uses_cachetable(self) -> bool {
        false
    }

    pub fn uses_chaapar_log_lookup(self) -> bool {
        false
    }

    pub fn get_source(self) -> ResponseSource {
        ResponseSource::HostApplication
    }

    pub fn put_ack_point(self) -> AckPoint {
        AckPoint::MajorityNicCommit
    }

    pub fn raft_groups(self) -> usize {
        self.shard_count
    }
}

#[derive(Debug, Error)]
pub enum WaverunnerRequestError {
    #[error("invalid Waverunner configuration: {0}")]
    InvalidConfig(String),
    #[error("Waverunner request failed: {0}")]
    Operation(#[from] WaverunnerError),
    #[error("Waverunner request I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("Waverunner request protocol failed: {0}")]
    Protocol(String),
}

pub struct WaverunnerRequestHandler<const K: usize, const V: usize> {
    node_id: NodeId,
    shard_count: usize,
    leaders: Vec<NodeId>,
    leader: Arc<WaverunnerLeader<K, V>>,
    metadata: WaverunnerPathMetadata,
}

impl<const K: usize, const V: usize> WaverunnerRequestHandler<K, V> {
    pub fn new(
        node_id: NodeId,
        leaders: Vec<NodeId>,
        leader: Arc<WaverunnerLeader<K, V>>,
    ) -> Result<Self, WaverunnerRequestError> {
        if leaders.is_empty() {
            logger_for("waverunner").warn_event("invalid_configuration", &[]);
            return Err(WaverunnerRequestError::InvalidConfig(
                "leader_by_shard must not be empty".into(),
            ));
        }
        let shard_count = leaders.len();
        Ok(Self {
            node_id,
            shard_count,
            leaders,
            leader,
            metadata: WaverunnerPathMetadata::for_shards(shard_count),
        })
    }

    pub fn shard_count(&self) -> usize {
        self.shard_count
    }

    pub fn metadata(&self) -> WaverunnerPathMetadata {
        self.metadata
    }

    pub async fn handle(&self, request: ClientRequest<K, V>) -> ClientResponse<V> {
        let shard = waverunner_shard_for(&request.key, self.shard_count);
        let operation = match &request.op {
            Op::Get => "get",
            Op::Put => "put",
        };
        let client_id = request.request_id.client;
        let sequence = request.request_id.sequence;
        logger_for("waverunner").trace_event(
            "request_dispatch",
            &[
                ("operation", operation.to_owned()),
                ("shard", shard.to_string()),
                ("client_id", client_id.to_string()),
                ("sequence", sequence.to_string()),
            ],
        );
        if request.shard != shard {
            logger_for("waverunner").warn_event(
                "request_rejected",
                &[
                    ("operation", operation.to_owned()),
                    ("shard", request.shard.to_string()),
                    ("client_id", client_id.to_string()),
                    ("sequence", sequence.to_string()),
                ],
            );
            return error_response("request shard does not match key hash");
        }
        if self.leaders[shard as usize] != self.node_id {
            logger_for("waverunner").warn_event(
                "request_rejected",
                &[
                    ("operation", operation.to_owned()),
                    ("shard", shard.to_string()),
                    ("client_id", client_id.to_string()),
                    ("sequence", sequence.to_string()),
                ],
            );
            return error_response("not leader");
        }

        let request_id = request.request_id.sequence;
        let result = match (request.op, request.value) {
            (Op::Get, _) => {
                self.leader
                    .handle_client_get(shard, request_id, request.key)
                    .await
            }
            (Op::Put, Some(value)) => self
                .leader
                .handle_client_put(shard, request_id, request.key, value)
                .await
                .map(|()| ClientResponse {
                    status: Status::Ok,
                    value: None,
                }),
            (Op::Put, None) => Err(WaverunnerError::Host(
                super::host_channel::WaverunnerHostError::Closed,
            )),
        };
        let response = match result {
            Ok(response) => response,
            Err(error) => {
                let error_text = error.to_string();
                logger_for("waverunner").error_event(
                    "request_operation_error",
                    &[
                        ("operation", operation.to_owned()),
                        ("shard", shard.to_string()),
                        ("client_id", client_id.to_string()),
                        ("sequence", sequence.to_string()),
                        ("error", error_text.clone()),
                    ],
                );
                error_response(error_text)
            }
        };
        logger_for("waverunner").trace_event(
            "response_ready",
            &[
                ("operation", operation.to_owned()),
                ("shard", shard.to_string()),
                ("client_id", client_id.to_string()),
                ("sequence", sequence.to_string()),
                ("response_source", "host_application".to_owned()),
            ],
        );
        response
    }

    pub async fn serve_tcp(
        self: Arc<Self>,
        bind: SocketAddr,
        use_bincode: bool,
    ) -> Result<SocketAddr, WaverunnerRequestError> {
        let listener = TcpListener::bind(bind).await?;
        let local = listener.local_addr()?;
        logger_for("waverunner").info_event("listener_started", &[("address", local.to_string())]);
        tokio::spawn(async move {
            loop {
                let (stream, peer) = match listener.accept().await {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        logger_for("waverunner")
                            .warn_event("accept_failure", &[("error", error.to_string())]);
                        break;
                    }
                };
                let connection_id = peer.to_string();
                logger_for("waverunner").info_event(
                    "connection_accepted",
                    &[("connection_id", connection_id.clone())],
                );
                let handler = self.clone();
                tokio::spawn(async move {
                    if let Err(error) =
                        handle_tcp_connection(stream, handler, use_bincode, connection_id.clone())
                            .await
                    {
                        logger_for("waverunner").warn_event(
                            "connection_failure",
                            &[
                                ("connection_id", connection_id),
                                ("error", error.to_string()),
                            ],
                        );
                    }
                });
            }
        });
        Ok(local)
    }
}

fn error_response<const V: usize>(message: impl Into<String>) -> ClientResponse<V> {
    ClientResponse {
        status: Status::Err(message.into()),
        value: None,
    }
}

async fn handle_tcp_connection<const K: usize, const V: usize>(
    stream: TcpStream,
    handler: Arc<WaverunnerRequestHandler<K, V>>,
    use_bincode: bool,
    connection_id: String,
) -> Result<(), WaverunnerRequestError> {
    let (reader, mut writer) = stream.into_split();
    if use_bincode {
        let mut reader = reader;
        loop {
            let frame = match read_frame(&mut reader).await {
                Ok(frame) => frame,
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(error) => return Err(error.into()),
            };
            let request: Message<K, V> = bincode::deserialize(&frame)
                .map_err(|error| WaverunnerRequestError::Protocol(error.to_string()))?;
            let response = match request {
                Message::ClientRequest(request) => {
                    let operation = match &request.op {
                        Op::Get => "get",
                        Op::Put => "put",
                    };
                    logger_for("waverunner").trace_event(
                        "request_dispatch",
                        &[
                            ("connection_id", connection_id.clone()),
                            ("operation", operation.to_owned()),
                            ("shard", request.shard.to_string()),
                            ("client_id", request.request_id.client.to_string()),
                            ("sequence", request.request_id.sequence.to_string()),
                            ("request_bytes", frame.len().to_string()),
                        ],
                    );
                    handler.handle(request).await
                }
                _ => error_response("expected client request"),
            };
            let message: Message<K, V> = Message::ClientResponse(response);
            let encoded = bincode::serialize(&message)
                .map_err(|error| WaverunnerRequestError::Protocol(error.to_string()))?;
            logger_for("waverunner").trace_event(
                "response_route",
                &[
                    ("connection_id", connection_id.clone()),
                    ("response_source", "request_handler".to_owned()),
                    ("request_bytes", frame.len().to_string()),
                    ("response_bytes", encoded.len().to_string()),
                ],
            );
            write_frame(&mut writer, &encoded).await?;
        }
    }

    let mut reader = BufReader::new(reader);
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        let request: Message<K, V> = serde_json::from_str(line.trim_end())
            .map_err(|error| WaverunnerRequestError::Protocol(error.to_string()))?;
        let request_bytes = line.len();
        let response = match request {
            Message::ClientRequest(request) => {
                let operation = match &request.op {
                    Op::Get => "get",
                    Op::Put => "put",
                };
                logger_for("waverunner").trace_event(
                    "request_dispatch",
                    &[
                        ("connection_id", connection_id.clone()),
                        ("operation", operation.to_owned()),
                        ("shard", request.shard.to_string()),
                        ("client_id", request.request_id.client.to_string()),
                        ("sequence", request.request_id.sequence.to_string()),
                        ("request_bytes", request_bytes.to_string()),
                    ],
                );
                handler.handle(request).await
            }
            _ => error_response("expected client request"),
        };
        let message: Message<K, V> = Message::ClientResponse(response);
        let encoded = serde_json::to_vec(&message)
            .map_err(|error| WaverunnerRequestError::Protocol(error.to_string()))?;
        logger_for("waverunner").trace_event(
            "response_route",
            &[
                ("connection_id", connection_id.clone()),
                ("response_source", "request_handler".to_owned()),
                ("request_bytes", request_bytes.to_string()),
                ("response_bytes", encoded.len().to_string()),
            ],
        );
        writer.write_all(&encoded).await?;
        writer.write_all(b"\n").await?;
    }
}
