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

use async_trait::async_trait;
use chaapar_core::transport::{Transport, TransportError};
use chaapar_core::types::{Message, NodeId, Status};
use chaapar_core::waverunner_protocol::{WaverunnerHostResponse, WaverunnerReplicaMessage};
use chaapar_smartnic::waverunner::host_channel::WaverunnerHostClient;
use chaapar_smartnic::waverunner::ingress::WaverunnerAckRouter;
use chaapar_smartnic::waverunner::leader::{WaverunnerError, WaverunnerLeader};
use chaapar_smartnic::waverunner::state::WaverunnerShard;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, Mutex};

const K: usize = 8;
const V: usize = 47;

struct RecordingTransport<const K: usize, const V: usize> {
    targets: Arc<Mutex<Vec<NodeId>>>,
    ack_sender: broadcast::Sender<Message<K, V>>,
}

struct FailingTransport;

#[async_trait]
impl Transport<8, 47> for FailingTransport {
    async fn send(&self, _target: NodeId, _message: Message<8, 47>) -> Result<(), TransportError> {
        Err(TransportError::Network("replica send failed".into()))
    }

    async fn recv(&self) -> Result<Message<8, 47>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

#[async_trait]
impl<const K: usize, const V: usize> Transport<K, V> for RecordingTransport<K, V> {
    async fn send(&self, target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        self.targets.lock().await.push(target);
        if let Message::Waverunner(WaverunnerReplicaMessage::Append(append)) = message {
            self.ack_sender
                .send(Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
                    shard: append.shard,
                    term: append.term,
                    follower_id: target,
                    match_index: append.index,
                    request_id: match &append.operation {
                        chaapar_core::waverunner_protocol::WaverunnerOperation::Get {
                            request_id,
                            ..
                        }
                        | chaapar_core::waverunner_protocol::WaverunnerOperation::Put {
                            request_id,
                            ..
                        } => *request_id,
                    },
                }))
                .map_err(|_| TransportError::Network("ack receiver closed".into()))?;
        }
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
    }
}

#[tokio::test]
async fn leader_put_sends_host_append_replicas_then_host_commit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (events_tx, mut events_rx) = mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let append = chaapar_core::net::waverunner_host::read_host_event::<_, K, V>(&mut stream)
            .await
            .unwrap();
        assert!(matches!(
            append,
            chaapar_core::waverunner_protocol::WaverunnerHostEvent::Append(_)
        ));
        events_tx.send("host_append").unwrap();
        let commit = chaapar_core::net::waverunner_host::read_host_event::<_, K, V>(&mut stream)
            .await
            .unwrap();
        assert!(matches!(
            commit,
            chaapar_core::waverunner_protocol::WaverunnerHostEvent::Commit { .. }
        ));
        events_tx.send("host_commit").unwrap();
        chaapar_core::net::waverunner_host::write_host_response::<_, V>(
            &mut stream,
            &WaverunnerHostResponse::HostError {
                request_id: 7,
                append_index: 1,
                message: "put failed".into(),
            },
        )
        .await
        .unwrap();
    });

    let host = WaverunnerHostClient::connect(addr, 4).await.unwrap();
    let (ack_router, ack_senders) = WaverunnerAckRouter::new(1, 4);
    let targets = Arc::new(Mutex::new(Vec::new()));
    let transport = Arc::new(RecordingTransport {
        targets: targets.clone(),
        ack_sender: ack_senders[0].clone(),
    });
    let shard = WaverunnerShard::new(0, 1, 1, vec![1, 2, 3], 1);
    let leader = WaverunnerLeader::new(
        vec![shard],
        transport,
        ack_router,
        vec![Arc::new(Mutex::new(host))],
    );

    leader
        .handle_client_put(0, 7, [1; K], [9; V])
        .await
        .unwrap();

    assert_eq!(events_rx.recv().await, Some("host_append"));
    assert_eq!(events_rx.recv().await, Some("host_commit"));
    assert_eq!(*targets.lock().await, vec![2, 3]);
    server.await.unwrap();
}

#[tokio::test]
async fn leader_get_waits_for_host_result_after_commit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        chaapar_core::net::waverunner_host::read_host_event::<_, K, V>(&mut stream)
            .await
            .unwrap();
        chaapar_core::net::waverunner_host::read_host_event::<_, K, V>(&mut stream)
            .await
            .unwrap();
        chaapar_core::net::waverunner_host::write_host_response(
            &mut stream,
            &WaverunnerHostResponse::GetResult {
                request_id: 8,
                append_index: 0,
                value: Some([7; V]),
            },
        )
        .await
        .unwrap();
        chaapar_core::net::waverunner_host::write_host_response(
            &mut stream,
            &WaverunnerHostResponse::GetResult {
                request_id: 8,
                append_index: 1,
                value: Some([9; V]),
            },
        )
        .await
        .unwrap();
    });

    let host = WaverunnerHostClient::connect(addr, 4).await.unwrap();
    let (ack_router, ack_senders) = WaverunnerAckRouter::new(1, 4);
    let transport = Arc::new(RecordingTransport {
        targets: Arc::new(Mutex::new(Vec::new())),
        ack_sender: ack_senders[0].clone(),
    });
    let leader = WaverunnerLeader::new(
        vec![WaverunnerShard::new(0, 1, 1, vec![1, 2, 3], 1)],
        transport,
        ack_router,
        vec![Arc::new(Mutex::new(host))],
    );

    let response = leader.handle_client_get(0, 8, [1; K]).await.unwrap();
    assert!(matches!(response.status, Status::Ok));
    assert_eq!(response.value, Some([9; V]));
    server.await.unwrap();
}

#[tokio::test]
async fn failed_replica_send_keeps_shard_unavailable() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _ = chaapar_core::net::waverunner_host::read_host_event::<_, K, V>(&mut stream).await;
    });

    let host = WaverunnerHostClient::connect(addr, 4).await.unwrap();
    let (ack_router, _) = WaverunnerAckRouter::new(1, 4);
    let leader = WaverunnerLeader::new(
        vec![WaverunnerShard::new(0, 1, 1, vec![1, 2], 1)],
        Arc::new(FailingTransport),
        ack_router,
        vec![Arc::new(Mutex::new(host))],
    );

    assert!(matches!(
        leader.handle_client_put(0, 1, [1; K], [2; V]).await,
        Err(WaverunnerError::Transport(TransportError::Network(message)))
            if message == "replica send failed"
    ));
    assert!(matches!(
        leader.handle_client_put(0, 2, [3; K], [4; V]).await,
        Err(WaverunnerError::Unavailable(0))
    ));
    server.await.unwrap();
}
