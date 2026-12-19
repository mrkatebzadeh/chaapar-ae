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
use chaapar_core::transport::{ReceivedMessage, Transport, TransportError};
use chaapar_core::types::{Message, NodeId};
use chaapar_core::waverunner_protocol::{
    WaverunnerAppend, WaverunnerHostEvent, WaverunnerHostResponse, WaverunnerOperation,
    WaverunnerReplicaMessage,
};
use chaapar_smartnic::waverunner::follower::WaverunnerFollower;
use chaapar_smartnic::waverunner::host_channel::WaverunnerHostClient;
use chaapar_smartnic::waverunner::ingress::run_replica_dispatch;
use chaapar_smartnic::waverunner::ingress::WaverunnerAckRouter;
use chaapar_smartnic::waverunner::leader::WaverunnerLeader;
use chaapar_smartnic::waverunner::state::WaverunnerShard;
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, oneshot, Mutex, Notify};
use tokio::time::{timeout, Duration};

struct FakeTransport<const K: usize, const V: usize> {
    inbound: Mutex<mpsc::Receiver<Message<K, V>>>,
    outbound: mpsc::Sender<(NodeId, Message<K, V>)>,
    recoverable: Mutex<VecDeque<TransportError>>,
}

#[async_trait]
impl<const K: usize, const V: usize> Transport<K, V> for FakeTransport<K, V> {
    async fn send(&self, target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        self.outbound
            .send((target, message))
            .await
            .map_err(|_| TransportError::Network("fake transport output closed".into()))
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Ok(self.recv_authenticated().await?.message)
    }

    async fn recv_authenticated(&self) -> Result<ReceivedMessage<K, V>, TransportError> {
        if let Some(error) = self.recoverable.lock().await.pop_front() {
            return Err(error);
        }
        let message = self
            .inbound
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(|| TransportError::Network("fake transport input closed".into()))?;
        let source = match &message {
            Message::Waverunner(WaverunnerReplicaMessage::Append(append)) => append.leader_id,
            Message::Waverunner(WaverunnerReplicaMessage::AppendAck { follower_id, .. })
            | Message::Waverunner(WaverunnerReplicaMessage::AppendReject { follower_id, .. }) => {
                *follower_id
            }
            _ => 0,
        };
        Ok(ReceivedMessage { source, message })
    }
}

struct BarrierTransport<const K: usize, const V: usize> {
    outbound: mpsc::UnboundedSender<(NodeId, Message<K, V>)>,
    ack_senders: Vec<broadcast::Sender<Message<K, V>>>,
    first_append: Arc<Notify>,
    release_first_append: Arc<Notify>,
}

#[async_trait]
impl<const K: usize, const V: usize> Transport<K, V> for BarrierTransport<K, V> {
    async fn send(&self, target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        if let Message::Waverunner(WaverunnerReplicaMessage::Append(append)) = &message {
            self.outbound
                .send((target, message.clone()))
                .map_err(|_| TransportError::Network("fake transport output closed".into()))?;
            if append.shard == 0 && append.index == 1 {
                self.first_append.notify_one();
                self.release_first_append.notified().await;
            }
            self.ack_senders[append.shard as usize]
                .send(Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
                    shard: append.shard,
                    term: append.term,
                    follower_id: target,
                    match_index: append.index,
                    request_id: operation_request_id(&append.operation),
                }))
                .map_err(|_| TransportError::Network("ack receiver closed".into()))?;
        }
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Err(TransportError::Network("unused".into()))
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

#[tokio::test]
async fn acknowledgements_are_delivered_to_their_shard() {
    let (router, senders) = WaverunnerAckRouter::<8, 47>::new(2, 8);
    senders[1]
        .send(Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
            shard: 1,
            term: 1,
            follower_id: 2,
            match_index: 1,
            request_id: 7,
        }))
        .unwrap();
    senders[0]
        .send(Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
            shard: 0,
            term: 1,
            follower_id: 2,
            match_index: 1,
            request_id: 7,
        }))
        .unwrap();

    assert!(matches!(
        router.recv(0).await.unwrap(),
        Message::Waverunner(WaverunnerReplicaMessage::AppendAck { shard: 0, .. })
    ));
    assert!(matches!(
        router.recv(1).await.unwrap(),
        Message::Waverunner(WaverunnerReplicaMessage::AppendAck { shard: 1, .. })
    ));
}

#[tokio::test]
async fn dispatcher_routes_follower_append_and_acknowledgements() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host_addr = listener.local_addr().unwrap();
    let host_server = tokio::spawn(async move {
        let (_, _) = listener.accept().await.unwrap();
        let (mut stream, _) = listener.accept().await.unwrap();
        let event = chaapar_core::net::waverunner_host::read_host_event::<_, 8, 47>(&mut stream)
            .await
            .unwrap();
        assert!(matches!(
            event,
            chaapar_core::waverunner_protocol::WaverunnerHostEvent::Append(_)
        ));
    });

    let host_channels = vec![
        Arc::new(Mutex::new(
            WaverunnerHostClient::connect(host_addr, 4).await.unwrap(),
        )),
        Arc::new(Mutex::new(
            WaverunnerHostClient::connect(host_addr, 4).await.unwrap(),
        )),
    ];
    let follower = Arc::new(WaverunnerFollower::new(
        vec![
            WaverunnerShard::new(0, 2, 1, vec![1, 2], 1),
            WaverunnerShard::new(1, 2, 1, vec![1, 2], 1),
        ],
        host_channels,
    ));
    follower.spawn_response_drains();

    let (inbound_tx, inbound_rx) = mpsc::channel(4);
    let (outbound_tx, mut outbound_rx) = mpsc::channel(4);
    let transport = Arc::new(FakeTransport {
        inbound: Mutex::new(inbound_rx),
        outbound: outbound_tx,
        recoverable: Mutex::new(VecDeque::from([TransportError::Recoverable(
            "malformed DPDK frame".into(),
        )])),
    });
    let (router, ack_senders) = WaverunnerAckRouter::new(2, 4);
    let append = WaverunnerAppend {
        shard: 1,
        term: 1,
        leader_id: 1,
        index: 1,
        prev_log_index: 0,
        prev_log_term: 0,
        leader_commit: 0,
        operation: WaverunnerOperation::Put {
            request_id: 7,
            key: [1; 8],
            value: [2; 47],
        },
    };
    inbound_tx
        .send(Message::Waverunner(WaverunnerReplicaMessage::Append(
            append,
        )))
        .await
        .unwrap();
    inbound_tx
        .send(Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
            shard: 0,
            term: 1,
            follower_id: 2,
            match_index: 1,
            request_id: 0,
        }))
        .await
        .unwrap();
    inbound_tx
        .send(Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
            shard: 1,
            term: 1,
            follower_id: 2,
            match_index: 1,
            request_id: 7,
        }))
        .await
        .unwrap();
    drop(inbound_tx);

    let transport_for_dispatch: Arc<dyn Transport<8, 47> + Send + Sync> = transport;
    let dispatch = tokio::spawn(run_replica_dispatch(
        transport_for_dispatch,
        follower,
        ack_senders,
        2,
    ));

    assert!(matches!(
        outbound_rx.recv().await,
        Some((
            1,
            Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
                shard: 1,
                follower_id: 2,
                match_index: 1,
                ..
            })
        ))
    ));
    assert!(matches!(
        router.recv(0).await.unwrap(),
        Message::Waverunner(WaverunnerReplicaMessage::AppendAck { shard: 0, .. })
    ));
    assert!(matches!(
        router.recv(1).await.unwrap(),
        Message::Waverunner(WaverunnerReplicaMessage::AppendAck { shard: 1, .. })
    ));
    assert!(matches!(
        dispatch.await.unwrap(),
        Err(TransportError::Network(_))
    ));
    host_server.await.unwrap();
}

#[tokio::test]
async fn dispatcher_survives_shard_acknowledgement_overflow() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host_addr = listener.local_addr().unwrap();
    let host_server = tokio::spawn(async move {
        for _ in 0..2 {
            listener.accept().await.unwrap();
        }
    });
    let host_channels = vec![
        Arc::new(Mutex::new(
            WaverunnerHostClient::connect(host_addr, 4).await.unwrap(),
        )),
        Arc::new(Mutex::new(
            WaverunnerHostClient::connect(host_addr, 4).await.unwrap(),
        )),
    ];
    let follower = Arc::new(WaverunnerFollower::new(
        vec![
            WaverunnerShard::new(0, 2, 1, vec![1, 2], 1),
            WaverunnerShard::new(1, 2, 1, vec![1, 2], 1),
        ],
        host_channels,
    ));
    follower.spawn_response_drains();
    host_server.await.unwrap();

    let (inbound_tx, inbound_rx) = mpsc::channel(8);
    let (outbound_tx, _outbound_rx) = mpsc::channel(8);
    let transport = Arc::new(FakeTransport {
        inbound: Mutex::new(inbound_rx),
        outbound: outbound_tx,
        recoverable: Mutex::new(VecDeque::new()),
    });
    let (router, ack_senders) = WaverunnerAckRouter::new(2, 1);
    let transport_for_dispatch: Arc<dyn Transport<8, 47> + Send + Sync> = transport;
    let dispatch = tokio::spawn(run_replica_dispatch(
        transport_for_dispatch,
        follower,
        ack_senders,
        2,
    ));

    for match_index in [1, 2] {
        inbound_tx
            .send(Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
                shard: 0,
                term: 1,
                follower_id: 2,
                match_index,
                request_id: 0,
            }))
            .await
            .unwrap();
    }
    inbound_tx
        .send(Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
            shard: 1,
            term: 1,
            follower_id: 2,
            match_index: 3,
            request_id: 3,
        }))
        .await
        .unwrap();

    let overflow = timeout(Duration::from_secs(1), router.recv(0))
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        overflow,
        TransportError::Network(message)
            if message.contains("overflow") && message.contains("dropped 1")
    ));
    assert!(matches!(
        timeout(Duration::from_secs(1), router.recv(1))
            .await
            .unwrap()
            .unwrap(),
        Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
            shard: 1,
            match_index: 3,
            ..
        })
    ));

    inbound_tx
        .send(Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
            shard: 1,
            term: 1,
            follower_id: 2,
            match_index: 4,
            request_id: 4,
        }))
        .await
        .unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(1), router.recv(1))
            .await
            .unwrap()
            .unwrap(),
        Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
            shard: 1,
            match_index: 4,
            ..
        })
    ));

    dispatch.abort();
    let _ = dispatch.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_shard_operations_wait_for_commit_without_blocking_other_shards() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host_addr = listener.local_addr().unwrap();
    let (shard_zero_tx, mut shard_zero_events) = mpsc::unbounded_channel();
    let (shard_one_tx, mut shard_one_events) = mpsc::unbounded_channel();
    let host_server = tokio::spawn(async move {
        for events_tx in [shard_zero_tx, shard_one_tx] {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                while let Ok(event) =
                    chaapar_core::net::waverunner_host::read_host_event::<_, 8, 47>(&mut stream)
                        .await
                {
                    if events_tx.send(event).is_err() {
                        break;
                    }
                }
            });
        }
    });

    let host_zero = WaverunnerHostClient::connect(host_addr, 4).await.unwrap();
    let host_one = WaverunnerHostClient::connect(host_addr, 4).await.unwrap();
    let (ack_router, ack_senders) = WaverunnerAckRouter::new(2, 4);
    let (outbound_tx, mut outbound_rx) = mpsc::unbounded_channel();
    let first_append = Arc::new(Notify::new());
    let release_first_append = Arc::new(Notify::new());
    let transport = Arc::new(BarrierTransport {
        outbound: outbound_tx,
        ack_senders,
        first_append: first_append.clone(),
        release_first_append: release_first_append.clone(),
    });
    let leader = Arc::new(WaverunnerLeader::new(
        vec![
            WaverunnerShard::new(0, 1, 1, vec![1, 2], 1),
            WaverunnerShard::new(1, 1, 1, vec![1, 2], 1),
        ],
        transport,
        ack_router,
        vec![
            Arc::new(Mutex::new(host_zero)),
            Arc::new(Mutex::new(host_one)),
        ],
    ));

    let first = {
        let leader = leader.clone();
        tokio::spawn(async move { leader.handle_client_put(0, 1, [1; 8], [9; 47]).await })
    };
    first_append.notified().await;
    assert!(matches!(
        outbound_rx.recv().await,
        Some((2, Message::Waverunner(WaverunnerReplicaMessage::Append(append))))
            if append.shard == 0 && append.index == 1
    ));
    assert!(matches!(
        shard_zero_events.recv().await,
        Some(WaverunnerHostEvent::Append(append)) if append.index == 1
    ));

    let same_shard = {
        let leader = leader.clone();
        tokio::spawn(async move { leader.handle_client_put(0, 2, [2; 8], [8; 47]).await })
    };
    let other_shard = {
        let leader = leader.clone();
        tokio::spawn(async move { leader.handle_client_put(1, 3, [3; 8], [7; 47]).await })
    };

    assert!(timeout(Duration::from_secs(1), other_shard)
        .await
        .unwrap()
        .unwrap()
        .is_ok());
    assert!(matches!(
        outbound_rx.recv().await,
        Some((2, Message::Waverunner(WaverunnerReplicaMessage::Append(append))))
            if append.shard == 1 && append.index == 1
    ));
    assert!(outbound_rx.try_recv().is_err());
    assert!(matches!(
        shard_one_events.recv().await,
        Some(WaverunnerHostEvent::Append(append)) if append.index == 1
    ));
    assert!(matches!(
        shard_one_events.recv().await,
        Some(WaverunnerHostEvent::Commit {
            shard: 1,
            commit_index: 1,
        })
    ));

    release_first_append.notify_one();
    assert!(timeout(Duration::from_secs(1), first)
        .await
        .unwrap()
        .unwrap()
        .is_ok());
    assert!(matches!(
        shard_zero_events.recv().await,
        Some(WaverunnerHostEvent::Commit {
            shard: 0,
            commit_index: 1,
        })
    ));
    assert!(timeout(Duration::from_secs(1), same_shard)
        .await
        .unwrap()
        .unwrap()
        .is_ok());
    assert!(matches!(
        outbound_rx.recv().await,
        Some((2, Message::Waverunner(WaverunnerReplicaMessage::Append(append))))
            if append.shard == 0 && append.index == 2
    ));

    drop(leader);
    host_server.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_drains_host_responses_without_blocking_appends() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host_addr = listener.local_addr().unwrap();
    let (responses_sent_tx, responses_sent_rx) = oneshot::channel();
    let (event_tx, mut event_rx) = mpsc::channel(1);
    let host_server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        for request_id in 0..8 {
            chaapar_core::net::waverunner_host::write_host_response(
                &mut stream,
                &WaverunnerHostResponse::GetResult {
                    request_id,
                    append_index: request_id,
                    value: Some([request_id as u8; 47]),
                },
            )
            .await
            .unwrap();
        }
        responses_sent_tx.send(()).unwrap();
        let event = chaapar_core::net::waverunner_host::read_host_event::<_, 8, 47>(&mut stream)
            .await
            .unwrap();
        event_tx.send(event).await.unwrap();
    });

    let host = Arc::new(Mutex::new(
        WaverunnerHostClient::connect(host_addr, 1).await.unwrap(),
    ));
    let follower = Arc::new(WaverunnerFollower::new(
        vec![WaverunnerShard::new(0, 2, 1, vec![1, 2], 1)],
        vec![host],
    ));
    let mut drains = follower.spawn_response_drains_with_handles();
    responses_sent_rx.await.unwrap();

    let result = timeout(
        Duration::from_secs(1),
        follower.handle_append(
            0,
            WaverunnerAppend {
                shard: 0,
                term: 1,
                leader_id: 1,
                index: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                leader_commit: 0,
                operation: WaverunnerOperation::Put {
                    request_id: 9,
                    key: [1; 8],
                    value: [2; 47],
                },
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(
        result,
        WaverunnerReplicaMessage::AppendAck { match_index: 1, .. }
    ));
    assert!(matches!(
        event_rx.recv().await,
        Some(WaverunnerHostEvent::Append(append)) if append.index == 1
    ));
    host_server.await.unwrap();
    timeout(Duration::from_secs(1), drains.pop().unwrap())
        .await
        .unwrap()
        .unwrap();
}
