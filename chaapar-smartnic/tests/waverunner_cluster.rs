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

use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::semantics::{ClientRequestId, ConfigurationEpoch};
use chaapar_core::types::{ClientRequest, ClientResponse, Op, Status};
use chaapar_host::datastore::{Datastore, InMemoryDatastore};
use chaapar_host::waverunner_manager;
use chaapar_smartnic::waverunner::follower::WaverunnerFollower;
use chaapar_smartnic::waverunner::host_channel::WaverunnerHostClient;
use chaapar_smartnic::waverunner::ingress::{run_replica_dispatch, WaverunnerAckRouter};
use chaapar_smartnic::waverunner::leader::WaverunnerLeader;
use chaapar_smartnic::waverunner::request_handler::{
    waverunner_shard_for, WaverunnerRequestHandler,
};
use chaapar_smartnic::waverunner::state::WaverunnerShard;
use chaapar_smartnic::UdpTransport;
use std::sync::Arc;
use tokio::sync::Mutex;

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;
const SHARDS: usize = 8;

struct Node {
    handler: Arc<WaverunnerRequestHandler<K, V>>,
}

async fn build_node(
    node_id: u64,
    leader_by_shard: &[u64],
    replica_ids: &[u64],
    transport: Arc<UdpTransport<K, V>>,
    host_addr: std::net::SocketAddr,
) -> Node {
    let mut leader_channels = Vec::with_capacity(SHARDS);
    let mut follower_channels = Vec::with_capacity(SHARDS);
    for _ in 0..SHARDS {
        leader_channels.push(Arc::new(Mutex::new(
            WaverunnerHostClient::connect(host_addr, 32).await.unwrap(),
        )));
        follower_channels.push(Arc::new(Mutex::new(
            WaverunnerHostClient::connect(host_addr, 32).await.unwrap(),
        )));
    }

    let states: Vec<_> = leader_by_shard
        .iter()
        .enumerate()
        .map(|(shard, leader_id)| {
            WaverunnerShard::new(shard as u32, node_id, *leader_id, replica_ids.to_vec(), 1)
        })
        .collect();
    let follower_states = states.clone();
    let (ack_router, ack_senders) = WaverunnerAckRouter::new(SHARDS, 64);
    let leader = Arc::new(WaverunnerLeader::new(
        states,
        transport.clone(),
        ack_router,
        leader_channels,
    ));
    let follower = Arc::new(WaverunnerFollower::new(follower_states, follower_channels));
    follower.spawn_response_drains();
    tokio::spawn(async move {
        let transport: Arc<dyn chaapar_core::Transport<K, V> + Send + Sync> = transport;
        run_replica_dispatch(transport, follower, ack_senders, SHARDS)
            .await
            .unwrap();
    });

    Node {
        handler: Arc::new(
            WaverunnerRequestHandler::new(node_id, leader_by_shard.to_vec(), leader).unwrap(),
        ),
    }
}

async fn request(
    handler: &WaverunnerRequestHandler<K, V>,
    sequence: u64,
    shard: u32,
    op: Op,
    key: [u8; K],
    value: Option<[u8; V]>,
) -> ClientResponse<V> {
    handler
        .handle(ClientRequest {
            request_id: ClientRequestId {
                client: 7,
                sequence,
            },
            expected_epoch: ConfigurationEpoch::ZERO,
            shard,
            op,
            key,
            value,
        })
        .await
}

fn key_for_shard(shard: u32, excluded: Option<[u8; K]>) -> [u8; K] {
    for raw in 0..=u16::MAX {
        let mut key = [0; K];
        key[0] = (raw >> 8) as u8;
        key[1] = raw as u8;
        if excluded == Some(key) {
            continue;
        }
        if waverunner_shard_for(&key, SHARDS) == shard {
            return key;
        }
    }
    panic!("could not find a key for Waverunner shard {shard}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_replica_waverunner_put_then_get_uses_host_execution() {
    let leader_by_shard = [1, 2, 3, 1, 2, 3, 1, 2];
    let replica_ids = [1, 2, 3];
    let mut datastores = Vec::new();
    let mut host_addrs = Vec::new();
    for _ in replica_ids {
        let datastore: Arc<dyn Datastore<K, V> + Send + Sync> =
            Arc::new(InMemoryDatastore::<K, V>::new());
        let addr = waverunner_manager::serve("127.0.0.1:0".parse().unwrap(), datastore.clone())
            .await
            .unwrap();
        datastores.push(datastore);
        host_addrs.push(addr);
    }

    let mut transports = Vec::new();
    let mut transport_addrs = Vec::new();
    for node_id in replica_ids {
        let (transport, addr) = UdpTransport::bind(node_id, "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        transports.push(transport);
        transport_addrs.push(addr);
    }
    for (index, transport) in transports.iter().enumerate() {
        for (peer_index, _) in transports.iter().enumerate() {
            if index != peer_index {
                transport
                    .add_peer(replica_ids[peer_index], transport_addrs[peer_index])
                    .await;
            }
        }
    }

    let mut nodes = Vec::new();
    for (index, transport) in transports.into_iter().enumerate() {
        nodes.push(
            build_node(
                replica_ids[index],
                &leader_by_shard,
                &replica_ids,
                transport,
                host_addrs[index],
            )
            .await,
        );
    }

    let key = [42; K];
    let value = [9; V];
    let shard = waverunner_shard_for(&key, SHARDS);
    let leader_index = (leader_by_shard[shard as usize] - 1) as usize;
    let put = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        request(
            &nodes[leader_index].handler,
            1,
            shard,
            Op::Put,
            key,
            Some(value),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(put.status, Status::Ok));

    let get = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        request(&nodes[leader_index].handler, 2, shard, Op::Get, key, None),
    )
    .await
    .unwrap();
    assert!(matches!(get.status, Status::Ok));
    assert_eq!(get.value, Some(value));

    assert_eq!(
        datastores[leader_index].get(&key).await.unwrap(),
        Some(value)
    );

    let cross_shard_key_a = key_for_shard(0, None);
    let cross_shard_key_b = key_for_shard(3, None);
    let (cross_put_a, cross_put_b) = tokio::join!(
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            request(
                &nodes[0].handler,
                3,
                0,
                Op::Put,
                cross_shard_key_a,
                Some([11; V]),
            ),
        ),
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            request(
                &nodes[0].handler,
                4,
                3,
                Op::Put,
                cross_shard_key_b,
                Some([12; V]),
            ),
        ),
    );
    assert!(matches!(cross_put_a.unwrap().status, Status::Ok));
    assert!(matches!(cross_put_b.unwrap().status, Status::Ok));

    let (cross_get_a, cross_get_b) = tokio::join!(
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            request(&nodes[0].handler, 5, 0, Op::Get, cross_shard_key_a, None,),
        ),
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            request(&nodes[0].handler, 6, 3, Op::Get, cross_shard_key_b, None,),
        ),
    );
    assert_eq!(cross_get_a.unwrap().value, Some([11; V]));
    assert_eq!(cross_get_b.unwrap().value, Some([12; V]));
    assert_eq!(
        datastores[0].get(&cross_shard_key_a).await.unwrap(),
        Some([11; V])
    );
    assert_eq!(
        datastores[0].get(&cross_shard_key_b).await.unwrap(),
        Some([12; V])
    );

    let ordered_key_a = key_for_shard(0, Some(cross_shard_key_a));
    let ordered_key_b = key_for_shard(0, Some(ordered_key_a));
    let ordered_put_a = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        request(
            &nodes[0].handler,
            7,
            0,
            Op::Put,
            ordered_key_a,
            Some([13; V]),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(ordered_put_a.status, Status::Ok));
    let ordered_put_b = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        request(
            &nodes[0].handler,
            8,
            0,
            Op::Put,
            ordered_key_b,
            Some([14; V]),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(ordered_put_b.status, Status::Ok));

    let ordered_get_a = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        request(&nodes[0].handler, 9, 0, Op::Get, ordered_key_a, None),
    )
    .await
    .unwrap();
    let ordered_get_b = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        request(&nodes[0].handler, 10, 0, Op::Get, ordered_key_b, None),
    )
    .await
    .unwrap();
    assert_eq!(ordered_get_a.value, Some([13; V]));
    assert_eq!(ordered_get_b.value, Some([14; V]));
    assert_eq!(
        datastores[0].get(&ordered_key_a).await.unwrap(),
        Some([13; V])
    );
    assert_eq!(
        datastores[0].get(&ordered_key_b).await.unwrap(),
        Some([14; V])
    );
}
