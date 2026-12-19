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

use chaapar_core::waverunner_protocol::{
    WaverunnerAppend, WaverunnerHostEvent, WaverunnerOperation, WaverunnerReplicaMessage,
};
use chaapar_smartnic::waverunner::follower::WaverunnerFollower;
use chaapar_smartnic::waverunner::host_channel::WaverunnerHostClient;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Mutex};

const K: usize = 8;
const V: usize = 47;

fn append(
    term: u64,
    index: u64,
    prev_log_index: u64,
    leader_commit: u64,
) -> WaverunnerAppend<K, V> {
    WaverunnerAppend {
        shard: 0,
        term,
        leader_id: 1,
        index,
        prev_log_index,
        prev_log_term: if prev_log_index == 0 { 0 } else { 1 },
        leader_commit,
        operation: WaverunnerOperation::Put {
            request_id: index,
            key: [1; K],
            value: [9; V],
        },
    }
}

async fn follower_with_host() -> (
    WaverunnerFollower<K, V>,
    mpsc::Receiver<WaverunnerHostEvent<K, V>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (events_tx, events_rx) = mpsc::channel(4);
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        while let Ok(event) =
            chaapar_core::net::waverunner_host::read_host_event::<_, K, V>(&mut stream).await
        {
            if events_tx.send(event).await.is_err() {
                break;
            }
        }
    });
    let host = WaverunnerHostClient::connect(addr, 4).await.unwrap();
    let state =
        chaapar_smartnic::waverunner::state::WaverunnerShard::new(0, 2, 1, vec![1, 2, 3], 1);
    let follower = WaverunnerFollower::new(vec![state], vec![Arc::new(Mutex::new(host))]);
    follower.spawn_response_drains();
    (follower, events_rx)
}

#[tokio::test]
async fn follower_accepts_append_before_acknowledging() {
    let (follower, mut events) = follower_with_host().await;
    let result = follower.handle_append(0, append(1, 1, 0, 1)).await.unwrap();
    assert!(matches!(
        result,
        WaverunnerReplicaMessage::AppendAck {
            follower_id: 2,
            match_index: 1,
            request_id: 1,
            ..
        }
    ));
    assert!(matches!(
        events.recv().await,
        Some(WaverunnerHostEvent::Append(_))
    ));
    assert!(matches!(
        events.recv().await,
        Some(WaverunnerHostEvent::Commit {
            shard: 0,
            commit_index: 1,
        })
    ));
}

#[tokio::test]
async fn duplicate_append_is_acknowledged_without_advancing_state() {
    let (follower, mut events) = follower_with_host().await;
    let request = append(1, 1, 0, 0);
    let first = follower.handle_append(0, request.clone()).await.unwrap();
    let second = follower.handle_append(0, request).await.unwrap();
    assert!(matches!(first, WaverunnerReplicaMessage::AppendAck { .. }));
    assert!(matches!(second, WaverunnerReplicaMessage::AppendAck { .. }));
    assert!(matches!(
        events.recv().await,
        Some(WaverunnerHostEvent::Append(_))
    ));
    assert!(events.try_recv().is_err());
}

#[tokio::test]
async fn stale_and_previous_index_mismatch_are_rejected() {
    let (follower, _events) = follower_with_host().await;
    assert!(matches!(
        follower.handle_append(0, append(0, 1, 0, 0)).await.unwrap(),
        WaverunnerReplicaMessage::AppendReject {
            request_id: 1,
            append_index: 1,
            ..
        }
    ));

    let (follower, _events) = follower_with_host().await;
    follower.handle_append(0, append(1, 1, 0, 0)).await.unwrap();
    assert!(matches!(
        follower.handle_append(0, append(1, 2, 0, 0)).await.unwrap(),
        WaverunnerReplicaMessage::AppendReject {
            request_id: 2,
            append_index: 2,
            ..
        }
    ));
}
