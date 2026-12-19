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
    WaverunnerAppend, WaverunnerHostEvent, WaverunnerHostResponse, WaverunnerOperation,
};
use chaapar_smartnic::waverunner::host_channel::{WaverunnerHostClient, WaverunnerHostError};
use tokio::net::TcpListener;

const K: usize = 8;
const V: usize = 47;

fn event(index: u64) -> WaverunnerHostEvent<K, V> {
    WaverunnerHostEvent::Append(WaverunnerAppend {
        shard: 0,
        term: 1,
        leader_id: 1,
        index,
        prev_log_index: index - 1,
        prev_log_term: 1,
        leader_commit: 0,
        operation: WaverunnerOperation::Put {
            request_id: index,
            key: [1; K],
            value: [9; V],
        },
    })
}

#[tokio::test]
async fn client_sends_events_and_receives_unsolicited_responses() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let received = chaapar_core::net::waverunner_host::read_host_event::<_, K, V>(&mut stream)
            .await
            .unwrap();
        assert_eq!(received, event(1));
        chaapar_core::net::waverunner_host::write_host_response(
            &mut stream,
            &WaverunnerHostResponse::GetResult {
                request_id: 1,
                append_index: 1,
                value: Some([9; V]),
            },
        )
        .await
        .unwrap();
    });

    let client = WaverunnerHostClient::connect(addr, 2).await.unwrap();
    client.send(event(1)).await.unwrap();
    assert_eq!(
        client.recv().await.unwrap(),
        WaverunnerHostResponse::GetResult {
            request_id: 1,
            append_index: 1,
            value: Some([9; V]),
        }
    );
    server.await.unwrap();
}

#[tokio::test]
async fn a_full_outbound_channel_reports_backpressure() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _server = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    });

    let client = WaverunnerHostClient::connect(addr, 1).await.unwrap();
    client.send(event(1)).await.unwrap();
    assert!(matches!(
        client.send(event(2)).await,
        Err(WaverunnerHostError::Backpressure)
    ));
}
