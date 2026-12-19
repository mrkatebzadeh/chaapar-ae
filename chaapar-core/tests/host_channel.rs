// Copyright (C) 2025 M.R. Siavash Katebzadeh <mr@katebzadeh.xyz>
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

use chaapar_core::framing::{read_frame, write_frame};
use chaapar_core::host_protocol::{HostRequest, HostResponse};
use chaapar_core::net::host::{HostClientConfig, HostNetClient, HostNetError};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Barrier;
use tokio::task::JoinHandle;
use tokio::time::timeout;

const K: usize = 8;
const V: usize = 47;
const CONCURRENT_REQUESTS: usize = 8;

async fn start_server() -> (SocketAddr, Arc<AtomicUsize>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted_connections = Arc::new(AtomicUsize::new(0));
    let accepted = accepted_connections.clone();
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            accepted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(serve_connection(stream));
        }
    });
    (addr, accepted_connections, server)
}

async fn start_dropped_channel_server(
    respond_on_replacement: bool,
) -> (SocketAddr, Arc<AtomicUsize>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted_connections = Arc::new(AtomicUsize::new(0));
    let accepted = accepted_connections.clone();
    let server = tokio::spawn(async move {
        let (mut original, _) = listener.accept().await.unwrap();
        accepted.fetch_add(1, Ordering::SeqCst);
        read_frame(&mut original).await.unwrap();
        drop(original);

        let (mut replacement, _) = listener.accept().await.unwrap();
        accepted.fetch_add(1, Ordering::SeqCst);
        let frame = read_frame(&mut replacement).await.unwrap();
        if respond_on_replacement {
            let request: HostRequest<K, V> = bincode::deserialize(&frame).unwrap();
            let response: HostResponse<K, V> = match request {
                HostRequest::Ping { request_id } => HostResponse::Pong { request_id },
                _ => panic!("test server received an unexpected request"),
            };
            let payload = bincode::serialize(&response).unwrap();
            write_frame(&mut replacement, &payload).await.unwrap();
        } else if let Ok(Ok((third, _))) = timeout(Duration::from_secs(1), listener.accept()).await
        {
            accepted.fetch_add(1, Ordering::SeqCst);
            drop(third);
        }
    });
    (addr, accepted_connections, server)
}

async fn start_response_failure_server(
    response: Vec<u8>,
) -> (SocketAddr, Arc<AtomicUsize>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted_connections = Arc::new(AtomicUsize::new(0));
    let accepted = accepted_connections.clone();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        accepted.fetch_add(1, Ordering::SeqCst);
        read_frame(&mut stream).await.unwrap();
        stream.write_all(&response).await.unwrap();
        drop(stream);

        if let Ok(Ok((stream, _))) = timeout(Duration::from_secs(1), listener.accept()).await {
            accepted.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });
    (addr, accepted_connections, server)
}

async fn start_failed_retry_recovery_server() -> (SocketAddr, Arc<AtomicUsize>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted_connections = Arc::new(AtomicUsize::new(0));
    let accepted = accepted_connections.clone();
    let server = tokio::spawn(async move {
        for connection_index in 0..3 {
            let (mut stream, _) = listener.accept().await.unwrap();
            accepted.fetch_add(1, Ordering::SeqCst);
            let frame = read_frame(&mut stream).await.unwrap();
            if connection_index == 2 {
                let request: HostRequest<K, V> = bincode::deserialize(&frame).unwrap();
                let response: HostResponse<K, V> = match request {
                    HostRequest::Ping { request_id } => HostResponse::Pong { request_id },
                    _ => panic!("test server received an unexpected request"),
                };
                let payload = bincode::serialize(&response).unwrap();
                write_frame(&mut stream, &payload).await.unwrap();
            }
        }
    });
    (addr, accepted_connections, server)
}

async fn start_cancellation_server() -> (
    SocketAddr,
    Arc<AtomicUsize>,
    Arc<Barrier>,
    Arc<Barrier>,
    JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted_connections = Arc::new(AtomicUsize::new(0));
    let request_received = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let accepted = accepted_connections.clone();
    let server_request_received = request_received.clone();
    let server_release = release.clone();
    let server = tokio::spawn(async move {
        let (mut original, _) = listener.accept().await.unwrap();
        accepted.fetch_add(1, Ordering::SeqCst);
        read_frame(&mut original).await.unwrap();
        server_request_received.wait().await;
        server_release.wait().await;

        if let Ok(Ok(frame)) = timeout(Duration::from_secs(1), read_frame(&mut original)).await {
            let request: HostRequest<K, V> = bincode::deserialize(&frame).unwrap();
            let response: HostResponse<K, V> = match request {
                HostRequest::Ping { request_id } => HostResponse::Pong { request_id },
                _ => panic!("test server received an unexpected request"),
            };
            let payload = bincode::serialize(&response).unwrap();
            write_frame(&mut original, &payload).await.unwrap();
        }

        if let Ok(Ok((mut replacement, _))) =
            timeout(Duration::from_secs(1), listener.accept()).await
        {
            accepted.fetch_add(1, Ordering::SeqCst);
            let frame = read_frame(&mut replacement).await.unwrap();
            let request: HostRequest<K, V> = bincode::deserialize(&frame).unwrap();
            let response: HostResponse<K, V> = match request {
                HostRequest::Ping { request_id } => HostResponse::Pong { request_id },
                _ => panic!("test server received an unexpected request"),
            };
            let payload = bincode::serialize(&response).unwrap();
            write_frame(&mut replacement, &payload).await.unwrap();
        }
    });
    (
        addr,
        accepted_connections,
        request_received,
        release,
        server,
    )
}

async fn serve_connection(mut stream: TcpStream) {
    loop {
        let frame = match read_frame(&mut stream).await {
            Ok(frame) => frame,
            Err(_) => return,
        };
        let request: HostRequest<K, V> = bincode::deserialize(&frame).unwrap();
        let response: HostResponse<K, V> = match request {
            HostRequest::Ping { request_id } => HostResponse::Pong { request_id },
            _ => panic!("test server received an unexpected request"),
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        let payload = bincode::serialize(&response).unwrap();
        write_frame(&mut stream, &payload).await.unwrap();
    }
}

async fn wait_for_connections(accepted_connections: &AtomicUsize, expected: usize) {
    timeout(Duration::from_secs(1), async {
        while accepted_connections.load(Ordering::SeqCst) < expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn assert_unexpected_eof(result: Result<HostResponse<K, V>, HostNetError>) {
    match result {
        Err(HostNetError::Io(error)) => assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof),
        result => panic!("expected UnexpectedEof, got {result:?}"),
    }
}

#[tokio::test]
async fn eager_client_connects_once_and_reuses_the_connection() {
    let (addr, accepted_connections, server) = start_server().await;
    let config = HostClientConfig::tcp(addr.to_string());
    let client = HostNetClient::<K, V>::connect_with_config(config)
        .await
        .unwrap();

    wait_for_connections(&accepted_connections, 1).await;
    assert_eq!(accepted_connections.load(Ordering::SeqCst), 1);
    assert_eq!(
        client
            .roundtrip(HostRequest::Ping { request_id: 1 })
            .await
            .unwrap(),
        HostResponse::Pong { request_id: 1 }
    );
    assert_eq!(
        client
            .roundtrip(HostRequest::Ping { request_id: 2 })
            .await
            .unwrap(),
        HostResponse::Pong { request_id: 2 }
    );
    assert_eq!(accepted_connections.load(Ordering::SeqCst), 1);

    server.abort();
}

#[tokio::test]
async fn roundtrip_reconnects_once_after_dropped_channel() {
    let (addr, accepted_connections, server) = start_dropped_channel_server(true).await;
    let client =
        HostNetClient::<K, V>::connect_with_config(HostClientConfig::tcp(addr.to_string()))
            .await
            .unwrap();
    let request = HostRequest::Ping { request_id: 1 };
    let expected_response = HostResponse::Pong { request_id: 1 };

    wait_for_connections(&accepted_connections, 1).await;
    let response = client.roundtrip(request).await.unwrap();

    assert_eq!(response, expected_response);
    assert_eq!(accepted_connections.load(Ordering::SeqCst), 2);
    server.abort();
}

#[tokio::test]
async fn roundtrip_returns_second_transport_error_without_unbounded_retries() {
    let (addr, accepted_connections, server) = start_dropped_channel_server(false).await;
    let client =
        HostNetClient::<K, V>::connect_with_config(HostClientConfig::tcp(addr.to_string()))
            .await
            .unwrap();

    wait_for_connections(&accepted_connections, 1).await;
    let result = client.roundtrip(HostRequest::Ping { request_id: 1 }).await;

    assert_unexpected_eof(result);
    server.await.unwrap();
    assert_eq!(accepted_connections.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn malformed_response_does_not_reconnect() {
    let mut response = 1u32.to_le_bytes().to_vec();
    response.push(0xff);
    let (addr, accepted_connections, server) = start_response_failure_server(response).await;
    let client =
        HostNetClient::<K, V>::connect_with_config(HostClientConfig::tcp(addr.to_string()))
            .await
            .unwrap();

    let result = client.roundtrip(HostRequest::Ping { request_id: 1 }).await;

    assert!(matches!(result, Err(HostNetError::Protocol(_))));
    server.await.unwrap();
    assert_eq!(accepted_connections.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn truncated_length_prefix_does_not_reconnect() {
    let (addr, accepted_connections, server) = start_response_failure_server(vec![1, 0]).await;
    let client =
        HostNetClient::<K, V>::connect_with_config(HostClientConfig::tcp(addr.to_string()))
            .await
            .unwrap();

    let result = client.roundtrip(HostRequest::Ping { request_id: 1 }).await;

    assert_unexpected_eof(result);
    server.await.unwrap();
    assert_eq!(accepted_connections.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn truncated_payload_does_not_reconnect() {
    let mut response = 4u32.to_le_bytes().to_vec();
    response.extend_from_slice(&[1, 2]);
    let (addr, accepted_connections, server) = start_response_failure_server(response).await;
    let client =
        HostNetClient::<K, V>::connect_with_config(HostClientConfig::tcp(addr.to_string()))
            .await
            .unwrap();

    let result = client.roundtrip(HostRequest::Ping { request_id: 1 }).await;

    assert_unexpected_eof(result);
    server.await.unwrap();
    assert_eq!(accepted_connections.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn failed_retry_leaves_channel_disconnected_for_next_request() {
    let (addr, accepted_connections, server) = start_failed_retry_recovery_server().await;
    let client =
        HostNetClient::<K, V>::connect_with_config(HostClientConfig::tcp(addr.to_string()))
            .await
            .unwrap();

    assert!(client
        .roundtrip(HostRequest::Ping { request_id: 1 })
        .await
        .is_err());
    assert_eq!(accepted_connections.load(Ordering::SeqCst), 2);

    assert_eq!(
        client
            .roundtrip(HostRequest::Ping { request_id: 2 })
            .await
            .unwrap(),
        HostResponse::Pong { request_id: 2 }
    );
    server.await.unwrap();
    assert_eq!(accepted_connections.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn cancelled_roundtrip_does_not_reuse_the_stream() {
    let (addr, accepted_connections, request_received, release, server) =
        start_cancellation_server().await;
    let client = Arc::new(
        HostNetClient::<K, V>::connect_with_config(HostClientConfig::tcp(addr.to_string()))
            .await
            .unwrap(),
    );

    let pending = tokio::spawn({
        let client = client.clone();
        async move { client.roundtrip(HostRequest::Ping { request_id: 1 }).await }
    });
    request_received.wait().await;
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    release.wait().await;

    assert_eq!(
        client
            .roundtrip(HostRequest::Ping { request_id: 2 })
            .await
            .unwrap(),
        HostResponse::Pong { request_id: 2 }
    );
    server.await.unwrap();
    assert_eq!(accepted_connections.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn concurrent_roundtrips_share_one_serialized_connection() {
    let (addr, accepted_connections, server) = start_server().await;
    let client = Arc::new(
        HostNetClient::<K, V>::connect_with_config(HostClientConfig::tcp(addr.to_string()))
            .await
            .unwrap(),
    );
    wait_for_connections(&accepted_connections, 1).await;

    let start = Arc::new(Barrier::new(CONCURRENT_REQUESTS));
    let tasks = (1..=CONCURRENT_REQUESTS as u64)
        .map(|request_id| {
            let client = client.clone();
            let start = start.clone();
            tokio::spawn(async move {
                start.wait().await;
                client
                    .roundtrip(HostRequest::Ping { request_id })
                    .await
                    .unwrap()
            })
        })
        .collect::<Vec<_>>();

    for (request_id, task) in (1..=CONCURRENT_REQUESTS as u64).zip(tasks) {
        assert_eq!(task.await.unwrap(), HostResponse::Pong { request_id });
    }
    assert_eq!(accepted_connections.load(Ordering::SeqCst), 1);

    server.abort();
}
