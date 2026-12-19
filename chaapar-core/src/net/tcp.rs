/* tcp.rs
 *
 * Author: M.R.Siavash Katebzadeh <mr@katebzadeh.xyz>
 * Keywords: Rust
 * Version: 0.0.1
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

use crate::logging::logger_for;
use crate::transport::{message_type, ReceivedMessage, Transport, TransportError};
use crate::types::{Message, NodeId};
use dashmap::DashMap;
use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

type Writer = mpsc::Sender<Vec<u8>>;

pub struct TcpTransport<const K: usize, const V: usize> {
    id: NodeId,
    conn_counter: AtomicU64,
    peers: DashMap<NodeId, SocketAddr>,
    writers: DashMap<NodeId, (u64, Writer)>,
    rx: tokio::sync::Mutex<mpsc::Receiver<ReceivedMessage<K, V>>>,
    tx: mpsc::Sender<ReceivedMessage<K, V>>,
}

impl<const K: usize, const V: usize> TcpTransport<K, V> {
    pub async fn bind(
        id: NodeId,
        bind_addr: SocketAddr,
    ) -> Result<(Arc<Self>, SocketAddr), TransportError> {
        let log = logger_for("tcp");
        let listener = match TcpListener::bind(bind_addr).await {
            Ok(listener) => listener,
            Err(e) => {
                log.error_event(
                    "bind_error",
                    &[("address", bind_addr.to_string()), ("error", e.to_string())],
                );
                return Err(TransportError::Network(format!("bind: {e}")));
            }
        };
        let local = match listener.local_addr() {
            Ok(local) => local,
            Err(e) => {
                log.error_event("local_address_error", &[("error", e.to_string())]);
                return Err(TransportError::Network(format!("local_addr: {e}")));
            }
        };
        log.info_event("bound", &[("address", local.to_string())]);
        let (tx, rx) = mpsc::channel::<ReceivedMessage<K, V>>(1024);
        let me = Arc::new(Self {
            id,
            conn_counter: AtomicU64::new(1),
            peers: DashMap::new(),
            writers: DashMap::new(),
            rx: tokio::sync::Mutex::new(rx),
            tx,
        });
        let me_accept = me.clone();
        tokio::spawn(async move {
            accept_loop(listener, me_accept).await;
        });
        Ok((me, local))
    }

    pub async fn add_peer(self: &Arc<Self>, peer_id: NodeId, addr: SocketAddr) {
        self.peers.insert(peer_id, addr);
        if self.id > peer_id {
            return;
        }
        let me = self.clone();
        tokio::spawn(async move {
            dial_loop(me, peer_id, addr).await;
        });
    }

    fn next_conn_id(&self) -> u64 {
        self.conn_counter.fetch_add(1, Ordering::Relaxed)
    }

    fn remove_writer(&self, peer_id: NodeId, conn_id: u64) {
        let should_remove = self
            .writers
            .get(&peer_id)
            .map(|entry| entry.value().0 == conn_id)
            .unwrap_or(false);
        if should_remove {
            self.writers.remove(&peer_id);
        }
    }
}

async fn accept_loop<const K: usize, const V: usize>(
    listener: TcpListener,
    me: Arc<TcpTransport<K, V>>,
) {
    let log = logger_for("tcp");
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                log.info_event("accepted", &[("peer", peer.to_string())]);
                let me_conn = me.clone();
                let connection_log = log;
                tokio::spawn(async move {
                    handle_new_conn::<K, V>(
                        me_conn,
                        stream,
                        /*outgoing=*/ false,
                        0,
                        peer,
                        connection_log,
                    )
                    .await;
                });
            }
            Err(e) => {
                log.error_event("accept_error", &[("error", e.to_string())]);
                break;
            }
        }
    }
}

async fn dial_loop<const K: usize, const V: usize>(
    me: Arc<TcpTransport<K, V>>,
    peer_id: NodeId,
    addr: SocketAddr,
) {
    let log = logger_for("tcp");
    let mut attempt = 0u64;
    loop {
        match TcpStream::connect(addr).await {
            Ok(stream) => {
                let Some(peer_addr) = stream.peer_addr().ok() else {
                    return;
                };
                handle_new_conn::<K, V>(
                    me.clone(),
                    stream,
                    /*outgoing=*/ true,
                    peer_id,
                    peer_addr,
                    log,
                )
                .await;
                log.info_event(
                    "connected",
                    &[("peer", peer_id.to_string()), ("address", addr.to_string())],
                );
                return;
            }
            Err(e) => {
                attempt += 1;
                log.warn_event(
                    "retry",
                    &[
                        ("peer", peer_id.to_string()),
                        ("address", addr.to_string()),
                        ("attempt", attempt.to_string()),
                        ("error", e.to_string()),
                    ],
                );
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
    }
}

async fn handle_new_conn<const K: usize, const V: usize>(
    me: Arc<TcpTransport<K, V>>,
    stream: TcpStream,
    outgoing: bool,
    known_peer: NodeId,
    peer_addr: SocketAddr,
    log: crate::logging::Facade,
) {
    let mut stream = stream;
    if let Err(error) = stream.set_nodelay(true) {
        log.warn_event("nodelay_error", &[("error", error.to_string())]);
    }
    if outgoing {
        if !peer_endpoint_matches(&me.peers, known_peer, peer_addr) {
            return;
        }
        if let Err(e) = stream.write_all(&me.id.to_le_bytes()).await {
            log.error_event(
                "handshake_error",
                &[("peer", known_peer.to_string()), ("error", e.to_string())],
            );
            return;
        }
        let mut buf = [0u8; 8];
        if let Err(e) = stream.read_exact(&mut buf).await {
            log.error_event(
                "handshake_error",
                &[("peer", known_peer.to_string()), ("error", e.to_string())],
            );
            return;
        }
        let peer_id = u64::from_le_bytes(buf);
        if peer_id != known_peer {
            log.error_event(
                "peer_mismatch",
                &[
                    ("expected", known_peer.to_string()),
                    ("actual", peer_id.to_string()),
                ],
            );
            return;
        }
        let conn_id = me.next_conn_id();
        register_conn::<K, V>(me.clone(), peer_id, conn_id, stream, log).await;
    } else {
        let mut buf = [0u8; 8];
        if let Err(e) = stream.read_exact(&mut buf).await {
            log.error_event("handshake_error", &[("error", e.to_string())]);
            return;
        }
        let peer_id = u64::from_le_bytes(buf);
        if peer_id == me.id || !peer_endpoint_matches(&me.peers, peer_id, peer_addr) {
            log.warn_event("peer_mismatch", &[("peer", peer_id.to_string())]);
            return;
        }
        if let Err(e) = stream.write_all(&me.id.to_le_bytes()).await {
            log.error_event(
                "handshake_error",
                &[("peer", peer_id.to_string()), ("error", e.to_string())],
            );
            return;
        }
        let conn_id = me.next_conn_id();
        register_conn::<K, V>(me.clone(), peer_id, conn_id, stream, log).await;
    }
}

// Endpoint binding uses the connection's observed source address. It is not
// cryptographic authentication; deployments sharing one source address still
// require an authenticated transport.
fn peer_endpoint_matches(
    peers: &DashMap<NodeId, SocketAddr>,
    peer_id: NodeId,
    observed: SocketAddr,
) -> bool {
    peers
        .get(&peer_id)
        .is_some_and(|configured| configured.ip() == observed.ip())
}

async fn register_conn<const K: usize, const V: usize>(
    me: Arc<TcpTransport<K, V>>,
    peer_id: NodeId,
    conn_id: u64,
    stream: TcpStream,
    log: crate::logging::Facade,
) {
    let (read_half, write_half) = stream.into_split();
    let (txw, mut rxw) = mpsc::channel::<Vec<u8>>(1024);
    let writer_me = me.clone();
    tokio::spawn(async move {
        let mut w = write_half;
        while let Some(buf) = rxw.recv().await {
            if let Err(e) = w.write_all(&buf).await {
                log.error_event(
                    "send_error",
                    &[
                        ("peer", peer_id.to_string()),
                        ("bytes", buf.len().to_string()),
                        ("error", e.to_string()),
                    ],
                );
                break;
            }
        }
        writer_me.remove_writer(peer_id, conn_id);
    });
    me.writers.insert(peer_id, (conn_id, txw));
    tokio::spawn(async move {
        read_loop(me.clone(), peer_id, conn_id, read_half).await;
    });
}

async fn read_loop<const K: usize, const V: usize>(
    me: Arc<TcpTransport<K, V>>,
    peer_id: NodeId,
    conn_id: u64,
    mut r: tokio::net::tcp::OwnedReadHalf,
) {
    let log = logger_for("tcp");
    loop {
        let mut len_buf = [0u8; 4];
        if let Err(e) = r.read_exact(&mut len_buf).await {
            log.warn_event(
                "receive_error",
                &[("peer", peer_id.to_string()), ("error", e.to_string())],
            );
            break;
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut body = vec![0u8; len];
        if let Err(e) = r.read_exact(&mut body).await {
            log.warn_event(
                "receive_error",
                &[
                    ("peer", peer_id.to_string()),
                    ("bytes", len.to_string()),
                    ("error", e.to_string()),
                ],
            );
            break;
        }
        match bincode::deserialize::<Message<K, V>>(&body) {
            Ok(msg) => {
                let kind = message_type(&msg).to_owned();
                log.trace_event(
                    "receive",
                    &[
                        ("peer", peer_id.to_string()),
                        ("bytes", len.to_string()),
                        ("message", kind.clone()),
                    ],
                );
                if let Err(e) = me
                    .tx
                    .send(ReceivedMessage {
                        source: peer_id,
                        message: msg,
                    })
                    .await
                {
                    log.error_event(
                        "receive_error",
                        &[
                            ("peer", peer_id.to_string()),
                            ("message", kind),
                            ("error", e.to_string()),
                        ],
                    );
                }
            }
            Err(e) => log.warn_event(
                "decode_error",
                &[
                    ("peer", peer_id.to_string()),
                    ("bytes", len.to_string()),
                    ("error", e.to_string()),
                ],
            ),
        }
    }
    me.remove_writer(peer_id, conn_id);
}

#[async_trait::async_trait]
impl<const K: usize, const V: usize> Transport<K, V> for TcpTransport<K, V> {
    async fn send(&self, target: NodeId, msg: Message<K, V>) -> Result<(), TransportError> {
        let log = logger_for("tcp");
        let kind = message_type(&msg).to_owned();
        // Serialize directly behind the existing four-byte wire prefix so the
        // writer can submit the whole frame without a second payload copy.
        let mut buf = Vec::with_capacity(256);
        buf.extend_from_slice(&[0; 4]);
        bincode::serialize_into(&mut buf, &msg).map_err(|e| {
            log.error_event(
                "encode_error",
                &[
                    ("peer", target.to_string()),
                    ("message", kind.clone()),
                    ("error", e.to_string()),
                ],
            );
            TransportError::Serde(format!("serialize: {e}"))
        })?;
        let bytes = buf.len() - 4;
        let length = u32::try_from(bytes)
            .map_err(|_| TransportError::Serde("frame exceeds u32 length".into()))?;
        buf[..4].copy_from_slice(&length.to_le_bytes());
        let tx_opt = self
            .writers
            .get(&target)
            .map(|entry| entry.value().1.clone());
        match tx_opt {
            Some(tx) => match tx.send(buf).await {
                Ok(()) => {
                    log.trace_event(
                        "send",
                        &[
                            ("peer", target.to_string()),
                            ("bytes", bytes.to_string()),
                            ("message", kind),
                        ],
                    );
                    Ok(())
                }
                Err(e) => {
                    log.error_event(
                        "send_error",
                        &[
                            ("peer", target.to_string()),
                            ("bytes", bytes.to_string()),
                            ("message", kind),
                            ("error", e.to_string()),
                        ],
                    );
                    Err(TransportError::Network(format!("send queue: {e}")))
                }
            },
            None => {
                log.warn_event(
                    "send_error",
                    &[
                        ("peer", target.to_string()),
                        ("message", kind),
                        ("error", "no connection".to_owned()),
                    ],
                );
                Err(TransportError::Network(format!(
                    "no connection to {target}"
                )))
            }
        }
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Ok(self.recv_authenticated().await?.message)
    }

    async fn recv_authenticated(&self) -> Result<ReceivedMessage<K, V>, TransportError> {
        let log = logger_for("tcp");
        let mut rx = self.rx.lock().await;
        match rx.recv().await {
            Some(msg) => Ok(msg),
            None => {
                log.error_event("receive_error", &[("error", "transport closed".to_owned())]);
                Err(TransportError::Network("transport closed".into()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::TcpTransport;
    use crate::transport::Transport;
    use crate::types::Message;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    #[tokio::test]
    async fn tcp_transport_bidirectional() {
        use crate::params::{KEY_SIZE, VALUE_SIZE};
        const K: usize = KEY_SIZE;
        const V: usize = VALUE_SIZE;
        let addr1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let (t1, a1) = TcpTransport::<K, V>::bind(1, addr1).await.unwrap();
        let addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let (t2, a2) = TcpTransport::<K, V>::bind(2, addr2).await.unwrap();
        t1.add_peer(2, a2).await;
        t2.add_peer(1, a1).await;

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        t1.send(2, Message::Heartbeat { from: 1 }).await.unwrap();
        t2.send(1, Message::Heartbeat { from: 2 }).await.unwrap();

        let m1 = t2.recv().await.unwrap();
        let m2 = t1.recv().await.unwrap();
        match (m1, m2) {
            (Message::Heartbeat { from: 1 }, Message::Heartbeat { from: 2 }) => {}
            other => panic!("bad msgs: {:?}", other),
        }
    }

    #[tokio::test]
    async fn tcp_rejects_unconfigured_handshake_identity() {
        use crate::params::{KEY_SIZE, VALUE_SIZE};
        use tokio::io::AsyncWriteExt;
        use tokio::time::{timeout, Duration};

        const K: usize = KEY_SIZE;
        const V: usize = VALUE_SIZE;
        let (transport, addr) =
            TcpTransport::<K, V>::bind(1, SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
                .await
                .unwrap();
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream.write_all(&99u64.to_le_bytes()).await.unwrap();
        let body = bincode::serialize(&Message::<K, V>::Heartbeat { from: 99 }).unwrap();
        stream
            .write_all(&(body.len() as u32).to_le_bytes())
            .await
            .unwrap();
        stream.write_all(&body).await.unwrap();

        let result = timeout(Duration::from_millis(100), transport.recv_authenticated()).await;
        assert!(result.is_err() || result.unwrap().is_err());
    }

    #[tokio::test]
    async fn tcp_rejects_configured_peer_id_from_wrong_endpoint() {
        use crate::params::{KEY_SIZE, VALUE_SIZE};
        use tokio::io::AsyncWriteExt;
        use tokio::time::{timeout, Duration};

        const K: usize = KEY_SIZE;
        const V: usize = VALUE_SIZE;
        let (transport, addr) =
            TcpTransport::<K, V>::bind(2, SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
                .await
                .unwrap();
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let source = stream.local_addr().unwrap();
        let configured = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)), source.port());
        transport.add_peer(1, configured).await;

        stream.write_all(&1u64.to_le_bytes()).await.unwrap();
        let body = bincode::serialize(&Message::<K, V>::Heartbeat { from: 1 }).unwrap();
        stream
            .write_all(&(body.len() as u32).to_le_bytes())
            .await
            .unwrap();
        stream.write_all(&body).await.unwrap();

        let result = timeout(Duration::from_millis(100), transport.recv_authenticated()).await;
        assert!(result.is_err() || result.unwrap().is_err());
    }

    #[test]
    fn endpoint_binding_trusts_the_network_when_source_ips_are_shared() {
        use super::peer_endpoint_matches;
        use dashmap::DashMap;

        let peers = DashMap::new();
        peers.insert(1, SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 4101));

        assert!(peer_endpoint_matches(
            &peers,
            1,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 4102),
        ));
    }
}

/* tcp.rs ends here */
