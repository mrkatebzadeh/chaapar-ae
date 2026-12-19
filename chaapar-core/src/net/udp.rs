/* udp.rs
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
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;

pub struct UdpTransport<const K: usize, const V: usize> {
    sock: Arc<UdpSocket>,
    peers: DashMap<NodeId, SocketAddr>,
    rx: tokio::sync::Mutex<mpsc::Receiver<ReceivedMessage<K, V>>>,
    tx: mpsc::Sender<ReceivedMessage<K, V>>,
}

impl<const K: usize, const V: usize> UdpTransport<K, V> {
    pub async fn bind(
        _id: NodeId,
        bind: SocketAddr,
    ) -> Result<(Arc<Self>, SocketAddr), TransportError> {
        let log = logger_for("udp");
        let sock = match UdpSocket::bind(bind).await {
            Ok(sock) => sock,
            Err(e) => {
                log.error_event(
                    "bind_error",
                    &[("address", bind.to_string()), ("error", e.to_string())],
                );
                return Err(TransportError::Network(format!("bind: {e}")));
            }
        };
        let local = match sock.local_addr() {
            Ok(local) => local,
            Err(e) => {
                log.error_event("local_address_error", &[("error", e.to_string())]);
                return Err(TransportError::Network(format!("locaddr: {e}")));
            }
        };
        log.info_event("bound", &[("address", local.to_string())]);
        let sock = Arc::new(sock);
        let (tx, rx) = mpsc::channel::<ReceivedMessage<K, V>>(1024);
        let me = Arc::new(Self {
            sock: sock.clone(),
            peers: DashMap::new(),
            rx: tokio::sync::Mutex::new(rx),
            tx,
        });
        let me_read = me.clone();
        tokio::spawn(async move {
            read_loop(sock, me_read).await;
        });
        Ok((me, local))
    }

    pub async fn add_peer(self: &Arc<Self>, peer_id: NodeId, addr: SocketAddr) {
        self.peers.insert(peer_id, addr);
    }
}

async fn read_loop<const K: usize, const V: usize>(
    sock: Arc<UdpSocket>,
    me: Arc<UdpTransport<K, V>>,
) {
    let log = logger_for("udp");
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let (n, peer) = match sock.recv_from(&mut buf).await {
            Ok(result) => result,
            Err(e) => {
                log.error_event("receive_error", &[("error", e.to_string())]);
                break;
            }
        };
        match bincode::deserialize::<Message<K, V>>(&buf[..n]) {
            Ok(msg) => {
                let kind = message_type(&msg).to_owned();
                log.trace_event(
                    "receive",
                    &[
                        ("peer", peer.to_string()),
                        ("bytes", n.to_string()),
                        ("message", kind.clone()),
                    ],
                );
                let source = me
                    .peers
                    .iter()
                    .find_map(|entry| (*entry.value() == peer).then_some(*entry.key()));
                let Some(source) = source else {
                    log.warn_event(
                        "receive_error",
                        &[
                            ("peer", peer.to_string()),
                            ("error", "unknown peer".to_owned()),
                        ],
                    );
                    continue;
                };
                if let Err(e) = me
                    .tx
                    .send(ReceivedMessage {
                        source,
                        message: msg,
                    })
                    .await
                {
                    log.error_event(
                        "receive_error",
                        &[
                            ("peer", peer.to_string()),
                            ("message", kind),
                            ("error", e.to_string()),
                        ],
                    );
                }
            }
            Err(e) => log.warn_event(
                "decode_error",
                &[
                    ("peer", peer.to_string()),
                    ("bytes", n.to_string()),
                    ("error", e.to_string()),
                ],
            ),
        }
    }
}

#[async_trait::async_trait]
impl<const K: usize, const V: usize> Transport<K, V> for UdpTransport<K, V> {
    async fn send(&self, target: NodeId, msg: Message<K, V>) -> Result<(), TransportError> {
        let log = logger_for("udp");
        let kind = message_type(&msg).to_owned();
        let addr = self
            .peers
            .get(&target)
            .map(|entry| *entry.value())
            .ok_or_else(|| {
                log.warn_event(
                    "send_error",
                    &[
                        ("peer", target.to_string()),
                        ("message", kind.clone()),
                        ("error", "unknown peer".to_owned()),
                    ],
                );
                TransportError::Network(format!("unknown peer {target}"))
            })?;
        let buf = bincode::serialize(&msg).map_err(|e| {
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
        let bytes = buf.len();
        match self.sock.send_to(&buf, addr).await {
            Ok(_) => {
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
                        ("error", e.to_string()),
                    ],
                );
                Err(TransportError::Network(format!("send_to: {e}")))
            }
        }
    }
    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Ok(self.recv_authenticated().await?.message)
    }

    async fn recv_authenticated(&self) -> Result<ReceivedMessage<K, V>, TransportError> {
        let log = logger_for("udp");
        let mut rx = self.rx.lock().await;
        match rx.recv().await {
            Some(msg) => Ok(msg),
            None => {
                log.error_event(
                    "receive_error",
                    &[("error", "udp transport closed".to_owned())],
                );
                Err(TransportError::Network("udp transport closed".into()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::UdpTransport;
    use crate::transport::Transport;
    use crate::types::Message;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    #[tokio::test]
    async fn udp_transport_bidirectional() {
        use crate::params::{KEY_SIZE, VALUE_SIZE};
        const K: usize = KEY_SIZE;
        const V: usize = VALUE_SIZE;
        let (t1, a1) =
            UdpTransport::<K, V>::bind(1, SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
                .await
                .unwrap();
        let (t2, a2) =
            UdpTransport::<K, V>::bind(2, SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
                .await
                .unwrap();
        t1.add_peer(2, a2).await;
        t2.add_peer(1, a1).await;

        t1.send(2, Message::Heartbeat { from: 1 }).await.unwrap();
        t2.send(1, Message::Heartbeat { from: 2 }).await.unwrap();
        let m1 = t2.recv().await.unwrap();
        let m2 = t1.recv().await.unwrap();
        match (m1, m2) {
            (Message::Heartbeat { from: 1 }, Message::Heartbeat { from: 2 }) => {}
            other => panic!("bad msgs: {:?}", other),
        }
    }
}

/* udp.rs ends here */
