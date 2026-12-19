/* net.rs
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

use crate::routing::ReplicaSelector;
use chaapar_core::logging::logger_for;
use chaapar_core::semantics::{ClientRequestId, ConfigurationEpoch};
use chaapar_core::types::{ClientRequest, ClientResponse, Message, Op, Status};
use chaapar_core::{Key, Value};
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket, UnixStream};
use tokio::sync::Mutex;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("io: {0}")]
    Io(String),
    #[error("parse: {0}")]
    Parse(String),
}

#[derive(Clone, Copy, Debug)]
pub enum NetKind {
    Tcp,
    Udp,
    Unix,
    Rdma,
}

#[derive(Clone, Copy, Debug)]
pub enum Proto {
    Json,
    Bincode,
}

pub struct ClientBuilder<const K: usize, const V: usize> {
    pub net: NetKind,
    pub proto: Proto,
    pub replicas: Vec<String>,
    pub selector: ReplicaSelector,
    pub shards: usize,
    pub waverunner: bool,
    pub expected_epoch: ConfigurationEpoch,
}

impl<const K: usize, const V: usize> ClientBuilder<K, V> {
    pub fn new(
        net: NetKind,
        proto: Proto,
        replicas: Vec<String>,
        selector: ReplicaSelector,
    ) -> Self {
        Self {
            net,
            proto,
            replicas,
            selector,
            shards: 1,
            waverunner: false,
            expected_epoch: ConfigurationEpoch::ZERO,
        }
    }

    pub fn with_shards(mut self, shards: usize) -> Self {
        self.shards = shards.max(1);
        self
    }

    pub fn with_waverunner_leaders(mut self, leaders: Vec<String>) -> Self {
        self.replicas = leaders;
        self.waverunner = true;
        self
    }

    pub fn with_epoch(mut self, epoch: ConfigurationEpoch) -> Self {
        self.expected_epoch = epoch;
        self
    }
    pub async fn build(self) -> Result<Client<K, V>, ClientError> {
        if self.waverunner && self.replicas.len() != self.shards.max(1) {
            return Err(ClientError::Io(
                "Waverunner requires exactly one leader endpoint per shard".into(),
            ));
        }
        Client::connect(self).await
    }
}

pub struct Client<const K: usize, const V: usize> {
    net: NetKind,
    proto: Proto,
    conns: Vec<Conn>,
    rng: tokio::sync::Mutex<StdRng>,
    next_request: AtomicU64,
    selector: ReplicaSelector,
    shards: usize,
    waverunner: bool,
    next_round_robin: AtomicUsize,
    expected_epoch: ConfigurationEpoch,
}

enum Conn {
    Tcp(Mutex<TcpStream>),
    Udp(SocketAddr),
    Unix(Mutex<UnixStream>),
    Rdma(Mutex<chaapar_core::net::RdmaStream>),
}

impl<const K: usize, const V: usize> Client<K, V> {
    async fn connect(b: ClientBuilder<K, V>) -> Result<Self, ClientError> {
        let log = logger_for("client");
        log.info_event(
            "startup",
            &[
                ("network", format!("{:?}", b.net).to_lowercase()),
                ("protocol", format!("{:?}", b.proto).to_lowercase()),
                ("replica_count", b.replicas.len().to_string()),
                ("shard_count", b.shards.max(1).to_string()),
                ("waverunner", b.waverunner.to_string()),
            ],
        );
        let mut conns = Vec::new();
        match b.net {
            NetKind::Tcp => {
                for (replica, addr) in b.replicas.iter().enumerate() {
                    let s = TcpStream::connect(addr).await.map_err(|e| {
                        log.error_event(
                            "connection_failed",
                            &[
                                ("network", "tcp".to_owned()),
                                ("replica", replica.to_string()),
                                ("address", addr.clone()),
                                ("error", e.to_string()),
                            ],
                        );
                        ClientError::Io(e.to_string())
                    })?;
                    log.info_event(
                        "connection_established",
                        &[
                            ("network", "tcp".to_owned()),
                            ("replica", replica.to_string()),
                            ("address", addr.clone()),
                        ],
                    );
                    conns.push(Conn::Tcp(Mutex::new(s)));
                }
            }
            NetKind::Udp => {
                for (replica, addr) in b.replicas.iter().enumerate() {
                    let a: SocketAddr = addr.parse::<SocketAddr>().map_err(|e| {
                        log.error_event(
                            "connection_failed",
                            &[
                                ("network", "udp".to_owned()),
                                ("replica", replica.to_string()),
                                ("address", addr.clone()),
                                ("error", e.to_string()),
                            ],
                        );
                        ClientError::Parse(e.to_string())
                    })?;
                    log.info_event(
                        "connection_established",
                        &[
                            ("network", "udp".to_owned()),
                            ("replica", replica.to_string()),
                            ("address", addr.clone()),
                        ],
                    );
                    conns.push(Conn::Udp(a));
                }
            }
            NetKind::Unix => {
                for (replica, path) in b.replicas.iter().enumerate() {
                    let s = UnixStream::connect(PathBuf::from(path))
                        .await
                        .map_err(|e| {
                            log.error_event(
                                "connection_failed",
                                &[
                                    ("network", "unix".to_owned()),
                                    ("replica", replica.to_string()),
                                    ("path", path.clone()),
                                    ("error", e.to_string()),
                                ],
                            );
                            ClientError::Io(e.to_string())
                        })?;
                    log.info_event(
                        "connection_established",
                        &[
                            ("network", "unix".to_owned()),
                            ("replica", replica.to_string()),
                            ("path", path.clone()),
                        ],
                    );
                    conns.push(Conn::Unix(Mutex::new(s)));
                }
            }
            NetKind::Rdma => {
                for (replica, addr) in b.replicas.iter().enumerate() {
                    let s = chaapar_core::net::RdmaStream::connect(addr)
                        .await
                        .map_err(|e| {
                            log.error_event(
                                "connection_failed",
                                &[
                                    ("network", "rdma".to_owned()),
                                    ("replica", replica.to_string()),
                                    ("address", addr.clone()),
                                    ("error", e.to_string()),
                                ],
                            );
                            ClientError::Io(e.to_string())
                        })?;
                    log.info_event(
                        "connection_established",
                        &[
                            ("network", "rdma".to_owned()),
                            ("replica", replica.to_string()),
                            ("address", addr.clone()),
                        ],
                    );
                    conns.push(Conn::Rdma(Mutex::new(s)));
                }
            }
        }
        Ok(Self {
            net: b.net,
            proto: b.proto,
            conns,
            rng: tokio::sync::Mutex::new(StdRng::from_entropy()),
            next_request: AtomicU64::new(1),
            selector: b.selector,
            shards: b.shards.max(1),
            waverunner: b.waverunner,
            next_round_robin: AtomicUsize::new(0),
            expected_epoch: b.expected_epoch,
        })
    }

    async fn pick_conn(&self, key: &Key<K>) -> Vec<usize> {
        let log = logger_for("client");
        if self.conns.is_empty() {
            log.warn_event(
                "replica_selection_empty",
                &[("selector", self.selector.name().to_owned())],
            );
            return Vec::new();
        }
        let shard = self.shard_for(key);
        let targets = if self.waverunner {
            vec![shard % self.conns.len()]
        } else {
            match self.selector {
                ReplicaSelector::All => (0..self.conns.len()).collect(),
                ReplicaSelector::RoundRobin => {
                    let i =
                        self.next_round_robin.fetch_add(1, Ordering::Relaxed) % self.conns.len();
                    vec![i]
                }
                ReplicaSelector::Any => {
                    let shard = self.shard_for(key);
                    if self.shards > 1 {
                        vec![shard % self.conns.len()]
                    } else {
                        let mut rng = self.rng.lock().await;
                        vec![rng.gen::<usize>() % self.conns.len()]
                    }
                }
            }
        };
        log.trace_event(
            "replica_selected",
            &[
                (
                    "selector",
                    if self.waverunner {
                        "waverunner"
                    } else {
                        self.selector.name()
                    }
                    .to_owned(),
                ),
                ("shard", shard.to_string()),
                (
                    "replicas",
                    targets
                        .iter()
                        .map(usize::to_string)
                        .collect::<Vec<_>>()
                        .join(","),
                ),
            ],
        );
        targets
    }

    fn shard_for(&self, key: &Key<K>) -> usize {
        chaapar_core::shard_for_key(key, self.shards) as usize
    }

    pub async fn get(&self, key: &Key<K>) -> Result<Option<Value<V>>, ClientError> {
        self.exec(Op::Get, *key, None).await
    }
    pub async fn put(&self, key: Key<K>, value: Value<V>) -> Result<(), ClientError> {
        let _ = self.exec(Op::Put, key, Some(value)).await?;
        Ok(())
    }

    async fn exec(
        &self,
        op: Op,
        key: Key<K>,
        value: Option<Value<V>>,
    ) -> Result<Option<Value<V>>, ClientError> {
        let log = logger_for("client");
        let operation = operation_name(&op);
        let shard = self.shard_for(&key) as u32;
        let targets = self.pick_conn(&key).await;
        let request_id = ClientRequestId {
            client: 0,
            sequence: self.next_request.fetch_add(1, Ordering::Relaxed),
        };
        let req: Message<K, V> = Message::ClientRequest(ClientRequest {
            request_id,
            expected_epoch: self.expected_epoch,
            shard,
            op: op.clone(),
            key,
            value,
        });
        let mut last = None;
        for idx in targets {
            let reply = match self
                .exec_to(
                    idx,
                    op.clone(),
                    req_key::<K, V>(&req),
                    req_value::<K, V>(&req),
                    request_id,
                    shard,
                )
                .await
            {
                Ok(reply) => reply,
                Err(error) => {
                    log.warn_event(
                        "request_failed",
                        &[
                            ("operation", operation.to_owned()),
                            ("shard", shard.to_string()),
                            ("replica", idx.to_string()),
                            ("error", error.to_string()),
                        ],
                    );
                    return Err(error);
                }
            };
            last = reply;
        }
        Ok(last)
    }

    async fn exec_to(
        &self,
        idx: usize,
        op: Op,
        key: Key<K>,
        value: Option<Value<V>>,
        request_id: ClientRequestId,
        shard: u32,
    ) -> Result<Option<Value<V>>, ClientError> {
        let operation = operation_name(&op);
        let req: Message<K, V> = Message::ClientRequest(ClientRequest {
            request_id,
            expected_epoch: self.expected_epoch,
            shard,
            op,
            key,
            value,
        });
        let mut last = None;
        match (&self.conns[idx], self.net, self.proto) {
            (Conn::Tcp(s), NetKind::Tcp, Proto::Json) => {
                let mut st = s.lock().await;
                let js =
                    serde_json::to_string(&req).map_err(|e| ClientError::Parse(e.to_string()))?;
                st.write_all(js.as_bytes())
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                st.write_all(b"\n")
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                log_request_sent(idx, shard, operation, js.len() + 1);
                let mut buf = Vec::with_capacity(256);
                loop {
                    let mut b = [0u8; 1];
                    st.read_exact(&mut b)
                        .await
                        .map_err(|e| ClientError::Io(e.to_string()))?;
                    if b[0] == b'\n' {
                        break;
                    }
                    buf.push(b[0]);
                }
                log_response_received(idx, shard, operation, buf.len() + 1);
                let msg: Message<K, V> =
                    serde_json::from_slice(&buf).map_err(|e| ClientError::Parse(e.to_string()))?;
                if let Message::ClientResponse(ClientResponse { status, value }) = msg {
                    match status {
                        Status::Ok => last = value,
                        Status::Miss => last = None,
                        Status::Unavailable => return Err(ClientError::Io("unavailable".into())),
                        Status::Err(e) => return Err(ClientError::Io(e)),
                    }
                }
            }
            (Conn::Tcp(s), NetKind::Tcp, Proto::Bincode) => {
                let mut st = s.lock().await;
                let buf =
                    bincode::serialize(&req).map_err(|e| ClientError::Parse(e.to_string()))?;
                st.write_all(&(buf.len() as u32).to_le_bytes())
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                st.write_all(&buf)
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                log_request_sent(idx, shard, operation, buf.len() + 4);
                let mut len_buf = [0u8; 4];
                st.read_exact(&mut len_buf)
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                let len = u32::from_le_bytes(len_buf) as usize;
                let mut body = vec![0u8; len];
                st.read_exact(&mut body)
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                log_response_received(idx, shard, operation, body.len() + 4);
                let msg: Message<K, V> =
                    bincode::deserialize(&body).map_err(|e| ClientError::Parse(e.to_string()))?;
                if let Message::ClientResponse(ClientResponse { status, value }) = msg {
                    match status {
                        Status::Ok => last = value,
                        Status::Miss => last = None,
                        Status::Unavailable => return Err(ClientError::Io("unavailable".into())),
                        Status::Err(e) => return Err(ClientError::Io(e)),
                    }
                }
            }
            (Conn::Unix(s), NetKind::Unix, Proto::Json) => {
                let mut st = s.lock().await;
                let js =
                    serde_json::to_string(&req).map_err(|e| ClientError::Parse(e.to_string()))?;
                st.write_all(js.as_bytes())
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                st.write_all(b"\n")
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                log_request_sent(idx, shard, operation, js.len() + 1);
                let mut buf = Vec::with_capacity(256);
                loop {
                    let mut b = [0u8; 1];
                    st.read_exact(&mut b)
                        .await
                        .map_err(|e| ClientError::Io(e.to_string()))?;
                    if b[0] == b'\n' {
                        break;
                    }
                    buf.push(b[0]);
                }
                log_response_received(idx, shard, operation, buf.len() + 1);
                let msg: Message<K, V> =
                    serde_json::from_slice(&buf).map_err(|e| ClientError::Parse(e.to_string()))?;
                if let Message::ClientResponse(ClientResponse { status, value }) = msg {
                    match status {
                        Status::Ok => last = value,
                        Status::Miss => last = None,
                        Status::Unavailable => return Err(ClientError::Io("unavailable".into())),
                        Status::Err(e) => return Err(ClientError::Io(e)),
                    }
                }
            }
            (Conn::Unix(s), NetKind::Unix, Proto::Bincode) => {
                let mut st = s.lock().await;
                let buf =
                    bincode::serialize(&req).map_err(|e| ClientError::Parse(e.to_string()))?;
                st.write_all(&(buf.len() as u32).to_le_bytes())
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                st.write_all(&buf)
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                log_request_sent(idx, shard, operation, buf.len() + 4);
                let mut len_buf = [0u8; 4];
                st.read_exact(&mut len_buf)
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                let len = u32::from_le_bytes(len_buf) as usize;
                let mut body = vec![0u8; len];
                st.read_exact(&mut body)
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                log_response_received(idx, shard, operation, body.len() + 4);
                let msg: Message<K, V> =
                    bincode::deserialize(&body).map_err(|e| ClientError::Parse(e.to_string()))?;
                if let Message::ClientResponse(ClientResponse { status, value }) = msg {
                    match status {
                        Status::Ok => last = value,
                        Status::Miss => last = None,
                        Status::Unavailable => return Err(ClientError::Io("unavailable".into())),
                        Status::Err(e) => return Err(ClientError::Io(e)),
                    }
                }
            }
            (Conn::Udp(addr), NetKind::Udp, _) => {
                let out =
                    match self.proto {
                        Proto::Bincode => bincode::serialize(&req)
                            .map_err(|e| ClientError::Parse(e.to_string()))?,
                        Proto::Json => serde_json::to_vec(&req)
                            .map_err(|e| ClientError::Parse(e.to_string()))?,
                    };
                let bind_addr = if addr.is_ipv4() {
                    "0.0.0.0:0"
                } else {
                    "[::]:0"
                };
                let exchange = async {
                    let sock = UdpSocket::bind(bind_addr).await?;
                    sock.connect(*addr).await?;
                    sock.send(&out).await?;
                    log_request_sent(idx, shard, operation, out.len());
                    let mut buf = vec![0u8; 64 * 1024];
                    let n = sock.recv(&mut buf).await?;
                    Ok::<_, std::io::Error>((buf, n))
                };
                let (buf, n) = tokio::time::timeout(Duration::from_secs(5), exchange)
                    .await
                    .map_err(|_| ClientError::Io("udp exchange timed out".into()))?
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                log_response_received(idx, shard, operation, n);
                let msg: Message<K, V> = match self.proto {
                    Proto::Bincode => bincode::deserialize(&buf[..n])
                        .map_err(|e| ClientError::Parse(e.to_string()))?,
                    Proto::Json => serde_json::from_slice(&buf[..n])
                        .map_err(|e| ClientError::Parse(e.to_string()))?,
                };
                if let Message::ClientResponse(ClientResponse { status, value }) = msg {
                    match status {
                        Status::Ok => last = value,
                        Status::Miss => last = None,
                        Status::Unavailable => return Err(ClientError::Io("unavailable".into())),
                        Status::Err(e) => return Err(ClientError::Io(e)),
                    }
                }
            }
            (Conn::Rdma(s), NetKind::Rdma, Proto::Json) => {
                let mut st = s.lock().await;
                let js =
                    serde_json::to_string(&req).map_err(|e| ClientError::Parse(e.to_string()))?;
                st.write_all(js.as_bytes())
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                st.write_all(b"\n")
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                log_request_sent(idx, shard, operation, js.len() + 1);
                let mut buf = Vec::with_capacity(256);
                loop {
                    let mut b = [0u8; 1];
                    st.read_exact(&mut b)
                        .await
                        .map_err(|e| ClientError::Io(e.to_string()))?;
                    if b[0] == b'\n' {
                        break;
                    }
                    buf.push(b[0]);
                }
                log_response_received(idx, shard, operation, buf.len() + 1);
                let msg: Message<K, V> =
                    serde_json::from_slice(&buf).map_err(|e| ClientError::Parse(e.to_string()))?;
                if let Message::ClientResponse(ClientResponse { status, value }) = msg {
                    match status {
                        Status::Ok => last = value,
                        Status::Miss => last = None,
                        Status::Unavailable => return Err(ClientError::Io("unavailable".into())),
                        Status::Err(e) => return Err(ClientError::Io(e)),
                    }
                }
            }
            (Conn::Rdma(s), NetKind::Rdma, Proto::Bincode) => {
                let mut st = s.lock().await;
                let buf =
                    bincode::serialize(&req).map_err(|e| ClientError::Parse(e.to_string()))?;
                st.write_all(&(buf.len() as u32).to_le_bytes())
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                st.write_all(&buf)
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                log_request_sent(idx, shard, operation, buf.len() + 4);
                let mut len_buf = [0u8; 4];
                st.read_exact(&mut len_buf)
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                let len = u32::from_le_bytes(len_buf) as usize;
                let mut body = vec![0u8; len];
                st.read_exact(&mut body)
                    .await
                    .map_err(|e| ClientError::Io(e.to_string()))?;
                log_response_received(idx, shard, operation, body.len() + 4);
                let msg: Message<K, V> =
                    bincode::deserialize(&body).map_err(|e| ClientError::Parse(e.to_string()))?;
                if let Message::ClientResponse(ClientResponse { status, value }) = msg {
                    match status {
                        Status::Ok => last = value,
                        Status::Miss => last = None,
                        Status::Unavailable => return Err(ClientError::Io("unavailable".into())),
                        Status::Err(e) => return Err(ClientError::Io(e)),
                    }
                }
            }
            _ => return Err(ClientError::Io("mismatched net/proto/conn".into())),
        }
        Ok(last)
    }
}

fn operation_name(op: &Op) -> &'static str {
    match op {
        Op::Get => "get",
        Op::Put => "put",
    }
}

fn log_request_sent(replica: usize, shard: u32, operation: &str, bytes: usize) {
    logger_for("client").trace_event(
        "request_sent",
        &[
            ("operation", operation.to_owned()),
            ("shard", shard.to_string()),
            ("replica", replica.to_string()),
            ("bytes", bytes.to_string()),
        ],
    );
}

fn log_response_received(replica: usize, shard: u32, operation: &str, bytes: usize) {
    logger_for("client").trace_event(
        "response_received",
        &[
            ("operation", operation.to_owned()),
            ("shard", shard.to_string()),
            ("replica", replica.to_string()),
            ("bytes", bytes.to_string()),
        ],
    );
}

#[inline]
fn req_key<const K: usize, const V: usize>(req: &Message<K, V>) -> Key<K> {
    match req {
        Message::ClientRequest(cr) => cr.key,
        _ => [0u8; K],
    }
}
#[inline]
fn req_value<const K: usize, const V: usize>(req: &Message<K, V>) -> Option<Value<V>> {
    match req {
        Message::ClientRequest(cr) => cr.value,
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
    use chaapar_core::types::{ClientRequest, ClientResponse};

    const K: usize = KEY_SIZE;
    const V: usize = VALUE_SIZE;

    fn key_from_str(s: &str) -> Key<K> {
        let mut key = [0u8; K];
        let bytes = s.as_bytes();
        let len = bytes.len().min(K);
        key[..len].copy_from_slice(&bytes[..len]);
        key
    }

    fn value_from_str(s: &str) -> Value<V> {
        let mut value = [0u8; V];
        let bytes = s.as_bytes();
        let len = bytes.len().min(V);
        value[..len].copy_from_slice(&bytes[..len]);
        value
    }

    #[test]
    fn client_uses_the_shared_core_shard_hash() {
        let client = Client::<K, V> {
            net: NetKind::Tcp,
            proto: Proto::Bincode,
            conns: Vec::new(),
            rng: tokio::sync::Mutex::new(StdRng::seed_from_u64(1)),
            next_request: AtomicU64::new(1),
            selector: ReplicaSelector::Any,
            shards: 8,
            waverunner: false,
            next_round_robin: AtomicUsize::new(0),
            expected_epoch: ConfigurationEpoch::ZERO,
        };
        for value in 0..=u8::MAX {
            let key = [value; K];
            assert_eq!(
                client.shard_for(&key) as u32,
                chaapar_core::shard_for_key(&key, client.shards)
            );
        }
    }

    // Helper: run a one-shot TCP bincode server that handles a single request
    async fn run_tcp_bincode_server<F>(addr_tx: tokio::sync::oneshot::Sender<String>, handler: F)
    where
        F: Fn(Message<K, V>) -> Message<K, V> + Send + 'static,
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let _ = addr_tx.send(addr);
        let (mut stream, _) = listener.accept().await.unwrap();
        // Read length-prefixed bincode
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await.unwrap();
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut body = vec![0u8; len];
        stream.read_exact(&mut body).await.unwrap();
        let msg: Message<K, V> = bincode::deserialize(&body).unwrap();
        let resp = handler(msg);
        let out = bincode::serialize(&resp).unwrap();
        let len = (out.len() as u32).to_le_bytes();
        stream.write_all(&len).await.unwrap();
        stream.write_all(&out).await.unwrap();
    }

    #[tokio::test]
    async fn tcp_bincode_put_ok() {
        // Server replies Ok to any ClientRequest
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(run_tcp_bincode_server(tx, |msg| match msg {
            Message::ClientRequest(ClientRequest { .. }) => {
                Message::ClientResponse(ClientResponse {
                    status: Status::Ok,
                    value: None,
                })
            }
            _ => panic!("unexpected message"),
        }));
        let addr = rx.await.unwrap();
        let client = ClientBuilder::<K, V>::new(
            NetKind::Tcp,
            Proto::Bincode,
            vec![addr],
            ReplicaSelector::Any,
        )
        .build()
        .await
        .unwrap();
        client
            .put(key_from_str("k"), value_from_str("v"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn waverunner_routes_each_shard_to_one_fixed_leader_connection() {
        let mut listeners = Vec::new();
        let mut leaders = Vec::new();
        for _ in 0..3 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            leaders.push(listener.local_addr().unwrap().to_string());
            listeners.push(listener);
        }
        let client = ClientBuilder::<K, V>::new(
            NetKind::Tcp,
            Proto::Bincode,
            vec![leaders[0].clone()],
            ReplicaSelector::RoundRobin,
        )
        .with_shards(3)
        .with_waverunner_leaders(leaders)
        .build()
        .await
        .unwrap();

        for value in 0..32u8 {
            let key = [value; K];
            let shard = client.shard_for(&key);
            assert_eq!(client.pick_conn(&key).await, vec![shard]);
        }
        drop(client);
        drop(listeners);
    }

    #[tokio::test]
    async fn tcp_bincode_get_ok_returns_value() {
        let val = value_from_str("xyz");
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(run_tcp_bincode_server(tx, move |msg| match msg {
            Message::ClientRequest(ClientRequest {
                op,
                key: _,
                value: _,
                ..
            }) => match op {
                Op::Get => Message::ClientResponse(ClientResponse {
                    status: Status::Ok,
                    value: Some(val),
                }),
                _ => panic!("expected Get"),
            },
            _ => panic!("unexpected message"),
        }));
        let addr = rx.await.unwrap();
        let client = ClientBuilder::<K, V>::new(
            NetKind::Tcp,
            Proto::Bincode,
            vec![addr],
            ReplicaSelector::Any,
        )
        .build()
        .await
        .unwrap();
        let got = client.get(&key_from_str("k")).await.unwrap();
        assert_eq!(got.unwrap()[..3], *b"xyz");
    }

    // Helper: run a one-shot TCP JSON server (newline-delimited) for a single request
    async fn run_tcp_json_server<F>(addr_tx: tokio::sync::oneshot::Sender<String>, handler: F)
    where
        F: Fn(Message<K, V>) -> Message<K, V> + Send + 'static,
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let _ = addr_tx.send(addr);
        let (mut stream, _) = listener.accept().await.unwrap();
        // Read a line
        let mut line = Vec::new();
        loop {
            let mut b = [0u8; 1];
            stream.read_exact(&mut b).await.unwrap();
            if b[0] == b'\n' {
                break;
            }
            line.push(b[0]);
        }
        let msg: Message<K, V> = serde_json::from_slice(&line).unwrap();
        let resp = handler(msg);
        let mut out = serde_json::to_vec(&resp).unwrap();
        out.push(b'\n');
        stream.write_all(&out).await.unwrap();
    }

    #[tokio::test]
    async fn tcp_json_put_ok() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(run_tcp_json_server(tx, |msg| match msg {
            Message::ClientRequest(_) => Message::ClientResponse(ClientResponse {
                status: Status::Ok,
                value: None,
            }),
            _ => panic!("unexpected message"),
        }));
        let addr = rx.await.unwrap();
        let client =
            ClientBuilder::<K, V>::new(NetKind::Tcp, Proto::Json, vec![addr], ReplicaSelector::Any)
                .build()
                .await
                .unwrap();
        client
            .put(key_from_str("a"), value_from_str("b"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn tcp_json_get_ok_returns_value() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(run_tcp_json_server(tx, |msg| match msg {
            Message::ClientRequest(ClientRequest { op, .. }) => match op {
                Op::Get => Message::ClientResponse(ClientResponse {
                    status: Status::Ok,
                    value: Some(value_from_str("jsonv")),
                }),
                _ => panic!("expected Get"),
            },
            _ => panic!("unexpected"),
        }));
        let addr = rx.await.unwrap();
        let client =
            ClientBuilder::<K, V>::new(NetKind::Tcp, Proto::Json, vec![addr], ReplicaSelector::Any)
                .build()
                .await
                .unwrap();
        let got = client.get(&key_from_str("a")).await.unwrap();
        assert_eq!(got.unwrap()[..5], *b"jsonv");
    }

    #[tokio::test]
    async fn tcp_bincode_status_err_propagates() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(run_tcp_bincode_server(tx, |_msg| {
            Message::ClientResponse(ClientResponse {
                status: Status::Err("oops".to_string()),
                value: None,
            })
        }));
        let addr = rx.await.unwrap();
        let client = ClientBuilder::<K, V>::new(
            NetKind::Tcp,
            Proto::Bincode,
            vec![addr],
            ReplicaSelector::Any,
        )
        .build()
        .await
        .unwrap();
        let err = client
            .put(key_from_str("k"), value_from_str("v"))
            .await
            .expect_err("expected error");
        match err {
            ClientError::Io(msg) => assert_eq!(msg, "oops"),
            other => panic!("unexpected error: {:?}", other),
        }
    }

    #[tokio::test]
    async fn tcp_bincode_disconnect_errors() {
        // Server accepts and closes without responding
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream); // close immediately
        });

        let client = ClientBuilder::<K, V>::new(
            NetKind::Tcp,
            Proto::Bincode,
            vec![addr],
            ReplicaSelector::Any,
        )
        .build()
        .await
        .unwrap();
        let res = client.get(&key_from_str("k")).await;
        assert!(res.is_err(), "expected error on disconnect");
    }

    // UDP bincode single request/response
    #[tokio::test]
    async fn udp_bincode_get_ok() {
        let sock = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = sock.local_addr().unwrap();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 64 * 1024];
            let (n, peer) = sock.recv_from(&mut buf).await.unwrap();
            let msg: Message<K, V> = bincode::deserialize(&buf[..n]).unwrap();
            match msg {
                Message::ClientRequest(ClientRequest { op, .. }) => match op {
                    Op::Get => {
                        let resp: Message<K, V> = Message::ClientResponse(ClientResponse::<V> {
                            status: Status::Ok,
                            value: Some(value_from_str("vv")),
                        });
                        let out = bincode::serialize(&resp).unwrap();
                        sock.send_to(&out, peer).await.unwrap();
                    }
                    _ => panic!("expected Get"),
                },
                _ => panic!("unexpected message"),
            }
        });

        let client = ClientBuilder::<K, V>::new(
            NetKind::Udp,
            Proto::Bincode,
            vec![addr.to_string()],
            ReplicaSelector::Any,
        )
        .build()
        .await
        .unwrap();
        let out = client.get(&key_from_str("k")).await.unwrap();
        assert_eq!(out.unwrap()[..2], *b"vv");
    }

    #[tokio::test]
    async fn udp_concurrent_exchanges_match_reversed_responses() {
        let sock = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = sock.local_addr().unwrap();
        let first_key = key_from_str("first");
        let second_key = key_from_str("second");
        let server_first_key = first_key;
        let server_second_key = second_key;
        tokio::spawn(async move {
            let mut responses = Vec::new();
            for _ in 0..2 {
                let mut buf = vec![0u8; 64 * 1024];
                let (n, peer) = sock.recv_from(&mut buf).await.unwrap();
                let request: Message<K, V> = bincode::deserialize(&buf[..n]).unwrap();
                let key = match request {
                    Message::ClientRequest(ClientRequest { key, .. }) => key,
                    _ => panic!("unexpected message"),
                };
                let value = if key == server_first_key {
                    value_from_str("first-value")
                } else if key == server_second_key {
                    value_from_str("second-value")
                } else {
                    panic!("unexpected key")
                };
                let response: Message<K, V> = Message::ClientResponse(ClientResponse::<V> {
                    status: Status::Ok,
                    value: Some(value),
                });
                responses.push((peer, bincode::serialize(&response).unwrap()));
            }
            for (peer, response) in responses.into_iter().rev() {
                sock.send_to(&response, peer).await.unwrap();
            }
        });

        let client = ClientBuilder::<K, V>::new(
            NetKind::Udp,
            Proto::Bincode,
            vec![addr.to_string()],
            ReplicaSelector::Any,
        )
        .build()
        .await
        .unwrap();
        let (first, second) = tokio::join!(client.get(&first_key), client.get(&second_key));
        assert_eq!(first.unwrap().unwrap(), value_from_str("first-value"));
        assert_eq!(second.unwrap().unwrap(), value_from_str("second-value"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_json_get_miss() {
        use tokio::net::UnixListener;
        let dir = std::env::temp_dir();
        let path = dir.join(format!("chaapar_client_test_{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let p2 = path.clone();
        tokio::spawn(async move {
            let (mut st, _) = listener.accept().await.unwrap();
            // Read JSON line
            let mut line = Vec::new();
            loop {
                let mut b = [0u8; 1];
                st.read_exact(&mut b).await.unwrap();
                if b[0] == b'\n' {
                    break;
                }
                line.push(b[0]);
            }
            let _req: Message<K, V> = serde_json::from_slice(&line).unwrap();
            let resp: Message<K, V> = Message::ClientResponse(ClientResponse::<V> {
                status: Status::Miss,
                value: None,
            });
            let js = serde_json::to_vec(&resp).unwrap();
            let mut out = js;
            out.push(b'\n');
            st.write_all(&out).await.unwrap();
        });
        let client = ClientBuilder::<K, V>::new(
            NetKind::Unix,
            Proto::Json,
            vec![p2.to_string_lossy().to_string()],
            ReplicaSelector::Any,
        )
        .build()
        .await
        .unwrap();
        let out = client.get(&key_from_str("k")).await.unwrap();
        assert!(out.is_none());
        let _ = std::fs::remove_file(&p2);
    }
}

/* net.rs ends here */
