/* adaptor.rs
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
use thiserror::Error;

#[derive(Debug, Error)]
pub enum NetError {
    #[error("io: {0}")]
    Io(String),
    #[error("unsupported: {0}")]
    Unsupported(String),
}

#[derive(Debug, Clone, Copy)]
pub enum NetProtocol {
    Tcp,
    Udp,
    Unix,
    Rdma,
}

#[async_trait::async_trait]
pub trait NetAdaptor: Send + Sync {
    async fn bind(&mut self, bind: &str) -> Result<(), NetError>;
    async fn accept(&self) -> Result<NetConn, NetError>;
    fn local_addr(&self) -> Option<String> {
        None
    }
}

pub enum NetConn {
    Tcp(tokio::net::TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
    Udp(std::sync::Arc<tokio::net::UdpSocket>),
    Rdma(crate::net::rdma::RdmaStream),
}

pub struct TcpAdaptor {
    listener: Option<tokio::net::TcpListener>,
    local: Option<std::net::SocketAddr>,
}

pub struct RdmaAdaptor {
    listener: Option<tokio::net::TcpListener>,
    local: Option<std::net::SocketAddr>,
    node_id: u64,
}

impl RdmaAdaptor {
    pub fn new() -> Self {
        Self {
            listener: None,
            local: None,
            node_id: std::env::var("CHAAPAR_NODE_ID")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0),
        }
    }
}

impl Default for RdmaAdaptor {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl NetAdaptor for RdmaAdaptor {
    async fn bind(&mut self, bind: &str) -> Result<(), NetError> {
        let log = logger_for("adaptor");
        let listener = match tokio::net::TcpListener::bind(bind).await {
            Ok(listener) => listener,
            Err(e) => {
                log.error_event(
                    "bind_error",
                    &[
                        ("protocol", "rdma".to_owned()),
                        ("address", bind.to_owned()),
                        ("error", e.to_string()),
                    ],
                );
                return Err(NetError::Io(e.to_string()));
            }
        };
        let local = match listener.local_addr() {
            Ok(local) => Some(local),
            Err(e) => {
                log.error_event("local_address_error", &[("error", e.to_string())]);
                None
            }
        };
        self.local = local;
        self.listener = Some(listener);
        log.info_event(
            "bound",
            &[
                ("protocol", "rdma".to_owned()),
                (
                    "address",
                    local
                        .map(|address| address.to_string())
                        .unwrap_or_else(|| bind.to_owned()),
                ),
            ],
        );
        Ok(())
    }

    async fn accept(&self) -> Result<NetConn, NetError> {
        let log = logger_for("adaptor");
        let listener = self.listener.as_ref().ok_or_else(|| {
            log.error_event(
                "accept_error",
                &[
                    ("protocol", "rdma".to_owned()),
                    ("error", "not bound".to_owned()),
                ],
            );
            NetError::Io("not bound".into())
        })?;
        let (stream, peer) = match listener.accept().await {
            Ok(result) => result,
            Err(e) => {
                log.error_event(
                    "accept_error",
                    &[("protocol", "rdma".to_owned()), ("error", e.to_string())],
                );
                return Err(NetError::Io(e.to_string()));
            }
        };
        let acc = match crate::net::rdma::accept_with_node_id(stream, self.node_id).await {
            Ok(acc) => acc,
            Err(e) => {
                log.error_event(
                    "accept_error",
                    &[
                        ("protocol", "rdma".to_owned()),
                        ("peer", peer.to_string()),
                        ("error", e.to_string()),
                    ],
                );
                return Err(NetError::Io(e.to_string()));
            }
        };
        log.trace_event(
            "accepted",
            &[("protocol", "rdma".to_owned()), ("peer", peer.to_string())],
        );
        Ok(NetConn::Rdma(acc.stream))
    }

    fn local_addr(&self) -> Option<String> {
        self.local.map(|a| a.to_string())
    }
}
impl TcpAdaptor {
    pub fn new() -> Self {
        Self {
            listener: None,
            local: None,
        }
    }
}
impl Default for TcpAdaptor {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl NetAdaptor for TcpAdaptor {
    async fn bind(&mut self, bind: &str) -> Result<(), NetError> {
        let log = logger_for("adaptor");
        let listener = match tokio::net::TcpListener::bind(bind).await {
            Ok(listener) => listener,
            Err(e) => {
                log.error_event(
                    "bind_error",
                    &[
                        ("protocol", "tcp".to_owned()),
                        ("address", bind.to_owned()),
                        ("error", e.to_string()),
                    ],
                );
                return Err(NetError::Io(e.to_string()));
            }
        };
        let local = match listener.local_addr() {
            Ok(local) => Some(local),
            Err(e) => {
                log.error_event("local_address_error", &[("error", e.to_string())]);
                None
            }
        };
        self.local = local;
        self.listener = Some(listener);
        log.info_event(
            "bound",
            &[
                ("protocol", "tcp".to_owned()),
                (
                    "address",
                    local
                        .map(|address| address.to_string())
                        .unwrap_or_else(|| bind.to_owned()),
                ),
            ],
        );
        Ok(())
    }
    async fn accept(&self) -> Result<NetConn, NetError> {
        let log = logger_for("adaptor");
        let listener = self.listener.as_ref().ok_or_else(|| {
            log.error_event(
                "accept_error",
                &[
                    ("protocol", "tcp".to_owned()),
                    ("error", "not bound".to_owned()),
                ],
            );
            NetError::Io("not bound".into())
        })?;
        match listener.accept().await {
            Ok((stream, peer)) => {
                log.trace_event(
                    "accepted",
                    &[("protocol", "tcp".to_owned()), ("peer", peer.to_string())],
                );
                Ok(NetConn::Tcp(stream))
            }
            Err(e) => {
                log.error_event(
                    "accept_error",
                    &[("protocol", "tcp".to_owned()), ("error", e.to_string())],
                );
                Err(NetError::Io(e.to_string()))
            }
        }
    }
    fn local_addr(&self) -> Option<String> {
        self.local.map(|a| a.to_string())
    }
}

pub struct UdpAdaptor {
    socket: Option<std::sync::Arc<tokio::net::UdpSocket>>,
}
impl UdpAdaptor {
    pub fn new() -> Self {
        Self { socket: None }
    }
}
impl Default for UdpAdaptor {
    fn default() -> Self {
        Self::new()
    }
}
#[async_trait::async_trait]
impl NetAdaptor for UdpAdaptor {
    async fn bind(&mut self, bind: &str) -> Result<(), NetError> {
        let log = logger_for("adaptor");
        let sock = match tokio::net::UdpSocket::bind(bind).await {
            Ok(sock) => sock,
            Err(e) => {
                log.error_event(
                    "bind_error",
                    &[
                        ("protocol", "udp".to_owned()),
                        ("address", bind.to_owned()),
                        ("error", e.to_string()),
                    ],
                );
                return Err(NetError::Io(e.to_string()));
            }
        };
        self.socket = Some(std::sync::Arc::new(sock));
        log.info_event(
            "bound",
            &[("protocol", "udp".to_owned()), ("address", bind.to_owned())],
        );
        Ok(())
    }
    async fn accept(&self) -> Result<NetConn, NetError> {
        let log = logger_for("adaptor");
        let sock = self.socket.as_ref().ok_or_else(|| {
            log.error_event(
                "accept_error",
                &[
                    ("protocol", "udp".to_owned()),
                    ("error", "not bound".to_owned()),
                ],
            );
            NetError::Io("not bound".into())
        })?;
        log.trace_event("accepted", &[("protocol", "udp".to_owned())]);
        Ok(NetConn::Udp(sock.clone()))
    }
}

#[cfg(unix)]
pub struct UnixAdaptor {
    listener: Option<tokio::net::UnixListener>,
}
#[cfg(unix)]
impl UnixAdaptor {
    pub fn new() -> Self {
        Self { listener: None }
    }
}
impl Default for UnixAdaptor {
    fn default() -> Self {
        Self::new()
    }
}
#[cfg(unix)]
#[async_trait::async_trait]
impl NetAdaptor for UnixAdaptor {
    async fn bind(&mut self, bind: &str) -> Result<(), NetError> {
        let log = logger_for("adaptor");
        use std::path::Path;
        let path = Path::new(bind);
        if path.exists() {
            let _ = std::fs::remove_file(path);
        }
        let listener = match tokio::net::UnixListener::bind(path) {
            Ok(listener) => listener,
            Err(e) => {
                log.error_event(
                    "bind_error",
                    &[
                        ("protocol", "unix".to_owned()),
                        ("address", bind.to_owned()),
                        ("error", e.to_string()),
                    ],
                );
                return Err(NetError::Io(e.to_string()));
            }
        };
        self.listener = Some(listener);
        log.info_event(
            "bound",
            &[
                ("protocol", "unix".to_owned()),
                ("address", bind.to_owned()),
            ],
        );
        Ok(())
    }
    async fn accept(&self) -> Result<NetConn, NetError> {
        let log = logger_for("adaptor");
        let listener = self.listener.as_ref().ok_or_else(|| {
            log.error_event(
                "accept_error",
                &[
                    ("protocol", "unix".to_owned()),
                    ("error", "not bound".to_owned()),
                ],
            );
            NetError::Io("not bound".into())
        })?;
        match listener.accept().await {
            Ok((stream, _)) => {
                log.trace_event("accepted", &[("protocol", "unix".to_owned())]);
                Ok(NetConn::Unix(stream))
            }
            Err(e) => {
                log.error_event(
                    "accept_error",
                    &[("protocol", "unix".to_owned()), ("error", e.to_string())],
                );
                Err(NetError::Io(e.to_string()))
            }
        }
    }
}

pub enum NetAdaptorAny {
    Tcp(TcpAdaptor),
    Udp(UdpAdaptor),
    #[cfg(unix)]
    Unix(UnixAdaptor),
    Rdma(RdmaAdaptor),
}

impl NetAdaptorAny {
    pub fn tcp() -> Self {
        Self::Tcp(TcpAdaptor::new())
    }
    pub fn from_protocol(p: NetProtocol) -> Self {
        match p {
            NetProtocol::Tcp => Self::Tcp(TcpAdaptor::new()),
            NetProtocol::Udp => Self::Udp(UdpAdaptor::new()),
            NetProtocol::Unix => {
                #[cfg(unix)]
                {
                    Self::Unix(UnixAdaptor::new())
                }
                #[cfg(not(unix))]
                {
                    Self::Tcp(TcpAdaptor::new())
                }
            }
            NetProtocol::Rdma => Self::Rdma(RdmaAdaptor::new()),
        }
    }
}

#[async_trait::async_trait]
impl NetAdaptor for NetAdaptorAny {
    async fn bind(&mut self, bind: &str) -> Result<(), NetError> {
        match self {
            NetAdaptorAny::Tcp(a) => a.bind(bind).await,
            NetAdaptorAny::Udp(a) => a.bind(bind).await,
            #[cfg(unix)]
            NetAdaptorAny::Unix(a) => a.bind(bind).await,
            NetAdaptorAny::Rdma(a) => a.bind(bind).await,
        }
    }
    async fn accept(&self) -> Result<NetConn, NetError> {
        match self {
            NetAdaptorAny::Tcp(a) => a.accept().await,
            NetAdaptorAny::Udp(a) => a.accept().await,
            #[cfg(unix)]
            NetAdaptorAny::Unix(a) => a.accept().await,
            NetAdaptorAny::Rdma(a) => a.accept().await,
        }
    }
    fn local_addr(&self) -> Option<String> {
        match self {
            NetAdaptorAny::Tcp(a) => a.local_addr(),
            NetAdaptorAny::Rdma(a) => a.local_addr(),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{NetAdaptor, NetAdaptorAny, NetConn, NetProtocol, TcpAdaptor, UdpAdaptor};

    #[tokio::test]
    async fn tcp_adaptor_binds_and_accepts() {
        let mut adaptor = TcpAdaptor::new();
        adaptor.bind("127.0.0.1:0").await.expect("bind");
        let addr = adaptor.local_addr().expect("local addr");
        let addr_clone = addr.clone();
        tokio::spawn(async move {
            let _ = tokio::net::TcpStream::connect(addr_clone)
                .await
                .expect("connect");
        });
        let conn = adaptor.accept().await.expect("accept");
        assert!(matches!(conn, NetConn::Tcp(_)));
        assert!(addr.starts_with("127.0.0.1:"));
    }

    #[tokio::test]
    async fn udp_adaptor_binds_and_accepts() {
        let mut adaptor = UdpAdaptor::new();
        adaptor.bind("127.0.0.1:0").await.expect("bind");
        let conn = adaptor.accept().await.expect("accept");
        assert!(matches!(conn, NetConn::Udp(_)));
    }

    #[test]
    fn adaptor_any_from_protocol() {
        let any = NetAdaptorAny::from_protocol(NetProtocol::Tcp);
        assert!(matches!(any, NetAdaptorAny::Tcp(_)));

        let any = NetAdaptorAny::from_protocol(NetProtocol::Udp);
        assert!(matches!(any, NetAdaptorAny::Udp(_)));
    }
}

/* adaptor.rs ends here */
