/* host.rs begins here */

use crate::framing::{read_frame, write_frame};
use crate::host_protocol::{HostRequest, HostResponse};
use crate::logging::logger_for;
#[cfg(not(feature = "rdma"))]
use crate::net::rdma::RdmaStream;
#[cfg(feature = "rdma")]
use crate::net::rdma::{accept_with_node_id, RdmaStream};
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

#[derive(Debug, Error)]
pub enum HostNetError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("protocol error: {0}")]
    Protocol(String),
}

impl From<bincode::Error> for HostNetError {
    fn from(err: bincode::Error) -> Self {
        Self::Protocol(err.to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostProtocol {
    Tcp,
    Rdma { node_id: u64 },
}

impl HostProtocol {
    pub fn tcp() -> Self {
        Self::Tcp
    }

    pub fn rdma(node_id: u64) -> Self {
        Self::Rdma { node_id }
    }
}

#[derive(Debug, Clone)]
pub struct HostClientConfig {
    addr: String,
    protocol: HostProtocol,
}

impl HostClientConfig {
    pub fn new(addr: impl Into<String>, protocol: HostProtocol) -> Self {
        Self {
            addr: addr.into(),
            protocol,
        }
    }

    pub fn tcp(addr: impl Into<String>) -> Self {
        Self::new(addr, HostProtocol::Tcp)
    }

    pub fn addr(&self) -> &str {
        self.addr.as_str()
    }

    pub fn protocol(&self) -> HostProtocol {
        self.protocol
    }
}

enum HostStream {
    Tcp(TcpStream),
    #[cfg_attr(not(feature = "rdma"), allow(dead_code))]
    Rdma(RdmaStream),
}

impl HostStream {
    fn tcp(stream: TcpStream) -> Result<Self, HostNetError> {
        stream.set_nodelay(true)?;
        Ok(Self::Tcp(stream))
    }

    async fn connect(config: &HostClientConfig) -> Result<Self, HostNetError> {
        let log = logger_for("host");
        match config.protocol() {
            HostProtocol::Tcp => match TcpStream::connect(config.addr()).await {
                Ok(stream) => {
                    log.info_event("connected", &[("address", config.addr().to_owned())]);
                    HostStream::tcp(stream)
                }
                Err(e) => {
                    log.error_event(
                        "connect_error",
                        &[
                            ("address", config.addr().to_owned()),
                            ("error", e.to_string()),
                        ],
                    );
                    Err(e.into())
                }
            },
            HostProtocol::Rdma { node_id } => match connect_rdma(config.addr(), node_id).await {
                Ok(stream) => {
                    log.info_event("connected", &[("address", config.addr().to_owned())]);
                    Ok(stream)
                }
                Err(e) => {
                    log.error_event(
                        "connect_error",
                        &[
                            ("address", config.addr().to_owned()),
                            ("error", e.to_string()),
                        ],
                    );
                    Err(e)
                }
            },
        }
    }
}

#[allow(unused_variables)]
async fn connect_rdma(addr: &str, node_id: u64) -> Result<HostStream, HostNetError> {
    #[cfg(feature = "rdma")]
    {
        let (stream, _) = RdmaStream::connect_with_node_id_and_remote(addr, node_id).await?;
        Ok(HostStream::Rdma(stream))
    }
    #[cfg(not(feature = "rdma"))]
    {
        Err(HostNetError::Io(io::Error::new(
            io::ErrorKind::Unsupported,
            "rdma feature not enabled",
        )))
    }
}

impl AsyncRead for HostStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            HostStream::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
            HostStream::Rdma(stream) => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for HostStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            HostStream::Tcp(stream) => Pin::new(stream).poll_write(cx, data),
            HostStream::Rdma(stream) => Pin::new(stream).poll_write(cx, data),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            HostStream::Tcp(stream) => Pin::new(stream).poll_flush(cx),
            HostStream::Rdma(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            HostStream::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
            HostStream::Rdma(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

pub struct HostNetClient<const K: usize, const V: usize> {
    config: HostClientConfig,
    sock: Mutex<Option<HostStream>>,
}

impl<const K: usize, const V: usize> HostNetClient<K, V> {
    pub fn new(addr: impl Into<String>) -> Self {
        Self::with_config(HostClientConfig::tcp(addr))
    }

    pub fn with_config(config: HostClientConfig) -> Self {
        HostNetClient {
            config,
            sock: Mutex::new(None),
        }
    }

    pub async fn connect_with_config(config: HostClientConfig) -> Result<Self, HostNetError> {
        let stream = HostStream::connect(&config).await?;
        logger_for("host").info_event(
            "initial_connection",
            &[("address", config.addr().to_owned())],
        );
        Ok(Self {
            config,
            sock: Mutex::new(Some(stream)),
        })
    }

    pub async fn roundtrip(
        &self,
        req: HostRequest<K, V>,
    ) -> Result<HostResponse<K, V>, HostNetError> {
        let log = logger_for("host");
        let payload = bincode::serialize(&req)?;
        let mut guard = self.sock.lock().await;
        let mut stream = match guard.take() {
            Some(stream) => {
                log.debug_event(
                    "channel_reuse",
                    &[("address", self.config.addr().to_owned())],
                );
                stream
            }
            None => {
                let stream = HostStream::connect(&self.config).await?;
                log.info_event(
                    "initial_connection",
                    &[("address", self.config.addr().to_owned())],
                );
                stream
            }
        };
        let frame = match roundtrip_once(&mut stream, &payload).await {
            Ok(frame) => frame,
            Err(error) if !error.retryable => return Err(error.public),
            Err(first_error) => {
                let first_error = first_error.public;
                drop(stream);
                log.info_event(
                    "reconnect",
                    &[
                        ("address", self.config.addr().to_owned()),
                        ("error", first_error.to_string()),
                    ],
                );
                let replacement = match HostStream::connect(&self.config).await {
                    Ok(stream) => stream,
                    Err(second_error) => {
                        log.error_event(
                            "final_failure",
                            &[
                                ("stage", "reconnect".to_owned()),
                                ("error", second_error.to_string()),
                            ],
                        );
                        return Err(second_error);
                    }
                };
                stream = replacement;
                match roundtrip_once(&mut stream, &payload).await {
                    Ok(frame) => frame,
                    Err(second_error) => {
                        log.error_event(
                            "final_failure",
                            &[
                                ("stage", "retry".to_owned()),
                                ("error", second_error.public.to_string()),
                            ],
                        );
                        return Err(second_error.public);
                    }
                }
            }
        };
        let resp = match bincode::deserialize(&frame) {
            Ok(resp) => resp,
            Err(e) => {
                guard.take();
                log.error_event(
                    "decode_error",
                    &[("bytes", frame.len().to_string()), ("error", e.to_string())],
                );
                return Err(e.into());
            }
        };
        *guard = Some(stream);
        Ok(resp)
    }
}

#[derive(Debug)]
struct HostTransportError {
    public: HostNetError,
    retryable: bool,
}

impl HostTransportError {
    fn from_transport(public: HostNetError) -> Self {
        Self {
            retryable: is_retryable_transport_error(&public),
            public,
        }
    }

    fn non_retryable(public: HostNetError) -> Self {
        Self {
            public,
            retryable: false,
        }
    }
}

fn is_retryable_transport_error(error: &HostNetError) -> bool {
    matches!(
        error,
        HostNetError::Io(error) if error.kind() != io::ErrorKind::InvalidInput
    )
}

async fn roundtrip_once(
    stream: &mut HostStream,
    payload: &[u8],
) -> Result<Vec<u8>, HostTransportError> {
    let log = logger_for("host");
    if let Err(e) = write_frame(stream, payload).await {
        log.error_event(
            "send_error",
            &[
                ("bytes", payload.len().to_string()),
                ("error", e.to_string()),
            ],
        );
        return Err(HostTransportError::from_transport(e.into()));
    }
    log.trace_event(
        "send",
        &[
            ("bytes", payload.len().to_string()),
            ("message", "request".to_owned()),
        ],
    );
    match read_response_frame(&mut *stream).await {
        Ok(frame) => {
            log.trace_event(
                "receive",
                &[
                    ("bytes", frame.len().to_string()),
                    ("message", "response".to_owned()),
                ],
            );
            Ok(frame)
        }
        Err(e) => {
            log.error_event("receive_error", &[("error", e.public.to_string())]);
            Err(e)
        }
    }
}

async fn read_response_frame(stream: &mut HostStream) -> Result<Vec<u8>, HostTransportError> {
    let mut len_buf = [0u8; 4];
    let mut len_read = 0;
    while len_read < len_buf.len() {
        match stream.read(&mut len_buf[len_read..]).await {
            Ok(0) if len_read == 0 => {
                return Err(HostTransportError {
                    public: io::Error::new(io::ErrorKind::UnexpectedEof, "early eof").into(),
                    retryable: true,
                });
            }
            Ok(0) => {
                return Err(HostTransportError::non_retryable(
                    io::Error::new(io::ErrorKind::UnexpectedEof, "truncated response frame").into(),
                ));
            }
            Ok(read) => len_read += read,
            Err(error) if len_read == 0 => {
                return Err(HostTransportError::from_transport(error.into()));
            }
            Err(error) => return Err(HostTransportError::non_retryable(error.into())),
        }
    }

    let mut payload = vec![0u8; u32::from_le_bytes(len_buf) as usize];
    let mut payload_read = 0;
    while payload_read < payload.len() {
        match stream.read(&mut payload[payload_read..]).await {
            Ok(0) => {
                return Err(HostTransportError::non_retryable(
                    io::Error::new(io::ErrorKind::UnexpectedEof, "truncated response frame").into(),
                ));
            }
            Ok(read) => payload_read += read,
            Err(error) => return Err(HostTransportError::non_retryable(error.into())),
        }
    }
    Ok(payload)
}

pub async fn serve_host_requests<const K: usize, const V: usize, H, Fut>(
    bind: SocketAddr,
    protocol: HostProtocol,
    handler: H,
) -> Result<SocketAddr, HostNetError>
where
    H: Fn(HostRequest<K, V>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = HostResponse<K, V>> + Send + 'static,
{
    let log = logger_for("host");
    let listener = match TcpListener::bind(bind).await {
        Ok(listener) => listener,
        Err(e) => {
            log.error_event(
                "bind_error",
                &[("address", bind.to_string()), ("error", e.to_string())],
            );
            return Err(e.into());
        }
    };
    let local = match listener.local_addr() {
        Ok(local) => local,
        Err(e) => {
            log.error_event("local_address_error", &[("error", e.to_string())]);
            return Err(e.into());
        }
    };
    log.info_event("bound", &[("address", local.to_string())]);
    let handler = Arc::new(handler);

    tokio::spawn(async move {
        let listener = listener;
        loop {
            match listener.accept().await {
                Ok((sock, peer)) => {
                    log.info_event("accepted", &[("peer", peer.to_string())]);
                    let handler = handler.clone();
                    let transport = protocol;
                    let connection_log = log;
                    tokio::spawn(async move {
                        let stream_result = match transport {
                            HostProtocol::Tcp => HostStream::tcp(sock),
                            HostProtocol::Rdma { node_id } => accept_rdma(sock, node_id).await,
                        };
                        match stream_result {
                            Ok(stream) => {
                                let connection_handler = move |req| (*handler)(req);
                                if let Err(e) =
                                    handle_host_connection(stream, connection_handler).await
                                {
                                    connection_log.error_event(
                                        "connection_error",
                                        &[("peer", peer.to_string()), ("error", e.to_string())],
                                    );
                                }
                            }
                            Err(e) => {
                                connection_log.error_event(
                                    "connection_error",
                                    &[("peer", peer.to_string()), ("error", e.to_string())],
                                );
                            }
                        }
                    });
                }
                Err(e) => {
                    log.error_event("accept_error", &[("error", e.to_string())]);
                }
            }
        }
    });

    Ok(local)
}

#[allow(unused_variables)]
async fn accept_rdma(sock: TcpStream, node_id: u64) -> Result<HostStream, HostNetError> {
    #[cfg(feature = "rdma")]
    {
        let acc = accept_with_node_id(sock, node_id).await?;
        Ok(HostStream::Rdma(acc.stream))
    }
    #[cfg(not(feature = "rdma"))]
    {
        Err(HostNetError::Io(io::Error::new(
            io::ErrorKind::Unsupported,
            "rdma feature not enabled",
        )))
    }
}

pub async fn handle_host_connection<const K: usize, const V: usize, S, H, Fut>(
    mut sock: S,
    handler: H,
) -> Result<(), HostNetError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: Fn(HostRequest<K, V>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = HostResponse<K, V>> + Send + 'static,
{
    let log = logger_for("host");
    loop {
        let frame = match read_frame(&mut sock).await {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => {
                log.error_event("receive_error", &[("error", e.to_string())]);
                return Err(e.into());
            }
        };
        log.trace_event(
            "receive",
            &[
                ("bytes", frame.len().to_string()),
                ("message", "request".to_owned()),
            ],
        );
        let req: HostRequest<K, V> = match bincode::deserialize(&frame) {
            Ok(req) => req,
            Err(e) => {
                log.error_event(
                    "decode_error",
                    &[("bytes", frame.len().to_string()), ("error", e.to_string())],
                );
                return Err(e.into());
            }
        };
        let resp = handler(req).await;
        let encoded = bincode::serialize(&resp)?;
        if let Err(e) = write_frame(&mut sock, &encoded).await {
            log.error_event(
                "send_error",
                &[
                    ("bytes", encoded.len().to_string()),
                    ("error", e.to_string()),
                ],
            );
            return Err(e.into());
        }
        log.trace_event(
            "send",
            &[
                ("bytes", encoded.len().to_string()),
                ("message", "response".to_owned()),
            ],
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_transport_io_errors_are_retryable() {
        assert!(is_retryable_transport_error(&HostNetError::Io(
            io::Error::new(io::ErrorKind::ConnectionReset, "reset"),
        )));
        assert!(!is_retryable_transport_error(&HostNetError::Io(
            io::Error::new(io::ErrorKind::InvalidInput, "frame too large"),
        )));
        assert!(!is_retryable_transport_error(&HostNetError::Protocol(
            "serialization failed".to_owned(),
        )));
    }
}

/* host.rs ends here */
