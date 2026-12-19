/* rdma.rs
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

use crate::transport::{ReceivedMessage, Transport, TransportError};
use crate::types::Message;
use crate::NodeId;
use dashmap::DashMap;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::mpsc;

#[cfg(feature = "rdma")]
mod imp {
    use super::*;

    use ibverbs::{
        ibv_access_flags, ibv_qp_type, ibv_wc, ibv_wc_opcode, CompletionQueue,
        Context as IbvContext, QueuePair, QueuePairEndpoint,
    };
    use serde::{Deserialize, Serialize};
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;
    use std::task::Waker;

    #[derive(Clone, Debug)]
    struct RdmaRuntimeCfg {
        device: Option<String>,
        gid_index: Option<u32>,
        cq_entries: i32,
        recv_wr: u32,
        send_wr: u32,
        chunk: usize,
    }

    impl RdmaRuntimeCfg {
        fn from_env() -> Self {
            fn env_u32(k: &str) -> Option<u32> {
                std::env::var(k).ok().and_then(|v| v.parse::<u32>().ok())
            }
            fn env_i32(k: &str) -> Option<i32> {
                std::env::var(k).ok().and_then(|v| v.parse::<i32>().ok())
            }
            fn env_usize(k: &str) -> Option<usize> {
                std::env::var(k).ok().and_then(|v| v.parse::<usize>().ok())
            }

            Self {
                device: std::env::var("CHAAPAR_RDMA_DEVICE").ok(),
                gid_index: env_u32("CHAAPAR_RDMA_GID_INDEX"),
                cq_entries: env_i32("CHAAPAR_RDMA_CQ_ENTRIES").unwrap_or(8192),
                recv_wr: env_u32("CHAAPAR_RDMA_RECV_WR").unwrap_or(1024),
                send_wr: env_u32("CHAAPAR_RDMA_SEND_WR").unwrap_or(1024),
                chunk: env_usize("CHAAPAR_RDMA_CHUNK").unwrap_or(8192),
            }
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct BootstrapHello {
        node_id: u64,
        qp: QueuePairEndpoint,
    }

    fn pick_context(cfg: &RdmaRuntimeCfg) -> io::Result<IbvContext> {
        let devices = ibverbs::devices()?;
        if devices.is_empty() {
            return Err(io::Error::new(io::ErrorKind::NotFound, "no RDMA devices"));
        }

        if let Some(name) = &cfg.device {
            for dev in devices.iter() {
                let dev_name = dev.name().and_then(|s| s.to_str().ok()).unwrap_or("");
                if dev_name == name {
                    return dev.open();
                }
            }
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("RDMA device not found: {name}"),
            ));
        }

        devices
            .get(0)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no RDMA devices"))?
            .open()
    }

    fn write_len_prefixed<S: io::Write>(mut s: S, buf: &[u8]) -> io::Result<()> {
        let len = (buf.len() as u32).to_le_bytes();
        s.write_all(&len)?;
        s.write_all(buf)?;
        Ok(())
    }

    fn read_len_prefixed<S: io::Read>(mut s: S) -> io::Result<Vec<u8>> {
        let mut len_buf = [0u8; 4];
        s.read_exact(&mut len_buf)?;
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut out = vec![0u8; len];
        s.read_exact(&mut out)?;
        Ok(out)
    }

    type HandshakeResult = (
        QueuePair,
        CompletionQueue,
        ibverbs::MemoryRegion<Vec<u8>>,
        ibverbs::MemoryRegion<Vec<u8>>,
        u64,
    );

    fn rdma_handshake(
        role_server: bool,
        bootstrap: std::net::TcpStream,
        local_node_id: u64,
        cfg: &RdmaRuntimeCfg,
    ) -> io::Result<HandshakeResult> {
        bootstrap.set_nodelay(true).ok();

        let ctx = pick_context(cfg)?;
        let pd = ctx.alloc_pd()?;
        let cq = ctx.create_cq(cfg.cq_entries, 0)?;

        let mut qpb = pd.create_qp(&cq, &cq, ibv_qp_type::IBV_QPT_RC)?;
        qpb.set_max_send_wr(cfg.send_wr);
        qpb.set_max_recv_wr(cfg.recv_wr);
        if let Some(g) = cfg.gid_index {
            qpb.set_gid_index(g);
        }
        let pqp = qpb.build()?;
        let local_ep = pqp.endpoint()?;

        let hello = BootstrapHello {
            node_id: local_node_id,
            qp: local_ep,
        };

        let (remote_node_id, qp) = if role_server {
            // server sends first, then reads
            let bytes = bincode::serialize(&hello).map_err(|e| io::Error::other(e.to_string()))?;
            write_len_prefixed(&bootstrap, &bytes)?;
            let bytes = read_len_prefixed(&bootstrap)?;
            let remote: BootstrapHello =
                bincode::deserialize(&bytes).map_err(|e| io::Error::other(e.to_string()))?;
            let nid = remote.node_id;
            let qp = pqp.handshake(remote.qp)?;
            (nid, qp)
        } else {
            // client reads first, then sends
            let bytes = read_len_prefixed(&bootstrap)?;
            let remote: BootstrapHello =
                bincode::deserialize(&bytes).map_err(|e| io::Error::other(e.to_string()))?;
            let bytes = bincode::serialize(&hello).map_err(|e| io::Error::other(e.to_string()))?;
            write_len_prefixed(&bootstrap, &bytes)?;
            let nid = remote.node_id;
            let qp = pqp.handshake(remote.qp)?;
            (nid, qp)
        };

        let recv_bytes = (cfg.recv_wr as usize)
            .checked_mul(cfg.chunk)
            .ok_or_else(|| io::Error::other("recv buffer too large"))?;
        let send_bytes = (cfg.send_wr as usize)
            .checked_mul(cfg.chunk)
            .ok_or_else(|| io::Error::other("send buffer too large"))?;

        // allocate memory regions (registration is done once on the control path)
        let recv_mr =
            pd.allocate_with_permissions(recv_bytes, ibv_access_flags::IBV_ACCESS_LOCAL_WRITE)?;
        let send_mr =
            pd.allocate_with_permissions(send_bytes, ibv_access_flags::IBV_ACCESS_LOCAL_WRITE)?;

        Ok((qp, cq, recv_mr, send_mr, remote_node_id))
    }

    struct OutboundState {
        queue: VecDeque<Vec<u8>>,
        queued_bytes: usize,
        in_flight_bytes: usize,
        writer_waker: Option<Waker>,
        flush_waker: Option<Waker>,
        closed: bool,
    }

    struct OutboundStage {
        capacity: usize,
        state: Mutex<OutboundState>,
    }

    impl OutboundStage {
        fn new(capacity: usize) -> Self {
            Self {
                capacity,
                state: Mutex::new(OutboundState {
                    queue: VecDeque::new(),
                    queued_bytes: 0,
                    in_flight_bytes: 0,
                    writer_waker: None,
                    flush_waker: None,
                    closed: false,
                }),
            }
        }

        fn poll_enqueue(&self, cx: &Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
            let mut state = self.state.lock().expect("RDMA outbound stage poisoned");
            if state.closed {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "rdma send closed",
                )));
            }
            let available = self.capacity.saturating_sub(state.queued_bytes);
            if available == 0 {
                state.writer_waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            let n = available.min(data.len());
            state.queue.push_back(data[..n].to_vec());
            state.queued_bytes += n;
            Poll::Ready(Ok(n))
        }

        fn take_chunk(&self, max: usize) -> Option<Vec<u8>> {
            let mut state = self.state.lock().expect("RDMA outbound stage poisoned");
            let mut chunk = state.queue.pop_front()?;
            if chunk.len() > max {
                let rest = chunk.split_off(max);
                state.queue.push_front(rest);
            }
            Some(chunk)
        }

        fn posted(&self, bytes: usize) {
            let (writer, flush) = {
                let mut state = self.state.lock().expect("RDMA outbound stage poisoned");
                state.queued_bytes -= bytes;
                state.in_flight_bytes += bytes;
                (state.writer_waker.take(), state.flush_waker.take())
            };
            if let Some(waker) = writer {
                waker.wake();
            }
            if let Some(waker) = flush {
                waker.wake();
            }
        }

        fn completed(&self, bytes: usize) {
            let flush = {
                let mut state = self.state.lock().expect("RDMA outbound stage poisoned");
                state.in_flight_bytes -= bytes;
                if state.queued_bytes == 0 && state.in_flight_bytes == 0 {
                    state.flush_waker.take()
                } else {
                    None
                }
            };
            if let Some(waker) = flush {
                waker.wake();
            }
        }

        fn poll_flush(&self, cx: &Context<'_>) -> Poll<io::Result<()>> {
            let mut state = self.state.lock().expect("RDMA outbound stage poisoned");
            if state.queued_bytes == 0 && state.in_flight_bytes == 0 {
                Poll::Ready(Ok(()))
            } else if state.closed {
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "rdma stream closed before send completion",
                )))
            } else {
                state.flush_waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }

        fn is_closed_and_empty(&self) -> bool {
            let state = self.state.lock().expect("RDMA outbound stage poisoned");
            state.closed && state.queue.is_empty()
        }

        fn close(&self) {
            let (writer, flush) = {
                let mut state = self.state.lock().expect("RDMA outbound stage poisoned");
                state.closed = true;
                (state.writer_waker.take(), state.flush_waker.take())
            };
            if let Some(waker) = writer {
                waker.wake();
            }
            if let Some(waker) = flush {
                waker.wake();
            }
        }
    }

    struct CloseOutboundOnDrop {
        stage: Arc<OutboundStage>,
        alive: Arc<AtomicBool>,
    }

    impl Drop for CloseOutboundOnDrop {
        fn drop(&mut self) {
            self.alive.store(false, Ordering::Relaxed);
            self.stage.close();
        }
    }

    fn outbound_capacity(cfg: &RdmaRuntimeCfg) -> io::Result<usize> {
        (cfg.send_wr as usize)
            .checked_mul(cfg.chunk)
            .filter(|capacity| *capacity > 0)
            .ok_or_else(|| io::Error::other("invalid RDMA outbound staging capacity"))
    }

    pub struct RdmaStream {
        send_stage: Arc<OutboundStage>,
        recv_rx: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
        read_buf: bytes::BytesMut,
        alive: Arc<AtomicBool>,
    }

    impl Drop for RdmaStream {
        fn drop(&mut self) {
            self.send_stage.close();
            self.alive.store(false, Ordering::Relaxed);
        }
    }

    impl RdmaStream {
        pub async fn connect(addr: &str) -> io::Result<Self> {
            Self::connect_with_node_id(addr, 0).await
        }

        pub async fn connect_with_node_id(addr: &str, node_id: u64) -> io::Result<Self> {
            let (s, _remote) = Self::connect_with_node_id_and_remote(addr, node_id).await?;
            Ok(s)
        }

        pub async fn connect_with_node_id_and_remote(
            addr: &str,
            node_id: u64,
        ) -> io::Result<(Self, u64)> {
            let s = tokio::net::TcpStream::connect(addr).await?;
            let std = s.into_std()?;
            let cfg = RdmaRuntimeCfg::from_env();
            let send_stage = Arc::new(OutboundStage::new(outbound_capacity(&cfg)?));

            let (recv_tx, recv_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
            let alive = Arc::new(AtomicBool::new(true));
            let alive_t = alive.clone();
            let send_stage_t = send_stage.clone();

            let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<io::Result<u64>>();

            tokio::task::spawn_blocking(move || {
                rdma_io_thread(
                    /*role_server=*/ false,
                    std,
                    node_id,
                    cfg,
                    send_stage_t,
                    recv_tx,
                    alive_t,
                    Some(ready_tx),
                );
            });

            // wait until verbs are ready (or fail)
            let remote_node_id = match ready_rx
                .await
                .map_err(|_| io::Error::other("rdma connect thread exited"))?
            {
                Ok(n) => n,
                Err(e) => return Err(e),
            };

            Ok((
                Self {
                    send_stage,
                    recv_rx,
                    read_buf: bytes::BytesMut::with_capacity(8192),
                    alive,
                },
                remote_node_id,
            ))
        }
    }

    pub struct RdmaAccepted {
        pub stream: RdmaStream,
        pub remote_node_id: u64,
    }

    pub async fn accept_with_node_id(
        bootstrap: tokio::net::TcpStream,
        node_id: u64,
    ) -> io::Result<RdmaAccepted> {
        let std = bootstrap.into_std()?;
        let cfg = RdmaRuntimeCfg::from_env();
        let send_stage = Arc::new(OutboundStage::new(outbound_capacity(&cfg)?));

        let (recv_tx, recv_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
        let alive = Arc::new(AtomicBool::new(true));
        let alive_t = alive.clone();
        let send_stage_t = send_stage.clone();

        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<io::Result<u64>>();
        tokio::task::spawn_blocking(move || {
            rdma_io_thread(
                /*role_server=*/ true,
                std,
                node_id,
                cfg,
                send_stage_t,
                recv_tx,
                alive_t,
                Some(ready_tx),
            );
        });

        let remote_node_id = ready_rx
            .await
            .map_err(|_| io::Error::other("rdma accept thread exited"))??;

        Ok(RdmaAccepted {
            stream: RdmaStream {
                send_stage,
                recv_rx,
                read_buf: bytes::BytesMut::with_capacity(8192),
                alive,
            },
            remote_node_id,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn rdma_io_thread(
        role_server: bool,
        bootstrap: std::net::TcpStream,
        local_node_id: u64,
        cfg: RdmaRuntimeCfg,
        send_stage: Arc<OutboundStage>,
        recv_tx: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
        alive: Arc<AtomicBool>,
        ready: Option<tokio::sync::oneshot::Sender<io::Result<u64>>>,
    ) {
        let _close_on_exit = CloseOutboundOnDrop {
            stage: send_stage.clone(),
            alive: alive.clone(),
        };
        let (mut qp, cq, recv_mr, mut send_mr, remote_node_id) =
            match rdma_handshake(role_server, bootstrap, local_node_id, &cfg) {
                Ok(x) => x,
                Err(e) => {
                    alive.store(false, Ordering::Relaxed);
                    if let Some(tx) = ready {
                        let _ = tx.send(Err(e));
                    }
                    return;
                }
            };

        if let Some(tx) = ready {
            let _ = tx.send(Ok(remote_node_id));
        }

        let recv_slots = cfg.recv_wr as usize;
        let send_slots = cfg.send_wr as usize;

        // Pre-post receives.
        for i in 0..recv_slots {
            let off = i * cfg.chunk;
            let l = recv_mr.slice(off..(off + cfg.chunk));
            if unsafe { qp.post_receive(&[l], i as u64) }.is_err() {
                alive.store(false, Ordering::Relaxed);
                return;
            }
        }

        let mut free_send: VecDeque<usize> = (0..send_slots).collect();
        let mut pending_send: Option<Vec<u8>> = None;
        let mut send_lengths = vec![0usize; send_slots];
        let mut wcs = vec![ibv_wc::default(); 64];

        const SEND_BASE: u64 = 1_000_000;

        while alive.load(Ordering::Relaxed) {
            // Drive sends while we have capacity.
            loop {
                if pending_send.is_none() {
                    if free_send.is_empty() {
                        break;
                    }
                    pending_send = send_stage.take_chunk(cfg.chunk);
                    if pending_send.is_none() {
                        if send_stage.is_closed_and_empty() {
                            alive.store(false, Ordering::Relaxed);
                        }
                        break;
                    }
                }

                let Some(slot) = free_send.pop_front() else {
                    break;
                };
                let buf = pending_send.as_ref().expect("pending send exists");
                let off = slot * cfg.chunk;
                let n = buf.len();
                send_mr.inner_mut()[off..off + n].copy_from_slice(buf);
                let l = send_mr.slice(off..off + n);
                if unsafe { qp.post_send(&[l], SEND_BASE + slot as u64) }.is_err() {
                    alive.store(false, Ordering::Relaxed);
                    return;
                }
                send_lengths[slot] = n;
                send_stage.posted(n);
                pending_send = None;
            }

            // Poll completions.
            let polled = match cq.poll(&mut wcs) {
                Ok(p) => p,
                Err(_) => {
                    alive.store(false, Ordering::Relaxed);
                    return;
                }
            };
            if polled.is_empty() {
                // If we're idle, avoid burning CPU.
                if pending_send.is_none() {
                    std::thread::yield_now();
                }
                continue;
            }

            for wc in polled.iter() {
                if !wc.is_valid() {
                    alive.store(false, Ordering::Relaxed);
                    return;
                }

                match wc.opcode() {
                    ibv_wc_opcode::IBV_WC_RECV => {
                        let slot = wc.wr_id() as usize;
                        let off = slot * cfg.chunk;
                        let n = wc.len();
                        let out = recv_mr.inner()[off..off + n].to_vec();
                        let _ = recv_tx.send(out);
                        // repost
                        let l = recv_mr.slice(off..off + cfg.chunk);
                        if unsafe { qp.post_receive(&[l], wc.wr_id()) }.is_err() {
                            alive.store(false, Ordering::Relaxed);
                            return;
                        }
                    }
                    ibv_wc_opcode::IBV_WC_SEND => {
                        if wc.wr_id() >= SEND_BASE {
                            let slot = (wc.wr_id() - SEND_BASE) as usize;
                            send_stage.completed(send_lengths[slot]);
                            send_lengths[slot] = 0;
                            free_send.push_back(slot);
                        }
                    }
                    _ => {
                        // ignore other opcodes
                    }
                }
            }
        }
    }

    impl AsyncRead for RdmaStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if !self.alive.load(Ordering::Relaxed) {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "rdma stream closed",
                )));
            }

            while self.read_buf.is_empty() {
                match Pin::new(&mut self.recv_rx).poll_recv(cx) {
                    Poll::Ready(Some(chunk)) => self.read_buf.extend_from_slice(&chunk),
                    Poll::Ready(None) => {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "rdma recv closed",
                        )))
                    }
                    Poll::Pending => return Poll::Pending,
                }
            }

            let n = std::cmp::min(self.read_buf.len(), buf.remaining());
            buf.put_slice(&self.read_buf.split_to(n));
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for RdmaStream {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            data: &[u8],
        ) -> Poll<io::Result<usize>> {
            if data.is_empty() {
                return Poll::Ready(Ok(0));
            }
            if !self.alive.load(Ordering::Relaxed) {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "rdma stream closed",
                )));
            }
            self.send_stage.poll_enqueue(cx, data)
        }

        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            // SEND completions are local verbs completions, not peer application delivery.
            self.send_stage.poll_flush(cx)
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            match self.send_stage.poll_flush(cx) {
                Poll::Ready(Ok(())) => {
                    self.send_stage.close();
                    self.alive.store(false, Ordering::Relaxed);
                    Poll::Ready(Ok(()))
                }
                Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    #[cfg(test)]
    mod staging_tests {
        use super::*;
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
        use std::task::Wake;

        struct CountWake(AtomicUsize);

        impl Wake for CountWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, AtomicOrdering::Relaxed);
            }

            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, AtomicOrdering::Relaxed);
            }
        }

        #[test]
        fn bounded_stage_wakes_writer_and_flush_on_capacity_and_completion() {
            let stage = OutboundStage::new(4);
            let wake = Arc::new(CountWake(AtomicUsize::new(0)));
            let waker = Waker::from(wake.clone());
            let mut cx = Context::from_waker(&waker);

            assert!(matches!(
                stage.poll_enqueue(&cx, b"abcd"),
                Poll::Ready(Ok(4))
            ));
            assert!(matches!(stage.poll_enqueue(&cx, b"e"), Poll::Pending));
            assert_eq!(stage.take_chunk(4).as_deref(), Some(b"abcd".as_slice()));
            stage.posted(4);
            assert_eq!(wake.0.load(AtomicOrdering::Relaxed), 1);
            assert!(matches!(stage.poll_enqueue(&cx, b"e"), Poll::Ready(Ok(1))));

            assert!(matches!(stage.poll_flush(&cx), Poll::Pending));
            assert_eq!(stage.take_chunk(4).as_deref(), Some(b"e".as_slice()));
            stage.posted(1);
            assert!(matches!(stage.poll_flush(&cx), Poll::Pending));
            stage.completed(1);
            assert!(matches!(stage.poll_flush(&cx), Poll::Ready(Ok(()))));
            assert_eq!(wake.0.load(AtomicOrdering::Relaxed), 3);
        }

        #[test]
        fn closing_stage_wakes_blocked_writer_and_flush() {
            let stage = OutboundStage::new(1);
            let wake = Arc::new(CountWake(AtomicUsize::new(0)));
            let waker = Waker::from(wake.clone());
            let mut cx = Context::from_waker(&waker);

            assert!(matches!(stage.poll_enqueue(&cx, b"x"), Poll::Ready(Ok(1))));
            assert!(matches!(stage.poll_enqueue(&cx, b"y"), Poll::Pending));
            assert!(matches!(stage.poll_flush(&cx), Poll::Pending));
            stage.close();

            assert_eq!(wake.0.load(AtomicOrdering::Relaxed), 2);
            assert!(matches!(stage.poll_enqueue(&cx, b"y"), Poll::Ready(Err(_))));
            assert!(matches!(stage.poll_flush(&cx), Poll::Ready(Err(_))));
        }
    }
}

#[cfg(not(feature = "rdma"))]
mod imp {
    use super::*;

    pub struct RdmaStream {
        _priv: (),
    }

    impl RdmaStream {
        pub async fn connect(_addr: &str) -> io::Result<Self> {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "rdma feature not enabled",
            ))
        }

        pub async fn connect_with_node_id(_addr: &str, _node_id: u64) -> io::Result<Self> {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "rdma feature not enabled",
            ))
        }

        pub async fn connect_with_node_id_and_remote(
            _addr: &str,
            _node_id: u64,
        ) -> io::Result<(Self, u64)> {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "rdma feature not enabled",
            ))
        }
    }

    pub struct RdmaAccepted {
        pub stream: RdmaStream,
        pub remote_node_id: u64,
    }

    pub async fn accept_with_node_id(
        _bootstrap: tokio::net::TcpStream,
        _node_id: u64,
    ) -> io::Result<RdmaAccepted> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "rdma feature not enabled",
        ))
    }

    impl AsyncRead for RdmaStream {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "rdma feature not enabled",
            )))
        }
    }

    impl AsyncWrite for RdmaStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _data: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "rdma feature not enabled",
            )))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "rdma feature not enabled",
            )))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
}

pub use imp::{accept_with_node_id, RdmaAccepted, RdmaStream};

type Writer = mpsc::Sender<Vec<u8>>;

pub struct RdmaTransport<const K: usize, const V: usize> {
    id: NodeId,
    peers: DashMap<NodeId, SocketAddr>,
    writers: DashMap<NodeId, Writer>,
    rx: tokio::sync::Mutex<mpsc::Receiver<ReceivedMessage<K, V>>>,
    tx: mpsc::Sender<ReceivedMessage<K, V>>,
}

impl<const K: usize, const V: usize> RdmaTransport<K, V> {
    pub async fn bind(
        id: NodeId,
        bind_addr: SocketAddr,
    ) -> Result<(Arc<Self>, SocketAddr), TransportError> {
        let listener = tokio::net::TcpListener::bind(bind_addr)
            .await
            .map_err(|e| TransportError::Network(format!("bind: {e}")))?;
        let local = listener
            .local_addr()
            .map_err(|e| TransportError::Network(format!("local_addr: {e}")))?;
        let (tx, rx) = mpsc::channel::<ReceivedMessage<K, V>>(1024);
        let me = Arc::new(Self {
            id,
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
        let me = self.clone();
        tokio::spawn(async move {
            dial_loop::<K, V>(me, peer_id, addr).await;
        });
    }
}

async fn accept_loop<const K: usize, const V: usize>(
    listener: tokio::net::TcpListener,
    me: Arc<RdmaTransport<K, V>>,
) {
    while let Ok((stream, peer_addr)) = listener.accept().await {
        let me2 = me.clone();
        tokio::spawn(async move {
            if let Ok(acc) = accept_with_node_id(stream, me2.id).await {
                let peer_id = acc.remote_node_id;
                if peer_id == me2.id || !peer_endpoint_matches(&me2.peers, peer_id, peer_addr) {
                    return;
                }
                register_conn::<K, V>(me2, peer_id, acc.stream).await;
            }
        });
    }
}

// Endpoint binding is connection-origin binding, not cryptographic
// authentication. Use an authenticated transport when source-address
// impersonation is in scope.
fn peer_endpoint_matches(
    peers: &DashMap<NodeId, SocketAddr>,
    peer_id: NodeId,
    observed: SocketAddr,
) -> bool {
    peers
        .get(&peer_id)
        .is_some_and(|configured| configured.ip() == observed.ip())
}

async fn dial_loop<const K: usize, const V: usize>(
    me: Arc<RdmaTransport<K, V>>,
    peer_id: NodeId,
    addr: SocketAddr,
) {
    loop {
        match RdmaStream::connect_with_node_id_and_remote(&addr.to_string(), me.id).await {
            Ok((s, remote_id)) => {
                if remote_id != peer_id {
                    return;
                }
                register_conn::<K, V>(me.clone(), peer_id, s).await;
                return;
            }
            Err(_) => {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
    }
}

async fn register_conn<const K: usize, const V: usize>(
    me: Arc<RdmaTransport<K, V>>,
    peer_id: NodeId,
    stream: RdmaStream,
) {
    let (mut r, mut w) = tokio::io::split(stream);

    let (txw, mut rxw) = mpsc::channel::<Vec<u8>>(1024);
    tokio::spawn(async move {
        while let Some(buf) = rxw.recv().await {
            if w.write_all(&(buf.len() as u32).to_le_bytes())
                .await
                .is_err()
            {
                break;
            }
            if w.write_all(&buf).await.is_err() {
                break;
            }
        }
    });
    me.writers.insert(peer_id, txw);

    tokio::spawn(async move {
        loop {
            let mut len_buf = [0u8; 4];
            if r.read_exact(&mut len_buf).await.is_err() {
                break;
            }
            let len = u32::from_le_bytes(len_buf) as usize;
            let mut body = vec![0u8; len];
            if r.read_exact(&mut body).await.is_err() {
                break;
            }
            if let Ok(msg) = bincode::deserialize::<Message<K, V>>(&body) {
                let _ = me
                    .tx
                    .send(ReceivedMessage {
                        source: peer_id,
                        message: msg,
                    })
                    .await;
            }
        }
    });
}

#[async_trait::async_trait]

/* rdma.rs ends here */
impl<const K: usize, const V: usize> Transport<K, V> for RdmaTransport<K, V> {
    async fn send(&self, target: NodeId, msg: Message<K, V>) -> Result<(), TransportError> {
        let buf = bincode::serialize(&msg)
            .map_err(|e| TransportError::Serde(format!("serialize: {e}")))?;
        let tx_opt = self.writers.get(&target).map(|entry| entry.value().clone());
        match tx_opt {
            Some(tx) => tx
                .send(buf)
                .await
                .map_err(|e| TransportError::Network(format!("send queue: {e}"))),
            None => Err(TransportError::Network(format!(
                "no connection to {target}"
            ))),
        }
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Ok(self.recv_authenticated().await?.message)
    }

    async fn recv_authenticated(&self) -> Result<ReceivedMessage<K, V>, TransportError> {
        let mut rx = self.rx.lock().await;
        rx.recv()
            .await
            .ok_or_else(|| TransportError::Network("transport closed".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::peer_endpoint_matches;
    use dashmap::DashMap;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    #[test]
    fn rdma_rejects_a_self_declared_peer_from_the_wrong_endpoint() {
        let peers = DashMap::new();
        let configured = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)), 4101);
        let attacker = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 4102);
        peers.insert(1, configured);

        assert!(!peer_endpoint_matches(&peers, 1, attacker));
        assert!(peer_endpoint_matches(&peers, 1, configured));
    }

    #[test]
    fn rdma_endpoint_binding_is_not_cryptographic_authentication() {
        let peers = DashMap::new();
        peers.insert(1, SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 4101));

        assert!(peer_endpoint_matches(
            &peers,
            1,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 4102),
        ));
    }
}
