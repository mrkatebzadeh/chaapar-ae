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

use std::collections::{BTreeSet, HashMap};
use std::ffi::{CStr, CString, NulError};
use std::os::raw::{c_char, c_int, c_void};
use std::ptr::NonNull;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use chaapar_core::transport::{ReceivedMessage, Transport, TransportError};
use chaapar_core::types::{Message, NodeId};
use chaapar_core::waverunner_protocol::WaverunnerReplicaMessage;
use tokio::sync::{broadcast, mpsc, oneshot, Mutex};

use super::dpdk_wire::{decode_frame, encode_frame, frame_len_for_mtu, SHARD_OFFSET};
use crate::config::DpdkSettings;

const WR_MAX_SHARD_FLOWS: u16 = 64;

#[repr(C)]
struct RawDpdkConfig {
    eal_argc: c_int,
    eal_argv: *const *const c_char,
    port_id: u16,
    rx_queue: u16,
    tx_queue: u16,
    queue_count: u16,
    rx_desc: u16,
    tx_desc: u16,
    mbuf_count: u32,
    mbuf_cache_size: u32,
    mtu: u16,
    shard_offset: u16,
    shard_width: u16,
    shard_count: u16,
}

#[repr(C)]
pub struct PacketBuffer {
    pub data: *mut u8,
    pub len: u16,
    pub capacity: u16,
    opaque: usize,
}

#[derive(Debug, thiserror::Error)]
pub enum DpdkError {
    #[error("invalid DPDK configuration: {0}")]
    InvalidConfig(String),
    #[error("DPDK operation failed with code {code}: {message}")]
    Operation { code: i32, message: String },
    #[error("DPDK error message contained an invalid string")]
    InvalidMessage,
}

#[derive(Debug, Clone)]
pub struct DpdkConfig {
    eal_args: Vec<CString>,
    pub port_id: u16,
    pub rx_queue: u16,
    pub tx_queue: u16,
    pub queue_count: u16,
    pub rx_desc: u16,
    pub tx_desc: u16,
    pub mbuf_count: u32,
    pub mbuf_cache_size: u32,
    pub mtu: u16,
    pub shard_offset: u16,
    pub shard_width: u16,
    pub shard_count: u16,
}

impl DpdkConfig {
    pub fn new(port_id: u16) -> Self {
        Self {
            eal_args: vec![CString::new("chaapar-controller").expect("static EAL argument")],
            port_id,
            rx_queue: 0,
            tx_queue: 0,
            queue_count: 1,
            rx_desc: 1024,
            tx_desc: 1024,
            mbuf_count: 8192,
            mbuf_cache_size: 256,
            mtu: 1500,
            shard_offset: 0,
            shard_width: 4,
            shard_count: 1,
        }
    }

    pub fn with_eal_args<I, S>(mut self, args: I) -> Result<Self, DpdkError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<[u8]>,
    {
        self.eal_args = args
            .into_iter()
            .map(|arg| CString::new(arg.as_ref()).map_err(|_| DpdkError::InvalidMessage))
            .collect::<Result<_, _>>()?;
        if self.eal_args.is_empty() {
            return Err(DpdkError::InvalidConfig(
                "at least one EAL argument is required".into(),
            ));
        }
        Ok(self)
    }
}

pub struct DpdkQueue {
    raw: NonNull<c_void>,
}

const WORKER_CHANNEL_CAPACITY: usize = 1024;
const MAX_RX_BURST: usize = 64;

struct DpdkCommand<const K: usize, const V: usize> {
    target: NodeId,
    shard: u32,
    destination_mac: [u8; 6],
    message: Message<K, V>,
    result: oneshot::Sender<Result<(), String>>,
}

#[derive(Clone)]
enum DpdkInbound<const K: usize, const V: usize> {
    Message(ReceivedMessage<K, V>),
    Error(String),
}

pub struct DpdkTransport<const K: usize, const V: usize> {
    shard_count: u32,
    peer_macs: HashMap<NodeId, [u8; 6]>,
    commands: mpsc::Sender<DpdkCommand<K, V>>,
    received: Mutex<broadcast::Receiver<DpdkInbound<K, V>>>,
}

impl<const K: usize, const V: usize> DpdkTransport<K, V> {
    pub async fn start(
        node_id: NodeId,
        shard_count: u32,
        settings: &DpdkSettings,
    ) -> Result<Arc<Self>, DpdkError> {
        if shard_count == 0 || shard_count > WR_MAX_SHARD_FLOWS as u32 {
            return Err(DpdkError::InvalidConfig(
                "shard_count must be between 1 and 64".into(),
            ));
        }
        if settings.queue_count == 0 {
            return Err(DpdkError::InvalidConfig(
                "queue_count must be greater than zero".into(),
            ));
        }
        frame_len_for_mtu(settings.mtu as usize)
            .map_err(|error| DpdkError::InvalidConfig(error.to_string()))?;
        if settings.rx_queue >= settings.queue_count || settings.tx_queue >= settings.queue_count {
            return Err(DpdkError::InvalidConfig(
                "queue id is outside queue_count".into(),
            ));
        }
        if settings.eal_args.is_empty() {
            return Err(DpdkError::InvalidConfig(
                "at least one EAL argument is required".into(),
            ));
        }

        let mut peer_macs = HashMap::with_capacity(settings.peer_macs.len());
        let mut peer_mac_values = BTreeSet::new();
        for peer in &settings.peer_macs {
            let mac = peer.mac_bytes().map_err(DpdkError::InvalidConfig)?;
            if !peer_mac_values.insert(mac) {
                return Err(DpdkError::InvalidConfig(format!(
                    "duplicate DPDK peer MAC bytes for node {}",
                    peer.id
                )));
            }
            if peer_macs.insert(peer.id, mac).is_some() {
                return Err(DpdkError::InvalidConfig(format!(
                    "duplicate DPDK peer MAC for node {}",
                    peer.id
                )));
            }
        }

        let mut config = DpdkConfig::new(settings.port_id);
        config.rx_queue = settings.rx_queue;
        config.tx_queue = settings.tx_queue;
        config.queue_count = settings.queue_count;
        config.rx_desc = settings.rx_desc;
        config.tx_desc = settings.tx_desc;
        config.mbuf_count = settings.mbuf_count;
        config.mbuf_cache_size = settings.mbuf_cache_size;
        config.mtu = settings.mtu;
        config.shard_offset = SHARD_OFFSET as u16;
        config.shard_width = 4;
        config.shard_count = shard_count as u16;
        config = config.with_eal_args(settings.eal_args.iter().map(String::as_bytes))?;

        let (commands, command_rx) = mpsc::channel(WORKER_CHANNEL_CAPACITY);
        let (received_tx, received_rx) = broadcast::channel(WORKER_CHANNEL_CAPACITY);
        let (ready_tx, ready_rx) = oneshot::channel();
        let known_source_nodes: HashMap<[u8; 6], NodeId> = peer_macs
            .iter()
            .map(|(node_id, mac)| (*mac, *node_id))
            .collect();
        let worker_config = config;
        thread::Builder::new()
            .name("chaapar-dpdk".into())
            .spawn(move || {
                run_worker(
                    node_id,
                    worker_config,
                    known_source_nodes,
                    command_rx,
                    received_tx,
                    ready_tx,
                )
            })
            .map_err(|error| DpdkError::InvalidConfig(format!("spawn DPDK worker: {error}")))?;

        match ready_rx.await {
            Ok(result) => result?,
            Err(_) => {
                return Err(DpdkError::InvalidConfig(
                    "DPDK worker stopped before initialization".into(),
                ));
            }
        }

        Ok(Arc::new(Self {
            shard_count,
            peer_macs,
            commands,
            received: Mutex::new(received_rx),
        }))
    }
}

fn run_worker<const K: usize, const V: usize>(
    node_id: NodeId,
    config: DpdkConfig,
    known_source_nodes: HashMap<[u8; 6], NodeId>,
    mut command_rx: mpsc::Receiver<DpdkCommand<K, V>>,
    received_tx: broadcast::Sender<DpdkInbound<K, V>>,
    ready_tx: oneshot::Sender<Result<(), DpdkError>>,
) {
    let mut queue = match unsafe { DpdkQueue::init(&config) } {
        Ok(queue) => queue,
        Err(error) => {
            let _ = ready_tx.send(Err(error));
            return;
        }
    };
    let local_mac = match queue.local_mac() {
        Ok(mac) => mac,
        Err(error) => {
            let _ = ready_tx.send(Err(error));
            return;
        }
    };
    for shard in 0..config.shard_count as u32 {
        if let Err(error) = queue.steer_shard(shard, (shard % config.queue_count as u32) as u16) {
            let _ = ready_tx.send(Err(error));
            return;
        }
    }
    let known_source_macs: Vec<[u8; 6]> = known_source_nodes.keys().copied().collect();
    let max_frame_len = match frame_len_for_mtu(config.mtu as usize) {
        Ok(max_frame_len) => max_frame_len,
        Err(error) => {
            let _ = ready_tx.send(Err(DpdkError::InvalidConfig(error.to_string())));
            return;
        }
    };
    if ready_tx.send(Ok(())).is_err() {
        return;
    }
    let mut packets = Vec::with_capacity(MAX_RX_BURST);
    for _ in 0..MAX_RX_BURST {
        packets.push(PacketBuffer {
            data: std::ptr::null_mut(),
            len: 0,
            capacity: 0,
            opaque: 0,
        });
    }

    loop {
        let mut did_work = false;
        for queue_id in 0..config.queue_count {
            let packet_count = queue.poll_queue(queue_id, &mut packets).min(packets.len());
            if packet_count != 0 {
                did_work = true;
            }
            for packet in packets.iter_mut().take(packet_count) {
                let frame = if packet.data.is_null() {
                    Err("DPDK packet buffer has a null data pointer".into())
                } else if packet.len == 0 {
                    Err("DPDK packet buffer has zero length".into())
                } else if packet.len > packet.capacity {
                    Err(format!(
                        "DPDK packet length {} exceeds buffer capacity {}",
                        packet.len, packet.capacity
                    ))
                } else {
                    Ok(unsafe {
                        std::slice::from_raw_parts(packet.data, packet.len as usize).to_vec()
                    })
                };
                let keep_running = match frame {
                    Ok(frame) => deliver_frame(
                        frame,
                        node_id,
                        local_mac,
                        config.shard_count as u32,
                        &known_source_macs,
                        &known_source_nodes,
                        max_frame_len,
                        &received_tx,
                    ),
                    Err(error) => publish_inbound_error(&received_tx, error),
                };
                queue.release_packet(packet);
                if !keep_running {
                    return;
                }
            }
        }

        loop {
            match command_rx.try_recv() {
                Ok(command) => {
                    did_work = true;
                    let result = match encode_frame(
                        node_id,
                        command.target,
                        command.shard,
                        local_mac,
                        command.destination_mac,
                        &command.message,
                        max_frame_len,
                    ) {
                        Ok(frame) => queue
                            .send_frame(command.shard % config.queue_count as u32, &frame)
                            .map_err(|error| error.to_string()),
                        Err(error) => Err(error.to_string()),
                    };
                    let _ = command.result.send(result);
                }
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => return,
            }
        }

        if !did_work {
            thread::sleep(Duration::from_millis(1));
        }
    }
}

fn deliver_frame<const K: usize, const V: usize>(
    frame: &[u8],
    node_id: NodeId,
    local_mac: [u8; 6],
    shard_count: u32,
    known_source_macs: &[[u8; 6]],
    known_source_nodes: &HashMap<[u8; 6], NodeId>,
    max_frame_len: usize,
    received_tx: &broadcast::Sender<DpdkInbound<K, V>>,
) -> bool {
    let decoded = match decode_frame(
        frame,
        node_id,
        local_mac,
        shard_count,
        known_source_macs,
        max_frame_len,
    ) {
        Ok(decoded) => decoded,
        Err(error) => {
            return publish_inbound_error(received_tx, format!("DPDK frame rejected: {error}"))
        }
    };
    let source_mac: [u8; 6] = frame[6..12].try_into().unwrap();
    match known_source_nodes.get(&source_mac).copied() {
        Some(source_node) if decoded.source == source_node => {}
        Some(source_node) => {
            return publish_inbound_error(
                received_tx,
                format!(
                    "DPDK frame source identity mismatch: MAC maps to node {source_node}, header names node {}",
                    decoded.source
                ),
            )
        }
        None => {
            return publish_inbound_error(
                received_tx,
                format!("DPDK frame source node {} has no configured MAC", decoded.source),
            )
        }
    }

    received_tx
        .send(DpdkInbound::Message(ReceivedMessage {
            source: decoded.source,
            message: decoded.message,
        }))
        .is_ok()
}

fn publish_inbound_error<const K: usize, const V: usize>(
    received_tx: &broadcast::Sender<DpdkInbound<K, V>>,
    error: String,
) -> bool {
    received_tx.send(DpdkInbound::Error(error)).is_ok()
}

fn message_shard_for_transport<const K: usize, const V: usize>(
    message: &Message<K, V>,
) -> Option<u32> {
    match message {
        Message::Waverunner(WaverunnerReplicaMessage::Append(append)) => Some(append.shard),
        Message::Waverunner(WaverunnerReplicaMessage::AppendAck { shard, .. })
        | Message::Waverunner(WaverunnerReplicaMessage::AppendReject { shard, .. }) => Some(*shard),
        _ => None,
    }
}

#[async_trait::async_trait]
impl<const K: usize, const V: usize> Transport<K, V> for DpdkTransport<K, V> {
    async fn send(&self, target: NodeId, message: Message<K, V>) -> Result<(), TransportError> {
        let shard = message_shard_for_transport(&message).ok_or_else(|| {
            TransportError::Network("DPDK transport only supports Waverunner messages".into())
        })?;
        if shard >= self.shard_count {
            return Err(TransportError::Network(format!(
                "invalid Waverunner shard {shard}"
            )));
        }
        let destination_mac = self
            .peer_macs
            .get(&target)
            .copied()
            .ok_or_else(|| TransportError::Network(format!("unknown DPDK peer {target}")))?;
        let (result, result_rx) = oneshot::channel();
        self.commands
            .try_send(DpdkCommand {
                target,
                shard,
                destination_mac,
                message,
                result,
            })
            .map_err(|error| {
                TransportError::Network(format!("DPDK worker command queue unavailable: {error}"))
            })?;
        let result = result_rx.await.map_err(|_| {
            TransportError::Network("DPDK worker stopped before sending frame".into())
        })?;
        result.map_err(TransportError::Network)?;
        Ok(())
    }

    async fn recv(&self) -> Result<Message<K, V>, TransportError> {
        Ok(self.recv_authenticated().await?.message)
    }

    async fn recv_authenticated(&self) -> Result<ReceivedMessage<K, V>, TransportError> {
        let mut received = self.received.lock().await;
        match received.recv().await {
            Ok(DpdkInbound::Message(message)) => Ok(message),
            Ok(DpdkInbound::Error(error)) => Err(TransportError::Recoverable(error)),
            Err(broadcast::error::RecvError::Lagged(skipped)) => Err(TransportError::Network(
                format!("DPDK receive queue overflow/backpressure: dropped {skipped} messages"),
            )),
            Err(broadcast::error::RecvError::Closed) => {
                Err(TransportError::Network("DPDK worker closed".into()))
            }
        }
    }
}

impl DpdkQueue {
    pub unsafe fn init(config: &DpdkConfig) -> Result<Self, DpdkError> {
        if config.queue_count == 0 {
            return Err(DpdkError::InvalidConfig(
                "queue_count must be greater than zero".into(),
            ));
        }
        frame_len_for_mtu(config.mtu as usize)
            .map_err(|error| DpdkError::InvalidConfig(error.to_string()))?;
        if config.rx_queue >= config.queue_count || config.tx_queue >= config.queue_count {
            return Err(DpdkError::InvalidConfig(
                "queue id is outside queue_count".into(),
            ));
        }
        if config.shard_width == 0 || config.shard_width > 4 {
            return Err(DpdkError::InvalidConfig(
                "shard_width must be between 1 and 4".into(),
            ));
        }
        if config.shard_count == 0 || config.shard_count > WR_MAX_SHARD_FLOWS {
            return Err(DpdkError::InvalidConfig(
                "shard_count must be between 1 and 64".into(),
            ));
        }
        let eal_argv: Vec<*const c_char> = config.eal_args.iter().map(|arg| arg.as_ptr()).collect();
        let raw_config = RawDpdkConfig {
            eal_argc: eal_argv.len() as c_int,
            eal_argv: eal_argv.as_ptr(),
            port_id: config.port_id,
            rx_queue: config.rx_queue,
            tx_queue: config.tx_queue,
            queue_count: config.queue_count,
            rx_desc: config.rx_desc,
            tx_desc: config.tx_desc,
            mbuf_count: config.mbuf_count,
            mbuf_cache_size: config.mbuf_cache_size,
            mtu: config.mtu,
            shard_offset: config.shard_offset,
            shard_width: config.shard_width,
            shard_count: config.shard_count,
        };
        let mut raw = std::ptr::null_mut();
        let mut error = [0 as c_char; 256];
        let code = unsafe { wr_dpdk_init(&raw_config, &mut raw, error.as_mut_ptr(), error.len()) };
        if code < 0 {
            return Err(operation_error(code, &error));
        }
        let raw =
            NonNull::new(raw).ok_or_else(|| DpdkError::InvalidConfig("null DPDK queue".into()))?;
        Ok(Self { raw })
    }

    pub fn local_mac(&self) -> Result<[u8; 6], DpdkError> {
        let mut mac = [0u8; 6];
        let result = unsafe { wr_dpdk_get_mac(self.raw.as_ptr(), mac.as_mut_ptr()) };
        if result < 0 {
            return Err(operation_error_without_message(result));
        }
        Ok(mac)
    }

    pub fn poll_queue(&mut self, queue_id: u16, packets: &mut [PacketBuffer]) -> usize {
        unsafe {
            wr_dpdk_poll_queue(
                self.raw.as_ptr(),
                queue_id,
                packets.as_mut_ptr(),
                packets.len(),
            )
        }
    }

    pub fn release_packet(&mut self, packet: &mut PacketBuffer) {
        unsafe { wr_dpdk_release_packet(self.raw.as_ptr(), packet) }
        packet.opaque = 0;
    }

    pub fn send_frame(&mut self, queue_id: u16, frame: &[u8]) -> Result<(), DpdkError> {
        let mut error = [0 as c_char; 256];
        let result = unsafe {
            wr_dpdk_send_frame(
                self.raw.as_ptr(),
                queue_id,
                frame.as_ptr(),
                frame.len(),
                error.as_mut_ptr(),
                error.len(),
            )
        };
        if result < 0 {
            return Err(operation_error(result, &error));
        }
        Ok(())
    }

    pub fn steer_shard(&mut self, shard: u32, queue: u16) -> Result<(), DpdkError> {
        let mut error = [0 as c_char; 256];
        let result = unsafe {
            wr_dpdk_steer_shard(
                self.raw.as_ptr(),
                shard,
                queue,
                error.as_mut_ptr(),
                error.len(),
            )
        };
        if result < 0 {
            return Err(operation_error(result, &error));
        }
        Ok(())
    }
}

impl Drop for DpdkQueue {
    fn drop(&mut self) {
        unsafe { wr_dpdk_close(self.raw.as_ptr()) }
    }
}

fn operation_error(code: i32, buffer: &[c_char]) -> DpdkError {
    let message = unsafe { CStr::from_ptr(buffer.as_ptr()) }
        .to_str()
        .map(str::to_owned)
        .unwrap_or_else(|_| "native DPDK error".into());
    DpdkError::Operation { code, message }
}

fn operation_error_without_message(code: i32) -> DpdkError {
    DpdkError::Operation {
        code,
        message: "native DPDK error".into(),
    }
}

impl From<NulError> for DpdkError {
    fn from(_: NulError) -> Self {
        Self::InvalidMessage
    }
}

extern "C" {
    fn wr_dpdk_init(
        config: *const RawDpdkConfig,
        out: *mut *mut c_void,
        error: *mut c_char,
        error_len: usize,
    ) -> c_int;
    fn wr_dpdk_close(queue: *mut c_void);
    fn wr_dpdk_get_mac(queue: *mut c_void, mac: *mut u8) -> c_int;
    fn wr_dpdk_poll_queue(
        queue: *mut c_void,
        queue_id: u16,
        packets: *mut PacketBuffer,
        packet_capacity: usize,
    ) -> usize;
    fn wr_dpdk_release_packet(queue: *mut c_void, packet: *mut PacketBuffer);
    fn wr_dpdk_send_frame(
        queue: *mut c_void,
        queue_id: u16,
        data: *const u8,
        len: usize,
        error: *mut c_char,
        error_len: usize,
    ) -> c_int;
    fn wr_dpdk_steer_shard(
        queue: *mut c_void,
        shard: u32,
        queue_id: u16,
        error: *mut c_char,
        error_len: usize,
    ) -> c_int;
}
