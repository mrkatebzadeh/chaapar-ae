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

use chaapar_core::types::{Message, NodeId};
use chaapar_core::waverunner_protocol::WaverunnerReplicaMessage;

pub const ETHER_TYPE: u16 = 0x88B5;
pub const MAGIC: u16 = 0x5752;
pub const VERSION: u8 = 1;

pub const ETHERNET_HEADER_LEN: usize = 14;
pub const WAVERUNNER_HEADER_LEN: usize = 28;
pub const FRAME_HEADER_LEN: usize = ETHERNET_HEADER_LEN + WAVERUNNER_HEADER_LEN;
pub const MAGIC_OFFSET: usize = ETHERNET_HEADER_LEN;
pub const VERSION_OFFSET: usize = MAGIC_OFFSET + 2;
pub const SHARD_OFFSET: usize = ETHERNET_HEADER_LEN + 2 + 1 + 1 + 8 + 8;
pub const PAYLOAD_LENGTH_OFFSET: usize = SHARD_OFFSET + 4;
pub const MAX_FRAME_LEN: usize = u16::MAX as usize;

#[derive(Debug, thiserror::Error)]
pub enum DpdkFrameError {
    #[error("source MAC must be six bytes, got {actual}")]
    InvalidSourceMacLength { actual: usize },
    #[error("destination MAC must be six bytes, got {actual}")]
    InvalidDestinationMacLength { actual: usize },
    #[error("message is not a Waverunner replica message")]
    NotWaverunnerMessage,
    #[error("message shard {message_shard} does not match supplied shard {supplied_shard}")]
    MessageShardMismatch {
        message_shard: u32,
        supplied_shard: u32,
    },
    #[error("serialized frame is too large: {length} bytes, maximum is {maximum}")]
    PayloadTooLarge { length: usize, maximum: usize },
    #[error("configured payload MTU must be between 1 and {maximum} bytes, got {mtu}")]
    InvalidMtu { mtu: usize, maximum: usize },
    #[error("frame header is truncated: expected {expected} bytes, got {actual}")]
    TruncatedHeader { expected: usize, actual: usize },
    #[error("invalid EtherType: expected 0x{expected:04x}, got 0x{actual:04x}")]
    InvalidEtherType { expected: u16, actual: u16 },
    #[error("invalid Waverunner magic: expected 0x{expected:04x}, got 0x{actual:04x}")]
    InvalidMagic { expected: u16, actual: u16 },
    #[error("invalid Waverunner version: expected {expected}, got {actual}")]
    InvalidVersion { expected: u8, actual: u8 },
    #[error("declared payload length {declared} does not match frame payload length {actual}")]
    LengthMismatch { declared: usize, actual: usize },
    #[error("frame targets node {actual}, expected node {expected}")]
    WrongDestination { expected: NodeId, actual: NodeId },
    #[error("frame targets MAC {actual:02x?}, expected local MAC {expected:02x?}")]
    WrongDestinationMac { expected: [u8; 6], actual: [u8; 6] },
    #[error("source MAC is not configured: {mac:02x?}")]
    UnknownSourceMac { mac: [u8; 6] },
    #[error("shard {shard} is outside configured range 0..{shard_count}")]
    ShardOutOfRange { shard: u32, shard_count: u32 },
    #[error("decoded message shard {message_shard} does not match frame shard {frame_shard}")]
    DecodedMessageShardMismatch {
        message_shard: u32,
        frame_shard: u32,
    },
    #[error("failed to serialize Waverunner frame payload: {0}")]
    Serialize(#[source] Box<bincode::ErrorKind>),
    #[error("failed to deserialize Waverunner frame payload: {0}")]
    Deserialize(#[source] Box<bincode::ErrorKind>),
}

#[derive(Debug)]
pub struct DecodedFrame<const K: usize, const V: usize> {
    pub source: NodeId,
    pub shard: u32,
    pub message: Message<K, V>,
}

pub fn frame_len_for_mtu(mtu: usize) -> Result<usize, DpdkFrameError> {
    let maximum = MAX_FRAME_LEN - ETHERNET_HEADER_LEN;
    if mtu == 0 || mtu > maximum {
        return Err(DpdkFrameError::InvalidMtu { mtu, maximum });
    }
    Ok(ETHERNET_HEADER_LEN + mtu)
}

pub fn encode_frame<const K: usize, const V: usize, S: AsRef<[u8]>, D: AsRef<[u8]>>(
    source: NodeId,
    destination: NodeId,
    shard: u32,
    source_mac: S,
    destination_mac: D,
    message: &Message<K, V>,
    max_frame_len: usize,
) -> Result<Vec<u8>, DpdkFrameError> {
    let source_mac = source_mac.as_ref();
    if source_mac.len() != 6 {
        return Err(DpdkFrameError::InvalidSourceMacLength {
            actual: source_mac.len(),
        });
    }
    let destination_mac = destination_mac.as_ref();
    if destination_mac.len() != 6 {
        return Err(DpdkFrameError::InvalidDestinationMacLength {
            actual: destination_mac.len(),
        });
    }

    let message_shard = message_shard(message)?;
    if message_shard != shard {
        return Err(DpdkFrameError::MessageShardMismatch {
            message_shard,
            supplied_shard: shard,
        });
    }

    let payload = bincode::serialize(message).map_err(DpdkFrameError::Serialize)?;
    let frame_len = FRAME_HEADER_LEN + payload.len();
    ensure_frame_len(frame_len, max_frame_len)?;

    let mut frame = vec![0u8; frame_len];
    frame[..6].copy_from_slice(destination_mac);
    frame[6..12].copy_from_slice(source_mac);
    frame[12..14].copy_from_slice(&ETHER_TYPE.to_be_bytes());
    frame[MAGIC_OFFSET..MAGIC_OFFSET + 2].copy_from_slice(&MAGIC.to_be_bytes());
    frame[VERSION_OFFSET] = VERSION;
    frame[VERSION_OFFSET + 1] = 0;
    frame[18..26].copy_from_slice(&source.to_be_bytes());
    frame[26..34].copy_from_slice(&destination.to_be_bytes());
    frame[SHARD_OFFSET..SHARD_OFFSET + 4].copy_from_slice(&shard.to_be_bytes());
    frame[PAYLOAD_LENGTH_OFFSET..PAYLOAD_LENGTH_OFFSET + 4]
        .copy_from_slice(&(payload.len() as u32).to_be_bytes());
    frame[FRAME_HEADER_LEN..].copy_from_slice(&payload);
    Ok(frame)
}

pub fn decode_frame<const K: usize, const V: usize>(
    frame: &[u8],
    expected_destination: NodeId,
    expected_destination_mac: [u8; 6],
    shard_count: u32,
    known_source_macs: &[[u8; 6]],
    max_frame_len: usize,
) -> Result<DecodedFrame<K, V>, DpdkFrameError> {
    ensure_frame_len(frame.len(), max_frame_len)?;

    if frame.len() < FRAME_HEADER_LEN {
        return Err(DpdkFrameError::TruncatedHeader {
            expected: FRAME_HEADER_LEN,
            actual: frame.len(),
        });
    }

    let destination_mac: [u8; 6] = frame[..6].try_into().unwrap();
    if destination_mac != expected_destination_mac {
        return Err(DpdkFrameError::WrongDestinationMac {
            expected: expected_destination_mac,
            actual: destination_mac,
        });
    }

    let ether_type = u16::from_be_bytes(frame[12..14].try_into().unwrap());
    if ether_type != ETHER_TYPE {
        return Err(DpdkFrameError::InvalidEtherType {
            expected: ETHER_TYPE,
            actual: ether_type,
        });
    }

    let magic = u16::from_be_bytes(frame[MAGIC_OFFSET..MAGIC_OFFSET + 2].try_into().unwrap());
    if magic != MAGIC {
        return Err(DpdkFrameError::InvalidMagic {
            expected: MAGIC,
            actual: magic,
        });
    }
    let version = frame[VERSION_OFFSET];
    if version != VERSION {
        return Err(DpdkFrameError::InvalidVersion {
            expected: VERSION,
            actual: version,
        });
    }

    let source = u64::from_be_bytes(frame[18..26].try_into().unwrap());
    let destination = u64::from_be_bytes(frame[26..34].try_into().unwrap());
    if destination != expected_destination {
        return Err(DpdkFrameError::WrongDestination {
            expected: expected_destination,
            actual: destination,
        });
    }

    let source_mac: [u8; 6] = frame[6..12].try_into().unwrap();
    if !known_source_macs.iter().any(|mac| mac == &source_mac) {
        return Err(DpdkFrameError::UnknownSourceMac { mac: source_mac });
    }

    let shard = u32::from_be_bytes(frame[SHARD_OFFSET..SHARD_OFFSET + 4].try_into().unwrap());
    if shard >= shard_count {
        return Err(DpdkFrameError::ShardOutOfRange { shard, shard_count });
    }

    let declared_payload_len = u32::from_be_bytes(
        frame[PAYLOAD_LENGTH_OFFSET..PAYLOAD_LENGTH_OFFSET + 4]
            .try_into()
            .unwrap(),
    ) as usize;
    let payload = &frame[FRAME_HEADER_LEN..];
    if declared_payload_len != payload.len() {
        return Err(DpdkFrameError::LengthMismatch {
            declared: declared_payload_len,
            actual: payload.len(),
        });
    }

    let message =
        bincode::deserialize::<Message<K, V>>(payload).map_err(DpdkFrameError::Deserialize)?;
    let message_shard = message_shard(&message)?;
    if message_shard != shard {
        return Err(DpdkFrameError::DecodedMessageShardMismatch {
            message_shard,
            frame_shard: shard,
        });
    }

    Ok(DecodedFrame {
        source,
        shard,
        message,
    })
}

fn message_shard<const K: usize, const V: usize>(
    message: &Message<K, V>,
) -> Result<u32, DpdkFrameError> {
    match message {
        Message::Waverunner(message) => Ok(match message {
            WaverunnerReplicaMessage::Append(append) => append.shard,
            WaverunnerReplicaMessage::AppendAck { shard, .. }
            | WaverunnerReplicaMessage::AppendReject { shard, .. } => *shard,
        }),
        _ => Err(DpdkFrameError::NotWaverunnerMessage),
    }
}

fn ensure_frame_len(frame_len: usize, max_frame_len: usize) -> Result<(), DpdkFrameError> {
    let maximum = max_frame_len.min(MAX_FRAME_LEN);
    if frame_len > maximum {
        return Err(DpdkFrameError::PayloadTooLarge {
            length: frame_len,
            maximum,
        });
    }
    Ok(())
}
