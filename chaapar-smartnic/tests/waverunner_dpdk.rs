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

use chaapar_core::types::Message;
use chaapar_core::waverunner_protocol::WaverunnerReplicaMessage;
use chaapar_smartnic::waverunner::dpdk_wire::{
    decode_frame, encode_frame, frame_len_for_mtu, DpdkFrameError, ETHERNET_HEADER_LEN, ETHER_TYPE,
    FRAME_HEADER_LEN, MAGIC_OFFSET, MAX_FRAME_LEN, PAYLOAD_LENGTH_OFFSET, SHARD_OFFSET,
    VERSION_OFFSET,
};

const SOURCE_MAC: [u8; 6] = [0, 1, 2, 3, 4, 5];
const DESTINATION_MAC: [u8; 6] = [6, 7, 8, 9, 10, 11];
const KNOWN_MACS: &[[u8; 6]] = &[SOURCE_MAC];
const MTU: usize = 1500;

fn message() -> Message<8, 47> {
    Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
        shard: 3,
        term: 1,
        follower_id: 2,
        match_index: 9,
        request_id: 7,
    })
}

fn frame() -> Vec<u8> {
    encode_frame(
        1,
        2,
        3,
        SOURCE_MAC,
        DESTINATION_MAC,
        &message(),
        frame_len_for_mtu(MTU).expect("frame length"),
    )
    .expect("encode frame")
}

#[test]
fn configured_mtu_is_payload_length_but_codec_limit_includes_ethernet_header() {
    assert_eq!(frame_len_for_mtu(MTU).unwrap(), MTU + ETHERNET_HEADER_LEN);
    assert!(matches!(
        frame_len_for_mtu(0),
        Err(DpdkFrameError::InvalidMtu { .. })
    ));
}

#[test]
fn frame_round_trip_preserves_replica_message() {
    let expected = message();
    let frame = frame();
    let decoded = decode_frame::<8, 47>(&frame, 2, DESTINATION_MAC, 8, KNOWN_MACS, MTU)
        .expect("decode frame");

    assert_eq!(decoded.source, 1);
    assert_eq!(decoded.shard, 3);
    assert_eq!(&frame[..6], &DESTINATION_MAC);
    assert_eq!(&frame[6..12], &SOURCE_MAC);
    assert_eq!(&frame[12..14], &ETHER_TYPE.to_be_bytes());
    assert_eq!(
        bincode::serialize(&decoded.message).expect("serialize decoded message"),
        bincode::serialize(&expected).expect("serialize expected message")
    );
}

#[test]
fn wrong_ethertype_is_rejected() {
    let mut frame = frame();
    frame[12..14].copy_from_slice(&0x0800u16.to_be_bytes());

    assert!(matches!(
        decode_frame::<8, 47>(&frame, 2, DESTINATION_MAC, 8, KNOWN_MACS, MTU),
        Err(DpdkFrameError::InvalidEtherType { .. })
    ));
}

#[test]
fn wrong_magic_or_version_is_rejected() {
    let mut wrong_magic = frame();
    wrong_magic[MAGIC_OFFSET..MAGIC_OFFSET + 2].copy_from_slice(&0x1234u16.to_be_bytes());
    assert!(matches!(
        decode_frame::<8, 47>(&wrong_magic, 2, DESTINATION_MAC, 8, KNOWN_MACS, MTU),
        Err(DpdkFrameError::InvalidMagic { .. })
    ));

    let mut wrong_version = frame();
    wrong_version[VERSION_OFFSET] = 2;
    assert!(matches!(
        decode_frame::<8, 47>(&wrong_version, 2, DESTINATION_MAC, 8, KNOWN_MACS, MTU),
        Err(DpdkFrameError::InvalidVersion { .. })
    ));
}

#[test]
fn truncated_header_is_rejected() {
    let mut frame = frame();
    frame.truncate(FRAME_HEADER_LEN - 1);

    assert!(matches!(
        decode_frame::<8, 47>(&frame, 2, DESTINATION_MAC, 8, KNOWN_MACS, MTU),
        Err(DpdkFrameError::TruncatedHeader { .. })
    ));
}

#[test]
fn payload_length_mismatch_is_rejected() {
    let mut frame = frame();
    frame[PAYLOAD_LENGTH_OFFSET..PAYLOAD_LENGTH_OFFSET + 4]
        .copy_from_slice(&u32::MAX.to_be_bytes());

    assert!(matches!(
        decode_frame::<8, 47>(&frame, 2, DESTINATION_MAC, 8, KNOWN_MACS, MTU),
        Err(DpdkFrameError::LengthMismatch { .. })
    ));
}

#[test]
fn wrong_destination_node_is_rejected() {
    assert!(matches!(
        decode_frame::<8, 47>(&frame(), 3, DESTINATION_MAC, 8, KNOWN_MACS, MTU),
        Err(DpdkFrameError::WrongDestination { .. })
    ));
}

#[test]
fn unknown_source_mac_is_rejected() {
    let mut frame = frame();
    frame[6..12].copy_from_slice(&[12, 13, 14, 15, 16, 17]);

    assert!(matches!(
        decode_frame::<8, 47>(&frame, 2, DESTINATION_MAC, 8, KNOWN_MACS, MTU),
        Err(DpdkFrameError::UnknownSourceMac { .. })
    ));
}

#[test]
fn shard_outside_configured_range_is_rejected() {
    assert!(matches!(
        decode_frame::<8, 47>(&frame(), 2, DESTINATION_MAC, 3, KNOWN_MACS, MTU),
        Err(DpdkFrameError::ShardOutOfRange { .. })
    ));
}

#[test]
fn invalid_mac_lengths_are_rejected() {
    assert!(matches!(
        encode_frame(1, 2, 3, [0u8; 5], DESTINATION_MAC, &message(), MTU),
        Err(DpdkFrameError::InvalidSourceMacLength { .. })
    ));
    assert!(matches!(
        encode_frame(1, 2, 3, SOURCE_MAC, [0u8; 5], &message(), MTU),
        Err(DpdkFrameError::InvalidDestinationMacLength { .. })
    ));
}

#[test]
fn encode_rejects_message_shard_mismatch() {
    assert!(matches!(
        encode_frame(1, 2, 4, SOURCE_MAC, DESTINATION_MAC, &message(), MTU),
        Err(DpdkFrameError::MessageShardMismatch { .. })
    ));
}

#[test]
fn decode_rejects_message_shard_mismatch() {
    let mut frame = frame();
    frame[SHARD_OFFSET..SHARD_OFFSET + 4].copy_from_slice(&4u32.to_be_bytes());

    assert!(matches!(
        decode_frame::<8, 47>(&frame, 2, DESTINATION_MAC, 8, KNOWN_MACS, MTU),
        Err(DpdkFrameError::DecodedMessageShardMismatch { .. })
    ));
}

#[test]
fn configured_mtu_rejects_oversized_encode_and_decode() {
    let frame = frame();
    assert!(matches!(
        encode_frame(
            1,
            2,
            3,
            SOURCE_MAC,
            DESTINATION_MAC,
            &message(),
            frame.len() - 1
        ),
        Err(DpdkFrameError::PayloadTooLarge { .. })
    ));

    let mut oversized = frame;
    oversized.push(0);
    assert!(matches!(
        decode_frame::<8, 47>(
            &oversized,
            2,
            DESTINATION_MAC,
            8,
            KNOWN_MACS,
            oversized.len() - 1,
        ),
        Err(DpdkFrameError::PayloadTooLarge { .. })
    ));
}

#[test]
fn u16_frame_limit_rejects_oversized_decode() {
    let oversized = vec![0u8; MAX_FRAME_LEN + 1];

    assert!(matches!(
        decode_frame::<8, 47>(&oversized, 2, DESTINATION_MAC, 8, KNOWN_MACS, usize::MAX),
        Err(DpdkFrameError::PayloadTooLarge { .. })
    ));
}

#[test]
fn wrong_destination_mac_is_rejected() {
    let mut frame = frame();
    frame[..6].copy_from_slice(&[12, 13, 14, 15, 16, 17]);

    assert!(matches!(
        decode_frame::<8, 47>(&frame, 2, DESTINATION_MAC, 8, KNOWN_MACS, MTU),
        Err(DpdkFrameError::WrongDestinationMac { .. })
    ));
}

#[cfg(feature = "bf3-dpdk")]
mod bf3_qualification {
    use super::*;
    use chaapar_core::framing::{read_frame, write_frame};
    use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
    use chaapar_core::semantics::{ClientRequestId, ConfigurationEpoch};
    use chaapar_core::transport::Transport;
    use chaapar_core::types::{ClientRequest, Op, Status};
    use chaapar_core::waverunner_protocol::{WaverunnerAppend, WaverunnerOperation};
    use chaapar_host::datastore::{Datastore, InMemoryDatastore};
    use chaapar_host::waverunner_manager;
    use chaapar_smartnic::config::{Config, ExecutionMode};
    use chaapar_smartnic::waverunner::follower::WaverunnerFollower;
    use chaapar_smartnic::waverunner::host_channel::WaverunnerHostClient;
    use chaapar_smartnic::waverunner::ingress::{run_replica_dispatch, WaverunnerAckRouter};
    use chaapar_smartnic::waverunner::leader::WaverunnerLeader;
    use chaapar_smartnic::waverunner::request_handler::{
        waverunner_shard_for, WaverunnerRequestHandler,
    };
    use chaapar_smartnic::waverunner::state::WaverunnerShard;
    use chaapar_smartnic::waverunner::DpdkTransport;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpStream;
    use tokio::sync::Mutex;
    use tokio::time::timeout;

    const K: usize = KEY_SIZE;
    const V: usize = VALUE_SIZE;
    const CONFIG_ENV: &str = "WAVERUNNER_DPDK_TEST_CONFIG";
    const TARGET_ENV: &str = "WAVERUNNER_DPDK_TEST_TARGET";
    const SHARD_ENV: &str = "WAVERUNNER_DPDK_TEST_SHARD";

    fn required_env(name: &str) -> String {
        std::env::var(name).unwrap_or_else(|_| {
            panic!("BF3 DPDK qualification requires {CONFIG_ENV}=<controller TOML>, {TARGET_ENV}=<configured peer ID>, and {SHARD_ENV}=<shard>; missing {name}")
        })
    }

    #[tokio::test]
    #[ignore = "requires Linux BF3 hardware, DPDK, and a configured peer"]
    async fn bf3_dpdk_append_receives_acknowledgement() -> Result<(), Box<dyn std::error::Error>> {
        let config_path = required_env(CONFIG_ENV);
        let target_node = required_env(TARGET_ENV).parse::<u64>()?;
        let shard = required_env(SHARD_ENV).parse::<u32>()?;
        let config = Config::load_from_file(&config_path)?;
        if config.mode != Some(ExecutionMode::Waverunner) {
            return Err("qualification config must set mode = \"Waverunner\"".into());
        }
        let spec = config
            .waverunner
            .as_ref()
            .ok_or("qualification config is missing [waverunner]")?;
        if shard as usize >= spec.shard_count {
            return Err(format!("qualification shard {shard} is outside shard_count").into());
        }
        if spec.leader_by_shard[shard as usize] != spec.node_id {
            return Err(format!(
                "qualification node {} is not leader for shard {shard}",
                spec.node_id
            )
            .into());
        }
        if !spec.peers.iter().any(|peer| peer.id == target_node) {
            return Err(
                format!("qualification target peer {target_node} is not configured").into(),
            );
        }
        let settings = spec
            .dpdk
            .as_ref()
            .ok_or("qualification config is missing [waverunner.dpdk]")?;
        let transport =
            DpdkTransport::<K, V>::start(spec.node_id, spec.shard_count as u32, settings).await?;
        let request_id = 1;
        let append = WaverunnerAppend {
            shard,
            term: 1,
            leader_id: spec.node_id,
            index: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            operation: WaverunnerOperation::Put {
                request_id,
                key: [0x51; K],
                value: [0x52; V],
            },
        };
        transport
            .send(
                target_node,
                Message::Waverunner(WaverunnerReplicaMessage::Append(append)),
            )
            .await?;

        timeout(Duration::from_secs(10), async {
            loop {
                let received = transport.recv_authenticated().await?;
                if received.source != target_node {
                    continue;
                }
                if matches!(
                    received.message,
                    Message::Waverunner(WaverunnerReplicaMessage::AppendAck {
                        shard: ack_shard,
                        follower_id,
                        match_index: 1,
                        request_id: ack_request_id,
                        ..
                    }) if ack_shard == shard
                        && follower_id == target_node
                        && ack_request_id == request_id
                ) {
                    return Ok::<(), chaapar_core::transport::TransportError>(());
                }
            }
        })
        .await??;

        let datastore: Arc<dyn Datastore<K, V> + Send + Sync> =
            Arc::new(InMemoryDatastore::<K, V>::new());
        let host_addr =
            waverunner_manager::serve("127.0.0.1:0".parse()?, datastore.clone()).await?;
        let mut leader_channels = Vec::with_capacity(spec.shard_count);
        let mut follower_channels = Vec::with_capacity(spec.shard_count);
        for _ in 0..spec.shard_count {
            leader_channels.push(Arc::new(Mutex::new(
                WaverunnerHostClient::connect(host_addr, spec.host_channel_capacity).await?,
            )));
            follower_channels.push(Arc::new(Mutex::new(
                WaverunnerHostClient::connect(host_addr, spec.host_channel_capacity).await?,
            )));
        }
        let mut replica_ids: Vec<_> = spec.peers.iter().map(|peer| peer.id).collect();
        if !replica_ids.contains(&spec.node_id) {
            replica_ids.push(spec.node_id);
        }
        replica_ids.sort_unstable();
        replica_ids.dedup();
        let states: Vec<_> = spec
            .leader_by_shard
            .iter()
            .enumerate()
            .map(|(index, leader_id)| {
                WaverunnerShard::new(
                    index as u32,
                    spec.node_id,
                    *leader_id,
                    replica_ids.clone(),
                    1,
                )
            })
            .collect();
        let follower = Arc::new(WaverunnerFollower::new(states.clone(), follower_channels));
        follower.spawn_response_drains();
        let (ack_router, ack_senders) = WaverunnerAckRouter::new(spec.shard_count, 1024);
        let leader = Arc::new(WaverunnerLeader::new(
            states,
            transport.clone(),
            ack_router,
            leader_channels,
        ));
        let dispatch_transport = transport.clone();
        let shard_count = spec.shard_count;
        tokio::spawn(async move {
            let dispatch_transport: Arc<
                dyn chaapar_core::transport::Transport<K, V> + Send + Sync,
            > = dispatch_transport;
            let _ =
                run_replica_dispatch(dispatch_transport, follower, ack_senders, shard_count).await;
        });
        let handler = Arc::new(WaverunnerRequestHandler::new(
            spec.node_id,
            spec.leader_by_shard.clone(),
            leader,
        )?);
        let client_addr = handler
            .clone()
            .serve_tcp("127.0.0.1:0".parse()?, true)
            .await?;
        let mut client = TcpStream::connect(client_addr).await?;
        let key = {
            let mut key = [0; K];
            for value in 0..=u16::MAX {
                key[0] = (value >> 8) as u8;
                key[1] = value as u8;
                if waverunner_shard_for(&key, spec.shard_count) == shard {
                    break;
                }
            }
            key
        };
        let value = [0x61; V];
        let put = Message::ClientRequest(ClientRequest {
            request_id: ClientRequestId {
                client: 1,
                sequence: 2,
            },
            expected_epoch: ConfigurationEpoch::ZERO,
            shard,
            op: Op::Put,
            key,
            value: Some(value),
        });
        write_frame(&mut client, &bincode::serialize(&put)?).await?;
        let put_response: Message<K, V> = bincode::deserialize(&read_frame(&mut client).await?)?;
        assert!(matches!(
            put_response,
            Message::ClientResponse(response) if matches!(response.status, Status::Ok)
        ));
        let get = Message::ClientRequest(ClientRequest {
            request_id: ClientRequestId {
                client: 1,
                sequence: 3,
            },
            expected_epoch: ConfigurationEpoch::ZERO,
            shard,
            op: Op::Get,
            key,
            value: None,
        });
        write_frame(&mut client, &bincode::serialize(&get)?).await?;
        let get_response: Message<K, V> = bincode::deserialize(&read_frame(&mut client).await?)?;
        assert!(matches!(
            get_response,
            Message::ClientResponse(response) if response.value == Some(value)
        ));
        client.shutdown().await?;
        Ok(())
    }
}
