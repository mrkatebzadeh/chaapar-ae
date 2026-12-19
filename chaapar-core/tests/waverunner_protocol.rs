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

use chaapar_core::net::waverunner_host::{
    read_host_event, read_host_response, write_host_event, write_host_response,
};
use chaapar_core::types::{Key, Message, NodeId, Value};
use chaapar_core::waverunner_protocol::{
    WaverunnerAppend, WaverunnerHostEvent, WaverunnerHostResponse, WaverunnerOperation,
    WaverunnerReplicaMessage,
};

const K: usize = 8;
const V: usize = 47;

fn put() -> WaverunnerOperation<K, V> {
    WaverunnerOperation::Put {
        request_id: 7,
        key: [1; K],
        value: [9; V],
    }
}

fn append() -> WaverunnerAppend<K, V> {
    WaverunnerAppend {
        shard: 0,
        term: 3,
        leader_id: 1,
        index: 4,
        prev_log_index: 3,
        prev_log_term: 3,
        leader_commit: 2,
        operation: put(),
    }
}

#[test]
fn replica_messages_round_trip_through_bincode() {
    let messages = [
        WaverunnerReplicaMessage::Append(append()),
        WaverunnerReplicaMessage::AppendAck {
            shard: 0,
            term: 3,
            follower_id: 2,
            match_index: 4,
            request_id: 7,
        },
        WaverunnerReplicaMessage::AppendReject {
            shard: 0,
            term: 3,
            follower_id: 3,
            match_index: 3,
            append_index: 4,
            request_id: 7,
        },
    ];

    for message in messages {
        let encoded = bincode::serialize(&message).expect("encode replica message");
        let decoded: WaverunnerReplicaMessage<K, V> =
            bincode::deserialize(&encoded).expect("decode replica message");
        assert_eq!(decoded, message);
    }
}

#[test]
fn waverunner_message_is_part_of_the_replica_wire_enum() {
    let message: Message<K, V> = Message::Waverunner(WaverunnerReplicaMessage::Append(append()));
    let encoded = bincode::serialize(&message).expect("encode message");
    let decoded: Message<K, V> = bincode::deserialize(&encoded).expect("decode message");
    assert!(matches!(
        decoded,
        Message::Waverunner(WaverunnerReplicaMessage::Append(_))
    ));
}

#[tokio::test]
async fn host_events_and_responses_use_length_prefixed_bincode_frames() {
    let (mut writer, mut reader) = tokio::io::duplex(4096);
    let event = WaverunnerHostEvent::Append(append());
    write_host_event(&mut writer, &event)
        .await
        .expect("write host event");
    assert_eq!(
        read_host_event::<_, K, V>(&mut reader).await.unwrap(),
        event
    );

    let commit = WaverunnerHostEvent::Commit {
        shard: 0,
        commit_index: 4,
    };
    write_host_event(&mut writer, &commit)
        .await
        .expect("write host commit");
    assert_eq!(
        read_host_event::<_, K, V>(&mut reader).await.unwrap(),
        commit
    );

    let response = WaverunnerHostResponse::GetResult {
        request_id: 7,
        append_index: 4,
        value: Some([9; V]),
    };
    write_host_response(&mut writer, &response)
        .await
        .expect("write host response");
    assert_eq!(
        read_host_response::<_, V>(&mut reader).await.unwrap(),
        response
    );
}

#[allow(dead_code)]
fn _wire_type_aliases_are_usable() {
    let _: Key<K> = [0; K];
    let _: Value<V> = [0; V];
    let _: NodeId = 1;
}
