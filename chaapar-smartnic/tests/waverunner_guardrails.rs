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
use chaapar_core::waverunner_protocol::{
    WaverunnerAppend, WaverunnerOperation, WaverunnerReplicaMessage,
};
use chaapar_smartnic::waverunner::request_handler::{
    AckPoint, ResponseSource, WaverunnerPathMetadata,
};

#[test]
fn waverunner_path_guardrails_are_explicit() {
    let metadata = WaverunnerPathMetadata::for_shards(8);
    assert!(!metadata.uses_cachetable());
    assert!(!metadata.uses_chaapar_log_lookup());
    assert_eq!(metadata.get_source(), ResponseSource::HostApplication);
    assert_eq!(metadata.put_ack_point(), AckPoint::MajorityNicCommit);
    assert_eq!(metadata.raft_groups(), 8);
}

#[test]
fn waverunner_message_discriminant_and_three_node_path_are_recorded() {
    let message =
        Message::<8, 47>::Waverunner(WaverunnerReplicaMessage::Append(WaverunnerAppend {
            shard: 0,
            term: 1,
            leader_id: 1,
            index: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            operation: WaverunnerOperation::Put {
                request_id: 1,
                key: [1; 8],
                value: [2; 47],
            },
        }));
    assert!(matches!(&message, &Message::Waverunner(_)));
    assert_ne!(
        std::mem::discriminant(&message),
        std::mem::discriminant(&Message::<8, 47>::Heartbeat { from: 1 })
    );

    let cluster_test = include_str!("waverunner_cluster.rs");
    assert!(cluster_test.contains("three_replica_waverunner_put_then_get_uses_host_execution"));
    assert!(cluster_test.contains("let replica_ids = [1, 2, 3];"));
    assert!(cluster_test.contains("let put ="));
    assert!(cluster_test.contains("let get ="));
}

#[test]
fn waverunner_never_invokes_fault_manager_recovery() {
    let sources = [
        include_str!("../src/waverunner/follower.rs"),
        include_str!("../src/waverunner/host_channel.rs"),
        include_str!("../src/waverunner/leader.rs"),
        include_str!("../src/waverunner/mod.rs"),
        include_str!("../src/waverunner/request_handler.rs"),
        include_str!("../src/waverunner/response_router.rs"),
        include_str!("../src/waverunner/state.rs"),
    ];

    for source in sources {
        assert!(!source.contains("FaultManager"));
        assert!(!source.contains("RecoveryController"));
        assert!(!source.contains("recovery_adapter"));
    }
}
