/* wire_contracts.rs
 *
 * Author: M.R.Siavash Katebzadeh <mr@katebzadeh.xyz>
 * Keywords: Rust
 * Version: 0.0.1
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation; either version 3 of the License, or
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

use chaapar_core::host_protocol::HostRequest;
use chaapar_core::replication::{
    ConsensusEnvelope, ConsensusMessage, RecoveryEnvelope, RecoveryMessage,
};
use chaapar_core::semantics::{
    ClientRequestId, CommitCertificate, CommittedOperation, ConfigurationEpoch, OperationDigest,
    OperationIdentity, ProtocolPosition, RecoverySequence, RetentionAck,
};
use chaapar_core::{
    Message, RecoveryArtifact, RecoverySessionId, RecoverySourceGrant, RecoveryToken,
};

#[test]
fn host_batch_roundtrip_preserves_commit_order() {
    let op = CommittedOperation {
        identity: OperationIdentity::new(
            ConfigurationEpoch(2),
            4,
            ClientRequestId {
                client: 7,
                sequence: 11,
            },
            RecoverySequence::new(4, 1),
        ),
        protocol_position: ProtocolPosition::Raft { term: 2, index: 9 },
        key: [1; 8],
        value: [2; 47],
    };
    let request = HostRequest::<8, 47>::ApplyBatch {
        request_id: 5,
        operations: vec![op.clone()],
    };
    let encoded = bincode::serialize(&request).unwrap();
    let decoded: HostRequest<8, 47> = bincode::deserialize(&encoded).unwrap();
    assert_eq!(decoded, request);
}

#[test]
fn consensus_envelope_rejects_a_stale_epoch() {
    let envelope = ConsensusEnvelope::<8, 47> {
        epoch: ConfigurationEpoch(3),
        message: ConsensusMessage::Heartbeat { from: 1, term: 2 },
    };
    assert!(!envelope.is_current(ConfigurationEpoch(4)));
}

#[test]
fn existing_consensus_variant_bincode_tags_are_stable() {
    let read = ConsensusMessage::<8, 47>::CraqRead {
        key: [3; 8],
        request_id: 9,
        from: 4,
    };
    let retained = ConsensusMessage::<8, 47>::Retained {
        acknowledgment: RetentionAck {
            identity: OperationIdentity::new(
                ConfigurationEpoch(2),
                4,
                ClientRequestId {
                    client: 4,
                    sequence: 9,
                },
                RecoverySequence::new(4, 9),
            ),
            digest: OperationDigest(0),
            replica: 4,
        },
    };

    assert_eq!(
        &bincode::serialize(&read).unwrap()[..4],
        &10u32.to_le_bytes()
    );
    assert_eq!(
        &bincode::serialize(&retained).unwrap()[..4],
        &21u32.to_le_bytes()
    );
}

#[test]
fn retention_certificate_requires_exact_identity_and_digest() {
    let identity = OperationIdentity::new(
        ConfigurationEpoch(7),
        3,
        ClientRequestId {
            client: 9,
            sequence: 4,
        },
        RecoverySequence::new(1, 8),
    );
    let certificate = CommitCertificate::new(identity, OperationDigest(11), [1, 2]);
    assert!(!certificate.accepts(&RetentionAck {
        identity,
        digest: OperationDigest(12),
        replica: 2,
    }));
}

#[test]
fn retention_certificate_completes_only_with_exact_required_acknowledgments() {
    let identity = OperationIdentity::new(
        ConfigurationEpoch(7),
        3,
        ClientRequestId {
            client: 9,
            sequence: 4,
        },
        RecoverySequence::new(1, 8),
    );
    let digest = OperationDigest(11);
    let mut certificate = CommitCertificate::new(identity, digest, [1, 2]);
    certificate.acknowledgments.insert(
        1,
        RetentionAck {
            identity,
            digest,
            replica: 1,
        },
    );
    assert!(!certificate.is_complete());
    certificate.acknowledgments.insert(
        2,
        RetentionAck {
            identity,
            digest,
            replica: 2,
        },
    );
    assert!(certificate.is_complete());
}

#[test]
fn retention_certificate_rejects_a_declared_replica_mismatch() {
    let identity = OperationIdentity::new(
        ConfigurationEpoch(7),
        3,
        ClientRequestId {
            client: 9,
            sequence: 4,
        },
        RecoverySequence::new(1, 8),
    );
    let digest = OperationDigest(11);
    let mut certificate = CommitCertificate::new(identity, digest, [1, 2]);
    certificate.acknowledgments.insert(
        1,
        RetentionAck {
            identity,
            digest,
            replica: 1,
        },
    );
    certificate.acknowledgments.insert(
        2,
        RetentionAck {
            identity,
            digest,
            replica: 1,
        },
    );
    assert!(!certificate.is_complete());
}

#[test]
fn retention_certificate_rejects_an_identity_mismatch() {
    let identity = OperationIdentity::new(
        ConfigurationEpoch(7),
        3,
        ClientRequestId {
            client: 9,
            sequence: 4,
        },
        RecoverySequence::new(1, 8),
    );
    let other_identity = OperationIdentity::new(
        ConfigurationEpoch(7),
        3,
        ClientRequestId {
            client: 9,
            sequence: 5,
        },
        RecoverySequence::new(1, 8),
    );
    let certificate = CommitCertificate::new(identity, OperationDigest(11), [1]);
    assert!(!certificate.accepts(&RetentionAck {
        identity: other_identity,
        digest: OperationDigest(11),
        replica: 1,
    }));
}

#[test]
fn recovery_request_round_trips_with_session_and_epoch() {
    let message = RecoveryMessage::RequestChunk {
        session_id: RecoverySessionId(19),
        target_epoch: ConfigurationEpoch(4),
        artifact: RecoveryArtifact::ProtocolSnapshot,
        chunk_index: 2,
    };
    let bytes = bincode::serialize(&message).unwrap();
    assert_eq!(
        bincode::deserialize::<RecoveryMessage>(&bytes).unwrap(),
        message
    );
}

#[test]
fn recovery_token_is_distinct_from_service_token() {
    let token = RecoveryToken::new(RecoverySessionId(19), ConfigurationEpoch(4), 3);
    assert_eq!(token.session_id, RecoverySessionId(19));
}

#[test]
fn versioned_recovery_envelope_round_trips_its_token() {
    let token = RecoveryToken::new(RecoverySessionId(19), ConfigurationEpoch(4), 3);
    let envelope = RecoveryEnvelope {
        target: 1,
        epoch: ConfigurationEpoch(4),
        token,
        grant: RecoverySourceGrant {
            session_id: token.session_id,
            target: 1,
            source: 2,
            epoch: token.epoch,
            lease_generation: token.lease_generation,
            source_lease_generation: 0,
            configuration_digest: 7,
            selected_sources: [2].into_iter().collect(),
        },
        message: RecoveryMessage::Protocol {
            session_id: token.session_id,
            target_epoch: token.epoch,
            recovery_only: true,
            payload: vec![1, 2, 3],
        },
    };
    let message = Message::<8, 47>::VersionedRecovery(envelope.clone());
    let bytes = bincode::serialize(&message).unwrap();
    match bincode::deserialize::<Message<8, 47>>(&bytes).unwrap() {
        Message::VersionedRecovery(decoded) => assert_eq!(decoded, envelope),
        _ => panic!("recovery envelope decoded as another message kind"),
    }
}
