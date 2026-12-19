/* lib.rs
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

pub mod checkpoint;
pub mod configuration;
pub mod error;
pub mod fault;
pub mod framing;
pub mod host_protocol;
pub mod logging;
pub mod net;
pub mod params;
pub mod replication;
pub mod semantics;
pub mod transport;
pub mod types;
pub mod waverunner_protocol;

pub use error::ChaaparError;
pub use fault::{
    ActiveRecovery, FaultError, FaultObservation, Lease, LocalFault, PersistenceOutcome,
    RecoveryCut, RecoveryProof, RecoverySession, RecoverySessionId, RecoverySourceGrant,
    RecoveryToken, RecoveryValidation, ReplicaLifecycle, ServiceToken,
};
pub use replication::{
    CommittedWrite, ConsensusEnvelope, ConsensusMessage, HermesStateEntry, MultiPaxosStateEntry,
    ProtocolAdapter, ProtocolError, ProtocolKind, ProtocolSnapshot, RecoveryArtifact,
    RecoveryBundleManifest, RecoveryChunk, RecoveryEnvelope, RecoveryMessage, ReplicationProtocol,
    ZabStateEntry,
};
pub use semantics::{
    exact_materialization_progress, shard_for_key, ClientRequestId, CommitCertificate, CommitId,
    CommitIndexAllocator, CommittedOperation, ConfigurationEpoch, MaterializationProgress,
    OperationDigest, OperationIdentity, ProtocolPosition, ReadFence, RecoveryFrontier,
    RecoveryMetadata, RecoverySequence, RecoverySequenceAllocator, RecoveryState, RetentionAck,
    VersionedValue,
};
pub use transport::Transport;
pub use types::{Key, Message, NodeId, Value};

#[cfg(test)]
mod tests {
    use crate::params::{KEY_SIZE, VALUE_SIZE};
    use crate::{ConsensusMessage, Message, NodeId};

    #[test]
    fn reexports_are_accessible() {
        const K: usize = KEY_SIZE;
        const V: usize = VALUE_SIZE;
        let node: NodeId = 42;
        let _msg: Message<K, V> = Message::Heartbeat { from: node };
        let _consensus: ConsensusMessage<K, V> = ConsensusMessage::Heartbeat {
            from: node,
            term: 1,
        };
    }
}

/* lib.rs ends here */
