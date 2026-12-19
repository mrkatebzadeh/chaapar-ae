/* replication.rs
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

use crate::fault_manager::FaultManager;
use crate::{cache::CacheBackend, log_manager::LogManager};
use async_trait::async_trait;
use chaapar_core::logging::logger_for;
use chaapar_core::replication::{
    ConsensusMessage, RecoveryMessage, ReplicationContext, ReplicationProtocol,
};
use chaapar_core::{
    ChaaparError, ConsensusEnvelope, FaultObservation, Key, LocalFault, Message, NodeId,
    PersistenceOutcome, RecoveryEnvelope, RecoverySourceGrant, RecoveryToken, ServiceToken,
    Transport, Value,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

#[async_trait]
pub trait ReplicationEngine<const K: usize, const V: usize, const L: usize, const B: usize>:
    Send + Sync
{
    fn fault_manager(&self) -> Option<Arc<FaultManager>> {
        None
    }

    fn set_log_manager(&self, _log: Option<Arc<LogManager<K, V>>>) {}

    async fn transition_epoch(
        &self,
        _old: chaapar_core::ConfigurationEpoch,
        _new: chaapar_core::ConfigurationEpoch,
    ) -> Result<(), ChaaparError> {
        Ok(())
    }

    fn validate_recovered_state(
        &self,
        _epoch: chaapar_core::ConfigurationEpoch,
    ) -> Result<(), ChaaparError> {
        Ok(())
    }

    fn requires_background_loop(&self) -> bool {
        false
    }

    fn start(&self, _ctx: &ReplicationContext<K, V>) {}
    async fn on_message(
        &self,
        msg: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError>;

    async fn on_message_with_token(
        &self,
        _msg: ConsensusMessage<K, V>,
        _token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        Err(ChaaparError::ConsensusFailure(
            "token-aware message handler is required".into(),
        ))
    }

    async fn on_authenticated_message(
        &self,
        source: NodeId,
        msg: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        validate_authenticated_source(self.fault_manager().as_deref(), source, &msg)?;
        if let Some(manager) = self.fault_manager() {
            let token = manager
                .acquire_service_token(manager.active_epoch())
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
            self.on_message_with_token(msg, token).await
        } else {
            Err(ChaaparError::ConsensusFailure(
                "authenticated service token is required".into(),
            ))
        }
    }

    async fn on_authenticated_message_with_token(
        &self,
        source: NodeId,
        epoch: chaapar_core::ConfigurationEpoch,
        token: ServiceToken,
        msg: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        if token.epoch != epoch {
            return Err(ChaaparError::ConsensusFailure(
                "authenticated envelope epoch does not match its service token".into(),
            ));
        }
        if let Some(manager) = self.fault_manager() {
            manager
                .revalidate(token)
                .map_err(|error| ChaaparError::ConsensusFailure(error.to_string()))?;
        }
        validate_authenticated_source(self.fault_manager().as_deref(), source, &msg)?;
        self.on_message_with_token(msg, token).await
    }

    async fn on_authenticated_recovery_message_with_token(
        &self,
        _source: NodeId,
        _epoch: chaapar_core::ConfigurationEpoch,
        _token: RecoveryToken,
        _message: RecoveryMessage,
    ) -> Result<Vec<RecoveryMessage>, ChaaparError> {
        Ok(Vec::new())
    }
    async fn handle_put(
        &self,
        ctx: &ReplicationContext<K, V>,
        cache: &dyn CacheBackend<Key<K>, Value<V>>,
        log: Option<&LogManager<K, V>>,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<(), ChaaparError>;
    async fn handle_get(
        &self,
        ctx: &ReplicationContext<K, V>,
        cache: &dyn CacheBackend<Key<K>, Value<V>>,
        key: Key<K>,
    ) -> Result<Option<Value<V>>, ChaaparError>;
}

#[async_trait]
impl<P, const K: usize, const V: usize, const L: usize, const B: usize>
    ReplicationEngine<K, V, L, B> for P
where
    P: ReplicationProtocol<K, V> + Send + Sync,
{
    async fn on_message(
        &self,
        msg: ConsensusMessage<K, V>,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        let kind = consensus_kind(&msg);
        logger_for("consensus").trace_event("message_received", &[("message", kind.to_owned())]);
        let result = ReplicationProtocol::on_message(self, msg).await;
        match &result {
            Ok(messages) => logger_for("consensus").debug_event(
                "message_processed",
                &[
                    ("message", kind.to_owned()),
                    ("output_count", messages.len().to_string()),
                ],
            ),
            Err(error) => logger_for("consensus").warn_event(
                "message_rejected",
                &[("message", kind.to_owned()), ("error", error.to_string())],
            ),
        }
        result
    }

    async fn on_message_with_token(
        &self,
        msg: ConsensusMessage<K, V>,
        token: ServiceToken,
    ) -> Result<Vec<ConsensusMessage<K, V>>, ChaaparError> {
        ReplicationProtocol::handle_operation(self, token, msg).await
    }

    async fn handle_put(
        &self,
        ctx: &ReplicationContext<K, V>,
        cache: &dyn CacheBackend<Key<K>, Value<V>>,
        log: Option<&LogManager<K, V>>,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<(), ChaaparError> {
        logger_for("consensus").trace_event(
            "proposal",
            &[
                ("operation", "put".to_owned()),
                ("node", ctx.node_id.to_string()),
                ("epoch", ctx.epoch.0.to_string()),
            ],
        );
        if let Err(error) = self.propose_put_ctx(ctx, key, value).await {
            logger_for("consensus").warn_event(
                "proposal_rejected",
                &[
                    ("operation", "put".to_owned()),
                    ("node", ctx.node_id.to_string()),
                    ("epoch", ctx.epoch.0.to_string()),
                    ("error", error.to_string()),
                ],
            );
            return Err(error);
        }
        cache.put(key, value);
        logger_for("consensus").trace_event(
            "cache_updated",
            &[
                ("operation", "put".to_owned()),
                ("node", ctx.node_id.to_string()),
                ("epoch", ctx.epoch.0.to_string()),
            ],
        );
        if let Some(l) = log {
            if l.submit_put(key, value).await.is_err() {
                logger_for("consensus").warn_event(
                    "commit_rejected",
                    &[
                        ("operation", "put".to_owned()),
                        ("node", ctx.node_id.to_string()),
                        ("epoch", ctx.epoch.0.to_string()),
                    ],
                );
                return Err(ChaaparError::ConsensusFailure(
                    "committed log is full".into(),
                ));
            }
            logger_for("consensus").debug_event(
                "commit_progress",
                &[
                    ("operation", "put".to_owned()),
                    ("node", ctx.node_id.to_string()),
                    ("epoch", ctx.epoch.0.to_string()),
                ],
            );
        }
        Ok(())
    }

    async fn handle_get(
        &self,
        ctx: &ReplicationContext<K, V>,
        cache: &dyn CacheBackend<Key<K>, Value<V>>,
        key: Key<K>,
    ) -> Result<Option<Value<V>>, ChaaparError> {
        logger_for("consensus").trace_event(
            "proposal",
            &[
                ("operation", "get".to_owned()),
                ("node", ctx.node_id.to_string()),
                ("epoch", ctx.epoch.0.to_string()),
            ],
        );
        if let Err(error) = self.propose_get_ctx(ctx, key).await {
            logger_for("consensus").warn_event(
                "proposal_rejected",
                &[
                    ("operation", "get".to_owned()),
                    ("node", ctx.node_id.to_string()),
                    ("epoch", ctx.epoch.0.to_string()),
                    ("error", error.to_string()),
                ],
            );
            return Err(error);
        }
        let value = cache.get(&key);
        logger_for("consensus").trace_event(
            "read_result",
            &[
                ("operation", "get".to_owned()),
                ("node", ctx.node_id.to_string()),
                ("epoch", ctx.epoch.0.to_string()),
                (
                    "result",
                    if value.is_some() { "hit" } else { "miss" }.to_owned(),
                ),
            ],
        );
        Ok(value)
    }
}

pub async fn run_replication_loop<
    const K: usize,
    const V: usize,
    const L: usize,
    const B: usize,
>(
    engine: Arc<dyn ReplicationEngine<K, V, L, B>>,
    transport: Arc<dyn Transport<K, V> + Send + Sync>,
    fault_manager: Arc<FaultManager>,
) {
    run_replication_loop_with_fault_manager(engine, transport, fault_manager).await;
}

pub async fn run_replication_loop_with_fault_manager<
    const K: usize,
    const V: usize,
    const L: usize,
    const B: usize,
>(
    engine: Arc<dyn ReplicationEngine<K, V, L, B>>,
    transport: Arc<dyn Transport<K, V> + Send + Sync>,
    fault_manager: Arc<FaultManager>,
) {
    let fault_manager = engine.fault_manager().unwrap_or(fault_manager);
    'replication: loop {
        if matches!(
            fault_manager.lifecycle(),
            chaapar_core::ReplicaLifecycle::Faulted | chaapar_core::ReplicaLifecycle::Fenced
        ) {
            break;
        }
        let received = match transport.recv_authenticated().await {
            Ok(m) => m,
            Err(error) => {
                logger_for("consensus")
                    .warn_event("receive_failure", &[("error", error.to_string())]);
                break;
            }
        };
        let source = received.source;
        let msg = received.message;
        if let Message::VersionedRecovery(envelope) = msg {
            let target = envelope.target;
            let token = envelope.token;
            if envelope.epoch != token.epoch
                || !recovery_message_matches_token(&envelope.message, token)
                || fault_manager.lease_expired(source)
            {
                continue;
            }
            if target != fault_manager.node_id()
                && fault_manager
                    .install_recovery_source_grant(source, target, token, envelope.grant.clone())
                    .is_err()
            {
                continue;
            }
            if fault_manager
                .validate_recovery_envelope(source, target, token, envelope.grant.clone())
                .is_err()
            {
                continue;
            }
            if target == fault_manager.node_id() {
                if let RecoveryMessage::Chunk(chunk) = &envelope.message {
                    if fault_manager
                        .record_accepted_recovery_chunk_message(source, token, chunk.clone())
                        .is_err()
                    {
                        continue;
                    }
                }
            }
            let out = match engine
                .on_authenticated_recovery_message_with_token(
                    source,
                    envelope.epoch,
                    token,
                    envelope.message,
                )
                .await
            {
                Ok(out) => out,
                Err(_error)
                    if fault_manager.lifecycle() == chaapar_core::ReplicaLifecycle::Faulted =>
                {
                    break
                }
                Err(error) if is_retryable_transition(&error) => continue,
                Err(ChaaparError::SenderRejected(_)) => {
                    fault_manager.suspect(source, FaultObservation::Unreachable);
                    continue;
                }
                Err(error) => {
                    if fault_manager
                        .validate_recovery_envelope(source, target, token, envelope.grant.clone())
                        .is_err()
                    {
                        continue;
                    }
                    fault_manager.report_local_fault(LocalFault::Other(error.to_string()));
                    break;
                }
            };
            for message in out {
                if fault_manager
                    .validate_recovery_envelope(source, target, token, envelope.grant.clone())
                    .is_err()
                {
                    break;
                }
                let send_result = transport
                    .send(
                        source,
                        Message::VersionedRecovery(RecoveryEnvelope {
                            target,
                            epoch: token.epoch,
                            token,
                            grant: envelope.grant.clone(),
                            message,
                        }),
                    )
                    .await;
                if let Err(error) = send_result {
                    fault_manager.suspect(
                        source,
                        FaultObservation::TransportFailure(error.to_string()),
                    );
                    break;
                }
            }
            continue;
        }
        let Message::VersionedConsensus(envelope) = msg else {
            continue;
        };
        let epoch = envelope.epoch;
        let consensus = envelope.message;
        let token = match fault_manager.acquire_service_token(epoch) {
            Ok(token) => token,
            Err(_) => continue,
        };
        if let Err(ChaaparError::SenderRejected(_)) =
            validate_authenticated_source(Some(&fault_manager), source, &consensus)
        {
            fault_manager.suspect(source, FaultObservation::Unreachable);
            continue;
        }
        if let Some(origin) = consensus_origin(&consensus) {
            if origin != fault_manager.node_id() {
                fault_manager.renew(origin);
            }
        }
        if fault_manager.revalidate(token).is_err() {
            continue;
        }
        let origin = consensus_origin(&consensus);
        let out = match engine
            .on_authenticated_message_with_token(source, epoch, token, consensus)
            .await
        {
            Ok(out) => out,
            Err(_error) if fault_manager.lifecycle() == chaapar_core::ReplicaLifecycle::Faulted => {
                break
            }
            Err(error) if is_retryable_transition(&error) => continue,
            Err(ChaaparError::SenderRejected(_)) => {
                fault_manager.suspect(source, FaultObservation::Unreachable);
                continue;
            }
            Err(ChaaparError::Network(message)) => {
                if fault_manager.revalidate(token).is_err() {
                    continue;
                }
                fault_manager.suspect(source, FaultObservation::transport_failure(message));
                continue;
            }
            Err(error) => {
                if fault_manager.revalidate(token).is_err() {
                    continue;
                }
                fault_manager.report_local_fault(LocalFault::Other(error.to_string()));
                break;
            }
        };
        if let Some(target) = origin {
            for message in out {
                if fault_manager.revalidate(token).is_err() {
                    break;
                }
                let send = transport.send(
                    target,
                    Message::VersionedConsensus(ConsensusEnvelope {
                        epoch: token.epoch,
                        message,
                    }),
                );
                tokio::pin!(send);
                let wait_for_fault = fault_manager.wait_for_token_change(token);
                tokio::pin!(wait_for_fault);
                let send_result = tokio::select! {
                    result = &mut send => Some(result),
                    _ = &mut wait_for_fault => {
                        if matches!(
                            fault_manager.lifecycle(),
                            chaapar_core::ReplicaLifecycle::Faulted
                                | chaapar_core::ReplicaLifecycle::Fenced
                        ) {
                            break 'replication;
                        }
                        continue 'replication;
                    }
                };
                if let Some(Err(error)) = send_result {
                    fault_manager.suspect(
                        target,
                        FaultObservation::TransportFailure(error.to_string()),
                    );
                    break;
                }
            }
        }
    }
}

pub fn consensus_origin<const K: usize, const V: usize>(
    c: &ConsensusMessage<K, V>,
) -> Option<NodeId> {
    use chaapar_core::replication::ConsensusMessage as C;
    match c {
        C::Heartbeat { from, .. } => Some(*from),
        C::RequestVote { candidate_id, .. } => Some(*candidate_id),
        C::RequestVoteResponse { from, .. } => Some(*from),
        C::AppendEntries { leader_id, .. } => Some(*leader_id),
        C::AppendEntriesResponse { from, .. } => Some(*from),
        C::HermesInvalidate { from, .. } => Some(*from),
        C::HermesInvalidateAck { from, .. } => Some(*from),
        C::HermesFinalize { from, .. } => Some(*from),
        C::HermesInvalidateOrdered { from, .. } => Some(*from),
        C::HermesInvalidateAckOrdered { from, .. } => Some(*from),
        C::HermesFinalizeOrdered { from, .. } => Some(*from),
        C::HermesAbortOrdered { from, .. } => Some(*from),
        C::HermesFinalizeAckOrdered { from, .. } => Some(*from),
        C::CraqWrite { from, .. } => Some(*from),
        C::CraqWriteOrdered { from, .. } => Some(*from),
        C::CraqCommit { from, .. } => Some(*from),
        C::CraqCommitOrdered { from, .. } => Some(*from),
        C::CraqCommitAck { from, .. } => Some(*from),
        C::CraqCommitAckOrdered { from, .. } => Some(*from),
        C::CraqDurableAck { from, .. } => Some(*from),
        C::CraqRead { from, .. } => Some(*from),
        C::CraqReadResp { from, .. } => Some(*from),
        C::CraqStateTransfer { from, .. } => Some(*from),
        C::CraqStateTransferRequest { from } => Some(*from),
        C::ZabPropose { from, .. } => Some(*from),
        C::ZabProposeOrdered { from, .. } => Some(*from),
        C::ZabAck { from, .. } => Some(*from),
        C::ZabAckOrdered { from, .. } => Some(*from),
        C::ZabCommit { from, .. } => Some(*from),
        C::ZabCommitOrdered { from, .. } => Some(*from),
        C::ZabSyncState { from, .. } => Some(*from),
        C::ZabDiscover { from, .. } => Some(*from),
        C::ZabSync { from, .. } => Some(*from),
        C::ZabRead { from, .. } => Some(*from),
        C::ZabReadAck { from, .. } => Some(*from),
        C::MultiPaxosAccept { from, .. } => Some(*from),
        C::MultiPaxosPrepare { from, .. } => Some(*from),
        C::MultiPaxosPromise { from, .. } => Some(*from),
        C::MultiPaxosAccepted { from, .. } => Some(*from),
        C::MultiPaxosCommit { from, .. } => Some(*from),
        C::MultiPaxosAcceptOrdered { from, .. } => Some(*from),
        C::MultiPaxosAcceptedOrdered { from, .. } => Some(*from),
        C::MultiPaxosCommitOrdered { from, .. } => Some(*from),
        C::MultiPaxosCommitAckOrdered { from, .. } => Some(*from),
        C::MultiPaxosRecoveryRequest { from } => Some(*from),
        C::MultiPaxosRecoveryState { from, .. } => Some(*from),
        C::ZabRecoveryComplete { from, .. } => Some(*from),
        C::ZabResolve { from, .. } => Some(*from),
        C::ZabCommitAckOrdered { from, .. } => Some(*from),
        C::ZabStateTransfer { from, .. } => Some(*from),
        C::HermesStateTransferRequest { from } => Some(*from),
        C::HermesStateTransfer { from, .. } => Some(*from),
        C::OverlayUpdate(_) => None,
        C::Configuration(_) => None,
        C::RetainCommitted { operation, .. } => Some(operation.identity.recovery.origin),
        C::Retained { acknowledgment } => Some(acknowledgment.replica),
    }
}

fn is_retryable_transition(error: &ChaaparError) -> bool {
    match error {
        ChaaparError::PersistenceOutcome {
            outcome: chaapar_core::PersistenceOutcome::NotWritten,
            ..
        } => true,
        ChaaparError::ConsensusFailure(message) => {
            let message = message.to_ascii_lowercase();
            message.contains("configuration epoch transition")
                || message.contains("service token")
                || message.contains("lease")
                || message.contains("replica unavailable")
                || message.contains("recovery")
        }
        _ => false,
    }
}

fn recovery_message_matches_token(message: &RecoveryMessage, token: RecoveryToken) -> bool {
    if matches!(
        message,
        RecoveryMessage::Protocol {
            recovery_only: false,
            ..
        }
    ) {
        return false;
    }
    let (session_id, epoch) = match message {
        RecoveryMessage::Manifest(manifest) => {
            (manifest.session.session_id, manifest.session.target_epoch)
        }
        RecoveryMessage::RequestChunk {
            session_id,
            target_epoch,
            ..
        }
        | RecoveryMessage::Protocol {
            session_id,
            target_epoch,
            ..
        }
        | RecoveryMessage::Acknowledged {
            session_id,
            target_epoch,
            ..
        } => (*session_id, *target_epoch),
        RecoveryMessage::Chunk(chunk) => (chunk.session_id, chunk.target_epoch),
    };
    session_id == token.session_id && epoch == token.epoch
}

pub fn validate_authenticated_source<const K: usize, const V: usize>(
    fault_manager: Option<&FaultManager>,
    source: NodeId,
    message: &ConsensusMessage<K, V>,
) -> Result<(), ChaaparError> {
    if let Some(origin) = consensus_origin(message) {
        if origin != source {
            return Err(ChaaparError::SenderRejected(format!(
                "transport source {source} disagrees with message origin {origin}"
            )));
        }
        if let Some(manager) = fault_manager {
            let members = manager.members();
            if !members.is_empty() && !members.contains(&source) {
                return Err(ChaaparError::SenderRejected(format!(
                    "sender {source} is not an active member"
                )));
            }
            if manager.lease_expired(source) {
                return Err(ChaaparError::SenderRejected(format!(
                    "sender {source} lease is expired"
                )));
            }
        }
    }
    Ok(())
}

pub fn versioned_consensus<const K: usize, const V: usize>(
    epoch: chaapar_core::ConfigurationEpoch,
    message: ConsensusMessage<K, V>,
) -> Message<K, V> {
    Message::VersionedConsensus(ConsensusEnvelope { epoch, message })
}

pub fn versioned_recovery<const K: usize, const V: usize>(
    epoch: chaapar_core::ConfigurationEpoch,
    token: RecoveryToken,
    target: NodeId,
    grant: RecoverySourceGrant,
    message: ConsensusMessage<K, V>,
) -> Message<K, V> {
    Message::VersionedRecovery(RecoveryEnvelope {
        target,
        epoch,
        token,
        grant,
        message: RecoveryMessage::Protocol {
            session_id: token.session_id,
            target_epoch: token.epoch,
            recovery_only: true,
            payload: bincode::serialize(&message).expect("consensus recovery message serializes"),
        },
    })
}

pub(crate) fn persist_serialized<T: Serialize>(
    path: Option<&Path>,
    state: &T,
) -> Result<(), (PersistenceOutcome, String)> {
    let Some(path) = path else {
        return Ok(());
    };
    let bytes = bincode::serialize(state)
        .map_err(|error| (PersistenceOutcome::NotWritten, error.to_string()))?;
    let temporary = path.with_extension("tmp");
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)
        .map_err(|error| (PersistenceOutcome::NotWritten, error.to_string()))?;
    file.write_all(&bytes)
        .map_err(|error| (PersistenceOutcome::NotWritten, error.to_string()))?;
    file.sync_data()
        .map_err(|error| (PersistenceOutcome::NotWritten, error.to_string()))?;
    std::fs::rename(&temporary, path)
        .map_err(|error| (PersistenceOutcome::Indeterminate, error.to_string()))?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| (PersistenceOutcome::Indeterminate, error.to_string()))?;
    Ok(())
}

pub(crate) fn load_serialized<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, String> {
    match std::fs::read(path) {
        Ok(bytes) => bincode::deserialize(&bytes)
            .map(Some)
            .map_err(|error| error.to_string()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

fn consensus_kind<const K: usize, const V: usize>(c: &ConsensusMessage<K, V>) -> &'static str {
    use chaapar_core::replication::ConsensusMessage as C;
    match c {
        C::Heartbeat { .. } => "heartbeat",
        C::RequestVote { .. } => "request_vote",
        C::RequestVoteResponse { .. } => "request_vote_response",
        C::AppendEntries { .. } => "append_entries",
        C::AppendEntriesResponse { .. } => "append_entries_response",
        C::HermesInvalidate { .. } => "hermes_invalidate",
        C::HermesInvalidateAck { .. } => "hermes_invalidate_ack",
        C::HermesFinalize { .. } => "hermes_finalize",
        C::CraqWrite { .. } => "craq_write",
        C::CraqCommit { .. } => "craq_commit",
        C::CraqRead { .. } => "craq_read",
        C::CraqReadResp { .. } => "craq_read_response",
        C::ZabPropose { .. } => "zab_propose",
        C::ZabAck { .. } => "zab_ack",
        C::ZabCommit { .. } => "zab_commit",
        C::MultiPaxosAccept { .. } => "multipaxos_accept",
        C::MultiPaxosAccepted { .. } => "multipaxos_accepted",
        C::MultiPaxosCommit { .. } => "multipaxos_commit",
        C::OverlayUpdate(_) => "overlay_update",
        C::Configuration(_) => "configuration",
        C::RetainCommitted { .. } => "retain_committed",
        C::Retained { .. } => "retained",
        _ => "other",
    }
}

/* replication.rs ends here */
