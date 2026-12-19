use crate::cache::{CacheLookup, VersionedCacheHandle};
use crate::committed_log::CommittedLog;
use crate::configuration::ConfigurationCoordinator;
use crate::consensus::engine::ReplicationEngine;
use crate::fault_manager::FaultManager;
use crate::log_manager::LogManager;
use crate::pending::{PendingToken, PendingWrites};
use chaapar_core::replication::{
    ConsensusMessage, ProtocolAdapter, ProtocolError, ReplicationContext,
};
use chaapar_core::{
    ClientRequestId, CommitCertificate, CommittedOperation, ConfigurationEpoch, FaultError, Key,
    LocalFault, MaterializationProgress, PersistenceOutcome, RetentionAck, Transport, Value,
    VersionedValue,
};
use parking_lot::{Mutex, RwLock};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

#[derive(Debug, thiserror::Error)]
pub enum ControllerError {
    #[error("write already pending for key")]
    Pending,
    #[error("stale configuration epoch")]
    StaleEpoch,
    #[error("configuration activation is not validated: {0}")]
    Configuration(String),
    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("committed operation and certificate do not match")]
    CertificateMismatch,
    #[error("retention error: {0}")]
    Retention(String),
    #[error("cache error: {0}")]
    Cache(String),
    #[error("read blocked by pending write")]
    ReadPending,
    #[error("fenced read missed")]
    FencedReadMiss,
    #[error("fault manager rejected service: {0}")]
    Fault(#[from] FaultError),
}

fn certificate_is_exact<const K: usize, const V: usize>(
    operation: &CommittedOperation<K, V>,
    certificate: &CommitCertificate,
) -> bool {
    certificate.identity == operation.identity
        && certificate.digest == operation.digest()
        && !certificate.required_replicas.is_empty()
        && certificate.required_replicas.iter().all(|replica| {
            certificate
                .acknowledgments
                .get(replica)
                .is_some_and(|acknowledgment| certificate.accepts(acknowledgment))
        })
}

struct EpochTransitionGuard {
    manager: Arc<FaultManager>,
}

impl Drop for EpochTransitionGuard {
    fn drop(&mut self) {
        self.manager.abort_epoch_transition();
    }
}

pub struct ConsistencyController<P, const K: usize, const V: usize, const L: usize, const B: usize>
where
    P: ProtocolAdapter<K, V>,
{
    pub proto: Arc<P>,
    pub cache: VersionedCacheHandle<K, V>,
    pub log: Option<Arc<LogManager<K, V>>>,
    pub node_id: AtomicU64,
    pub overlay: Arc<chaapar_core::net::DigraphOverlay>,
    pub lifecycle: Arc<Mutex<Vec<String>>>,
    pending: PendingWrites<Key<K>>,
    retained: Mutex<CommittedLog<K, V>>,
    next_request: AtomicU64,
    transport: RwLock<Option<Arc<dyn Transport<K, V> + Send + Sync>>>,
    ownership: Mutex<()>,
    fault_manager: Arc<FaultManager>,
    shard_count: AtomicUsize,
    activation: Mutex<
        Option<(
            Arc<Mutex<ConfigurationCoordinator>>,
            chaapar_core::configuration::Configuration,
        )>,
    >,
}

impl<P, const K: usize, const V: usize, const L: usize, const B: usize>
    ConsistencyController<P, K, V, L, B>
where
    P: ProtocolAdapter<K, V> + Send + Sync + 'static,
{
    pub fn new(
        proto: Arc<P>,
        cache: VersionedCacheHandle<K, V>,
        log: Option<Arc<LogManager<K, V>>>,
    ) -> Self {
        Self::new_with_fault_manager(
            proto,
            cache,
            log,
            Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO)),
        )
    }

    pub fn new_with_fault_manager(
        proto: Arc<P>,
        cache: VersionedCacheHandle<K, V>,
        log: Option<Arc<LogManager<K, V>>>,
        fault_manager: Arc<FaultManager>,
    ) -> Self {
        Self::new_with_options(proto, cache, log, fault_manager)
    }

    fn new_with_options(
        proto: Arc<P>,
        cache: VersionedCacheHandle<K, V>,
        log: Option<Arc<LogManager<K, V>>>,
        fault_manager: Arc<FaultManager>,
    ) -> Self {
        let shard_count = log.as_ref().map(|log| log.shard_count()).unwrap_or(1);
        if let Some(log) = &log {
            log.set_fault_manager(fault_manager.clone());
        }
        Self {
            proto,
            cache,
            log,
            node_id: AtomicU64::new(0),
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                std::time::Duration::from_secs(1),
            )),
            lifecycle: Arc::new(Mutex::new(Vec::new())),
            pending: PendingWrites::default(),
            retained: Mutex::new(CommittedLog::new(L.max(1))),
            next_request: AtomicU64::new(1),
            transport: RwLock::new(None),
            ownership: Mutex::new(()),
            fault_manager,
            shard_count: AtomicUsize::new(shard_count),
            activation: Mutex::new(None),
        }
    }

    pub fn configure_epoch_activation(
        &self,
        coordinator: Arc<Mutex<ConfigurationCoordinator>>,
        configuration: chaapar_core::configuration::Configuration,
    ) {
        *self.activation.lock() = Some((coordinator, configuration));
        self.fault_manager.require_adapter_validation(true);
    }

    pub fn fault_manager(&self) -> Arc<FaultManager> {
        self.fault_manager.clone()
    }

    pub fn active_epoch(&self) -> ConfigurationEpoch {
        self.fault_manager.active_epoch()
    }

    pub fn set_active_replicas(&self, replicas: impl IntoIterator<Item = u64>) {
        let replicas: Vec<_> = replicas.into_iter().collect();
        if let Some(log) = &self.log {
            log.set_active_replicas(replicas.iter().copied());
        } else {
            self.retained.lock().set_active_replicas(replicas);
        }
    }

    pub fn mark_replica_materialized(&self, replica: u64, progress: MaterializationProgress) {
        if let Some(log) = &self.log {
            log.mark_replica_materialized(replica, progress);
        } else {
            self.retained
                .lock()
                .mark_replica_materialized(replica, progress);
        }
    }

    fn validate_state_transfer_targets(
        &self,
        configuration: &chaapar_core::configuration::Configuration,
    ) -> Result<(), ControllerError> {
        let Some(previous) = self.fault_manager.configuration() else {
            return Ok(());
        };
        for member in configuration
            .members
            .iter()
            .copied()
            .filter(|member| !previous.members.contains(member))
        {
            let Some(targets) = configuration.recovery_targets_for(member) else {
                return Err(ControllerError::Configuration(format!(
                    "joining replica {member} has no recovery target"
                )));
            };
            if targets.iter().any(|target| target.contiguous_index > 0) {
                let materialized = if let Some(log) = &self.log {
                    log.replica_materialized_covers(member, targets)
                } else {
                    self.retained
                        .lock()
                        .replica_materialized_covers(member, targets)
                };
                if !materialized {
                    return Err(ControllerError::Configuration(format!(
                        "joining replica {member} has not materialized its recovery target"
                    )));
                }
            }
        }
        Ok(())
    }

    pub async fn activate_epoch(&self, epoch: ConfigurationEpoch) -> Result<(), ControllerError> {
        let old = self.fault_manager.active_epoch();
        if epoch < old {
            return Err(ControllerError::StaleEpoch);
        }
        if old != epoch {
            let Some((coordinator, configuration)) = self.activation.lock().clone() else {
                return Err(ControllerError::Configuration(
                    "persisted coordinator required".into(),
                ));
            };
            self.validate_state_transfer_targets(&configuration)?;
            if configuration.epoch != epoch || !coordinator.lock().is_restored() {
                return Err(ControllerError::Configuration(
                    "restored target configuration required".into(),
                ));
            }
            coordinator
                .lock()
                .validate_activation(&configuration)
                .map_err(|error| ControllerError::Configuration(error.to_string()))?;
            let expected_generation = self.fault_manager.validate_epoch_transition(old, epoch)?;
            self.fault_manager
                .validate_configuration_change(self.proto.as_ref(), old, &configuration)
                .await?;
            self.fault_manager.begin_epoch_transition_with_coordinator(
                old,
                epoch,
                expected_generation,
                coordinator.clone(),
            )?;
            let _transition_guard = EpochTransitionGuard {
                manager: self.fault_manager.clone(),
            };
            self.fault_manager
                .prepare_successor_configuration(old, expected_generation, &configuration)
                .inspect_err(|_| self.fault_manager.abort_epoch_transition())?;
            self.fault_manager
                .commit_successor_configuration(old, expected_generation, configuration.clone())
                .await
                .inspect_err(|_| self.fault_manager.abort_epoch_transition())?;
            if let Err(error) = self
                .proto
                .on_configuration_change(old, &configuration)
                .await
            {
                let adapter_rollback = self.proto.rollback_epoch_change(old, epoch).await;
                let manager_rollback = self.fault_manager.rollback_epoch_transition();
                let indeterminate = matches!(
                    &error,
                    ProtocolError::PersistenceOutcome {
                        outcome: PersistenceOutcome::Indeterminate,
                        ..
                    }
                );
                if indeterminate || adapter_rollback.is_err() || manager_rollback.is_err() {
                    let fault = self
                        .fault_manager
                        .report_local_fault(LocalFault::Persistence(
                            PersistenceOutcome::Indeterminate,
                        ));
                    return Err(ControllerError::Fault(fault));
                }
                return Err(ControllerError::Protocol(error));
            }
            self.fault_manager
                .finish_epoch_transition(old, epoch)
                .map_err(ControllerError::Fault)?;
            self.set_active_replicas(configuration.members);
        }
        if !self.fault_manager.is_serving() {
            return Err(ControllerError::Fault(FaultError::RecoveryPending(
                "RecoveryController validation required before serving".into(),
            )));
        }
        Ok(())
    }

    pub fn set_node_id(&self, node_id: u64) {
        self.node_id.store(node_id, Ordering::Relaxed);
        self.fault_manager.set_node_id(node_id);
        if let Some(log) = &self.log {
            log.set_local_replica(node_id);
        } else {
            self.retained.lock().set_local_replica(node_id);
        }
    }

    pub fn set_shard_count(&self, shard_count: usize) {
        self.shard_count
            .store(shard_count.max(1), Ordering::Relaxed);
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    pub fn expire_pending(&self, now: std::time::Instant, timeout: std::time::Duration) -> usize {
        let _ownership = self.ownership.lock();
        let expired = self.pending.expire_entries(now, timeout);
        for (key, pending) in &expired {
            self.cache
                .abort_write_owned(key, pending.epoch, pending.request);
        }
        expired.len()
    }

    pub fn begin_pending(
        &self,
        key: Key<K>,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) -> Result<(), ControllerError> {
        let service_token = self.fault_manager.acquire_service_token(epoch)?;
        self.fault_manager.revalidate(service_token)?;
        self.begin_pending_owned(key, epoch, request).map(|_| ())
    }

    fn begin_pending_owned(
        &self,
        key: Key<K>,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) -> Result<PendingToken, ControllerError> {
        let _ownership = self.ownership.lock();
        let Some(token) = self.pending.begin_with_request_token(key, epoch, request) else {
            return Err(ControllerError::Pending);
        };
        if let Err(error) = self.cache.begin_write_owned(key, epoch, request) {
            self.pending.abort_request(&key, epoch, request);
            return Err(ControllerError::Cache(error.to_string()));
        }
        Ok(token)
    }

    pub async fn handle_put_versioned(
        &self,
        request: ClientRequestId,
        key: Key<K>,
        value: Value<V>,
    ) -> Result<VersionedValue<V>, ControllerError> {
        let epoch = self.fault_manager.active_epoch();
        let service_token = self.fault_manager.acquire_service_token(epoch)?;
        self.fault_manager.revalidate(service_token)?;
        let token = self.begin_pending_owned(key, epoch, request)?;
        self.lifecycle.lock().push("pending-begin".into());
        let result = async {
            let ctx = self.context().ok_or_else(|| {
                ControllerError::Protocol(ProtocolError::Message("missing transport".into()))
            })?;
            let committed = self
                .proto
                .commit_write(&ctx, request, key, value)
                .await
                .map_err(|error| {
                    if matches!(
                        &error,
                        ProtocolError::PersistenceOutcome {
                            outcome: PersistenceOutcome::Indeterminate,
                            ..
                        }
                    ) {
                        self.fault_manager
                            .report_local_fault(LocalFault::Persistence(
                                PersistenceOutcome::Indeterminate,
                            ));
                        return ControllerError::Protocol(error);
                    }
                    if let Err(fault) = self.fault_manager.revalidate(service_token) {
                        return ControllerError::Fault(fault);
                    }
                    ControllerError::Protocol(error)
                })?;
            self.fault_manager.revalidate(service_token)?;
            let current_epoch = self.fault_manager.active_epoch();
            if !token.is_active()
                || !self.pending.owns(&key, epoch, request)
                || committed.operation.identity.epoch != current_epoch
            {
                return Err(ControllerError::StaleEpoch);
            }
            if committed.certificate.identity != committed.operation.identity
                || committed.certificate.digest != committed.operation.digest()
                || !certificate_is_exact(&committed.operation, &committed.certificate)
            {
                return Err(ControllerError::CertificateMismatch);
            }
            if committed
                .certificate
                .required_replicas
                .iter()
                .any(|replica| *replica != self.node_id.load(Ordering::Relaxed))
                && !self.proto.supports_remote_retention()
            {
                return Err(ControllerError::Retention(
                    "adapter cannot validate remote retention acknowledgements".into(),
                ));
            }
            {
                let Some(_permit) = token.side_effect() else {
                    return Err(ControllerError::StaleEpoch);
                };
                self.lifecycle.lock().push("protocol-commit".into());
            }
            self.fault_manager.revalidate(service_token)?;
            self.retain_required_owned(
                request,
                epoch,
                &committed.operation,
                &committed.certificate,
                service_token,
            )
            .await?;
            let versioned =
                VersionedValue::new(committed.operation.commit_id(), committed.operation.value);
            {
                self.fault_manager.revalidate(service_token)?;
                let Some(_permit) = token.side_effect() else {
                    return Err(ControllerError::StaleEpoch);
                };
                self.cache
                    .commit_write_owned(key, versioned, request)
                    .map_err(|error| {
                        self.fault_manager
                            .report_local_fault(LocalFault::Apply(error.to_string()));
                        ControllerError::Cache(error.to_string())
                    })?;
                self.lifecycle.lock().push("cache-publish".into());
            }
            {
                self.fault_manager.revalidate(service_token)?;
                let Some(_permit) = token.side_effect() else {
                    return Err(ControllerError::StaleEpoch);
                };
                self.lifecycle.lock().push("client-success".into());
                if self.log.is_some() {
                    self.lifecycle.lock().push("host-wakeup".into());
                }
            }
            Ok(versioned)
        }
        .await;
        let _ownership = self.ownership.lock();
        self.pending.abort_request(&key, epoch, request);
        self.cache.abort_write_owned(&key, epoch, request);
        result
    }

    pub async fn retain_required(
        &self,
        operation: &CommittedOperation<K, V>,
        certificate: &CommitCertificate,
    ) -> Result<(), ControllerError> {
        let service_token = self
            .fault_manager
            .acquire_service_token(operation.identity.epoch)?;
        self.retain_required_owned(
            operation.identity.request,
            operation.identity.epoch,
            operation,
            certificate,
            service_token,
        )
        .await
    }

    async fn retain_required_owned(
        &self,
        request: ClientRequestId,
        epoch: ConfigurationEpoch,
        operation: &CommittedOperation<K, V>,
        certificate: &CommitCertificate,
        service_token: chaapar_core::ServiceToken,
    ) -> Result<(), ControllerError> {
        if certificate.identity != operation.identity
            || certificate.digest != operation.digest()
            || !certificate_is_exact(operation, certificate)
            || !certificate
                .required_replicas
                .contains(&self.node_id.load(Ordering::Relaxed))
            || operation.identity.request != request
            || operation.identity.epoch != epoch
            || !self.pending.owns(&operation.key, epoch, request)
        {
            return Err(ControllerError::CertificateMismatch);
        }
        let active_members = self.fault_manager.members();
        if !active_members.is_empty()
            && certificate
                .required_replicas
                .iter()
                .any(|replica| !active_members.contains(replica))
        {
            return Err(ControllerError::Retention(
                "commit certificate contains a non-member replica".into(),
            ));
        }
        if certificate
            .required_replicas
            .iter()
            .any(|replica| *replica != self.node_id.load(Ordering::Relaxed))
            && !self.proto.supports_remote_retention()
        {
            return Err(ControllerError::Retention(
                "adapter cannot validate remote retention acknowledgements".into(),
            ));
        }
        let token = self
            .pending_token(&operation.key, epoch, request)
            .ok_or(ControllerError::StaleEpoch)?;
        self.fault_manager.revalidate(service_token)?;
        {
            let Some(_permit) = token.side_effect() else {
                return Err(ControllerError::StaleEpoch);
            };
            if let Some(log) = &self.log {
                log.retain_committed(operation.clone())
                    .await
                    .map_err(|error| ControllerError::Retention(error.to_string()))?;
            } else {
                self.retained
                    .lock()
                    .retain(
                        operation.clone(),
                        operation.digest(),
                        self.node_id.load(Ordering::Relaxed),
                    )
                    .map_err(|error| ControllerError::Retention(error.to_string()))?;
            }
            self.lifecycle.lock().push("local-retain".into());
        }
        Ok(())
    }

    pub async fn handle_retention_message(
        &self,
        message: ConsensusMessage<K, V>,
    ) -> Result<Option<ConsensusMessage<K, V>>, ControllerError> {
        let ConsensusMessage::RetainCommitted { operation, digest } = message else {
            return Ok(None);
        };
        let token = self
            .fault_manager
            .acquire_service_token(operation.identity.epoch)?;
        self.fault_manager.revalidate(token)?;
        if operation.digest() != digest {
            return Err(ControllerError::Retention(
                "retention digest does not match the committed operation".into(),
            ));
        }
        if let Some(log) = &self.log {
            log.retain_committed(operation.clone())
                .await
                .map_err(|error| ControllerError::Retention(error.to_string()))?;
        } else {
            self.retained
                .lock()
                .retain(
                    operation.clone(),
                    digest,
                    self.node_id.load(Ordering::Relaxed),
                )
                .map_err(|error| ControllerError::Retention(error.to_string()))?;
        }
        self.fault_manager.revalidate(token)?;
        Ok(Some(ConsensusMessage::Retained {
            acknowledgment: RetentionAck {
                identity: operation.identity,
                digest,
                replica: self.node_id.load(Ordering::Relaxed),
            },
        }))
    }

    fn pending_token(
        &self,
        key: &Key<K>,
        epoch: ConfigurationEpoch,
        request: ClientRequestId,
    ) -> Option<PendingToken> {
        self.pending.token(key, epoch, request)
    }

    pub async fn handle_put(
        &self,
        key: Key<K>,
        value: Value<V>,
        transport: &Arc<dyn Transport<K, V> + Send + Sync>,
        _peers: &[u64],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let service_token = self
            .fault_manager
            .acquire_service_token(self.fault_manager.active_epoch())
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
        *self.transport.write() = Some(transport.clone());
        let request = ClientRequestId {
            client: self.node_id.load(Ordering::Relaxed),
            sequence: self.next_request.fetch_add(1, Ordering::Relaxed),
        };
        self.handle_put_versioned(request, key, value)
            .await
            .map(|_| ())
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
    }

    pub async fn handle_get(
        &self,
        key: Key<K>,
        transport: &Arc<dyn Transport<K, V> + Send + Sync>,
        _peers: &[u64],
    ) -> Result<Option<Value<V>>, Box<dyn std::error::Error + Send + Sync>> {
        let service_token = self
            .fault_manager
            .acquire_service_token(self.fault_manager.active_epoch())
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
        *self.transport.write() = Some(transport.clone());
        let ctx = self.context().ok_or("missing transport")?;
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
        let fence = self.proto.read_fence(&ctx, key).await?;
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
        if fence.minimum.epoch != self.fault_manager.active_epoch() {
            return Err(Box::new(ControllerError::StaleEpoch));
        }
        match self.cache.get_at_least(&key, fence) {
            CacheLookup::Hit(value) => {
                self.fault_manager
                    .revalidate(service_token)
                    .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
                return Ok(Some(value.value));
            }
            CacheLookup::Pending => return Err(Box::new(ControllerError::ReadPending)),
            CacheLookup::Miss => {}
        }
        let value = self
            .log
            .as_ref()
            .and_then(|log| log.get_at_least(&key, fence))
            .or_else(|| self.retained.lock().get_at_least(&key, fence))
            .map(|value| value.value)
            .ok_or_else(|| {
                Box::new(ControllerError::FencedReadMiss)
                    as Box<dyn std::error::Error + Send + Sync>
            })
            .map(Some)?;
        self.fault_manager
            .revalidate(service_token)
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
        Ok(value)
    }

    fn context(&self) -> Option<ReplicationContext<K, V>> {
        Some(ReplicationContext {
            node_id: self.node_id.load(Ordering::Relaxed),
            epoch: self.fault_manager.active_epoch(),
            shard_count: self.shard_count.load(Ordering::Relaxed),
            transport: self.transport.read().clone()?,
            overlay: self.overlay.clone(),
        })
    }
}

pub struct ConsistencyControllerDyn<const K: usize, const V: usize, const L: usize, const B: usize>
{
    pub proto: Option<Arc<dyn ReplicationEngine<K, V, L, B> + Send + Sync>>,
    pub background_proto: Option<Arc<dyn ReplicationEngine<K, V, L, B> + Send + Sync>>,
    pub log: Option<Arc<LogManager<K, V>>>,
    pub node_id: u64,
    pub overlay: Arc<chaapar_core::net::DigraphOverlay>,
    pub lifecycle: Arc<Mutex<Vec<String>>>,
    inner: Arc<dyn ControllerApi<K, V> + Send + Sync>,
}

#[async_trait::async_trait]
trait ControllerApi<const K: usize, const V: usize>: Send + Sync {
    fn configure_epoch_activation(
        &self,
        coordinator: Arc<Mutex<ConfigurationCoordinator>>,
        configuration: chaapar_core::configuration::Configuration,
    );
    fn set_node_id(&self, node_id: u64);
    fn set_shard_count(&self, shard_count: usize);
    fn set_active_replicas(&self, replicas: Vec<u64>);
    fn mark_replica_materialized(&self, replica: u64, progress: MaterializationProgress);
    fn active_epoch(&self) -> ConfigurationEpoch;
    fn fault_manager(&self) -> Arc<FaultManager>;
    fn recovery_adapter(&self) -> Arc<dyn ProtocolAdapter<K, V> + Send + Sync>;
    async fn activate_epoch(&self, epoch: ConfigurationEpoch) -> Result<(), ControllerError>;
    async fn handle_put(
        &self,
        key: Key<K>,
        value: Value<V>,
        transport: &Arc<dyn Transport<K, V> + Send + Sync>,
        peers: &[u64],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
    async fn handle_get(
        &self,
        key: Key<K>,
        transport: &Arc<dyn Transport<K, V> + Send + Sync>,
        peers: &[u64],
    ) -> Result<Option<Value<V>>, Box<dyn std::error::Error + Send + Sync>>;
}

#[async_trait::async_trait]
impl<P, const K: usize, const V: usize, const L: usize, const B: usize> ControllerApi<K, V>
    for ConsistencyController<P, K, V, L, B>
where
    P: ProtocolAdapter<K, V> + Send + Sync + 'static,
{
    fn configure_epoch_activation(
        &self,
        coordinator: Arc<Mutex<ConfigurationCoordinator>>,
        configuration: chaapar_core::configuration::Configuration,
    ) {
        ConsistencyController::configure_epoch_activation(self, coordinator, configuration);
    }

    fn set_node_id(&self, node_id: u64) {
        ConsistencyController::set_node_id(self, node_id);
    }

    fn set_shard_count(&self, shard_count: usize) {
        ConsistencyController::set_shard_count(self, shard_count);
    }

    fn set_active_replicas(&self, replicas: Vec<u64>) {
        ConsistencyController::set_active_replicas(self, replicas);
    }

    fn mark_replica_materialized(&self, replica: u64, progress: MaterializationProgress) {
        ConsistencyController::mark_replica_materialized(self, replica, progress);
    }

    fn active_epoch(&self) -> ConfigurationEpoch {
        ConsistencyController::active_epoch(self)
    }

    fn fault_manager(&self) -> Arc<FaultManager> {
        ConsistencyController::fault_manager(self)
    }

    fn recovery_adapter(&self) -> Arc<dyn ProtocolAdapter<K, V> + Send + Sync> {
        self.proto.clone()
    }

    async fn activate_epoch(&self, epoch: ConfigurationEpoch) -> Result<(), ControllerError> {
        ConsistencyController::activate_epoch(self, epoch).await
    }

    async fn handle_put(
        &self,
        key: Key<K>,
        value: Value<V>,
        transport: &Arc<dyn Transport<K, V> + Send + Sync>,
        peers: &[u64],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        ConsistencyController::handle_put(self, key, value, transport, peers).await
    }

    async fn handle_get(
        &self,
        key: Key<K>,
        transport: &Arc<dyn Transport<K, V> + Send + Sync>,
        peers: &[u64],
    ) -> Result<Option<Value<V>>, Box<dyn std::error::Error + Send + Sync>> {
        ConsistencyController::handle_get(self, key, transport, peers).await
    }
}

impl<const K: usize, const V: usize, const L: usize, const B: usize>
    ConsistencyControllerDyn<K, V, L, B>
{
    pub fn from_adapter<P>(
        proto: Arc<P>,
        cache: VersionedCacheHandle<K, V>,
        log: Option<Arc<LogManager<K, V>>>,
    ) -> Self
    where
        P: ProtocolAdapter<K, V> + Send + Sync + 'static,
    {
        let inner = Arc::new(ConsistencyController::<P, K, V, L, B>::new(
            proto,
            cache,
            log.clone(),
        ));
        let overlay = inner.overlay.clone();
        Self {
            proto: None,
            background_proto: None,
            log: log.clone(),
            node_id: 0,
            overlay,
            lifecycle: inner.lifecycle.clone(),
            inner,
        }
    }

    pub fn new_versioned(
        engine: Arc<dyn ReplicationEngine<K, V, L, B> + Send + Sync>,
        adapter: Arc<dyn ProtocolAdapter<K, V> + Send + Sync>,
        cache: VersionedCacheHandle<K, V>,
        log: Option<Arc<LogManager<K, V>>>,
    ) -> Self {
        let fault_manager = engine
            .fault_manager()
            .expect("versioned replication engine must provide its FaultManager");
        let adapter = Arc::new(adapter);
        let inner = Arc::new(
            ConsistencyController::<_, K, V, L, B>::new_with_fault_manager(
                adapter,
                cache,
                log.clone(),
                fault_manager,
            ),
        );
        let overlay = inner.overlay.clone();
        let controller = Self {
            proto: None,
            background_proto: None,
            log: log.clone(),
            node_id: 0,
            overlay,
            lifecycle: inner.lifecycle.clone(),
            inner,
        };
        Self {
            background_proto: Some(engine),
            ..controller
        }
    }

    pub fn uses_versioned_cache(&self) -> bool {
        self.proto.is_none()
    }

    pub fn active_epoch(&self) -> ConfigurationEpoch {
        self.inner.active_epoch()
    }

    pub fn fault_manager(&self) -> Arc<FaultManager> {
        self.inner.fault_manager()
    }

    pub fn recovery_adapter(&self) -> Arc<dyn ProtocolAdapter<K, V> + Send + Sync> {
        self.inner.recovery_adapter()
    }

    pub async fn activate_epoch(&self, epoch: ConfigurationEpoch) -> Result<(), ControllerError> {
        self.inner.activate_epoch(epoch).await
    }

    pub fn configure_epoch_activation(
        &self,
        coordinator: Arc<Mutex<ConfigurationCoordinator>>,
        configuration: chaapar_core::configuration::Configuration,
    ) {
        self.inner
            .configure_epoch_activation(coordinator, configuration);
    }

    pub fn set_active_replicas(&self, replicas: impl IntoIterator<Item = u64>) {
        self.inner
            .set_active_replicas(replicas.into_iter().collect());
    }

    pub fn set_node_id(&mut self, node_id: u64) {
        self.node_id = node_id;
        self.inner.set_node_id(node_id);
    }

    pub fn set_shard_count(&self, shard_count: usize) {
        self.inner.set_shard_count(shard_count);
    }

    pub fn mark_replica_materialized(&self, replica: u64, progress: MaterializationProgress) {
        self.inner.mark_replica_materialized(replica, progress);
    }

    pub async fn handle_put(
        &self,
        key: Key<K>,
        value: Value<V>,
        transport: &Arc<dyn Transport<K, V> + Send + Sync>,
        peers: &[u64],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.inner.set_node_id(self.node_id);
        self.inner.handle_put(key, value, transport, peers).await
    }

    pub async fn handle_get(
        &self,
        key: Key<K>,
        transport: &Arc<dyn Transport<K, V> + Send + Sync>,
        peers: &[u64],
    ) -> Result<Option<Value<V>>, Box<dyn std::error::Error + Send + Sync>> {
        self.inner.set_node_id(self.node_id);
        self.inner.handle_get(key, transport, peers).await
    }
}

#[cfg(test)]
mod tests {
    use super::ProtocolAdapter;
    use async_trait::async_trait;
    use chaapar_core::replication::{CommittedWrite, ProtocolError, ReplicationContext};
    use chaapar_core::transport::{Transport, TransportError};
    use chaapar_core::{
        ClientRequestId, ConfigurationEpoch, Key, Message, ReadFence, RecoverySession,
        RecoveryToken, Value,
    };
    use std::collections::BTreeSet;
    use std::sync::Arc;

    struct NoopTransport;

    #[async_trait]
    impl Transport<1, 1> for NoopTransport {
        async fn send(&self, _target: u64, _message: Message<1, 1>) -> Result<(), TransportError> {
            Ok(())
        }

        async fn recv(&self) -> Result<Message<1, 1>, TransportError> {
            Err(TransportError::Network("unused".into()))
        }
    }

    struct ContextAdapter;

    #[async_trait]
    impl ProtocolAdapter<1, 1> for ContextAdapter {
        async fn commit_write(
            &self,
            _ctx: &ReplicationContext<1, 1>,
            _request: ClientRequestId,
            _key: Key<1>,
            _value: Value<1>,
        ) -> Result<CommittedWrite<1, 1>, ProtocolError> {
            Err(ProtocolError::Message("unused".into()))
        }

        async fn read_fence(
            &self,
            _ctx: &ReplicationContext<1, 1>,
            _key: Key<1>,
        ) -> Result<ReadFence, ProtocolError> {
            Err(ProtocolError::Message("unused".into()))
        }

        async fn on_epoch_change(
            &self,
            _old: ConfigurationEpoch,
            _new: ConfigurationEpoch,
        ) -> Result<(), ProtocolError> {
            Ok(())
        }

        async fn rollback_epoch_change(
            &self,
            _old: ConfigurationEpoch,
            _new: ConfigurationEpoch,
        ) -> Result<(), ProtocolError> {
            Ok(())
        }

        async fn repair_state(
            &self,
            _token: RecoveryToken,
            _session: &RecoverySession,
            _active_members: &BTreeSet<u64>,
        ) -> Result<(), ProtocolError> {
            Err(ProtocolError::Message("context was dropped".into()))
        }

        async fn repair_state_with_context(
            &self,
            _token: RecoveryToken,
            _session: &RecoverySession,
            _active_members: &BTreeSet<u64>,
            _context: &ReplicationContext<1, 1>,
        ) -> Result<(), ProtocolError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn arc_adapter_forwards_context_aware_repair() {
        let adapter =
            Arc::new(Arc::new(ContextAdapter) as Arc<dyn ProtocolAdapter<1, 1> + Send + Sync>);
        let context = ReplicationContext {
            node_id: 1,
            epoch: ConfigurationEpoch(1),
            shard_count: 1,
            transport: Arc::new(NoopTransport),
            overlay: Arc::new(chaapar_core::net::DigraphOverlay::with_ttl(
                std::time::Duration::from_secs(1),
            )),
        };
        let session = RecoverySession {
            session_id: chaapar_core::RecoverySessionId(1),
            target_epoch: ConfigurationEpoch(1),
            target_configuration_digest: 1,
            recovering_replica: 1,
            selected_sources: [1].into_iter().collect(),
            per_shard_targets: Vec::new(),
        };

        adapter
            .repair_state_with_context(
                RecoveryToken::new(session.session_id, session.target_epoch, 1),
                &session,
                &BTreeSet::from([1]),
                &context,
            )
            .await
            .unwrap();
    }
}
