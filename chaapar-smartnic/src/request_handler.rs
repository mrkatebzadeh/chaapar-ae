/* request_handler.rs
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

use crate::{
    cache::CacheHandle, configuration::ConfigurationCoordinator,
    consensus::engine::run_replication_loop_with_fault_manager,
    controller::ConsistencyControllerDyn, fault_manager::FaultManager, log_manager::LogManager,
    recovery::RecoveryController,
};
use chaapar_core::configuration::Configuration;
use chaapar_core::logging::logger_for;
use chaapar_core::net::adaptor::{NetAdaptor, NetAdaptorAny, NetConn};
use chaapar_core::types::{ClientRequest, ClientResponse, Message, Op, Status};
use chaapar_core::{
    ConfigurationEpoch, FaultError, Key, LocalFault, NodeId, PersistenceOutcome, ServiceToken,
    Transport, Value,
};
use chaapar_host::datastore::Datastore as HostDatastore;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

#[derive(Default)]
struct Metrics {
    reads: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    fills: AtomicU64,
    puts: AtomicU64,
}

#[derive(Clone)]
struct HandlerContext<const K: usize, const V: usize, const L: usize, const B: usize> {
    cache: CacheHandle<Key<K>, Value<V>>,
    writeback: Option<Arc<LogManager<K, V>>>,
    controller: Option<Arc<ConsistencyControllerDyn<K, V, L, B>>>,
    repl_transport: Option<Arc<dyn Transport<K, V> + Send + Sync>>,
    repl_peers: Option<Arc<Vec<NodeId>>>,
    datastore: Option<Arc<dyn HostDatastore<K, V> + Send + Sync>>,
    metrics: Arc<Metrics>,
    cache_enabled: bool,
    recovery: Option<Arc<RecoveryController<K, V>>>,
    shard_count: usize,
    active_epoch: ConfigurationEpoch,
    fault_manager: Arc<FaultManager>,
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> HandlerContext<K, V, L, B> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        cache: CacheHandle<Key<K>, Value<V>>,
        writeback: Option<Arc<LogManager<K, V>>>,
        controller: Option<Arc<ConsistencyControllerDyn<K, V, L, B>>>,
        repl_transport: Option<Arc<dyn Transport<K, V> + Send + Sync>>,
        repl_peers: Option<Arc<Vec<NodeId>>>,
        datastore: Option<Arc<dyn HostDatastore<K, V> + Send + Sync>>,
        metrics: Arc<Metrics>,
        cache_enabled: bool,
        recovery: Option<Arc<RecoveryController<K, V>>>,
        shard_count: usize,
        active_epoch: ConfigurationEpoch,
        fault_manager: Arc<FaultManager>,
    ) -> Self {
        Self {
            cache,
            writeback,
            controller,
            repl_transport,
            repl_peers,
            datastore,
            metrics,
            cache_enabled,
            recovery,
            shard_count: shard_count.max(1),
            active_epoch,
            fault_manager,
        }
    }

    async fn direct_datastore_get(&self, key: Key<K>) -> ClientResponse<V> {
        let log = logger_for("request_handler");
        if let Some(ds) = &self.datastore {
            match ds.get(&key).await {
                Ok(Some(v)) => {
                    log.debug_event(
                        "datastore_get_hit",
                        &[("response_source", "datastore".to_owned())],
                    );
                    ClientResponse {
                        status: Status::Ok,
                        value: Some(v),
                    }
                }
                Ok(None) => {
                    log.debug_event(
                        "datastore_get_miss",
                        &[("response_source", "datastore".to_owned())],
                    );
                    ClientResponse {
                        status: Status::Miss,
                        value: None,
                    }
                }
                Err(e) => {
                    log.error_event(
                        "datastore_get_error",
                        &[
                            ("response_source", "datastore".to_owned()),
                            ("error", e.to_string()),
                        ],
                    );
                    ClientResponse {
                        status: Status::Err(format!("datastore error: {e}")),
                        value: None,
                    }
                }
            }
        } else {
            ClientResponse {
                status: Status::Miss,
                value: None,
            }
        }
    }

    async fn fetch_from_datastore_with_cache(
        &self,
        key: Key<K>,
        service_token: ServiceToken,
    ) -> ClientResponse<V> {
        let log = logger_for("request_handler");
        if let Some(ds) = &self.datastore {
            match ds.get(&key).await {
                Ok(Some(v)) => {
                    if self.fault_manager.revalidate(service_token).is_err() {
                        return ClientResponse {
                            status: Status::Unavailable,
                            value: None,
                        };
                    }
                    self.cache.put(key, v);
                    log.debug_event(
                        "datastore_fill",
                        &[
                            ("operation", "get".to_owned()),
                            ("response_source", "datastore".to_owned()),
                            ("response_source", "datastore".to_owned()),
                        ],
                    );
                    ClientResponse {
                        status: Status::Ok,
                        value: Some(v),
                    }
                }
                Ok(None) => {
                    log.debug_event(
                        "datastore_get_miss",
                        &[
                            ("operation", "get".to_owned()),
                            ("response_source", "datastore".to_owned()),
                            ("response_source", "datastore".to_owned()),
                        ],
                    );
                    ClientResponse {
                        status: Status::Miss,
                        value: None,
                    }
                }
                Err(e) => {
                    log.error_event(
                        "datastore_get_error",
                        &[
                            ("operation", "get".to_owned()),
                            ("response_source", "datastore".to_owned()),
                            ("error", e.to_string()),
                        ],
                    );
                    ClientResponse {
                        status: Status::Err(format!("datastore error: {e}")),
                        value: None,
                    }
                }
            }
        } else {
            ClientResponse {
                status: Status::Miss,
                value: None,
            }
        }
    }

    async fn handle_get(
        &self,
        key: Key<K>,
        shard: u32,
        client_id: u64,
        sequence: u64,
        service_token: ServiceToken,
    ) -> ClientResponse<V> {
        let log = logger_for("request_handler");
        if self
            .recovery
            .as_ref()
            .is_some_and(|recovery| !recovery.can_serve())
        {
            log.debug_event(
                "get_unavailable",
                &[
                    ("operation", "get".to_owned()),
                    ("shard", shard.to_string()),
                    ("client_id", client_id.to_string()),
                    ("sequence", sequence.to_string()),
                    ("response_source", "recovery".to_owned()),
                ],
            );
            return ClientResponse {
                status: Status::Unavailable,
                value: None,
            };
        }
        if !self.cache_enabled {
            return self.direct_datastore_get(key).await;
        }
        if let (Some(ctrl), Some(transport)) = (&self.controller, &self.repl_transport) {
            let peers = self
                .repl_peers
                .as_deref()
                .map(|v| v.as_slice())
                .unwrap_or(&[]);
            match ctrl.handle_get(key, transport, peers).await {
                Ok(Some(v)) => {
                    log.trace_event(
                        "replication_get_hit",
                        &[
                            ("operation", "get".to_owned()),
                            ("shard", shard.to_string()),
                            ("client_id", client_id.to_string()),
                            ("sequence", sequence.to_string()),
                            ("response_source", "replication".to_owned()),
                        ],
                    );
                    return ClientResponse {
                        status: Status::Ok,
                        value: Some(v),
                    };
                }
                Ok(None) => {
                    if let Some(lm) = ctrl.log.as_deref() {
                        if let Some(v) = lm.committed_put_for_key(&key) {
                            if self.fault_manager.revalidate(service_token).is_err() {
                                return ClientResponse {
                                    status: Status::Unavailable,
                                    value: None,
                                };
                            }
                            self.cache.put(key, v);
                            log.trace_event(
                                "committed_log_get_hit",
                                &[
                                    ("operation", "get".to_owned()),
                                    ("shard", shard.to_string()),
                                    ("client_id", client_id.to_string()),
                                    ("sequence", sequence.to_string()),
                                    ("response_source", "committed_log".to_owned()),
                                ],
                            );
                            return ClientResponse {
                                status: Status::Ok,
                                value: Some(v),
                            };
                        }
                    }
                    return self
                        .fetch_from_datastore_with_cache(key, service_token)
                        .await;
                }
                Err(e) => {
                    log.error_event(
                        "replication_get_error",
                        &[
                            ("operation", "get".to_owned()),
                            ("shard", shard.to_string()),
                            ("client_id", client_id.to_string()),
                            ("sequence", sequence.to_string()),
                            ("response_source", "replication".to_owned()),
                            ("error", e.to_string()),
                        ],
                    );
                    return ClientResponse {
                        status: Status::Err(format!("replication error: {e}")),
                        value: None,
                    };
                }
            }
        }
        match self.cache.get(&key) {
            Some(v) => {
                self.metrics.reads.fetch_add(1, Ordering::Relaxed);
                self.metrics.hits.fetch_add(1, Ordering::Relaxed);
                log.debug_event(
                    "cache_hit",
                    &[
                        ("operation", "get".to_owned()),
                        ("shard", shard.to_string()),
                        ("client_id", client_id.to_string()),
                        ("sequence", sequence.to_string()),
                        ("response_source", "cache".to_owned()),
                    ],
                );
                ClientResponse {
                    status: Status::Ok,
                    value: Some(v),
                }
            }
            None => {
                self.metrics.reads.fetch_add(1, Ordering::Relaxed);
                self.metrics.misses.fetch_add(1, Ordering::Relaxed);
                log.debug_event(
                    "cache_miss",
                    &[
                        ("operation", "get".to_owned()),
                        ("shard", shard.to_string()),
                        ("client_id", client_id.to_string()),
                        ("sequence", sequence.to_string()),
                        ("response_source", "cache".to_owned()),
                    ],
                );
                if let Some(ds) = &self.datastore {
                    match ds.get(&key).await {
                        Ok(Some(v)) => {
                            if self.fault_manager.revalidate(service_token).is_err() {
                                return ClientResponse {
                                    status: Status::Unavailable,
                                    value: None,
                                };
                            }
                            // Local PUTs can update this cache while the datastore read is in flight.
                            log.debug_event(
                                "datastore_get_hit",
                                &[
                                    ("operation", "get".to_owned()),
                                    ("shard", shard.to_string()),
                                    ("client_id", client_id.to_string()),
                                    ("sequence", sequence.to_string()),
                                    ("response_source", "datastore".to_owned()),
                                ],
                            );
                            ClientResponse {
                                status: Status::Ok,
                                value: Some(v),
                            }
                        }
                        Ok(None) => {
                            log.debug_event(
                                "datastore_get_miss",
                                &[
                                    ("operation", "get".to_owned()),
                                    ("shard", shard.to_string()),
                                    ("client_id", client_id.to_string()),
                                    ("sequence", sequence.to_string()),
                                    ("response_source", "datastore".to_owned()),
                                ],
                            );
                            ClientResponse {
                                status: Status::Miss,
                                value: None,
                            }
                        }
                        Err(e) => {
                            log.error_event(
                                "datastore_get_error",
                                &[
                                    ("operation", "get".to_owned()),
                                    ("shard", shard.to_string()),
                                    ("client_id", client_id.to_string()),
                                    ("sequence", sequence.to_string()),
                                    ("response_source", "datastore".to_owned()),
                                    ("error", e.to_string()),
                                ],
                            );
                            ClientResponse {
                                status: Status::Err(format!("datastore error: {e}")),
                                value: None,
                            }
                        }
                    }
                } else {
                    ClientResponse {
                        status: Status::Miss,
                        value: None,
                    }
                }
            }
        }
    }

    async fn handle_put(
        &self,
        key: Key<K>,
        value: Value<V>,
        shard: u32,
        client_id: u64,
        sequence: u64,
        track_metrics: bool,
        service_token: ServiceToken,
    ) -> ClientResponse<V> {
        let log = logger_for("request_handler");
        if self
            .recovery
            .as_ref()
            .is_some_and(|recovery| !recovery.can_serve())
        {
            log.debug_event(
                "put_unavailable",
                &[
                    ("operation", "put".to_owned()),
                    ("shard", shard.to_string()),
                    ("client_id", client_id.to_string()),
                    ("sequence", sequence.to_string()),
                    ("response_source", "recovery".to_owned()),
                ],
            );
            return ClientResponse {
                status: Status::Unavailable,
                value: None,
            };
        }
        let mut status = Status::Ok;
        if let (Some(ctrl), Some(transport)) = (&self.controller, &self.repl_transport) {
            let peers = self
                .repl_peers
                .as_deref()
                .map(|v| v.as_slice())
                .unwrap_or(&[]);
            if let Err(e) = ctrl.handle_put(key, value, transport, peers).await {
                log.error_event(
                    "replication_put_error",
                    &[
                        ("operation", "put".to_owned()),
                        ("shard", shard.to_string()),
                        ("client_id", client_id.to_string()),
                        ("sequence", sequence.to_string()),
                        ("response_source", "replication".to_owned()),
                        ("error", e.to_string()),
                    ],
                );
                status = Status::Err(format!("replication error: {e}"));
            } else {
                log.trace_event(
                    "replication_put_commit",
                    &[
                        ("operation", "put".to_owned()),
                        ("shard", shard.to_string()),
                        ("client_id", client_id.to_string()),
                        ("sequence", sequence.to_string()),
                        ("response_source", "replication".to_owned()),
                    ],
                );
            }
        } else {
            if !self.cache_enabled && self.writeback.is_none() {
                return ClientResponse {
                    status: Status::Err("local PUT has no destination".into()),
                    value: None,
                };
            }
            if self.cache_enabled {
                if self.fault_manager.revalidate(service_token).is_err() {
                    return ClientResponse {
                        status: Status::Unavailable,
                        value: None,
                    };
                }
                self.cache.put(key, value);
            }
            if track_metrics {
                self.metrics.puts.fetch_add(1, Ordering::Relaxed);
            }
            if let Some(wb) = &self.writeback {
                if self.fault_manager.revalidate(service_token).is_err() {
                    return ClientResponse {
                        status: Status::Unavailable,
                        value: None,
                    };
                }
                if let Err(error) = wb.submit_put(key, value).await {
                    log.error_event(
                        "local_put_error",
                        &[
                            ("operation", "put".to_owned()),
                            ("shard", shard.to_string()),
                            ("client_id", client_id.to_string()),
                            ("sequence", sequence.to_string()),
                            ("response_source", "writeback".to_owned()),
                            ("error", format!("{error:?}")),
                        ],
                    );
                    self.fault_manager
                        .report_local_fault(LocalFault::Persistence(
                            PersistenceOutcome::Indeterminate,
                        ));
                    status = Status::Unavailable;
                }
            }
            log.trace_event(
                "local_put",
                &[
                    ("operation", "put".to_owned()),
                    ("shard", shard.to_string()),
                    ("client_id", client_id.to_string()),
                    ("sequence", sequence.to_string()),
                    ("response_source", "local".to_owned()),
                ],
            );
        }
        ClientResponse {
            status,
            value: None,
        }
    }

    async fn respond_to_request(
        &self,
        request: ClientRequest<K, V>,
        track_metrics: bool,
    ) -> ClientResponse<V> {
        let ClientRequest {
            op,
            key,
            value,
            shard,
            expected_epoch,
            request_id,
            ..
        } = request;
        let service_token = match self.fault_manager.acquire_service_token(expected_epoch) {
            Ok(token) => token,
            Err(FaultError::StaleEpoch { .. }) => {
                return ClientResponse {
                    status: Status::Err("stale configuration epoch".into()),
                    value: None,
                }
            }
            Err(error) if error.is_unavailable() => {
                return ClientResponse {
                    status: Status::Unavailable,
                    value: None,
                }
            }
            Err(error) => {
                return ClientResponse {
                    status: Status::Err(error.to_string()),
                    value: None,
                }
            }
        };
        let operation = operation_name(&op);
        let log = logger_for("request_handler");
        let active_epoch = self
            .controller
            .as_ref()
            .map(|controller| controller.active_epoch())
            .unwrap_or(self.active_epoch);
        let response = if expected_epoch != active_epoch {
            ClientResponse {
                status: Status::Err("stale configuration epoch".into()),
                value: None,
            }
        } else if shard_for(&key, self.shard_count) != shard {
            ClientResponse {
                status: Status::Err("request shard does not match key hash".into()),
                value: None,
            }
        } else {
            if self.fault_manager.revalidate(service_token).is_err() {
                return ClientResponse {
                    status: Status::Unavailable,
                    value: None,
                };
            }
            match op {
                Op::Get => {
                    self.handle_get(
                        key,
                        shard,
                        request_id.client,
                        request_id.sequence,
                        service_token,
                    )
                    .await
                }
                Op::Put => {
                    if let Some(v) = value {
                        self.handle_put(
                            key,
                            v,
                            shard,
                            request_id.client,
                            request_id.sequence,
                            track_metrics,
                            service_token,
                        )
                        .await
                    } else {
                        ClientResponse {
                            status: Status::Ok,
                            value: None,
                        }
                    }
                }
            }
        };
        if self.fault_manager.revalidate(service_token).is_err() {
            return ClientResponse {
                status: Status::Unavailable,
                value: None,
            };
        }
        log.trace_event(
            "response_route",
            &[
                ("operation", operation.to_owned()),
                ("shard", shard.to_string()),
                ("client_id", request_id.client.to_string()),
                ("sequence", request_id.sequence.to_string()),
                ("response_source", "request_handler".to_owned()),
            ],
        );
        response
    }
}

pub struct RequestHandler<const K: usize, const V: usize, const L: usize, const B: usize> {
    cache: CacheHandle<Key<K>, Value<V>>,
    writeback: Option<Arc<LogManager<K, V>>>,
    controller: Option<Arc<ConsistencyControllerDyn<K, V, L, B>>>,
    repl_transport: Option<Arc<dyn Transport<K, V> + Send + Sync>>, // replication plane
    repl_peers: Option<Arc<Vec<NodeId>>>,
    datastore: Option<Arc<dyn HostDatastore<K, V> + Send + Sync>>, // Slow path host datastore
    metrics: Arc<Metrics>,
    cache_enabled: bool,
    recovery: Option<Arc<RecoveryController<K, V>>>,
    shard_count: usize,
    active_epoch: ConfigurationEpoch,
    configuration: Option<Arc<parking_lot::Mutex<ConfigurationCoordinator>>>,
    activation: Option<Configuration>,
    fault_manager: Arc<FaultManager>,
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> RequestHandler<K, V, L, B> {
    pub fn new(cache: CacheHandle<Key<K>, Value<V>>) -> Self {
        Self {
            cache,
            writeback: None,
            controller: None,
            repl_transport: None,
            repl_peers: None,
            datastore: None,
            metrics: Arc::new(Metrics::default()),
            cache_enabled: true,
            recovery: None,
            shard_count: 1,
            active_epoch: ConfigurationEpoch::ZERO,
            configuration: None,
            activation: None,
            fault_manager: Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO)),
        }
    }
    pub fn with_writeback(cache: CacheHandle<Key<K>, Value<V>>, wb: Arc<LogManager<K, V>>) -> Self {
        Self {
            cache,
            writeback: Some(wb),
            controller: None,
            repl_transport: None,
            repl_peers: None,
            datastore: None,
            metrics: Arc::new(Metrics::default()),
            cache_enabled: true,
            recovery: None,
            shard_count: 1,
            active_epoch: ConfigurationEpoch::ZERO,
            configuration: None,
            activation: None,
            fault_manager: Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO)),
        }
    }

    pub fn with_writeback_and_datastore(
        cache: CacheHandle<Key<K>, Value<V>>,
        wb: Arc<LogManager<K, V>>,
        ds: Arc<dyn HostDatastore<K, V> + Send + Sync>,
    ) -> Self {
        Self {
            cache,
            writeback: Some(wb),
            controller: None,
            repl_transport: None,
            repl_peers: None,
            datastore: Some(ds),
            metrics: Arc::new(Metrics::default()),
            cache_enabled: true,
            recovery: None,
            shard_count: 1,
            active_epoch: ConfigurationEpoch::ZERO,
            configuration: None,
            activation: None,
            fault_manager: Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO)),
        }
    }
    pub fn with_controller(
        cache: CacheHandle<Key<K>, Value<V>>,
        ctrl: Arc<ConsistencyControllerDyn<K, V, L, B>>,
        transport: Arc<dyn Transport<K, V> + Send + Sync>,
        peers: Arc<Vec<NodeId>>,
        ds: Option<Arc<dyn HostDatastore<K, V> + Send + Sync>>,
    ) -> Self {
        Self {
            cache,
            writeback: None,
            controller: Some(ctrl.clone()),
            repl_transport: Some(transport),
            repl_peers: Some(peers),
            datastore: ds,
            metrics: Arc::new(Metrics::default()),
            cache_enabled: true,
            recovery: None,
            shard_count: 1,
            active_epoch: ConfigurationEpoch::ZERO,
            configuration: None,
            activation: None,
            fault_manager: ctrl.fault_manager(),
        }
    }
    pub fn with_datastore(
        cache: CacheHandle<Key<K>, Value<V>>,
        ds: Arc<dyn HostDatastore<K, V>>,
    ) -> Self {
        Self {
            cache,
            writeback: None,
            controller: None,
            repl_transport: None,
            repl_peers: None,
            datastore: Some(ds),
            metrics: Arc::new(Metrics::default()),
            cache_enabled: true,
            recovery: None,
            shard_count: 1,
            active_epoch: ConfigurationEpoch::ZERO,
            configuration: None,
            activation: None,
            fault_manager: Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO)),
        }
    }

    pub fn with_cache_enabled(mut self, enabled: bool) -> Self {
        self.cache_enabled = enabled;
        self
    }

    pub fn with_recovery(mut self, mut recovery: Arc<RecoveryController<K, V>>) -> Self {
        if let Some(controller) = &self.controller {
            if let Some(recovery_mut) = Arc::get_mut(&mut recovery) {
                recovery_mut.attach_adapter(controller.recovery_adapter());
            }
        }
        let fault_manager = recovery
            .fault_manager()
            .expect("recovery must be constructed with a FaultManager");
        if self.controller.is_some() {
            assert!(
                Arc::ptr_eq(&self.fault_manager, &fault_manager),
                "recovery and request handler must share one FaultManager"
            );
        } else {
            self.fault_manager = fault_manager;
        }
        self.recovery = Some(recovery);
        self
    }

    pub fn with_shards(mut self, shard_count: usize) -> Self {
        self.shard_count = shard_count.max(1);
        self
    }

    pub fn with_epoch(mut self, epoch: ConfigurationEpoch) -> Self {
        self.active_epoch = epoch;
        self
    }

    pub fn with_configuration(
        mut self,
        coordinator: Arc<parking_lot::Mutex<ConfigurationCoordinator>>,
        configuration: Configuration,
    ) -> Self {
        self.configuration = Some(coordinator);
        self.activation = Some(configuration);
        self
    }

    pub fn with_persisted_configuration(
        self,
        persisted: &[u8],
        configuration: Configuration,
    ) -> Result<Self, serde_json::Error> {
        Ok(self.with_configuration(
            Arc::new(parking_lot::Mutex::new(
                ConfigurationCoordinator::from_persisted(persisted)?,
            )),
            configuration,
        ))
    }

    async fn activate_for_serving(
        &self,
        controller: &Arc<ConsistencyControllerDyn<K, V, L, B>>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if let Some(coordinator) = &self.configuration {
            let configuration = self.activation.as_ref().ok_or_else(|| {
                "configuration activation requires a persisted target configuration"
            })?;
            controller.configure_epoch_activation(coordinator.clone(), configuration.clone());
            controller.activate_epoch(configuration.epoch).await?;
        } else if self.active_epoch != ConfigurationEpoch::ZERO {
            return Err(
                "non-zero activation requires persisted configuration and quorum state".into(),
            );
        }
        Ok(())
    }

    async fn admit_protocol_recovery(
        &self,
        controller: &Arc<ConsistencyControllerDyn<K, V, L, B>>,
        transport: Arc<dyn Transport<K, V> + Send + Sync>,
        shard_count: usize,
        epoch: ConfigurationEpoch,
    ) -> Result<Arc<RecoveryController<K, V>>, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(recovery) = &self.recovery {
            if !recovery.can_serve() {
                return Err("request handler recovery has not been admitted".into());
            }
            return Ok(recovery.clone());
        }
        let fault_manager = controller.fault_manager();
        fault_manager.require_recovery()?;
        let adapter = controller.recovery_adapter();
        let target = fault_manager
            .configuration()
            .and_then(|configuration| {
                configuration
                    .recovery_targets_for(fault_manager.node_id())
                    .map(|target| target.to_vec())
            })
            .unwrap_or(adapter.recovery_targets(epoch)?);
        let mut recovery = RecoveryController::new_protocol(target, fault_manager.clone(), adapter);
        let context = chaapar_core::replication::ReplicationContext {
            node_id: controller.node_id,
            epoch,
            shard_count,
            transport,
            overlay: controller.overlay.clone(),
        };
        recovery.admit_with_context(&context).await?;
        if !fault_manager.is_serving() {
            return Err("protocol recovery completed without Serving admission".into());
        }
        Ok(Arc::new(recovery))
    }
}

impl<const K: usize, const V: usize, const L: usize, const B: usize> RequestHandler<K, V, L, B> {
    pub async fn serve_with_config(
        &self,
        cfg: &crate::config::Config,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut adaptor = NetAdaptorAny::from_protocol(cfg.net_protocol());
        NetAdaptor::bind(&mut adaptor, &cfg.bind())
            .await
            .map_err(|e| format!("net bind: {e}"))?;
        logger_for("request_handler").info_event("listener_started", &[("address", cfg.bind())]);
        let use_bin = cfg.client_proto() == "bincode";
        // Spawn periodic metrics logger
        let metrics = self.metrics.clone();
        tokio::spawn(async move {
            let log = logger_for("metrics");
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                let reads = metrics.reads.load(Ordering::Relaxed);
                let hits = metrics.hits.load(Ordering::Relaxed);
                let misses = metrics.misses.load(Ordering::Relaxed);
                let fills = metrics.fills.load(Ordering::Relaxed);
                let puts = metrics.puts.load(Ordering::Relaxed);
                let total = hits.saturating_add(misses);
                let hr = if total > 0 {
                    (hits as f64) / (total as f64)
                } else {
                    0.0
                };
                log.debug_event(
                    "cache_aggregate",
                    &[
                        ("reads", reads.to_string()),
                        ("hits", hits.to_string()),
                        ("misses", misses.to_string()),
                        ("hit_rate", format!("{hr:.4}")),
                        ("fills", fills.to_string()),
                        ("puts", puts.to_string()),
                    ],
                );
            }
        });
        let cache_enabled = self.cache_enabled;
        let shard_count = self.shard_count;
        if let Some(ctrl) = &self.controller {
            ctrl.set_shard_count(shard_count);
            self.activate_for_serving(ctrl).await?;
        }
        let active_epoch = self
            .controller
            .as_ref()
            .map(|controller| controller.active_epoch())
            .unwrap_or(self.active_epoch);
        let mut runtime_recovery = self.recovery.clone();
        if let (Some(ctrl), Some(rt)) = (&self.controller, &self.repl_transport) {
            let fault_manager = ctrl.fault_manager();
            let mut members = self.repl_peers.as_deref().cloned().unwrap_or_default();
            members.push(ctrl.node_id);
            fault_manager.set_members(members);
            let ctx = chaapar_core::replication::ReplicationContext::<K, V> {
                node_id: ctrl.node_id,
                epoch: active_epoch,
                shard_count,
                transport: rt.clone(),
                overlay: ctrl.overlay.clone(),
            };
            if let Some(proto) = ctrl.background_proto.as_ref().or(ctrl.proto.as_ref()) {
                proto.set_log_manager(ctrl.log.clone());
                proto.start(&ctx);
                if proto.requires_background_loop() {
                    let engine = proto.clone();
                    let t = rt.clone();
                    let fault_manager = fault_manager.clone();
                    tokio::spawn(async move {
                        run_replication_loop_with_fault_manager(engine, t, fault_manager).await;
                    });
                }
            }
            if !fault_manager.is_serving() || self.recovery.is_some() {
                runtime_recovery = Some(
                    self.admit_protocol_recovery(ctrl, rt.clone(), shard_count, active_epoch)
                        .await?,
                );
            }
        }
        let fault_manager = self.fault_manager.clone();
        loop {
            let conn = NetAdaptor::accept(&adaptor)
                .await
                .map_err(|e| format!("net accept: {e}"))?;
            let conn_desc = describe_conn(&conn);
            logger_for("request_handler").info_event(
                "connection_accepted",
                &[("connection_id", conn_desc.clone())],
            );
            let cache = self.cache.clone();
            let wb = self.writeback.clone();
            let ctrl = self.controller.clone();
            let rt = self.repl_transport.clone();
            let peers = self.repl_peers.clone();
            let ds = self.datastore.clone();
            let metrics = self.metrics.clone();
            let recovery = runtime_recovery.clone();
            let handler_context = HandlerContext::new(
                cache.clone(),
                wb.clone(),
                ctrl.clone(),
                rt.clone(),
                peers.clone(),
                ds.clone(),
                metrics.clone(),
                cache_enabled,
                recovery.clone(),
                shard_count,
                active_epoch,
                fault_manager.clone(),
            );
            let connection_fault_manager = fault_manager.clone();
            tokio::spawn(async move {
                let res = match conn {
                    NetConn::Tcp(s) => {
                        if use_bin {
                            handle_conn_bin::<K, V, L, B, _>(
                                Box::new(s),
                                handler_context.clone(),
                                conn_desc.clone(),
                            )
                            .await
                        } else {
                            handle_conn_json::<K, V, L, B, _>(
                                Box::new(s),
                                handler_context.clone(),
                                conn_desc.clone(),
                            )
                            .await
                        }
                    }
                    #[cfg(unix)]
                    NetConn::Unix(s) => {
                        if use_bin {
                            handle_conn_bin::<K, V, L, B, _>(
                                Box::new(s),
                                handler_context.clone(),
                                conn_desc.clone(),
                            )
                            .await
                        } else {
                            handle_conn_json::<K, V, L, B, _>(
                                Box::new(s),
                                handler_context.clone(),
                                conn_desc.clone(),
                            )
                            .await
                        }
                    }
                    NetConn::Udp(sock) => {
                        handle_udp::<K, V, L, B>(
                            sock,
                            cache,
                            use_bin,
                            wb,
                            ctrl,
                            rt,
                            peers,
                            ds,
                            metrics,
                            cache_enabled,
                            recovery,
                            shard_count,
                            active_epoch,
                            connection_fault_manager,
                        )
                        .await
                    }
                    NetConn::Rdma(s) => {
                        if use_bin {
                            handle_conn_bin::<K, V, L, B, _>(
                                Box::new(s),
                                handler_context.clone(),
                                conn_desc.clone(),
                            )
                            .await
                        } else {
                            handle_conn_json::<K, V, L, B, _>(
                                Box::new(s),
                                handler_context.clone(),
                                conn_desc.clone(),
                            )
                            .await
                        }
                    }
                };
                if let Err(error) = res {
                    logger_for("request_handler").warn_event(
                        "connection_failure",
                        &[("connection_id", conn_desc), ("error", error.to_string())],
                    );
                }
            });
        }
    }
}

fn describe_conn(conn: &NetConn) -> String {
    match conn {
        NetConn::Tcp(stream) => stream
            .peer_addr()
            .map(|addr| format!("tcp {}", addr))
            .unwrap_or_else(|_| "tcp <unknown>".to_string()),
        NetConn::Udp(_) => "udp socket".to_string(),
        #[cfg(unix)]
        NetConn::Unix(stream) => stream
            .peer_addr()
            .map(|addr| format!("unix {:?}", addr))
            .unwrap_or_else(|_| "unix <unknown>".to_string()),
        NetConn::Rdma(_) => "rdma transport".to_string(),
    }
}

fn shard_for<const K: usize>(key: &Key<K>, shard_count: usize) -> u32 {
    chaapar_core::shard_for_key(key, shard_count)
}

fn operation_name(op: &Op) -> &'static str {
    match op {
        Op::Get => "get",
        Op::Put => "put",
    }
}

async fn handle_conn_json<const K: usize, const V: usize, const L: usize, const B: usize, S>(
    stream: S,
    context: HandlerContext<K, V, L, B>,
    connection_id: String,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (r, mut w) = tokio::io::split(stream);
    let mut lines = BufReader::new(r).lines();
    while let Some(line) = lines.next_line().await? {
        let request_bytes = line.len();
        let msg: Message<K, V> = match serde_json::from_str(&line) {
            Ok(m) => m,
            Err(e) => {
                logger_for("request_handler").warn_event(
                    "request_decode_failure",
                    &[
                        ("connection_id", connection_id.clone()),
                        ("request_bytes", request_bytes.to_string()),
                        ("error", e.to_string()),
                    ],
                );
                let resp: Message<K, V> = Message::ClientResponse(ClientResponse {
                    status: Status::Err(format!("bad json: {e}")),
                    value: None,
                });
                w.write_all(serde_json::to_string(&resp)?.as_bytes())
                    .await?;
                w.write_all(b"\n").await?;
                continue;
            }
        };

        let (out, operation) = match msg {
            Message::ClientRequest(req) => {
                let operation = operation_name(&req.op);
                logger_for("request_handler").trace_event(
                    "request_dispatch",
                    &[
                        ("connection_id", connection_id.clone()),
                        ("operation", operation.to_owned()),
                        ("shard", req.shard.to_string()),
                        ("client_id", req.request_id.client.to_string()),
                        ("sequence", req.request_id.sequence.to_string()),
                        ("request_bytes", request_bytes.to_string()),
                    ],
                );
                let resp = context.respond_to_request(req, false).await;
                (Message::ClientResponse(resp), operation)
            }
            _ => {
                let resp: Message<K, V> = Message::ClientResponse(ClientResponse::<V> {
                    status: Status::Err("unsupported message".into()),
                    value: None,
                });
                (resp, "unsupported")
            }
        };
        let encoded = serde_json::to_string(&out)?;
        logger_for("request_handler").trace_event(
            "response_route",
            &[
                ("connection_id", connection_id.clone()),
                ("operation", operation.to_owned()),
                ("response_source", "request_handler".to_owned()),
                ("request_bytes", request_bytes.to_string()),
                ("response_bytes", encoded.len().to_string()),
            ],
        );
        w.write_all(encoded.as_bytes()).await?;
        w.write_all(b"\n").await?;
    }
    Ok(())
}

async fn handle_conn_bin<const K: usize, const V: usize, const L: usize, const B: usize, S>(
    mut stream: S,
    context: HandlerContext<K, V, L, B>,
    connection_id: String,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use tokio::io::AsyncReadExt;
    loop {
        let mut len_buf = [0u8; 4];
        if let Err(e) = stream.read_exact(&mut len_buf).await {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                return Ok(());
            } else {
                return Err(e.into());
            }
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut body = vec![0u8; len];
        stream.read_exact(&mut body).await?;
        let msg: Message<K, V> = match bincode::deserialize(&body) {
            Ok(msg) => msg,
            Err(error) => {
                logger_for("request_handler").warn_event(
                    "request_decode_failure",
                    &[
                        ("connection_id", connection_id.clone()),
                        ("request_bytes", len.to_string()),
                        ("error", error.to_string()),
                    ],
                );
                return Err(error.into());
            }
        };
        let (out_msg, operation) = match msg {
            Message::ClientRequest(req) => {
                let operation = operation_name(&req.op);
                logger_for("request_handler").trace_event(
                    "request_dispatch",
                    &[
                        ("connection_id", connection_id.clone()),
                        ("operation", operation.to_owned()),
                        ("shard", req.shard.to_string()),
                        ("client_id", req.request_id.client.to_string()),
                        ("sequence", req.request_id.sequence.to_string()),
                        ("request_bytes", len.to_string()),
                    ],
                );
                let resp = context.respond_to_request(req, true).await;
                (Message::ClientResponse(resp), operation)
            }
            other => (other, "unsupported"),
        };
        let out = bincode::serialize(&out_msg)?;
        logger_for("request_handler").trace_event(
            "response_route",
            &[
                ("connection_id", connection_id.clone()),
                ("operation", operation.to_owned()),
                ("response_source", "request_handler".to_owned()),
                ("request_bytes", len.to_string()),
                ("response_bytes", out.len().to_string()),
            ],
        );
        stream.write_all(&(out.len() as u32).to_le_bytes()).await?;
        stream.write_all(&out).await?;
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_udp<const K: usize, const V: usize, const L: usize, const B: usize>(
    sock: std::sync::Arc<tokio::net::UdpSocket>,
    cache: CacheHandle<Key<K>, Value<V>>,
    use_bin: bool,
    wb: Option<Arc<LogManager<K, V>>>,
    ctrl: Option<Arc<ConsistencyControllerDyn<K, V, L, B>>>,
    rt: Option<Arc<dyn Transport<K, V> + Send + Sync>>,
    peers: Option<Arc<Vec<NodeId>>>,
    ds: Option<Arc<dyn HostDatastore<K, V> + Send + Sync>>,
    metrics: Arc<Metrics>,
    cache_enabled: bool,
    recovery: Option<Arc<RecoveryController<K, V>>>,
    shard_count: usize,
    active_epoch: ConfigurationEpoch,
    fault_manager: Arc<FaultManager>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let context = HandlerContext::new(
        cache,
        wb,
        ctrl,
        rt,
        peers,
        ds,
        metrics,
        cache_enabled,
        recovery,
        shard_count,
        active_epoch,
        fault_manager,
    );
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let (n, peer) = sock.recv_from(&mut buf).await?;
        let connection_id = peer.to_string();
        if use_bin {
            match bincode::deserialize::<Message<K, V>>(&buf[..n]) {
                Ok(msg) => {
                    let resp = match msg {
                        Message::ClientRequest(req) => {
                            let operation = operation_name(&req.op);
                            logger_for("request_handler").trace_event(
                                "request_dispatch",
                                &[
                                    ("connection_id", connection_id.clone()),
                                    ("operation", operation.to_owned()),
                                    ("shard", req.shard.to_string()),
                                    ("client_id", req.request_id.client.to_string()),
                                    ("sequence", req.request_id.sequence.to_string()),
                                    ("request_bytes", n.to_string()),
                                ],
                            );
                            context.respond_to_request(req, false).await
                        }
                        _ => ClientResponse::<V> {
                            status: Status::Err("unsupported".into()),
                            value: None,
                        },
                    };
                    let out = bincode::serialize(&Message::<K, V>::ClientResponse(resp))?;
                    logger_for("request_handler").trace_event(
                        "response_route",
                        &[
                            ("connection_id", connection_id.clone()),
                            ("response_source", "request_handler".to_owned()),
                            ("request_bytes", n.to_string()),
                            ("response_bytes", out.len().to_string()),
                        ],
                    );
                    let _ = sock.send_to(&out, peer).await?;
                }
                Err(error) => {
                    logger_for("request_handler").warn_event(
                        "request_decode_failure",
                        &[
                            ("connection_id", connection_id.clone()),
                            ("request_bytes", n.to_string()),
                            ("error", error.to_string()),
                        ],
                    );
                }
            }
        } else {
            match serde_json::from_slice::<Message<K, V>>(&buf[..n]) {
                Ok(msg) => {
                    let resp = match msg {
                        Message::ClientRequest(req) => {
                            let operation = operation_name(&req.op);
                            logger_for("request_handler").trace_event(
                                "request_dispatch",
                                &[
                                    ("connection_id", connection_id.clone()),
                                    ("operation", operation.to_owned()),
                                    ("shard", req.shard.to_string()),
                                    ("client_id", req.request_id.client.to_string()),
                                    ("sequence", req.request_id.sequence.to_string()),
                                    ("request_bytes", n.to_string()),
                                ],
                            );
                            context.respond_to_request(req, false).await
                        }
                        _ => ClientResponse::<V> {
                            status: Status::Err("unsupported".into()),
                            value: None,
                        },
                    };
                    let out = serde_json::to_vec(&Message::<K, V>::ClientResponse(resp))?;
                    logger_for("request_handler").trace_event(
                        "response_route",
                        &[
                            ("connection_id", connection_id.clone()),
                            ("response_source", "request_handler".to_owned()),
                            ("request_bytes", n.to_string()),
                            ("response_bytes", out.len().to_string()),
                        ],
                    );
                    let _ = sock.send_to(&out, peer).await?;
                }
                Err(error) => {
                    logger_for("request_handler").warn_event(
                        "request_decode_failure",
                        &[
                            ("connection_id", connection_id),
                            ("request_bytes", n.to_string()),
                            ("error", error.to_string()),
                        ],
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recovery::RecoveryController;
    use async_trait::async_trait;
    use chaapar_core::checkpoint::{checksum, CheckpointManifest};
    use chaapar_core::replication::{
        CommittedWrite, ProtocolAdapter, ProtocolError, ProtocolKind, ProtocolSnapshot,
        ReplicationContext,
    };
    use chaapar_core::{ClientRequestId, ConfigurationEpoch, ReadFence, RecoveryCut};
    use std::collections::BTreeMap;
    use tokio::sync::Notify;

    struct NoopAdapter;

    struct DelayedDatastore {
        started: Notify,
        release: Notify,
        value: Value<4>,
    }

    #[async_trait]
    impl HostDatastore<8, 4> for DelayedDatastore {
        async fn get(
            &self,
            _key: &Key<8>,
        ) -> Result<Option<Value<4>>, chaapar_host::datastore::DatastoreError> {
            self.started.notify_one();
            self.release.notified().await;
            Ok(Some(self.value))
        }

        async fn put(
            &self,
            _key: Key<8>,
            _value: Value<4>,
        ) -> Result<(), chaapar_host::datastore::DatastoreError> {
            Ok(())
        }
    }

    #[async_trait]
    impl ProtocolAdapter<8, 4> for NoopAdapter {
        async fn commit_write(
            &self,
            _ctx: &ReplicationContext<8, 4>,
            _request: ClientRequestId,
            _key: Key<8>,
            _value: Value<4>,
        ) -> Result<CommittedWrite<8, 4>, ProtocolError> {
            Err(ProtocolError::Message("unused".into()))
        }

        async fn read_fence(
            &self,
            _ctx: &ReplicationContext<8, 4>,
            _key: Key<8>,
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
            old: ConfigurationEpoch,
            new: ConfigurationEpoch,
        ) -> Result<(), ProtocolError> {
            if new <= old {
                return Err(ProtocolError::EpochTransition { old, new });
            }
            Ok(())
        }

        fn export_snapshot(
            &self,
            _token: chaapar_core::RecoveryToken,
            _cut: &RecoveryCut,
        ) -> Result<ProtocolSnapshot, ProtocolError> {
            Ok(ProtocolSnapshot {
                protocol: ProtocolKind::Raft,
                bytes: b"noop".to_vec(),
                digest: checksum(b"noop"),
            })
        }

        fn install_snapshot(
            &self,
            _token: chaapar_core::RecoveryToken,
            snapshot: &ProtocolSnapshot,
        ) -> Result<(), ProtocolError> {
            if snapshot.protocol != ProtocolKind::Raft
                || snapshot.digest != checksum(&snapshot.bytes)
            {
                return Err(ProtocolError::Message("invalid test snapshot".into()));
            }
            Ok(())
        }

        async fn repair_state(
            &self,
            _token: chaapar_core::RecoveryToken,
            _session: &chaapar_core::RecoverySession,
            _active_members: &std::collections::BTreeSet<u64>,
        ) -> Result<(), ProtocolError> {
            Ok(())
        }

        fn validate_state(
            &self,
            _token: chaapar_core::RecoveryToken,
            _target: &[chaapar_core::RecoveryFrontier],
        ) -> Result<Vec<u8>, ProtocolError> {
            Ok(checksum(b"noop").to_le_bytes().to_vec())
        }

        fn activate_recovered_epoch(
            &self,
            _token: chaapar_core::RecoveryToken,
            _epoch: ConfigurationEpoch,
        ) -> Result<(), ProtocolError> {
            Ok(())
        }
    }

    fn admit_empty_recovery(manager: Arc<FaultManager>, epoch: ConfigurationEpoch) {
        let mut recovery = RecoveryController::new_with_fault_manager(Vec::new(), manager)
            .with_adapter(Arc::new(NoopAdapter));
        let manifest = CheckpointManifest {
            epoch,
            per_shard_index: BTreeMap::new(),
            byte_len: 0,
            checksum: checksum(&[]),
        };
        let cache: crate::cache::VersionedCacheHandle<8, 4> =
            Arc::new(crate::cache::VersionedCache::<8, 4>::default());
        recovery
            .install_checkpoint_with_cache(&manifest, &[], std::iter::empty(), &cache)
            .unwrap();
    }

    #[tokio::test]
    async fn delayed_local_get_does_not_overwrite_a_newer_put() {
        let cache = crate::cache::CacheFactory::build::<[u8; 8], [u8; 4], 4, 1>(
            crate::cache::CacheBackendKind::CacheTable,
            1,
        );
        let datastore = Arc::new(DelayedDatastore {
            started: Notify::new(),
            release: Notify::new(),
            value: *b"old!",
        });
        let context = HandlerContext::<8, 4, 4, 1>::new(
            cache.clone(),
            None,
            None,
            None,
            None,
            Some(datastore.clone()),
            Arc::new(Metrics::default()),
            true,
            None,
            1,
            ConfigurationEpoch::ZERO,
            Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO)),
        );
        let key = *b"key!!!!!";
        let get_context = context.clone();
        let get = tokio::spawn(async move {
            get_context
                .respond_to_request(
                    ClientRequest {
                        request_id: ClientRequestId {
                            client: 1,
                            sequence: 1,
                        },
                        expected_epoch: ConfigurationEpoch::ZERO,
                        shard: 0,
                        op: Op::Get,
                        key,
                        value: None,
                    },
                    false,
                )
                .await
        });
        datastore.started.notified().await;

        let key = *b"key!!!!!";
        let put = context
            .respond_to_request(
                ClientRequest {
                    request_id: ClientRequestId {
                        client: 1,
                        sequence: 2,
                    },
                    expected_epoch: ConfigurationEpoch::ZERO,
                    shard: 0,
                    op: Op::Put,
                    key,
                    value: Some(*b"new!"),
                },
                false,
            )
            .await;
        assert!(matches!(put.status, Status::Ok));

        datastore.release.notify_one();
        assert!(matches!(get.await.unwrap().status, Status::Ok));
        assert_eq!(cache.get(&key), Some(*b"new!"));
    }

    #[tokio::test]
    async fn local_put_without_cache_or_writeback_destination_fails() {
        let context = HandlerContext::<8, 4, 4, 1>::new(
            crate::cache::CacheFactory::build::<[u8; 8], [u8; 4], 4, 1>(
                crate::cache::CacheBackendKind::CacheTable,
                1,
            ),
            None,
            None,
            None,
            None,
            None,
            Arc::new(Metrics::default()),
            false,
            None,
            1,
            ConfigurationEpoch::ZERO,
            Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO)),
        );
        let response = context
            .respond_to_request(
                ClientRequest {
                    request_id: ClientRequestId {
                        client: 1,
                        sequence: 1,
                    },
                    expected_epoch: ConfigurationEpoch::ZERO,
                    shard: 0,
                    op: Op::Put,
                    key: *b"key!!!!!",
                    value: Some(*b"new!"),
                },
                false,
            )
            .await;
        assert!(matches!(response.status, Status::Err(_)));
    }

    #[tokio::test]
    async fn controller_rejects_unvalidated_epoch_activation() {
        let controller = Arc::new(ConsistencyControllerDyn::<8, 4, 4, 1>::from_adapter(
            Arc::new(NoopAdapter),
            Arc::new(crate::cache::VersionedCache::default()),
            None,
        ));
        let context = HandlerContext::<8, 4, 4, 1>::new(
            crate::cache::CacheFactory::build::<[u8; 8], [u8; 4], 4, 1>(
                crate::cache::CacheBackendKind::CacheTable,
                1,
            ),
            None,
            Some(controller.clone()),
            None,
            None,
            None,
            Arc::new(Metrics::default()),
            true,
            None,
            1,
            ConfigurationEpoch::ZERO,
            controller.fault_manager(),
        );
        let request = ClientRequest {
            request_id: ClientRequestId {
                client: 1,
                sequence: 1,
            },
            expected_epoch: ConfigurationEpoch::ZERO,
            shard: 0,
            op: Op::Get,
            key: [0; 8],
            value: None,
        };
        assert!(matches!(
            context
                .respond_to_request(request.clone(), false)
                .await
                .status,
            Status::Miss
        ));
        assert!(controller
            .activate_epoch(ConfigurationEpoch(1))
            .await
            .is_err());
        assert!(matches!(
            context.respond_to_request(request, false).await.status,
            Status::Miss
        ));
    }

    #[tokio::test]
    async fn runtime_activation_requires_persisted_quorum_state() {
        let mut controller = ConsistencyControllerDyn::<8, 4, 4, 1>::from_adapter(
            Arc::new(NoopAdapter),
            Arc::new(crate::cache::VersionedCache::default()),
            None,
        );
        controller.set_node_id(1);
        let controller = Arc::new(controller);
        let configuration = Configuration::new(
            ConfigurationEpoch(1),
            vec![1, 2, 3],
            BTreeMap::new(),
            BTreeMap::new(),
        );
        let coordinator = Arc::new(parking_lot::Mutex::new(ConfigurationCoordinator::new([
            1, 2, 3,
        ])));
        let handler = RequestHandler::<8, 4, 4, 1>::new(crate::cache::CacheFactory::build::<
            [u8; 8],
            [u8; 4],
            4,
            1,
        >(
            crate::cache::CacheBackendKind::CacheTable,
            1,
        ))
        .with_configuration(coordinator.clone(), configuration.clone());
        assert!(handler.activate_for_serving(&controller).await.is_err());
        {
            let mut state = coordinator.lock();
            state.prepare(configuration.epoch).unwrap();
            state.accept(configuration.clone()).unwrap();
            state.acknowledge(1).unwrap();
            state.acknowledge(2).unwrap();
        }
        assert!(handler.activate_for_serving(&controller).await.is_err());
        let restored = Arc::new(parking_lot::Mutex::new(
            ConfigurationCoordinator::from_persisted(&coordinator.lock().persisted().unwrap())
                .unwrap(),
        ));
        let handler = handler.with_configuration(restored, configuration.clone());
        assert!(handler.activate_for_serving(&controller).await.is_err());
        admit_empty_recovery(controller.fault_manager(), configuration.epoch);
        assert_eq!(controller.active_epoch(), configuration.epoch);
    }

    #[tokio::test]
    async fn fault_manager_rejects_client_requests_as_unavailable() {
        let fault_manager = Arc::new(FaultManager::new(0, ConfigurationEpoch::ZERO));
        fault_manager.report_local_fault(chaapar_core::LocalFault::Decode("corrupt".into()));
        let context = HandlerContext::<8, 4, 4, 1>::new(
            crate::cache::CacheFactory::build::<[u8; 8], [u8; 4], 4, 1>(
                crate::cache::CacheBackendKind::CacheTable,
                1,
            ),
            None,
            None,
            None,
            None,
            None,
            Arc::new(Metrics::default()),
            true,
            None,
            1,
            ConfigurationEpoch::ZERO,
            fault_manager,
        );
        let request = ClientRequest {
            request_id: ClientRequestId {
                client: 1,
                sequence: 1,
            },
            expected_epoch: ConfigurationEpoch::ZERO,
            shard: 0,
            op: Op::Get,
            key: [0; 8],
            value: None,
        };
        assert!(matches!(
            context.respond_to_request(request, false).await.status,
            Status::Unavailable
        ));
    }
}

/* request_handler.rs ends here */
