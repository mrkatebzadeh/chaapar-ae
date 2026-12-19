/* manager.rs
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

use crate::datastore::Datastore;
use crate::recovery_log::{RecoveryLog, RecoveryLogError};
use chaapar_core::host_protocol::{HostRequest, HostResponse, KvPair};
use chaapar_core::logging::logger_for;
use chaapar_core::net::host::{handle_host_connection, serve_host_requests, HostProtocol};
use chaapar_core::{
    CommitId, CommittedOperation, ConfigurationEpoch, MaterializationProgress, NodeId,
    RecoveryFrontier,
};
use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use thiserror::Error;
use tokio::net::TcpStream;
use tokio::sync::Mutex;

#[derive(Debug, Error)]
pub enum DurableManagerError {
    #[error("recovery log error: {0}")]
    Recovery(#[from] RecoveryLogError),
    #[error("datastore error: {0}")]
    Datastore(String),
    #[error("conflicting commit id {0:?}")]
    Conflict(CommitId),
    #[error("commit id {0:?} is not contiguous")]
    Gap(CommitId),
    #[error("recovery log corruption: {0}")]
    Corruption(String),
}

type OperationKey = (ConfigurationEpoch, u32, NodeId, u64);

struct DurableState<const K: usize, const V: usize> {
    applied: BTreeMap<OperationKey, CommittedOperation<K, V>>,
    operations: BTreeMap<OperationKey, CommittedOperation<K, V>>,
    frontiers: BTreeMap<(ConfigurationEpoch, u32), RecoveryFrontier>,
    pending_replay: Vec<CommittedOperation<K, V>>,
    progress_dirty: bool,
}

pub struct DurableManager<const K: usize, const V: usize> {
    datastore: Arc<dyn Datastore<K, V> + Send + Sync>,
    published: crate::recovery_log::PublishedLog<K, V>,
    recovery_log: Mutex<RecoveryLog<K, V>>,
    state: Mutex<DurableState<K, V>>,
    put_count: AtomicU64,
}

impl<const K: usize, const V: usize> DurableManager<K, V> {
    pub fn open(
        path: impl AsRef<std::path::Path>,
        datastore: Arc<dyn Datastore<K, V> + Send + Sync>,
    ) -> Result<Arc<Self>, DurableManagerError> {
        let manager_log = logger_for("manager");
        let log = RecoveryLog::open(path).map_err(|error| {
            manager_log.error_event(
                "recovery_error",
                &[
                    ("operation", "open".to_owned()),
                    ("error", error.to_string()),
                ],
            );
            error
        })?;
        let replay = log.replay().map_err(|error| {
            manager_log.error_event(
                "recovery_error",
                &[
                    ("operation", "replay".to_owned()),
                    ("error", error.to_string()),
                ],
            );
            error
        })?;
        let mut frontiers: BTreeMap<(ConfigurationEpoch, u32), RecoveryFrontier> = BTreeMap::new();
        for current in replay.progress {
            frontiers
                .entry((current.epoch, current.shard))
                .and_modify(|frontier| merge_frontier(frontier, &current))
                .or_insert(current);
        }
        let mut operations = BTreeMap::new();
        for operation in replay.operations {
            let key = operation_key(&operation);
            if let Some(existing) = operations.get(&key) {
                if existing != &operation {
                    return Err(DurableManagerError::Conflict(operation.commit_id()));
                }
            } else {
                operations.insert(key, operation);
            }
        }
        let mut applied = BTreeMap::new();
        let mut pending_replay = Vec::new();
        for operation in operations.values().cloned() {
            let stream = (operation.identity.epoch, operation.identity.shard);
            let frontier = frontiers.entry(stream).or_insert_with(|| {
                RecoveryFrontier::new(
                    operation.identity.epoch,
                    operation.identity.shard,
                    [operation.identity.recovery.origin],
                )
            });
            if frontier.covers(operation.identity.recovery) {
                applied.insert(operation_key(&operation), operation);
            } else {
                pending_replay.push(operation);
            }
        }
        if !pending_replay.is_empty() {
            logger_for("manager").warn_event(
                "replay_pending",
                &[("records", pending_replay.len().to_string())],
            );
        }
        Ok(Arc::new(Self {
            datastore,
            published: log.published(),
            recovery_log: Mutex::new(log),
            state: Mutex::new(DurableState {
                applied,
                operations,
                frontiers,
                pending_replay,
                progress_dirty: false,
            }),
            put_count: AtomicU64::new(0),
        }))
    }

    pub async fn apply_batch(
        &self,
        operations: Vec<CommittedOperation<K, V>>,
    ) -> Result<Vec<MaterializationProgress>, DurableManagerError> {
        let log = logger_for("manager");
        let operation_count = operations.len();
        let bytes = operations
            .iter()
            .map(|operation| operation.key.len() + operation.value.len())
            .sum::<usize>();
        let mut state = self.state.lock().await;
        let mut new_operations = Vec::new();
        let mut batch_operations = BTreeMap::new();
        for operation in operations {
            let key = operation_key(&operation);
            if let Some(existing) = state.operations.get(&key) {
                if existing != &operation {
                    return Err(DurableManagerError::Conflict(operation.commit_id()));
                }
                continue;
            }
            if let Some(existing) = batch_operations.get(&key) {
                if existing != &operation {
                    return Err(DurableManagerError::Conflict(operation.commit_id()));
                }
                continue;
            }
            batch_operations.insert(key, operation.clone());
            new_operations.push(operation);
        }

        self.recovery_log
            .lock()
            .await
            .append_batch(&new_operations)?;
        for operation in &new_operations {
            state
                .operations
                .insert(operation_key(operation), operation.clone());
        }
        let mut pending = std::mem::take(&mut state.pending_replay);
        pending.extend(new_operations);
        pending.sort_by(|left, right| operation_order(left, right).unwrap_or(CmpOrdering::Equal));

        loop {
            let mut retry = Vec::new();
            let mut blocked_keys = HashSet::new();
            let mut applied_any = false;
            let mut pending_operations = pending.into_iter();
            while let Some(operation) = pending_operations.next() {
                let key = operation_key(&operation);
                if state.applied.contains_key(&key) {
                    continue;
                }
                let stream = (operation.identity.epoch, operation.identity.shard);
                let expected = state
                    .frontiers
                    .entry(stream)
                    .or_insert_with(|| {
                        RecoveryFrontier::new(
                            operation.identity.epoch,
                            operation.identity.shard,
                            [operation.identity.recovery.origin],
                        )
                    })
                    .contiguous(operation.identity.recovery.origin)
                    + 1;
                if operation.identity.recovery.sequence != expected
                    || blocked_keys.contains(&operation.key)
                {
                    blocked_keys.insert(operation.key);
                    retry.push(operation);
                    continue;
                }
                if let Err(error) = self.datastore.put(operation.key, operation.value).await {
                    retry.push(operation);
                    retry.extend(pending_operations);
                    state.pending_replay = retry;
                    return Err(DurableManagerError::Datastore(error.to_string()));
                }
                state.applied.insert(key, operation.clone());
                state
                    .frontiers
                    .get_mut(&stream)
                    .expect("frontier inserted above")
                    .observe(operation.identity.recovery);
                state.progress_dirty = true;
                applied_any = true;
                self.put_count.fetch_add(1, Ordering::Relaxed);
            }
            pending = retry;
            if !applied_any {
                break;
            }
        }
        state.pending_replay = pending;
        if state.progress_dirty {
            let frontiers = state.frontiers.values().cloned().collect::<Vec<_>>();
            self.recovery_log
                .lock()
                .await
                .persist_progress(&frontiers)?;
            state.progress_dirty = false;
        }
        log.debug_event(
            "apply_batch",
            &[
                ("result", "ok".to_owned()),
                ("records", operation_count.to_string()),
                ("bytes", bytes.to_string()),
            ],
        );
        Ok(progress_values(&state.frontiers))
    }

    pub fn datastore_put_count(&self) -> u64 {
        self.put_count.load(Ordering::Relaxed)
    }

    pub async fn get(
        &self,
        key: &chaapar_core::Key<K>,
    ) -> Result<Option<chaapar_core::Value<V>>, DurableManagerError> {
        let log = logger_for("manager");
        // Keep idle log refresh semantics without queueing behind a writer's fsync.
        let logged = match self.recovery_log.try_lock() {
            Ok(log) => log.latest_for_key(key)?.map(|operation| operation.value),
            Err(_) => self.published.get(key),
        };
        if logged.is_some() {
            log.debug_event(
                "get",
                &[
                    ("result", "hit".to_owned()),
                    (
                        "value_bytes",
                        logged.as_ref().map_or(0, |value| value.len()).to_string(),
                    ),
                ],
            );
            return Ok(logged);
        }
        match self.datastore.get(key).await {
            Ok(value) => {
                log.debug_event(
                    "get",
                    &[
                        (
                            "result",
                            if value.is_some() { "hit" } else { "miss" }.to_owned(),
                        ),
                        (
                            "value_bytes",
                            value.as_ref().map_or(0, |item| item.len()).to_string(),
                        ),
                    ],
                );
                Ok(value)
            }
            Err(error) => {
                log.error_event(
                    "backend_error",
                    &[
                        ("operation", "get".to_owned()),
                        ("error", error.to_string()),
                    ],
                );
                Err(DurableManagerError::Datastore(error.to_string()))
            }
        }
    }

    pub async fn put(
        &self,
        key: chaapar_core::Key<K>,
        value: chaapar_core::Value<V>,
    ) -> Result<(), DurableManagerError> {
        let log = logger_for("manager");
        let key_bytes = key.len();
        let value_bytes = value.len();
        match self.datastore.put(key, value).await {
            Ok(()) => {
                log.debug_event(
                    "put",
                    &[
                        ("result", "ok".to_owned()),
                        ("key_bytes", key_bytes.to_string()),
                        ("value_bytes", value_bytes.to_string()),
                    ],
                );
                Ok(())
            }
            Err(error) => {
                log.error_event(
                    "backend_error",
                    &[
                        ("operation", "put".to_owned()),
                        ("error", error.to_string()),
                    ],
                );
                Err(DurableManagerError::Datastore(error.to_string()))
            }
        }
    }
}

fn operation_key<const K: usize, const V: usize>(
    operation: &CommittedOperation<K, V>,
) -> OperationKey {
    (
        operation.identity.epoch,
        operation.identity.shard,
        operation.identity.recovery.origin,
        operation.identity.recovery.sequence,
    )
}

fn merge_frontier(target: &mut RecoveryFrontier, current: &RecoveryFrontier) {
    for (&origin, &sequence) in &current.contiguous_by_origin {
        target
            .contiguous_by_origin
            .entry(origin)
            .and_modify(|head| *head = (*head).max(sequence))
            .or_insert(sequence);
    }
    target
        .known_holes
        .extend(current.known_holes.iter().copied());
}

fn operation_order<const K: usize, const V: usize>(
    left: &CommittedOperation<K, V>,
    right: &CommittedOperation<K, V>,
) -> Result<CmpOrdering, DurableManagerError> {
    if left.key != right.key
        || left.identity.epoch != right.identity.epoch
        || left.identity.shard != right.identity.shard
    {
        return Ok(operation_key(left).cmp(&operation_key(right)));
    }
    if left == right {
        return Ok(CmpOrdering::Equal);
    }
    match left
        .protocol_position
        .precedes_same_protocol(right.protocol_position)
    {
        Some(true) => Ok(CmpOrdering::Less),
        Some(false)
            if right
                .protocol_position
                .precedes_same_protocol(left.protocol_position)
                == Some(true) =>
        {
            Ok(CmpOrdering::Greater)
        }
        Some(false) | None => Err(DurableManagerError::Corruption(
            "same-key operations have incomparable protocol positions".into(),
        )),
    }
}

fn progress_values(
    frontiers: &BTreeMap<(ConfigurationEpoch, u32), RecoveryFrontier>,
) -> Vec<MaterializationProgress> {
    frontiers
        .iter()
        .map(|((epoch, shard), frontier)| MaterializationProgress {
            epoch: *epoch,
            shard: *shard,
            contiguous_index: frontier
                .contiguous_by_origin
                .values()
                .copied()
                .max()
                .unwrap_or(0),
        })
        .collect()
}

pub async fn serve<const K: usize, const V: usize>(
    bind: SocketAddr,
    protocol: HostProtocol,
    ds: Arc<dyn Datastore<K, V> + Send + Sync>,
) -> Result<SocketAddr, Box<dyn std::error::Error + Send + Sync>> {
    let log = logger_for("manager");
    log.info_event(
        "startup",
        &[("transport", protocol_name(protocol).to_owned())],
    );
    let handler_ds = ds.clone();
    let local = serve_host_requests::<K, V, _, _>(bind, protocol, move |req| {
        let ds = handler_ds.clone();
        async move { dispatch::<K, V>(req, ds).await }
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?;
    log.info_event(
        "listening",
        &[
            ("transport", protocol_name(protocol).to_owned()),
            ("address", local.to_string()),
        ],
    );
    Ok(local)
}

pub async fn handle_conn<const K: usize, const V: usize>(
    sock: TcpStream,
    ds: Arc<dyn Datastore<K, V> + Send + Sync>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    handle_host_connection(sock, move |req| {
        let ds = ds.clone();
        async move { dispatch::<K, V>(req, ds).await }
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })
}

pub async fn serve_durable<const K: usize, const V: usize>(
    bind: SocketAddr,
    protocol: HostProtocol,
    manager: Arc<DurableManager<K, V>>,
) -> Result<SocketAddr, Box<dyn std::error::Error + Send + Sync>> {
    let log = logger_for("manager");
    log.info_event(
        "startup",
        &[("transport", protocol_name(protocol).to_owned())],
    );
    let local = serve_host_requests::<K, V, _, _>(bind, protocol, move |request| {
        let manager = manager.clone();
        async move { dispatch_durable(request, manager).await }
    })
    .await
    .map_err(|error| -> Box<dyn std::error::Error + Send + Sync> { Box::new(error) })?;
    log.info_event(
        "listening",
        &[
            ("transport", protocol_name(protocol).to_owned()),
            ("address", local.to_string()),
        ],
    );
    Ok(local)
}

/* manager.rs ends here */

pub async fn dispatch<const K: usize, const V: usize>(
    req: HostRequest<K, V>,
    ds: Arc<dyn Datastore<K, V> + Send + Sync>,
) -> HostResponse<K, V> {
    let log = logger_for("manager");
    let operation = match &req {
        HostRequest::Ping { .. } => "ping",
        HostRequest::Get { .. } => "get",
        HostRequest::Put { .. } => "put",
        HostRequest::PutBatch { .. } => "put_batch",
        HostRequest::ApplyBatch { .. } => "apply_batch",
    };
    log.trace_event("dispatch", &[("operation", operation.to_owned())]);
    match req {
        HostRequest::Ping { request_id } => HostResponse::Pong { request_id },
        HostRequest::Get { request_id, key } => match ds.get(&key).await {
            Ok(value) => {
                log.debug_event(
                    "get",
                    &[
                        (
                            "result",
                            if value.is_some() { "hit" } else { "miss" }.to_owned(),
                        ),
                        (
                            "value_bytes",
                            value.as_ref().map_or(0, |item| item.len()).to_string(),
                        ),
                    ],
                );
                HostResponse::Get { request_id, value }
            }
            Err(error) => {
                log.error_event(
                    "backend_error",
                    &[
                        ("operation", "get".to_owned()),
                        ("error", error.to_string()),
                    ],
                );
                HostResponse::GetError {
                    request_id,
                    error: error.to_string(),
                }
            }
        },
        HostRequest::Put {
            request_id,
            key,
            value,
        } => {
            let key_bytes = key.len();
            let value_bytes = value.len();
            match ds.put(key, value).await {
                Ok(()) => {
                    log.debug_event(
                        "put",
                        &[
                            ("result", "ok".to_owned()),
                            ("key_bytes", key_bytes.to_string()),
                            ("value_bytes", value_bytes.to_string()),
                        ],
                    );
                    HostResponse::Put {
                        request_id,
                        ok: true,
                        err: None,
                    }
                }
                Err(error) => {
                    log.error_event(
                        "backend_error",
                        &[
                            ("operation", "put".to_owned()),
                            ("error", error.to_string()),
                        ],
                    );
                    HostResponse::Put {
                        request_id,
                        ok: false,
                        err: Some(error.to_string()),
                    }
                }
            }
        }
        HostRequest::PutBatch { request_id, items } => {
            let records = items.len();
            let bytes = items
                .iter()
                .map(|item| item.key.len() + item.value.len())
                .sum::<usize>();
            for KvPair { key, value } in items.iter().cloned() {
                if let Err(e) = ds.put(key, value).await {
                    log.error_event(
                        "backend_error",
                        &[
                            ("operation", "put_batch".to_owned()),
                            ("records", records.to_string()),
                            ("bytes", bytes.to_string()),
                            ("error", e.to_string()),
                        ],
                    );
                    return HostResponse::PutBatch {
                        request_id,
                        ok: false,
                        err: Some(e.to_string()),
                    };
                }
            }
            log.debug_event(
                "put_batch",
                &[
                    ("result", "ok".to_owned()),
                    ("records", records.to_string()),
                    ("bytes", bytes.to_string()),
                ],
            );
            HostResponse::PutBatch {
                request_id,
                ok: true,
                err: None,
            }
        }
        HostRequest::ApplyBatch { request_id, .. } => HostResponse::ApplyError {
            request_id,
            error: "replicated ApplyBatch requires DurableManager".into(),
        },
    }
}

pub async fn dispatch_durable<const K: usize, const V: usize>(
    request: HostRequest<K, V>,
    manager: Arc<DurableManager<K, V>>,
) -> HostResponse<K, V> {
    let operation = match &request {
        HostRequest::Ping { .. } => "ping",
        HostRequest::Get { .. } => "get",
        HostRequest::Put { .. } => "put",
        HostRequest::PutBatch { .. } => "put_batch",
        HostRequest::ApplyBatch { .. } => "apply_batch",
    };
    logger_for("manager").trace_event("dispatch", &[("operation", operation.to_owned())]);
    match request {
        HostRequest::ApplyBatch {
            request_id,
            operations,
        } => match manager.apply_batch(operations).await {
            Ok(progress) => HostResponse::Applied {
                request_id,
                progress,
            },
            Err(error) => HostResponse::ApplyError {
                request_id,
                error: error.to_string(),
            },
        },
        HostRequest::Get { request_id, key } => match manager.get(&key).await {
            Ok(value) => HostResponse::Get { request_id, value },
            Err(error) => HostResponse::GetError {
                request_id,
                error: error.to_string(),
            },
        },
        HostRequest::Put {
            request_id,
            key,
            value,
        } => match manager.put(key, value).await {
            Ok(()) => HostResponse::Put {
                request_id,
                ok: true,
                err: None,
            },
            Err(error) => HostResponse::Put {
                request_id,
                ok: false,
                err: Some(error.to_string()),
            },
        },
        HostRequest::Ping { request_id } => HostResponse::Pong { request_id },
        HostRequest::PutBatch { request_id, items } => {
            let _ = items;
            HostResponse::PutBatch {
                request_id,
                ok: false,
                err: Some(
                    "legacy PutBatch is unsupported in durable mode; use ApplyBatch".to_string(),
                ),
            }
        }
    }
}

fn protocol_name(protocol: HostProtocol) -> &'static str {
    match protocol {
        HostProtocol::Tcp => "tcp",
        HostProtocol::Rdma { .. } => "rdma",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datastore::{Datastore, DatastoreError, InMemoryDatastore};
    use chaapar_core::{ClientRequestId, OperationIdentity, ProtocolPosition, RecoverySequence};
    use tokio::sync::{oneshot, Notify};

    fn operation(sequence: u64) -> CommittedOperation<8, 8> {
        CommittedOperation {
            identity: OperationIdentity::new(
                ConfigurationEpoch(1),
                0,
                ClientRequestId {
                    client: 1,
                    sequence,
                },
                RecoverySequence::new(1, sequence),
            ),
            protocol_position: ProtocolPosition::Raft {
                term: 1,
                index: sequence,
            },
            key: [7; 8],
            value: [sequence as u8; 8],
        }
    }

    struct GatedDatastore {
        started: std::sync::Mutex<Option<oneshot::Sender<()>>>,
        release: Notify,
    }

    #[async_trait::async_trait]
    impl Datastore<8, 8> for GatedDatastore {
        async fn get(&self, _key: &[u8; 8]) -> Result<Option<[u8; 8]>, DatastoreError> {
            Ok(None)
        }

        async fn put(&self, _key: [u8; 8], _value: [u8; 8]) -> Result<(), DatastoreError> {
            if let Some(started) = self.started.lock().unwrap().take() {
                let _ = started.send(());
            }
            self.release.notified().await;
            Ok(())
        }
    }

    #[tokio::test]
    async fn get_reads_durable_value_while_apply_waits_on_datastore() {
        let dir = tempfile::tempdir().unwrap();
        let (started, started_rx) = oneshot::channel();
        let datastore = Arc::new(GatedDatastore {
            started: std::sync::Mutex::new(Some(started)),
            release: Notify::new(),
        });
        let manager =
            DurableManager::open(dir.path().join("host-recovery.log"), datastore.clone()).unwrap();

        let apply = tokio::spawn({
            let manager = manager.clone();
            async move { manager.apply_batch(vec![operation(1)]).await }
        });
        started_rx.await.unwrap();

        let get =
            tokio::time::timeout(std::time::Duration::from_secs(1), manager.get(&[7; 8])).await;
        datastore.release.notify_one();
        apply.await.unwrap().unwrap();

        assert_eq!(get.unwrap().unwrap(), Some(operation(1).value));
    }

    #[tokio::test]
    async fn get_uses_published_value_while_log_writer_owns_file() {
        let dir = tempfile::tempdir().unwrap();
        let datastore = Arc::new(crate::datastore::InMemoryDatastore::<8, 8>::new());
        let manager =
            DurableManager::open(dir.path().join("host-recovery.log"), datastore).unwrap();
        let op = operation(1);
        manager.apply_batch(vec![op.clone()]).await.unwrap();
        let _writer = manager.recovery_log.lock().await;
        let result = tokio::time::timeout(std::time::Duration::from_secs(1), manager.get(&op.key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result, Some(op.value));
    }

    #[tokio::test]
    async fn same_key_pending_operations_materialize_in_protocol_order() {
        let dir = tempfile::tempdir().unwrap();
        let datastore = Arc::new(InMemoryDatastore::<8, 8>::new());
        let manager =
            DurableManager::open(dir.path().join("host-recovery.log"), datastore.clone()).unwrap();

        manager
            .apply_batch(vec![operation(3), operation(1), operation(2)])
            .await
            .unwrap();

        assert_eq!(manager.datastore_put_count(), 3);
        assert_eq!(datastore.get(&[7; 8]).await.unwrap(), Some([3; 8]));
    }
}
