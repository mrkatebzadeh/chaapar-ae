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

use crate::datastore::Datastore;
use chaapar_core::logging::logger_for;
use chaapar_core::net::waverunner_host::{
    read_host_event, write_host_response, WaverunnerFrameError,
};
use chaapar_core::waverunner_protocol::{
    WaverunnerHostEvent, WaverunnerHostResponse, WaverunnerOperation,
};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

#[derive(Debug, Error)]
pub enum WaverunnerManagerError {
    #[error("waverunner host framing failed: {0}")]
    Frame(#[from] WaverunnerFrameError),
    #[error("missing committed Waverunner operation at index {0}")]
    MissingOperation(u64),
}

pub struct WaverunnerHostManager<const K: usize, const V: usize> {
    datastore: Arc<dyn Datastore<K, V> + Send + Sync>,
    pending: BTreeMap<(u32, u64), WaverunnerOperation<K, V>>,
    applied_index: BTreeMap<u32, u64>,
}

impl<const K: usize, const V: usize> WaverunnerHostManager<K, V> {
    pub fn new(datastore: Arc<dyn Datastore<K, V> + Send + Sync>) -> Self {
        Self {
            datastore,
            pending: BTreeMap::new(),
            applied_index: BTreeMap::new(),
        }
    }

    pub async fn handle(
        &mut self,
        event: WaverunnerHostEvent<K, V>,
    ) -> Result<Vec<WaverunnerHostResponse<V>>, WaverunnerManagerError> {
        let operation = match &event {
            WaverunnerHostEvent::Append(_) => "append",
            WaverunnerHostEvent::Commit { .. } => "commit",
        };
        logger_for("waverunner_manager")
            .trace_event("dispatch", &[("operation", operation.to_owned())]);
        match event {
            WaverunnerHostEvent::Append(append) => {
                self.pending
                    .insert((append.shard, append.index), append.operation);
                Ok(Vec::new())
            }
            WaverunnerHostEvent::Commit {
                shard,
                commit_index,
            } => self.commit(shard, commit_index).await,
        }
    }

    async fn commit(
        &mut self,
        shard: u32,
        commit_index: u64,
    ) -> Result<Vec<WaverunnerHostResponse<V>>, WaverunnerManagerError> {
        let mut responses = Vec::new();
        while self.applied_index.get(&shard).copied().unwrap_or(0) < commit_index {
            let index = self.applied_index.get(&shard).copied().unwrap_or(0) + 1;
            let operation = self
                .pending
                .get(&(shard, index))
                .cloned()
                .ok_or(WaverunnerManagerError::MissingOperation(index))?;
            let is_put = matches!(&operation, WaverunnerOperation::Put { .. });
            if let Some(response) = self.apply(index, operation).await {
                if is_put && matches!(&response, WaverunnerHostResponse::HostError { .. }) {
                    responses.push(response);
                    break;
                }
                responses.push(response);
            }
            self.pending.remove(&(shard, index));
            self.applied_index.insert(shard, index);
        }
        Ok(responses)
    }

    async fn apply(
        &self,
        append_index: u64,
        operation: WaverunnerOperation<K, V>,
    ) -> Option<WaverunnerHostResponse<V>> {
        let log = logger_for("waverunner_manager");
        match operation {
            WaverunnerOperation::Put {
                request_id,
                key,
                value,
            } => {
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
                        None
                    }
                    Err(error) => {
                        log.error_event(
                            "backend_error",
                            &[
                                ("operation", "put".to_owned()),
                                ("error", error.to_string()),
                            ],
                        );
                        Some(WaverunnerHostResponse::HostError {
                            request_id,
                            append_index,
                            message: error.to_string(),
                        })
                    }
                }
            }
            WaverunnerOperation::Get { request_id, key } => match self.datastore.get(&key).await {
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
                    Some(WaverunnerHostResponse::GetResult {
                        request_id,
                        append_index,
                        value,
                    })
                }
                Err(error) => {
                    log.error_event(
                        "backend_error",
                        &[
                            ("operation", "get".to_owned()),
                            ("error", error.to_string()),
                        ],
                    );
                    Some(WaverunnerHostResponse::HostError {
                        request_id,
                        append_index,
                        message: error.to_string(),
                    })
                }
            },
        }
    }
}

pub async fn serve<const K: usize, const V: usize>(
    bind: SocketAddr,
    datastore: Arc<dyn Datastore<K, V> + Send + Sync>,
) -> Result<SocketAddr, WaverunnerManagerError> {
    let log = logger_for("waverunner_manager");
    log.info_event("startup", &[]);
    let listener = TcpListener::bind(bind)
        .await
        .map_err(WaverunnerFrameError::from)?;
    let local = listener.local_addr().map_err(WaverunnerFrameError::from)?;
    log.info_event("listening", &[("address", local.to_string())]);
    let manager = Arc::new(Mutex::new(WaverunnerHostManager::new(datastore)));
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let manager = manager.clone();
                    let connection_log = log;
                    tokio::spawn(async move {
                        if let Err(error) = handle_connection(stream, manager).await {
                            connection_log
                                .error_event("connection_error", &[("error", error.to_string())]);
                        }
                    });
                }
                Err(error) => {
                    log.error_event("accept_error", &[("error", error.to_string())]);
                    break;
                }
            }
        }
    });
    Ok(local)
}

pub async fn handle_connection<S, const K: usize, const V: usize>(
    mut stream: S,
    manager: Arc<Mutex<WaverunnerHostManager<K, V>>>,
) -> Result<(), WaverunnerManagerError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        let event = match read_host_event::<_, K, V>(&mut stream).await {
            Ok(event) => event,
            Err(WaverunnerFrameError::Io(error))
                if error.kind() == std::io::ErrorKind::UnexpectedEof =>
            {
                return Ok(())
            }
            Err(error) => return Err(error.into()),
        };
        let responses = manager.lock().await.handle(event).await?;
        for response in responses {
            write_host_response(&mut stream, &response).await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datastore::DatastoreError;
    use chaapar_core::waverunner_protocol::WaverunnerAppend;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct FailOnceDatastore {
        failed: AtomicBool,
        put_attempts: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Datastore<1, 1> for FailOnceDatastore {
        async fn get(&self, _key: &[u8; 1]) -> Result<Option<[u8; 1]>, DatastoreError> {
            Ok(None)
        }

        async fn put(&self, _key: [u8; 1], _value: [u8; 1]) -> Result<(), DatastoreError> {
            self.put_attempts.fetch_add(1, Ordering::SeqCst);
            if !self.failed.swap(true, Ordering::SeqCst) {
                Err(DatastoreError::Remote("transient PUT failure".to_owned()))
            } else {
                Ok(())
            }
        }
    }

    #[tokio::test]
    async fn failed_put_remains_pending_and_retries_on_next_commit() {
        let datastore = Arc::new(FailOnceDatastore {
            failed: AtomicBool::new(false),
            put_attempts: AtomicUsize::new(0),
        });
        let mut manager = WaverunnerHostManager::new(datastore.clone());
        manager
            .handle(WaverunnerHostEvent::Append(WaverunnerAppend {
                shard: 1,
                term: 1,
                leader_id: 1,
                index: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                leader_commit: 1,
                operation: WaverunnerOperation::Put {
                    request_id: 7,
                    key: [1],
                    value: [2],
                },
            }))
            .await
            .unwrap();

        let responses = manager
            .handle(WaverunnerHostEvent::Commit {
                shard: 1,
                commit_index: 1,
            })
            .await
            .unwrap();
        assert!(matches!(
            responses.as_slice(),
            [WaverunnerHostResponse::HostError {
                request_id: 7,
                append_index: 1,
                message,
            }] if message.contains("transient PUT failure")
        ));
        assert!(manager.pending.contains_key(&(1, 1)));
        assert_eq!(manager.applied_index.get(&1), None);

        let responses = manager
            .handle(WaverunnerHostEvent::Commit {
                shard: 1,
                commit_index: 1,
            })
            .await
            .unwrap();
        assert!(responses.is_empty());
        assert!(!manager.pending.contains_key(&(1, 1)));
        assert_eq!(manager.applied_index.get(&1), Some(&1));
        assert_eq!(datastore.put_attempts.load(Ordering::SeqCst), 2);
    }
}
