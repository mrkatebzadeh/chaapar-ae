/* unix_backend.rs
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

use crate::datastore::{Datastore, DatastoreError};
use chaapar_core::framing::{read_frame, write_frame};
use chaapar_core::host_protocol::KvPair;
use chaapar_core::logging::logger_for;
use chaapar_core::{Key, Value};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thiserror::Error;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{oneshot, Mutex};

#[derive(Debug, Error)]
pub enum UnixBackendError {
    #[error("unix socket I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("unix backend protocol error: {0}")]
    Protocol(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum BackendRequest<const K: usize, const V: usize> {
    Get {
        #[serde(with = "chaapar_core::types::serde_byte_array")]
        key: Key<K>,
    },
    Put {
        #[serde(with = "chaapar_core::types::serde_byte_array")]
        key: Key<K>,
        #[serde(with = "chaapar_core::types::serde_byte_array")]
        value: Value<V>,
    },
    PutBatch {
        items: Vec<KvPair<K, V>>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum BackendResponse<const V: usize> {
    Get {
        #[serde(with = "chaapar_core::types::serde_option_byte_array")]
        value: Option<Value<V>>,
        error: Option<String>,
    },
    Put {
        error: Option<String>,
    },
    PutBatch {
        error: Option<String>,
    },
}

pub struct UnixBackendServer {
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
    path: PathBuf,
}

impl UnixBackendServer {
    pub async fn shutdown(mut self) {
        let log = logger_for("unix_backend");
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
        let _ = std::fs::remove_file(self.path);
        log.info_event("shutdown", &[]);
    }
}

pub async fn spawn_unix_backend<const K: usize, const V: usize>(
    path: impl AsRef<Path>,
    datastore: Arc<dyn Datastore<K, V> + Send + Sync>,
) -> Result<UnixBackendServer, UnixBackendError> {
    let log = logger_for("unix_backend");
    let path = path.as_ref().to_path_buf();
    let _ = std::fs::remove_file(&path);
    let listener = UnixListener::bind(&path).map_err(|error| {
        log.error_event(
            "bind_error",
            &[
                ("address", path.display().to_string()),
                ("error", error.to_string()),
            ],
        );
        error
    })?;
    log.info_event("listening", &[("address", path.display().to_string())]);
    let (stop, mut stop_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                result = listener.accept() => {
                    match result {
                        Ok((stream, _)) => {
                            let datastore = datastore.clone();
                            let connection_log = log;
                            tokio::spawn(async move {
                                if let Err(error) = handle_connection(stream, datastore).await {
                                    connection_log.error_event("connection_error", &[("error", error.to_string())]);
                                }
                            });
                        }
                        Err(error) => {
                            log.error_event("accept_error", &[("error", error.to_string())]);
                            break;
                        }
                    }
                }
            }
        }
    });
    Ok(UnixBackendServer {
        stop: Some(stop),
        task: Some(task),
        path,
    })
}

async fn handle_connection<const K: usize, const V: usize>(
    mut stream: UnixStream,
    datastore: Arc<dyn Datastore<K, V> + Send + Sync>,
) -> Result<(), UnixBackendError> {
    let log = logger_for("unix_backend");
    loop {
        let frame = match read_frame(&mut stream).await {
            Ok(frame) => frame,
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let request: BackendRequest<K, V> = bincode::deserialize(&frame)
            .map_err(|error| UnixBackendError::Protocol(error.to_string()))?;
        let operation = match &request {
            BackendRequest::Get { .. } => "get",
            BackendRequest::Put { .. } => "put",
            BackendRequest::PutBatch { .. } => "put_batch",
        };
        log.trace_event(
            "dispatch",
            &[
                ("operation", operation.to_owned()),
                ("request_bytes", frame.len().to_string()),
            ],
        );
        let response = match request {
            BackendRequest::Get { key } => match datastore.get(&key).await {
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
                    BackendResponse::Get { value, error: None }
                }
                Err(error) => {
                    log.error_event(
                        "backend_error",
                        &[
                            ("operation", "get".to_owned()),
                            ("error", error.to_string()),
                        ],
                    );
                    BackendResponse::Get {
                        value: None,
                        error: Some(error.to_string()),
                    }
                }
            },
            BackendRequest::Put { key, value } => {
                let key_bytes = key.len();
                let value_bytes = value.len();
                let error = datastore.put(key, value).await.err();
                match error {
                    None => log.debug_event(
                        "put",
                        &[
                            ("result", "ok".to_owned()),
                            ("key_bytes", key_bytes.to_string()),
                            ("value_bytes", value_bytes.to_string()),
                        ],
                    ),
                    Some(ref error) => log.error_event(
                        "backend_error",
                        &[
                            ("operation", "put".to_owned()),
                            ("error", error.to_string()),
                        ],
                    ),
                }
                BackendResponse::Put {
                    error: error.map(|error| error.to_string()),
                }
            }
            BackendRequest::PutBatch { items } => {
                let records = items.len();
                let bytes = items
                    .iter()
                    .map(|item| item.key.len() + item.value.len())
                    .sum::<usize>();
                let mut error = None;
                for KvPair { key, value } in items {
                    if let Err(err) = datastore.put(key, value).await {
                        error = Some(err.to_string());
                        break;
                    }
                }
                match &error {
                    None => log.debug_event(
                        "put_batch",
                        &[
                            ("result", "ok".to_owned()),
                            ("records", records.to_string()),
                            ("bytes", bytes.to_string()),
                        ],
                    ),
                    Some(error) => log.error_event(
                        "backend_error",
                        &[
                            ("operation", "put_batch".to_owned()),
                            ("records", records.to_string()),
                            ("bytes", bytes.to_string()),
                            ("error", error.clone()),
                        ],
                    ),
                }
                BackendResponse::PutBatch { error }
            }
        };
        let encoded = bincode::serialize(&response)
            .map_err(|error| UnixBackendError::Protocol(error.to_string()))?;
        write_frame(&mut stream, &encoded).await?;
    }
}

pub struct UnixDatastoreClient<const K: usize, const V: usize> {
    stream: Mutex<UnixStream>,
}

impl<const K: usize, const V: usize> UnixDatastoreClient<K, V> {
    pub async fn connect(path: impl AsRef<Path>) -> Result<Self, DatastoreError> {
        Ok(Self {
            stream: Mutex::new(
                UnixStream::connect(path)
                    .await
                    .map_err(|error| DatastoreError::Remote(error.to_string()))?,
            ),
        })
    }

    async fn roundtrip(
        &self,
        request: BackendRequest<K, V>,
    ) -> Result<BackendResponse<V>, DatastoreError> {
        let encoded = bincode::serialize(&request)
            .map_err(|error| DatastoreError::Remote(error.to_string()))?;
        let mut stream = self.stream.lock().await;
        write_frame(&mut *stream, &encoded)
            .await
            .map_err(|error| DatastoreError::Remote(error.to_string()))?;
        let frame = read_frame(&mut *stream)
            .await
            .map_err(|error| DatastoreError::Remote(error.to_string()))?;
        bincode::deserialize(&frame).map_err(|error| DatastoreError::Remote(error.to_string()))
    }

    pub async fn get(&self, key: &Key<K>) -> Result<Option<Value<V>>, DatastoreError> {
        match self.roundtrip(BackendRequest::Get { key: *key }).await? {
            BackendResponse::Get { value, error: None } => Ok(value),
            BackendResponse::Get {
                error: Some(error), ..
            } => Err(DatastoreError::Remote(error)),
            _ => Err(DatastoreError::Remote("protocol mismatch".into())),
        }
    }

    pub async fn put(&self, key: Key<K>, value: Value<V>) -> Result<(), DatastoreError> {
        match self.roundtrip(BackendRequest::Put { key, value }).await? {
            BackendResponse::Put { error: None } => Ok(()),
            BackendResponse::Put { error: Some(error) } => Err(DatastoreError::Remote(error)),
            _ => Err(DatastoreError::Remote("protocol mismatch".into())),
        }
    }

    pub async fn put_batch(&self, items: Vec<(Key<K>, Value<V>)>) -> Result<(), DatastoreError> {
        match self
            .roundtrip(BackendRequest::PutBatch {
                items: items
                    .into_iter()
                    .map(|(key, value)| KvPair { key, value })
                    .collect(),
            })
            .await?
        {
            BackendResponse::PutBatch { error: None } => Ok(()),
            BackendResponse::PutBatch { error: Some(error) } => Err(DatastoreError::Remote(error)),
            _ => Err(DatastoreError::Remote("protocol mismatch".into())),
        }
    }
}

#[async_trait::async_trait]
impl<const K: usize, const V: usize> Datastore<K, V> for UnixDatastoreClient<K, V> {
    async fn get(&self, key: &Key<K>) -> Result<Option<Value<V>>, DatastoreError> {
        Self::get(self, key).await
    }

    async fn put(&self, key: Key<K>, value: Value<V>) -> Result<(), DatastoreError> {
        Self::put(self, key, value).await
    }
}

/* unix_backend.rs ends here */
