/* remote.rs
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

use crate::datastore::{Datastore, DatastoreError};
use chaapar_core::host_protocol::{HostRequest, HostResponse, KvPair};
use chaapar_core::net::host::{HostClientConfig, HostNetClient};
use chaapar_core::{CommittedOperation, Key, MaterializationProgress, Value};
use std::sync::atomic::{AtomicU64, Ordering};

pub struct DatastoreClient<const K: usize, const V: usize> {
    client: HostNetClient<K, V>,
    next_id: AtomicU64,
}

impl<const K: usize, const V: usize> DatastoreClient<K, V> {
    pub fn new(addr: impl Into<String>) -> Self {
        Self::with_config(HostClientConfig::tcp(addr))
    }

    pub fn with_config(config: HostClientConfig) -> Self {
        Self {
            client: HostNetClient::with_config(config),
            next_id: AtomicU64::new(1),
        }
    }

    pub async fn connect_with_config(config: HostClientConfig) -> Result<Self, DatastoreError> {
        let client = HostNetClient::connect_with_config(config)
            .await
            .map_err(|e| DatastoreError::Remote(e.to_string()))?;
        Ok(Self {
            client,
            next_id: AtomicU64::new(1),
        })
    }

    async fn roundtrip(
        &self,
        req: HostRequest<K, V>,
    ) -> Result<HostResponse<K, V>, DatastoreError> {
        self.client
            .roundtrip(req)
            .await
            .map_err(|e| DatastoreError::Remote(e.to_string()))
    }
}

#[async_trait::async_trait]
impl<const K: usize, const V: usize> Datastore<K, V> for DatastoreClient<K, V> {
    async fn get(&self, key: &Key<K>) -> Result<Option<Value<V>>, DatastoreError> {
        let request_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let resp = self
            .roundtrip(HostRequest::Get {
                request_id,
                key: *key,
            })
            .await?;
        match resp {
            HostResponse::Get {
                request_id: rid,
                value,
            } if rid == request_id => Ok(value),
            HostResponse::GetError {
                request_id: rid,
                error,
            } if rid == request_id => Err(DatastoreError::Remote(error)),
            _ => Err(DatastoreError::Remote("protocol mismatch".to_string())),
        }
    }

    async fn put(&self, key: Key<K>, value: Value<V>) -> Result<(), DatastoreError> {
        let request_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let resp = self
            .roundtrip(HostRequest::Put {
                request_id,
                key,
                value,
            })
            .await?;
        match resp {
            HostResponse::Put {
                request_id: rid,
                ok: true,
                ..
            } if rid == request_id => Ok(()),
            HostResponse::Put {
                request_id: rid,
                ok: false,
                err,
            } if rid == request_id => Err(DatastoreError::Remote(
                err.unwrap_or_else(|| "put failed".to_string()),
            )),
            _ => Err(DatastoreError::Remote("protocol mismatch".to_string())),
        }
    }
}

impl<const K: usize, const V: usize> DatastoreClient<K, V> {
    pub async fn put_batch(&self, items: Vec<(Key<K>, Value<V>)>) -> Result<(), DatastoreError> {
        let request_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let resp = self
            .roundtrip(HostRequest::PutBatch {
                request_id,
                items: items
                    .into_iter()
                    .map(|(key, value)| KvPair { key, value })
                    .collect(),
            })
            .await?;
        match resp {
            HostResponse::PutBatch {
                request_id: rid,
                ok: true,
                ..
            } if rid == request_id => Ok(()),
            HostResponse::PutBatch {
                request_id: rid,
                ok: false,
                err,
            } if rid == request_id => Err(DatastoreError::Remote(
                err.unwrap_or_else(|| "put_batch failed".to_string()),
            )),
            _ => Err(DatastoreError::Remote("protocol mismatch".to_string())),
        }
    }

    pub async fn apply_batch(
        &self,
        operations: Vec<CommittedOperation<K, V>>,
    ) -> Result<Vec<MaterializationProgress>, DatastoreError> {
        let fallback = operations.clone();
        let request_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        match self
            .roundtrip(HostRequest::ApplyBatch {
                request_id,
                operations,
            })
            .await?
        {
            HostResponse::Applied {
                request_id: rid,
                progress,
            } if rid == request_id => Ok(progress),
            HostResponse::ApplyError { error, .. }
                if error == "replicated ApplyBatch requires DurableManager" =>
            {
                self.put_batch(
                    fallback
                        .iter()
                        .map(|operation| (operation.key, operation.value))
                        .collect(),
                )
                .await?;
                Ok(fallback
                    .iter()
                    .map(|operation| MaterializationProgress {
                        epoch: operation.identity.epoch,
                        shard: operation.identity.shard,
                        contiguous_index: operation.identity.recovery.sequence,
                    })
                    .collect())
            }
            HostResponse::ApplyError {
                request_id: rid,
                error,
            } if rid == request_id => Err(DatastoreError::Remote(error)),
            _ => Err(DatastoreError::Remote("protocol mismatch".to_string())),
        }
    }
}

/* remote.rs ends here */
