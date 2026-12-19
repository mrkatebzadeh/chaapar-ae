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

use super::{Datastore, DatastoreError};
use chaapar_core::{Key, Value};
use tikv_client::RawClient;

pub struct TiKvDatastore {
    client: RawClient,
}

impl TiKvDatastore {
    pub async fn connect(pd_url: &str) -> Result<Self, DatastoreError> {
        let client = RawClient::new(vec![pd_url.to_owned()])
            .await
            .map_err(|error| DatastoreError::TiKv(error.to_string()))?;
        Ok(Self { client })
    }
}

#[async_trait::async_trait]
impl<const K: usize, const V: usize> Datastore<K, V> for TiKvDatastore {
    async fn get(&self, key: &Key<K>) -> Result<Option<Value<V>>, DatastoreError> {
        let value = self
            .client
            .get(key.to_vec())
            .await
            .map_err(|error| DatastoreError::TiKv(error.to_string()))?;
        value
            .map(|bytes| {
                let len = bytes.len();
                if len != V {
                    return Err(DatastoreError::InvalidLength(len));
                }
                let mut value = [0; V];
                value.copy_from_slice(&bytes);
                Ok(value)
            })
            .transpose()
    }

    async fn put(&self, key: Key<K>, value: Value<V>) -> Result<(), DatastoreError> {
        self.client
            .put(key.to_vec(), value.to_vec())
            .await
            .map_err(|error| DatastoreError::TiKv(error.to_string()))
    }
}
