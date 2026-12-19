use chaapar_core::{Key, Value};
use tokio::task;

use super::{Datastore, DatastoreError};

pub struct MemcachedDatastore {
    url: String,
}

impl MemcachedDatastore {
    pub fn new(url: impl Into<String>) -> Self {
        Self { url: url.into() }
    }
}

#[async_trait::async_trait]
impl<const K: usize, const V: usize> Datastore<K, V> for MemcachedDatastore {
    async fn get(&self, key: &Key<K>) -> Result<Option<Value<V>>, DatastoreError> {
        let key_owned = key.to_vec();
        let url = self.url.clone();
        task::spawn_blocking(move || -> Result<Option<Value<V>>, DatastoreError> {
            let client = memcache::Client::connect(url.as_str())
                .map_err(|e| DatastoreError::Memcache(e.to_string()))?;
            let key_str = hex::encode(&key_owned);
            let val: Option<Vec<u8>> = client
                .get(key_str.as_str())
                .map_err(|e| DatastoreError::Memcache(e.to_string()))?;
            match val {
                Some(v) => {
                    let len = v.len();
                    if len != V {
                        return Err(DatastoreError::InvalidLength(len));
                    }
                    let mut out = [0u8; V];
                    out.copy_from_slice(&v);
                    Ok(Some(out))
                }
                None => Ok(None),
            }
        })
        .await
        .map_err(|e| DatastoreError::Memcache(format!("join: {e}")))?
    }

    async fn put(&self, key: Key<K>, value: Value<V>) -> Result<(), DatastoreError> {
        let url = self.url.clone();
        task::spawn_blocking(move || -> Result<(), DatastoreError> {
            let client = memcache::Client::connect(url.as_str())
                .map_err(|e| DatastoreError::Memcache(e.to_string()))?;
            let key_str = hex::encode(key);
            client
                .set(key_str.as_str(), &value[..], 0)
                .map_err(|e| DatastoreError::Memcache(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| DatastoreError::Memcache(format!("join: {e}")))?
    }
}
