use chaapar_core::{Key, Value};
use tokio::sync::Mutex;

use super::{Datastore, DatastoreError};

pub struct RedisDatastore {
    manager: Mutex<redis::aio::ConnectionManager>,
}

impl RedisDatastore {
    pub async fn connect(url: &str) -> Result<Self, DatastoreError> {
        let client = redis::Client::open(url).map_err(|e| DatastoreError::Redis(e.to_string()))?;
        let manager = redis::aio::ConnectionManager::new(client)
            .await
            .map_err(|e| DatastoreError::Redis(e.to_string()))?;
        Ok(Self {
            manager: Mutex::new(manager),
        })
    }
}

#[async_trait::async_trait]
impl<const K: usize, const V: usize> Datastore<K, V> for RedisDatastore {
    async fn get(&self, key: &Key<K>) -> Result<Option<Value<V>>, DatastoreError> {
        use redis::AsyncCommands;

        let mut mgr = self.manager.lock().await;
        let val: Option<Vec<u8>> = mgr
            .get(key.as_slice())
            .await
            .map_err(|e| DatastoreError::Redis(e.to_string()))?;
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
    }

    async fn put(&self, key: Key<K>, value: Value<V>) -> Result<(), DatastoreError> {
        use redis::AsyncCommands;

        let mut mgr = self.manager.lock().await;
        mgr.set::<_, _, ()>(key.as_slice(), value.as_slice())
            .await
            .map_err(|e| DatastoreError::Redis(e.to_string()))?;
        Ok(())
    }
}
