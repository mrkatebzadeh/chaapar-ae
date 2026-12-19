use chaapar_core::{Key, Value};
use std::collections::HashMap;
use std::sync::Arc;
use thiserror::Error;

pub mod in_memory;
pub mod memcached;
pub mod redis;
pub mod tikv;

pub use in_memory::InMemoryDatastore;
pub use memcached::MemcachedDatastore;
pub use redis::RedisDatastore;
pub use tikv::TiKvDatastore;

pub type DynDatastore<const K: usize, const V: usize> = Arc<dyn Datastore<K, V> + Send + Sync>;

#[derive(Debug, Error)]
pub enum DatastoreError {
    #[error("redis error: {0}")]
    Redis(String),
    #[error("memcache error: {0}")]
    Memcache(String),
    #[error("tikv error: {0}")]
    TiKv(String),
    #[error("remote datastore error: {0}")]
    Remote(String),
    #[error("invalid value length: {0}")]
    InvalidLength(usize),
    #[error("unsupported datastore backend: {0}")]
    UnsupportedBackend(String),
}

#[async_trait::async_trait]
pub trait Datastore<const K: usize, const V: usize>: Send + Sync {
    async fn get(&self, key: &Key<K>) -> Result<Option<Value<V>>, DatastoreError>;
    async fn put(&self, key: Key<K>, value: Value<V>) -> Result<(), DatastoreError>;
}

#[derive(Debug, Clone)]
pub struct BackendOptions {
    kind: String,
    options: HashMap<String, String>,
}

impl BackendOptions {
    pub fn kind(&self) -> &str {
        &self.kind
    }

    pub fn option(&self, key: &str) -> Option<&str> {
        self.options.get(key).map(|s| s.as_str())
    }

    pub fn from_env() -> Self {
        let kind = std::env::var("CHAAPAR_DATASTORE").unwrap_or_else(|_| "memory".to_string());
        let mut options = HashMap::new();
        if let Ok(url) = std::env::var("REDIS_URL") {
            options.insert("redis_url".into(), url);
        }
        if let Ok(url) = std::env::var("MEMCACHED_URL") {
            options.insert("memcached_url".into(), url);
        }
        if let Ok(url) = std::env::var("TIKV_PD_URL") {
            options.insert("pd_url".into(), url);
        }
        Self { kind, options }
    }
}

impl From<&crate::config::Backend> for BackendOptions {
    fn from(cfg: &crate::config::Backend) -> Self {
        Self {
            kind: cfg.kind.clone(),
            options: cfg.options_map(),
        }
    }
}

pub async fn from_backend_options<const K: usize, const V: usize>(
    options: &BackendOptions,
) -> Result<DynDatastore<K, V>, DatastoreError> {
    match options.kind() {
        "redis" => {
            let url = options.option("redis_url").unwrap_or("redis://127.0.0.1/");
            let ds = RedisDatastore::connect(url).await?;
            Ok(Arc::new(ds))
        }
        "memcached" => {
            let url = options
                .option("memcached_url")
                .unwrap_or("memcache://127.0.0.1:11211");
            Ok(Arc::new(MemcachedDatastore::new(url)))
        }
        "tikv" => {
            let pd_url = options.option("pd_url").unwrap_or("127.0.0.1:2379");
            let ds = TiKvDatastore::connect(pd_url).await?;
            Ok(Arc::new(ds))
        }
        "memory" | "in-memory" => Ok(Arc::new(InMemoryDatastore::<K, V>::new())),
        other => Err(DatastoreError::UnsupportedBackend(other.to_string())),
    }
}

pub async fn from_backend_config<const K: usize, const V: usize>(
    backend: &crate::config::Backend,
) -> Result<DynDatastore<K, V>, DatastoreError> {
    let options = BackendOptions::from(backend);
    from_backend_options::<K, V>(&options).await
}

pub async fn from_env<const K: usize, const V: usize>() -> Result<DynDatastore<K, V>, DatastoreError>
{
    let options = BackendOptions::from_env();
    from_backend_options::<K, V>(&options).await
}

#[cfg(test)]
mod tests {
    use super::*;

    const K: usize = 2;
    const V: usize = 2;

    #[tokio::test]
    async fn in_memory_roundtrip() {
        let ds = InMemoryDatastore::<K, V>::new();
        let k = *b"fo";
        let v = *b"ba";
        assert!(ds.get(&k).await.unwrap().is_none());
        ds.put(k, v).await.unwrap();
        assert_eq!(ds.get(&k).await.unwrap(), Some(v));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn from_env_defaults_to_memory() {
        std::env::remove_var("CHAAPAR_DATASTORE");
        std::env::remove_var("REDIS_URL");
        std::env::remove_var("MEMCACHED_URL");

        let ds = from_env::<K, V>().await.unwrap();
        let k = *b"fo";
        let v = *b"ba";
        ds.put(k, v).await.unwrap();
        assert_eq!(ds.get(&k).await.unwrap(), Some(v));
    }
}
