use std::sync::Arc;

use chaapar_core::{Key, Value};
use dashmap::DashMap;

use super::{Datastore, DatastoreError};

pub struct InMemoryDatastore<const K: usize, const V: usize>(Arc<DashMap<Key<K>, Value<V>>>);

impl<const K: usize, const V: usize> InMemoryDatastore<K, V> {
    pub fn new() -> Self {
        Self(Arc::new(DashMap::new()))
    }
}

impl<const K: usize, const V: usize> Default for InMemoryDatastore<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl<const K: usize, const V: usize> Datastore<K, V> for InMemoryDatastore<K, V> {
    async fn get(&self, key: &Key<K>) -> Result<Option<Value<V>>, DatastoreError> {
        Ok(self.0.get(key).map(|entry| *entry.value()))
    }

    async fn put(&self, key: Key<K>, value: Value<V>) -> Result<(), DatastoreError> {
        self.0.insert(key, value);
        Ok(())
    }
}
