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

use async_trait::async_trait;
use chaapar_core::waverunner_protocol::{
    WaverunnerAppend, WaverunnerHostEvent, WaverunnerHostResponse, WaverunnerOperation,
};
use chaapar_host::waverunner_manager::WaverunnerHostManager;
use chaapar_host::{Datastore, DatastoreError, InMemoryDatastore};
use std::sync::Arc;

const K: usize = 8;
const V: usize = 47;

fn append(index: u64, operation: WaverunnerOperation<K, V>) -> WaverunnerHostEvent<K, V> {
    append_on(0, index, operation)
}

fn append_on(
    shard: u32,
    index: u64,
    operation: WaverunnerOperation<K, V>,
) -> WaverunnerHostEvent<K, V> {
    WaverunnerHostEvent::Append(WaverunnerAppend {
        shard,
        term: 1,
        leader_id: 1,
        index,
        prev_log_index: index - 1,
        prev_log_term: 1,
        leader_commit: 0,
        operation,
    })
}

fn put(request_id: u64) -> WaverunnerOperation<K, V> {
    WaverunnerOperation::Put {
        request_id,
        key: [1; K],
        value: [9; V],
    }
}

fn get(request_id: u64) -> WaverunnerOperation<K, V> {
    WaverunnerOperation::Get {
        request_id,
        key: [1; K],
    }
}

#[tokio::test]
async fn append_alone_does_not_mutate_datastore() {
    let datastore = Arc::new(InMemoryDatastore::<K, V>::new());
    let mut manager = WaverunnerHostManager::new(datastore.clone());

    assert!(manager.handle(append(1, put(1))).await.unwrap().is_empty());
    assert_eq!(datastore.get(&[1; K]).await.unwrap(), None);
}

#[tokio::test]
async fn commit_applies_put_before_committed_get() {
    let datastore = Arc::new(InMemoryDatastore::<K, V>::new());
    let mut manager = WaverunnerHostManager::new(datastore);
    manager.handle(append(1, put(1))).await.unwrap();
    manager.handle(append(2, get(2))).await.unwrap();

    let responses: Vec<WaverunnerHostResponse<V>> = manager
        .handle(WaverunnerHostEvent::Commit {
            shard: 0,
            commit_index: 2,
        })
        .await
        .unwrap();
    match responses.into_iter().next() {
        Some(WaverunnerHostResponse::GetResult {
            request_id,
            append_index,
            value,
        }) => {
            assert_eq!(request_id, 2);
            assert_eq!(append_index, 2);
            assert_eq!(value, Some([9; V]));
        }
        other => panic!("unexpected host response: {other:?}"),
    }
}

struct FailingDatastore;

#[async_trait]
impl Datastore<K, V> for FailingDatastore {
    async fn get(&self, _key: &[u8; K]) -> Result<Option<[u8; V]>, DatastoreError> {
        Err(DatastoreError::Remote("unavailable".into()))
    }

    async fn put(&self, _key: [u8; K], _value: [u8; V]) -> Result<(), DatastoreError> {
        Err(DatastoreError::Remote("unavailable".into()))
    }
}

#[tokio::test]
async fn datastore_errors_become_host_errors() {
    let mut manager = WaverunnerHostManager::new(Arc::new(FailingDatastore));
    manager.handle(append(1, get(7))).await.unwrap();

    let responses = manager
        .handle(WaverunnerHostEvent::Commit {
            shard: 0,
            commit_index: 1,
        })
        .await
        .unwrap();
    assert!(matches!(
        responses.into_iter().next(),
        Some(WaverunnerHostResponse::HostError {
            request_id: 7,
            append_index: 1,
            ..
        })
    ));
}

#[tokio::test]
async fn host_commit_indexes_are_independent_per_shard() {
    let datastore = Arc::new(InMemoryDatastore::<K, V>::new());
    let mut manager = WaverunnerHostManager::new(datastore.clone());
    manager.handle(append_on(0, 1, put(1))).await.unwrap();
    manager
        .handle(append_on(
            1,
            1,
            WaverunnerOperation::Put {
                request_id: 2,
                key: [2; K],
                value: [8; V],
            },
        ))
        .await
        .unwrap();

    manager
        .handle(WaverunnerHostEvent::Commit {
            shard: 1,
            commit_index: 1,
        })
        .await
        .unwrap();
    assert_eq!(datastore.get(&[2; K]).await.unwrap(), Some([8; V]));
    assert_eq!(datastore.get(&[1; K]).await.unwrap(), None);

    manager
        .handle(WaverunnerHostEvent::Commit {
            shard: 0,
            commit_index: 1,
        })
        .await
        .unwrap();
    assert_eq!(datastore.get(&[1; K]).await.unwrap(), Some([9; V]));
}
