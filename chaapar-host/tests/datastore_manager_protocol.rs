/* datastore_manager_protocol.rs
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

use chaapar_core::net::host::HostProtocol;
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::{
    ClientRequestId, CommittedOperation, ConfigurationEpoch, OperationIdentity, ProtocolPosition,
    RecoverySequence,
};
use chaapar_host::datastore::InMemoryDatastore;
use chaapar_host::{manager, Datastore, DatastoreClient};
use std::sync::Arc;

const K: usize = KEY_SIZE;
const V: usize = VALUE_SIZE;

fn key_from_str(s: &str) -> [u8; K] {
    let mut key = [0u8; K];
    let bytes = s.as_bytes();
    let len = bytes.len().min(K);
    key[..len].copy_from_slice(&bytes[..len]);
    key
}

fn value_from_str(s: &str) -> [u8; V] {
    let mut value = [0u8; V];
    let bytes = s.as_bytes();
    let len = bytes.len().min(V);
    value[..len].copy_from_slice(&bytes[..len]);
    value
}

#[tokio::test]
async fn datastore_manager_get_put_roundtrip() {
    let ds = Arc::new(InMemoryDatastore::<K, V>::new());
    let addr = manager::serve::<K, V>("127.0.0.1:0".parse().unwrap(), HostProtocol::Tcp, ds)
        .await
        .unwrap();

    let client = DatastoreClient::<K, V>::new(addr.to_string());
    let k = key_from_str("k1");
    let v = value_from_str("v1");
    assert!(client.get(&k).await.unwrap().is_none());
    client.put(k, v).await.unwrap();
    let out = client.get(&key_from_str("k1")).await.unwrap().unwrap();
    assert_eq!(out[..2], *b"v1");
}

#[tokio::test]
async fn datastore_manager_put_batch_roundtrip() {
    let ds = Arc::new(InMemoryDatastore::<K, V>::new());
    let addr = manager::serve::<K, V>("127.0.0.1:0".parse().unwrap(), HostProtocol::Tcp, ds)
        .await
        .unwrap();

    let client = DatastoreClient::<K, V>::new(addr.to_string());
    client
        .put_batch(vec![
            (key_from_str("a"), value_from_str("va")),
            (key_from_str("b"), value_from_str("vb")),
        ])
        .await
        .unwrap();
    let va = client.get(&key_from_str("a")).await.unwrap().unwrap();
    let vb = client.get(&key_from_str("b")).await.unwrap().unwrap();
    assert_eq!(va[..2], *b"va");
    assert_eq!(vb[..2], *b"vb");
}

#[tokio::test]
async fn direct_dispatch_rejects_replicated_apply_batch() {
    let ds = Arc::new(InMemoryDatastore::<K, V>::new());
    let operation = CommittedOperation {
        identity: OperationIdentity::new(
            ConfigurationEpoch::ZERO,
            0,
            ClientRequestId {
                client: 1,
                sequence: 1,
            },
            RecoverySequence::new(1, 1),
        ),
        protocol_position: ProtocolPosition::Raft { term: 0, index: 1 },
        key: key_from_str("replicated"),
        value: value_from_str("value"),
    };
    let response = manager::dispatch(
        chaapar_core::host_protocol::HostRequest::ApplyBatch {
            request_id: 7,
            operations: vec![operation],
        },
        ds.clone(),
    )
    .await;
    assert!(matches!(
        response,
        chaapar_core::host_protocol::HostResponse::ApplyError { request_id: 7, .. }
    ));
    assert!(ds.get(&key_from_str("replicated")).await.unwrap().is_none());
}

#[tokio::test]
async fn durable_server_applies_replicated_batch() {
    let dir = tempfile::tempdir().unwrap();
    let ds = Arc::new(InMemoryDatastore::<K, V>::new());
    let manager = chaapar_host::manager::DurableManager::open(
        dir.path().join("host-recovery.log"),
        ds.clone(),
    )
    .unwrap();
    let addr =
        manager::serve_durable::<K, V>("127.0.0.1:0".parse().unwrap(), HostProtocol::Tcp, manager)
            .await
            .unwrap();
    let client = DatastoreClient::<K, V>::new(addr.to_string());
    let key = key_from_str("replicated");
    client
        .apply_batch(vec![CommittedOperation {
            identity: OperationIdentity::new(
                ConfigurationEpoch::ZERO,
                0,
                ClientRequestId {
                    client: 1,
                    sequence: 1,
                },
                RecoverySequence::new(1, 1),
            ),
            protocol_position: ProtocolPosition::Raft { term: 0, index: 1 },
            key,
            value: value_from_str("value"),
        }])
        .await
        .unwrap();
    assert_eq!(ds.get(&key).await.unwrap(), Some(value_from_str("value")));
}

#[tokio::test]
async fn durable_server_rejects_repeated_legacy_put_batches() {
    let dir = tempfile::tempdir().unwrap();
    let ds = Arc::new(InMemoryDatastore::<K, V>::new());
    let manager = chaapar_host::manager::DurableManager::open(
        dir.path().join("host-recovery.log"),
        ds.clone(),
    )
    .unwrap();
    let addr =
        manager::serve_durable::<K, V>("127.0.0.1:0".parse().unwrap(), HostProtocol::Tcp, manager)
            .await
            .unwrap();
    let client = DatastoreClient::<K, V>::new(addr.to_string());
    let key = key_from_str("legacy-batch");

    assert!(client
        .put_batch(vec![(key, value_from_str("first"))])
        .await
        .is_err());
    assert!(client
        .put_batch(vec![(key, value_from_str("second"))])
        .await
        .is_err());
    assert_eq!(ds.get(&key).await.unwrap(), None);
}

/* datastore_manager_protocol.rs ends here */
