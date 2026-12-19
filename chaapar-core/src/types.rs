/* types.rs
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

use crate::semantics::{ClientRequestId, ConfigurationEpoch};
use serde::{Deserialize, Serialize};

pub type NodeId = u64;

pub type Key<const K: usize> = [u8; K];
pub type Value<const V: usize> = [u8; V];

pub mod serde_byte_array {
    use serde::de::Error;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S, const N: usize>(bytes: &[u8; N], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_bytes(bytes)
    }

    pub fn deserialize<'de, D, const N: usize>(deserializer: D) -> Result<[u8; N], D::Error>
    where
        D: Deserializer<'de>,
    {
        let data: Vec<u8> = Vec::deserialize(deserializer)?;
        if data.len() != N {
            return Err(D::Error::custom(format!(
                "expected {N} bytes, got {}",
                data.len()
            )));
        }
        let mut out = [0u8; N];
        out.copy_from_slice(&data);
        Ok(out)
    }
}

/* types.rs ends here */

pub mod serde_option_byte_array {
    use serde::de::Error;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S, const N: usize>(
        value: &Option<[u8; N]>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(bytes) => serializer.serialize_some(&bytes[..]),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D, const N: usize>(deserializer: D) -> Result<Option<[u8; N]>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let data: Option<Vec<u8>> = Option::deserialize(deserializer)?;
        match data {
            Some(data) => {
                if data.len() != N {
                    return Err(D::Error::custom(format!(
                        "expected {N} bytes, got {}",
                        data.len()
                    )));
                }
                let mut out = [0u8; N];
                out.copy_from_slice(&data);
                Ok(Some(out))
            }
            None => Ok(None),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Message<const K: usize, const V: usize> {
    // Placeholder for consensus/control plane messages
    Heartbeat { from: NodeId },
    Consensus(super::replication::ConsensusMessage<K, V>),
    VersionedConsensus(super::replication::ConsensusEnvelope<K, V>),
    Waverunner(crate::waverunner_protocol::WaverunnerReplicaMessage<K, V>),
    ClientRequest(ClientRequest<K, V>),
    ClientResponse(ClientResponse<V>),
    VersionedRecovery(crate::replication::RecoveryEnvelope),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientRequest<const K: usize, const V: usize> {
    pub request_id: ClientRequestId,
    pub expected_epoch: ConfigurationEpoch,
    pub shard: u32,
    pub op: Op,
    #[serde(with = "crate::types::serde_byte_array")]
    pub key: Key<K>,
    #[serde(with = "crate::types::serde_option_byte_array")]
    pub value: Option<Value<V>>, // only for Put
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientResponse<const V: usize> {
    pub status: Status,
    #[serde(with = "crate::types::serde_option_byte_array")]
    pub value: Option<Value<V>>, // present for Get hit
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum Op {
    Get,
    Put,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Status {
    Ok,
    Miss,
    Unavailable,
    Err(String),
}

#[cfg(test)]
mod tests {
    use super::{
        ClientRequest, ClientRequestId, ClientResponse, ConfigurationEpoch, Message, Op, Status,
    };
    use crate::params::{KEY_SIZE, VALUE_SIZE};

    #[test]
    fn message_bincode_roundtrip() {
        const K: usize = KEY_SIZE;
        const V: usize = VALUE_SIZE;
        let msg: Message<K, V> = Message::Heartbeat { from: 7 };
        let buf = bincode::serialize(&msg).expect("serialize message");
        let decoded: Message<K, V> = bincode::deserialize(&buf).expect("deserialize message");
        match decoded {
            Message::Heartbeat { from } => assert_eq!(from, 7),
            other => panic!("unexpected message: {other:?}"),
        }
    }

    #[test]
    fn client_request_response_roundtrip() {
        const K: usize = KEY_SIZE;
        const V: usize = VALUE_SIZE;
        let mut key = [0u8; K];
        key[..2].copy_from_slice(b"k1");
        let mut val = [0u8; V];
        val[..2].copy_from_slice(b"v1");
        let req = ClientRequest::<K, V> {
            request_id: ClientRequestId {
                client: 1,
                sequence: 1,
            },
            expected_epoch: ConfigurationEpoch(0),
            shard: 0,
            op: Op::Put,
            key,
            value: Some(val),
        };
        let buf = bincode::serialize(&req).expect("serialize request");
        let decoded: ClientRequest<K, V> = bincode::deserialize(&buf).expect("deserialize request");
        assert!(matches!(decoded.op, Op::Put));
        assert_eq!(decoded.key[..2], *b"k1");
        assert_eq!(decoded.value.unwrap()[..2], *b"v1");

        let resp = ClientResponse::<V> {
            status: Status::Err("oops".to_string()),
            value: None,
        };
        let buf = bincode::serialize(&resp).expect("serialize response");
        let decoded: ClientResponse<V> = bincode::deserialize(&buf).expect("deserialize response");
        match decoded.status {
            Status::Err(msg) => assert_eq!(msg, "oops"),
            other => panic!("unexpected status: {other:?}"),
        }
        assert!(decoded.value.is_none());
    }
}
