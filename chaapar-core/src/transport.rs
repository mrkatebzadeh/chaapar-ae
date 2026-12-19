/* transport.rs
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

use crate::types::{Message, NodeId};
use thiserror::Error;

pub(crate) fn message_type<const K: usize, const V: usize>(
    message: &Message<K, V>,
) -> &'static str {
    match message {
        Message::Heartbeat { .. } => "heartbeat",
        Message::Consensus(_) => "consensus",
        Message::VersionedConsensus(_) => "versioned_consensus",
        Message::VersionedRecovery(_) => "versioned_recovery",
        Message::Waverunner(_) => "waverunner",
        Message::ClientRequest(_) => "client_request",
        Message::ClientResponse(_) => "client_response",
    }
}

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("Network error: {0}")]
    Network(String),
    #[error("Recoverable transport error: {0}")]
    Recoverable(String),
    #[error("Serialization error: {0}")]
    Serde(String),
    #[error("authenticated source identity unavailable")]
    Unauthenticated,
}

/// A message paired with the source identity supplied by the transport.
///
/// TCP and RDMA bind this identity to the observed peer endpoint. That is a
/// trusted-network boundary, not cryptographic authentication.
#[derive(Debug, Clone)]
pub struct ReceivedMessage<const K: usize, const V: usize> {
    pub source: NodeId,
    pub message: Message<K, V>,
}

#[async_trait::async_trait]
pub trait Transport<const K: usize, const V: usize>: Send + Sync {
    async fn send(&self, target: NodeId, msg: Message<K, V>) -> Result<(), TransportError>;
    async fn recv(&self) -> Result<Message<K, V>, TransportError>;

    /// Receive a message with the transport's endpoint-origin identity.
    /// Implementations must not treat this as cryptographic authentication.
    async fn recv_authenticated(&self) -> Result<ReceivedMessage<K, V>, TransportError> {
        Err(TransportError::Unauthenticated)
    }
}

#[cfg(test)]
mod tests {
    use super::TransportError;

    #[test]
    fn transport_error_display() {
        let err = TransportError::Network("link down".to_string());
        assert_eq!(err.to_string(), "Network error: link down");

        let err = TransportError::Serde("bad bytes".to_string());
        assert_eq!(err.to_string(), "Serialization error: bad bytes");
    }
}

/* transport.rs ends here */
