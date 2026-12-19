/* vertical_paxos.rs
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

use crate::configuration::Configuration;
use crate::net::overlay::OverlayState;
use crate::replication::{ConsensusEnvelope, ConsensusMessage};
use crate::semantics::ConfigurationEpoch;
use crate::transport::{Transport, TransportError};
use crate::types::NodeId;

pub struct VerticalPaxos;

impl VerticalPaxos {
    pub async fn broadcast_configuration<
        const K: usize,
        const V: usize,
        T: Transport<K, V> + ?Sized,
    >(
        t: &T,
        peers: &[NodeId],
        configuration: &Configuration,
    ) -> Result<(), TransportError> {
        for &peer in peers {
            t.send(
                peer,
                crate::types::Message::VersionedConsensus(ConsensusEnvelope {
                    epoch: configuration.epoch,
                    message: ConsensusMessage::Configuration(
                        crate::configuration::ConfigurationMessage::Activate {
                            configuration: configuration.clone(),
                        },
                    ),
                }),
            )
            .await?;
        }
        Ok(())
    }

    pub fn active_epoch(configuration: Option<&Configuration>) -> ConfigurationEpoch {
        configuration
            .map(|configuration| configuration.epoch)
            .unwrap_or(ConfigurationEpoch::ZERO)
    }

    pub async fn broadcast_overlay<const K: usize, const V: usize, T: Transport<K, V> + ?Sized>(
        t: &T,
        peers: &[NodeId],
        epoch: ConfigurationEpoch,
        state: &OverlayState,
    ) -> Result<(), TransportError> {
        for &p in peers {
            t.send(
                p,
                crate::types::Message::VersionedConsensus(ConsensusEnvelope {
                    epoch,
                    message: ConsensusMessage::OverlayUpdate(state.clone()),
                }),
            )
            .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::VerticalPaxos;
    use crate::net::OverlayState;
    use crate::replication::ConsensusEnvelope;
    use crate::semantics::ConfigurationEpoch;
    use crate::transport::{Transport, TransportError};
    use crate::types::{Message, NodeId};
    use async_trait::async_trait;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    struct RecordingTransport {
        sends: Arc<Mutex<Vec<(NodeId, Message<8, 47>)>>>,
    }

    #[async_trait]
    impl Transport<8, 47> for RecordingTransport {
        async fn send(&self, target: NodeId, msg: Message<8, 47>) -> Result<(), TransportError> {
            self.sends.lock().unwrap().push((target, msg));
            Ok(())
        }

        async fn recv(&self) -> Result<Message<8, 47>, TransportError> {
            Err(TransportError::Network("no recv".to_string()))
        }
    }

    #[tokio::test]
    async fn broadcast_overlay_sends_to_all_peers() {
        let sends = Arc::new(Mutex::new(Vec::new()));
        let transport = RecordingTransport {
            sends: sends.clone(),
        };
        let peers = vec![2, 3, 4];

        let mut edges = HashMap::new();
        edges.insert(1, vec![2]);
        let state = OverlayState(edges.clone());

        VerticalPaxos::broadcast_overlay::<8, 47, _>(
            &transport,
            &peers,
            ConfigurationEpoch::ZERO,
            &state,
        )
        .await
        .expect("broadcast");

        let sent = sends.lock().unwrap();
        assert_eq!(sent.len(), peers.len());
        for (target, msg) in sent.iter() {
            assert!(peers.contains(target));
            match msg {
                Message::VersionedConsensus(ConsensusEnvelope {
                    epoch: ConfigurationEpoch::ZERO,
                    message: crate::replication::ConsensusMessage::OverlayUpdate(s),
                }) => {
                    assert_eq!(s.0, edges);
                }
                other => panic!("unexpected message: {other:?}"),
            }
        }
    }
}

/* vertical_paxos.rs ends here */
