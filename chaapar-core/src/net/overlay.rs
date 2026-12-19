/* overlay.rs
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

use crate::types::NodeId;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverlayState(pub HashMap<NodeId, Vec<NodeId>>);

#[derive(Clone)]
pub struct DigraphOverlay {
    edges: Arc<DashMap<NodeId, Vec<NodeId>>>,
    leases: Arc<DashMap<NodeId, Instant>>,
    ttl: Duration,
}

impl DigraphOverlay {
    pub fn with_ttl(ttl: Duration) -> Self {
        Self {
            edges: Arc::new(DashMap::new()),
            leases: Arc::new(DashMap::new()),
            ttl,
        }
    }
    pub fn install(&self, state: OverlayState) {
        self.edges.clear();
        for (node, outs) in state.0 {
            self.edges.insert(node, outs);
        }
    }
    pub fn snapshot(&self) -> OverlayState {
        let mut snapshot = HashMap::new();
        for entry in self.edges.iter() {
            snapshot.insert(*entry.key(), entry.value().clone());
        }
        OverlayState(snapshot)
    }
    pub fn set_out_edges(&self, node: NodeId, outs: Vec<NodeId>) {
        self.edges.insert(node, outs);
    }
    pub fn out_edges(&self, node: NodeId) -> Vec<NodeId> {
        self.edges
            .get(&node)
            .map(|outs| outs.clone())
            .unwrap_or_default()
    }
    pub fn update_lease(&self, node: NodeId) {
        self.leases.insert(node, Instant::now());
    }
    pub fn alive(&self, node: NodeId) -> bool {
        self.leases
            .get(&node)
            .map(|t| t.elapsed() < self.ttl)
            .unwrap_or(false)
    }

    pub fn has_any_leases(&self) -> bool {
        !self.leases.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::{DigraphOverlay, OverlayState};
    use std::collections::HashMap;

    #[test]
    fn installs_and_snapshots_edges() {
        let overlay = DigraphOverlay::with_ttl(std::time::Duration::from_secs(1));
        let mut edges = HashMap::new();
        edges.insert(1, vec![2, 3]);
        overlay.install(OverlayState(edges.clone()));

        let snap = overlay.snapshot();
        assert_eq!(snap.0, edges);

        overlay.set_out_edges(2, vec![4]);
        assert_eq!(overlay.out_edges(2), vec![4]);
        assert!(overlay.out_edges(99).is_empty());
    }

    #[test]
    fn lease_tracks_liveness() {
        let overlay = DigraphOverlay::with_ttl(std::time::Duration::from_millis(50));
        assert!(!overlay.alive(1));
        overlay.update_lease(1);
        assert!(overlay.alive(1));
        std::thread::sleep(std::time::Duration::from_millis(70));
        assert!(!overlay.alive(1));
    }
}

/* overlay.rs ends here */
