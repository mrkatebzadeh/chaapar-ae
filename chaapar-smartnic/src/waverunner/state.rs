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

use chaapar_core::types::NodeId;
use chaapar_core::waverunner_protocol::{WaverunnerAppend, WaverunnerOperation};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaverunnerAction {
    Noop,
    Commit { index: u64 },
    SoftwareFallback { follower: NodeId },
}

#[derive(Debug, Clone)]
pub struct WaverunnerShard<const K: usize, const V: usize> {
    pub shard: u32,
    pub node_id: NodeId,
    pub leader_id: NodeId,
    pub peers: Vec<NodeId>,
    pub current_term: u64,
    pub last_log_index: u64,
    pub last_log_term: u64,
    pub commit_index: u64,
    pub unavailable: bool,
    pub match_index: BTreeMap<NodeId, u64>,
    pub pending: BTreeMap<u64, WaverunnerOperation<K, V>>,
}

impl<const K: usize, const V: usize> WaverunnerShard<K, V> {
    pub fn new(
        shard: u32,
        node_id: NodeId,
        leader_id: NodeId,
        peers: Vec<NodeId>,
        current_term: u64,
    ) -> Self {
        let mut match_index = BTreeMap::new();
        for peer in peers.iter().copied() {
            match_index.insert(peer, 0);
        }
        match_index.entry(node_id).or_insert(0);
        Self {
            shard,
            node_id,
            leader_id,
            peers,
            current_term,
            last_log_index: 0,
            last_log_term: 0,
            commit_index: 0,
            unavailable: false,
            match_index,
            pending: BTreeMap::new(),
        }
    }

    pub fn majority(&self) -> usize {
        self.match_index.len() / 2 + 1
    }

    pub fn is_leader(&self) -> bool {
        self.node_id == self.leader_id
    }

    pub fn mark_unavailable(&mut self) {
        self.unavailable = true;
    }

    pub fn allocate_index(
        &mut self,
        operation: WaverunnerOperation<K, V>,
    ) -> WaverunnerAppend<K, V> {
        let prev_log_index = self.last_log_index;
        let prev_log_term = self.last_log_term;
        self.last_log_index += 1;
        self.last_log_term = self.current_term;
        self.pending.insert(self.last_log_index, operation.clone());
        self.match_index.insert(self.node_id, self.last_log_index);

        WaverunnerAppend {
            shard: self.shard,
            term: self.current_term,
            leader_id: self.leader_id,
            index: self.last_log_index,
            prev_log_index,
            prev_log_term,
            leader_commit: self.commit_index,
            operation,
        }
    }

    pub fn rollback_allocation(&mut self, index: u64) -> bool {
        if index != self.last_log_index || index <= self.commit_index {
            return false;
        }
        self.pending.remove(&index);
        self.last_log_index -= 1;
        self.last_log_term = if self.last_log_index == 0 {
            0
        } else {
            self.current_term
        };
        self.match_index.insert(self.node_id, self.last_log_index);
        true
    }

    pub fn record_ack(&mut self, follower: NodeId, term: u64, request_id: u64, index: u64) -> bool {
        if term != self.current_term || follower == self.node_id {
            return false;
        }
        match self.pending.get(&index) {
            Some(operation) if operation_request_id(operation) == request_id => {}
            _ => return false,
        }
        let Some(match_index) = self.match_index.get_mut(&follower) else {
            return false;
        };
        if index <= *match_index || index > self.last_log_index {
            return false;
        }
        *match_index = index;
        if index <= self.commit_index {
            return false;
        }

        let replicated = self
            .match_index
            .values()
            .filter(|match_index| **match_index >= index)
            .count();
        if replicated < self.majority() {
            return false;
        }
        self.commit_index = index;
        self.pending
            .retain(|pending_index, _| *pending_index > index);
        true
    }

    pub fn apply_commit(&mut self, commit_index: u64) {
        self.commit_index = commit_index;
        self.pending.retain(|index, _| *index > commit_index);
    }

    pub fn record_reject(
        &mut self,
        follower: NodeId,
        term: u64,
        request_id: u64,
        index: u64,
    ) -> WaverunnerAction {
        if term < self.current_term
            || !self.match_index.contains_key(&follower)
            || !matches!(
                self.pending.get(&index),
                Some(operation) if operation_request_id(operation) == request_id
            )
        {
            return WaverunnerAction::Noop;
        }
        self.current_term = term;
        WaverunnerAction::SoftwareFallback { follower }
    }
}

fn operation_request_id<const K: usize, const V: usize>(
    operation: &WaverunnerOperation<K, V>,
) -> u64 {
    match operation {
        WaverunnerOperation::Get { request_id, .. }
        | WaverunnerOperation::Put { request_id, .. } => *request_id,
    }
}
