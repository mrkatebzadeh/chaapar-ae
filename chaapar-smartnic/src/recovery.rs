/* recovery.rs
 *
 * Author: M.R.Siavash Katebzadeh <mr@katebzadeh.xyz>
 * Keywords: Rust
 * Version: 0.0.1
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation; either version 3 of the License, or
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

use crate::cache::{CacheLookup, VersionedCache, VersionedCacheHandle};
use crate::committed_log::CommittedLog;
use crate::fault_manager::{FaultManager, RecoveryHookEvidence};
use chaapar_core::checkpoint::{
    checksum, read_verified, write_atomic_with_metadata, CheckpointManifest,
};
use chaapar_core::logging::logger_for;
use chaapar_core::replication::ReplicationContext;
use chaapar_core::{
    CommitId, CommittedOperation, ConfigurationEpoch, FaultError, Key, MaterializationProgress,
    NodeId, PersistenceOutcome, ProtocolAdapter, ProtocolSnapshot, ReadFence, RecoveryArtifact,
    RecoveryBundleManifest, RecoveryChunk, RecoveryCut, RecoveryFrontier, RecoveryMetadata,
    RecoveryProof, RecoverySequence, RecoverySession, RecoverySessionId, RecoveryState,
    RecoveryValidation, VersionedValue,
};
use parking_lot::Mutex;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RecoveryError {
    #[error("checkpoint length mismatch")]
    Length,
    #[error("checkpoint checksum mismatch")]
    Checksum,
    #[error("recovery is not serving")]
    NotServing,
    #[error("recovery epoch mismatch")]
    Epoch,
    #[error("recovery suffix has a gap at commit {0:?}")]
    Gap(chaapar_core::CommitId),
    #[error("checkpoint I/O error: {0}")]
    Io(String),
    #[error("checkpoint manifest does not match the recovery target")]
    Manifest,
    #[error("checkpoint cache installation failed: {0}")]
    Cache(String),
    #[error("recovery cache installer is required before service admission")]
    CacheRequired,
    #[error("checkpoint cache entries do not materialize the checkpoint watermark")]
    CacheIncomplete,
    #[error("recovery session is stale")]
    StaleSession,
    #[error("recovery manifest does not match the immutable session manifest")]
    ManifestMismatch,
    #[error("recovery chunk checksum mismatch")]
    ChecksumMismatch,
    #[error("recovery chunk is outside the manifest range")]
    ChunkRange,
    #[error("recovery chunk conflicts with an accepted duplicate")]
    ConflictingChunk,
    #[error("recovery bundle has been invalidated")]
    Invalidated,
    #[error("recovery bundle is incomplete")]
    IncompleteBundle,
    #[error("recovery cut is incomplete or inconsistent")]
    CutMismatch,
    #[error("recovery frontier is missing")]
    MissingFrontier,
    #[error("recovery frontier is missing an active origin {0}")]
    MissingOrigin(NodeId),
    #[error("recovery suffix overlaps the declared cut")]
    SuffixOverlap,
    #[error("recovery suffix contains an unexplained hole")]
    UnexplainedHole,
    #[error("recovery admission failed: {0}")]
    Admission(String),
}

#[derive(Debug)]
pub struct RecoveryBundleAssembler<const K: usize, const V: usize> {
    session: RecoverySession,
    manifest: Option<RecoveryBundleManifest>,
    chunks: BTreeMap<(RecoveryArtifact, u32), Vec<u8>>,
    invalidated: bool,
    _marker: PhantomData<([u8; K], [u8; V])>,
}

impl<const K: usize, const V: usize> RecoveryBundleAssembler<K, V> {
    pub fn new(session: RecoverySession) -> Self {
        Self {
            session,
            manifest: None,
            chunks: BTreeMap::new(),
            invalidated: false,
            _marker: PhantomData,
        }
    }

    pub fn session(&self) -> &RecoverySession {
        &self.session
    }

    pub fn manifest(&self) -> Option<&RecoveryBundleManifest> {
        self.manifest.as_ref()
    }

    pub fn is_invalidated(&self) -> bool {
        self.invalidated
    }

    pub fn can_serve(&self) -> bool {
        false
    }

    pub fn live_checkpoint(&self) -> Option<&[u8]> {
        None
    }

    pub fn accept_manifest(
        &mut self,
        manifest: RecoveryBundleManifest,
    ) -> Result<(), RecoveryError> {
        if self.invalidated {
            return Err(RecoveryError::Invalidated);
        }
        if manifest.session != self.session
            || manifest.cut.frontiers != self.session.per_shard_targets
        {
            return Err(RecoveryError::StaleSession);
        }
        if let Some(existing) = &self.manifest {
            let existing_bytes = recovery_bytes(existing);
            let incoming_bytes = recovery_bytes(&manifest);
            if existing_bytes != incoming_bytes {
                return Err(RecoveryError::ManifestMismatch);
            }
            return Ok(());
        }
        if !manifest_has_all_artifacts(&manifest) {
            return Err(RecoveryError::Manifest);
        }
        self.manifest = Some(manifest);
        Ok(())
    }

    pub fn accept_chunk(&mut self, chunk: RecoveryChunk) -> Result<(), RecoveryError> {
        if self.invalidated {
            return Err(RecoveryError::Invalidated);
        }
        let Some(manifest) = &self.manifest else {
            return Err(RecoveryError::Manifest);
        };
        if chunk.session_id != self.session.session_id
            || chunk.target_epoch != self.session.target_epoch
        {
            return Err(RecoveryError::StaleSession);
        }
        if chunk.checksum != checksum(&chunk.bytes) {
            return Err(RecoveryError::ChecksumMismatch);
        }
        if manifest
            .sources
            .get(&chunk.artifact)
            .is_some_and(|source| *source != chunk.source)
        {
            return Err(RecoveryError::StaleSession);
        }
        let Some(count) = manifest.chunk_counts.get(&chunk.artifact).copied() else {
            return Err(RecoveryError::Manifest);
        };
        if chunk.chunk_index >= count {
            return Err(RecoveryError::ChunkRange);
        }
        let key = (chunk.artifact, chunk.chunk_index);
        if let Some(existing) = self.chunks.get(&key) {
            if existing != &chunk.bytes {
                self.invalidated = true;
                return Err(RecoveryError::ConflictingChunk);
            }
            return Ok(());
        }
        self.chunks.insert(key, chunk.bytes);
        Ok(())
    }

    pub fn chunk(&self, artifact: RecoveryArtifact, index: u32) -> Option<&[u8]> {
        self.chunks.get(&(artifact, index)).map(Vec::as_slice)
    }

    pub fn is_complete(&self) -> bool {
        let Some(manifest) = &self.manifest else {
            return false;
        };
        if self.invalidated {
            return false;
        }
        RECOVERY_ARTIFACTS.iter().all(|artifact| {
            let Some(count) = manifest.chunk_counts.get(artifact).copied() else {
                return false;
            };
            count > 0
                && (0..count).all(|index| self.chunks.contains_key(&(*artifact, index)))
                && self.artifact_bytes(*artifact).is_ok()
        })
    }

    pub fn artifact_bytes(&self, artifact: RecoveryArtifact) -> Result<Vec<u8>, RecoveryError> {
        let manifest = self.manifest.as_ref().ok_or(RecoveryError::Manifest)?;
        let count = manifest
            .chunk_counts
            .get(&artifact)
            .copied()
            .ok_or(RecoveryError::Manifest)?;
        let mut bytes = Vec::new();
        for index in 0..count {
            bytes.extend_from_slice(
                self.chunks
                    .get(&(artifact, index))
                    .ok_or(RecoveryError::IncompleteBundle)?,
            );
        }
        let (expected_len, expected_checksum) = match artifact {
            RecoveryArtifact::Checkpoint => (manifest.checkpoint_len, manifest.checkpoint_digest),
            RecoveryArtifact::HostProgress => {
                (manifest.host_progress_len, manifest.host_progress_digest)
            }
            RecoveryArtifact::CommittedSuffix => (manifest.suffix_len, manifest.suffix_digest),
            RecoveryArtifact::ProtocolSnapshot => (
                manifest.protocol_snapshot_len,
                manifest.protocol_snapshot_digest,
            ),
        };
        if bytes.len() as u64 != expected_len || checksum(&bytes) != expected_checksum {
            return Err(RecoveryError::Checksum);
        }
        Ok(bytes)
    }

    pub fn stage(
        &self,
        checkpoint: Vec<u8>,
        checkpoint_entries: Vec<(Key<K>, VersionedValue<V>)>,
        suffix: Vec<CommittedOperation<K, V>>,
        protocol_snapshot: Option<ProtocolSnapshot>,
        cache_entries: Vec<(Key<K>, VersionedValue<V>)>,
        frontiers: Vec<RecoveryFrontier>,
    ) -> Result<StagedRecovery<K, V>, RecoveryError> {
        if self.invalidated {
            return Err(RecoveryError::Invalidated);
        }
        validate_frontiers(&self.session.per_shard_targets, &frontiers)?;
        StagedRecovery::new(
            checkpoint,
            checkpoint_entries,
            suffix,
            protocol_snapshot,
            cache_entries,
            frontiers,
        )
    }

    pub fn validate_cut(
        &self,
        checkpoint_frontiers: &[RecoveryFrontier],
        protocol_frontiers: &[RecoveryFrontier],
        suffix: &[CommittedOperation<K, V>],
    ) -> Result<(), RecoveryError> {
        validate_cut(
            &self.session,
            checkpoint_frontiers,
            protocol_frontiers,
            suffix,
        )
    }
}

#[derive(Debug)]
pub struct StagedRecovery<const K: usize, const V: usize> {
    checkpoint: Vec<u8>,
    checkpoint_entries: Vec<(Key<K>, VersionedValue<V>)>,
    suffix: Vec<CommittedOperation<K, V>>,
    protocol_snapshot: Option<ProtocolSnapshot>,
    cache_entries: Vec<(Key<K>, VersionedValue<V>)>,
    cache: crate::cache::VersionedCache<K, V>,
    frontiers: Vec<RecoveryFrontier>,
    checkpoint_path: Option<PathBuf>,
}

impl<const K: usize, const V: usize> StagedRecovery<K, V> {
    pub fn new(
        checkpoint: Vec<u8>,
        checkpoint_entries: Vec<(Key<K>, VersionedValue<V>)>,
        suffix: Vec<CommittedOperation<K, V>>,
        protocol_snapshot: Option<ProtocolSnapshot>,
        cache_entries: Vec<(Key<K>, VersionedValue<V>)>,
        frontiers: Vec<RecoveryFrontier>,
    ) -> Result<Self, RecoveryError> {
        let cache_entries = canonical_cache_entries(cache_entries)?;
        let cache = crate::cache::VersionedCache::from_snapshot(&cache_entries)
            .map_err(|error| RecoveryError::Cache(error.to_string()))?;
        Ok(Self {
            checkpoint,
            checkpoint_entries,
            suffix,
            protocol_snapshot,
            cache_entries,
            cache,
            frontiers,
            checkpoint_path: None,
        })
    }

    pub fn checkpoint(&self) -> &[u8] {
        &self.checkpoint
    }

    pub fn checkpoint_entries(&self) -> &[(Key<K>, VersionedValue<V>)] {
        &self.checkpoint_entries
    }

    pub fn suffix(&self) -> &[CommittedOperation<K, V>] {
        &self.suffix
    }

    pub fn protocol_snapshot(&self) -> Option<&ProtocolSnapshot> {
        self.protocol_snapshot.as_ref()
    }

    pub fn frontiers(&self) -> &[RecoveryFrontier] {
        &self.frontiers
    }

    pub fn cache(&self) -> &crate::cache::VersionedCache<K, V> {
        &self.cache
    }

    pub fn cache_entries(&self) -> &[(Key<K>, VersionedValue<V>)] {
        &self.cache_entries
    }

    pub fn set_checkpoint_path(&mut self, path: impl Into<PathBuf>) {
        self.checkpoint_path = Some(path.into());
    }
}

const RECOVERY_ARTIFACTS: [RecoveryArtifact; 4] = [
    RecoveryArtifact::Checkpoint,
    RecoveryArtifact::HostProgress,
    RecoveryArtifact::CommittedSuffix,
    RecoveryArtifact::ProtocolSnapshot,
];

fn manifest_has_all_artifacts(manifest: &RecoveryBundleManifest) -> bool {
    RECOVERY_ARTIFACTS.iter().all(|artifact| {
        manifest.chunk_counts.contains_key(artifact) && manifest.sources.contains_key(artifact)
    })
}

fn canonical_cache_entries<const K: usize, const V: usize>(
    entries: Vec<(Key<K>, VersionedValue<V>)>,
) -> Result<Vec<(Key<K>, VersionedValue<V>)>, RecoveryError> {
    let mut canonical: BTreeMap<Key<K>, VersionedValue<V>> = BTreeMap::new();
    for (key, value) in entries {
        if let Some(existing) = canonical.get(&key) {
            if existing.commit == value.commit && existing.value != value.value {
                return Err(RecoveryError::CacheIncomplete);
            }
            if existing.commit >= value.commit {
                continue;
            }
        }
        canonical.insert(key, value);
    }
    Ok(canonical.into_iter().collect())
}

fn validate_frontiers(
    expected: &[RecoveryFrontier],
    actual: &[RecoveryFrontier],
) -> Result<(), RecoveryError> {
    if expected.len() != actual.len()
        || expected.iter().any(|target| {
            actual.iter().find(|candidate| {
                candidate.epoch == target.epoch && candidate.shard == target.shard
            }) != Some(target)
        })
    {
        return Err(RecoveryError::CutMismatch);
    }
    for frontier in actual {
        if frontier.contiguous_by_origin.is_empty() {
            return Err(RecoveryError::MissingOrigin(0));
        }
    }
    Ok(())
}

pub fn validate_cut<const K: usize, const V: usize>(
    session: &RecoverySession,
    checkpoint_frontiers: &[RecoveryFrontier],
    protocol_frontiers: &[RecoveryFrontier],
    suffix: &[CommittedOperation<K, V>],
) -> Result<(), RecoveryError> {
    validate_frontiers(&session.per_shard_targets, checkpoint_frontiers)?;
    validate_frontiers(&session.per_shard_targets, protocol_frontiers)?;
    let targets: BTreeMap<_, _> = session
        .per_shard_targets
        .iter()
        .map(|frontier| ((frontier.epoch, frontier.shard), frontier))
        .collect();
    let mut streams: BTreeMap<(ConfigurationEpoch, u32, NodeId), Vec<&CommittedOperation<K, V>>> =
        BTreeMap::new();
    let mut identities: BTreeMap<
        (ConfigurationEpoch, u32, NodeId, u64),
        &CommittedOperation<K, V>,
    > = BTreeMap::new();
    for operation in suffix {
        let stream = (operation.identity.epoch, operation.identity.shard);
        let target = targets.get(&stream).ok_or(RecoveryError::MissingFrontier)?;
        let origin = operation.identity.recovery.origin;
        let sequence = operation.identity.recovery.sequence;
        let cut = target
            .contiguous_by_origin
            .get(&origin)
            .ok_or(RecoveryError::MissingOrigin(origin))?;
        if sequence == 0 || sequence <= *cut {
            return Err(RecoveryError::SuffixOverlap);
        }
        let identity_key = (stream.0, stream.1, origin, sequence);
        if let Some(existing) = identities.insert(identity_key, operation) {
            if existing != operation || existing.digest() != operation.digest() {
                return Err(RecoveryError::ConflictingChunk);
            }
        }
        streams
            .entry((stream.0, stream.1, origin))
            .or_default()
            .push(operation);
    }
    for ((epoch, shard, origin), mut operations) in streams {
        let target = targets
            .get(&(epoch, shard))
            .ok_or(RecoveryError::MissingFrontier)?;
        let cut = target
            .contiguous_by_origin
            .get(&origin)
            .ok_or(RecoveryError::MissingOrigin(origin))?;
        operations.sort_by_key(|operation| operation.identity.recovery.sequence);
        let mut previous = *cut;
        for operation in operations {
            let sequence = operation.identity.recovery.sequence;
            for missing in previous.saturating_add(1)..sequence {
                if !target
                    .known_holes
                    .contains(&RecoverySequence::new(origin, missing))
                {
                    return Err(RecoveryError::UnexplainedHole);
                }
            }
            previous = sequence;
        }
    }
    Ok(())
}

pub struct RecoveryController<const K: usize, const V: usize> {
    metadata: RecoveryMetadata,
    installed: BTreeMap<(ConfigurationEpoch, u32), u64>,
    installed_by_origin: BTreeMap<(ConfigurationEpoch, u32, NodeId), u64>,
    checkpoint_progress: BTreeMap<(ConfigurationEpoch, u32), u64>,
    observed_sequences:
        BTreeMap<(ConfigurationEpoch, u32), BTreeSet<chaapar_core::RecoverySequence>>,
    staged_frontiers: BTreeMap<(ConfigurationEpoch, u32), RecoveryFrontier>,
    suffix: Vec<CommittedOperation<K, V>>,
    checkpoint_valid: bool,
    fault_manager: Option<Arc<FaultManager>>,
    adapter: Option<Arc<dyn ProtocolAdapter<K, V> + Send + Sync>>,
    protocol_only: bool,
    adapter_validated: bool,
    hook_evidence: Option<RecoveryHookEvidence>,
    cache_rebuilt: BTreeSet<(ConfigurationEpoch, u32)>,
    target_suffix_complete: BTreeSet<(ConfigurationEpoch, u32)>,
    checkpoint_digest: Option<u32>,
    cache_rebuild_digest: Option<u32>,
    checkpoint_evidence: Option<Vec<u8>>,
    cache_rebuild_evidence: Option<Vec<u8>>,
    committed_log: Option<Arc<Mutex<CommittedLog<K, V>>>>,
    recovery_pin: Option<(NodeId, CommitId)>,
    recovery_pins_held: bool,
    recovery_cut_pin: Option<(RecoverySessionId, RecoveryCut)>,
    adapter_recovery_target: Option<u64>,
    last_admission_error: Option<String>,
    fatal_admission_error: Option<String>,
    bundle: Option<RecoveryBundleAssembler<K, V>>,
    staged_recovery: Option<StagedRecovery<K, V>>,
    staged_cache_target: Option<VersionedCacheHandle<K, V>>,
    staged_checkpoint_manifest: Option<CheckpointManifest>,
    live_checkpoint: Option<Vec<u8>>,
    publication_error: Option<String>,
}

impl<const K: usize, const V: usize> RecoveryController<K, V> {
    pub fn new(target: Vec<MaterializationProgress>) -> Self {
        let installed = target
            .iter()
            .map(|target| ((target.epoch, target.shard), 0))
            .collect();
        let complete: BTreeSet<_> = target
            .iter()
            .filter(|target| target.contiguous_index == 0)
            .map(|target| (target.epoch, target.shard))
            .collect();
        let target_count = target.len();
        let mut controller = Self {
            metadata: RecoveryMetadata::recovering(target),
            installed,
            installed_by_origin: BTreeMap::new(),
            checkpoint_progress: BTreeMap::new(),
            observed_sequences: BTreeMap::new(),
            staged_frontiers: BTreeMap::new(),
            suffix: Vec::new(),
            checkpoint_valid: false,
            fault_manager: None,
            adapter: None,
            protocol_only: false,
            adapter_validated: false,
            hook_evidence: None,
            cache_rebuilt: complete.clone(),
            target_suffix_complete: complete,
            checkpoint_digest: None,
            cache_rebuild_digest: None,
            checkpoint_evidence: None,
            cache_rebuild_evidence: None,
            committed_log: None,
            recovery_pin: None,
            recovery_pins_held: true,
            recovery_cut_pin: None,
            adapter_recovery_target: None,
            last_admission_error: None,
            fatal_admission_error: None,
            bundle: None,
            staged_recovery: None,
            staged_cache_target: None,
            staged_checkpoint_manifest: None,
            live_checkpoint: None,
            publication_error: None,
        };
        logger_for("recovery").info_event(
            "recovery_start",
            &[("target_count", target_count.to_string())],
        );
        controller.try_admit();
        controller
    }

    pub fn state(&self) -> RecoveryState {
        self.metadata.state
    }

    pub fn can_serve(&self) -> bool {
        self.metadata.state == RecoveryState::Serving
            && self
                .fault_manager
                .as_ref()
                .is_none_or(|fault_manager| fault_manager.is_serving())
    }

    pub fn with_fault_manager(mut self, fault_manager: Arc<FaultManager>) -> Self {
        self.fault_manager = Some(fault_manager);
        self.try_admit();
        self
    }

    pub fn new_with_fault_manager(
        target: Vec<MaterializationProgress>,
        fault_manager: Arc<FaultManager>,
    ) -> Self {
        Self::new(target).with_fault_manager(fault_manager)
    }

    pub fn new_protocol(
        target: Vec<MaterializationProgress>,
        fault_manager: Arc<FaultManager>,
        adapter: Arc<dyn ProtocolAdapter<K, V> + Send + Sync>,
    ) -> Self {
        let mut controller = Self::new(target.clone());
        controller.protocol_only = true;
        controller.fault_manager = Some(fault_manager);
        controller.adapter = Some(adapter);
        let protocol_artifact = recovery_bytes(&target);
        let cache_artifact = recovery_bytes(&("protocol-only-cache", &target));
        controller.checkpoint_digest = Some(checksum(&protocol_artifact));
        controller.cache_rebuild_digest = Some(checksum(&cache_artifact));
        controller.checkpoint_evidence = Some(protocol_artifact);
        controller.cache_rebuild_evidence = Some(cache_artifact);
        controller
    }

    pub fn attach_fault_manager(&mut self, fault_manager: Arc<FaultManager>) {
        self.fault_manager = Some(fault_manager);
        self.try_admit();
    }

    pub fn with_adapter(mut self, adapter: Arc<dyn ProtocolAdapter<K, V> + Send + Sync>) -> Self {
        self.adapter = Some(adapter);
        self.adapter_validated = false;
        self.hook_evidence = None;
        self.try_admit();
        self
    }

    pub fn attach_adapter(&mut self, adapter: Arc<dyn ProtocolAdapter<K, V> + Send + Sync>) {
        self.adapter = Some(adapter);
        self.adapter_validated = false;
        self.hook_evidence = None;
        self.try_admit();
    }

    pub fn with_committed_log(
        mut self,
        committed_log: Arc<Mutex<CommittedLog<K, V>>>,
        replica: NodeId,
        pin: CommitId,
    ) -> Self {
        committed_log.lock().require_for_recovery(replica, pin);
        self.committed_log = Some(committed_log);
        self.recovery_pin = Some((replica, pin));
        self.recovery_pins_held = true;
        if let Some(manifest) = self.bundle.as_ref().and_then(|bundle| bundle.manifest()) {
            let cut = manifest.cut.clone();
            self.committed_log
                .as_ref()
                .expect("committed log was attached")
                .lock()
                .pin_recovery_cut(manifest.session.session_id, &cut);
            self.recovery_cut_pin = Some((manifest.session.session_id, cut));
        }
        self.try_admit();
        self
    }

    pub fn fault_manager(&self) -> Option<Arc<FaultManager>> {
        self.fault_manager.clone()
    }

    pub fn accept_manifest(
        &mut self,
        manifest: RecoveryBundleManifest,
    ) -> Result<(), RecoveryError> {
        if self.bundle.is_none() {
            let session = self
                .fault_manager
                .as_ref()
                .and_then(|manager| manager.active_recovery())
                .map(|active| active.session.clone())
                .unwrap_or_else(|| manifest.session.clone());
            self.bundle = Some(RecoveryBundleAssembler::new(session));
        }
        let result = self
            .bundle
            .as_mut()
            .expect("recovery bundle was initialized")
            .accept_manifest(manifest.clone());
        if result.is_ok() {
            if let Some(committed_log) = &self.committed_log {
                let cut = manifest.cut.clone();
                committed_log
                    .lock()
                    .pin_recovery_cut(manifest.session.session_id, &cut);
                self.recovery_cut_pin = Some((manifest.session.session_id, cut));
            }
        }
        result
    }

    pub fn accept_chunk(&mut self, chunk: RecoveryChunk) -> Result<(), RecoveryError> {
        let result = self
            .bundle
            .as_mut()
            .ok_or(RecoveryError::Manifest)?
            .accept_chunk(chunk);
        if result == Err(RecoveryError::ConflictingChunk) {
            if let Some(manager) = &self.fault_manager {
                let _ = manager.invalidate_recovery(manager.active_epoch());
            }
        }
        result
    }

    pub fn bundle(&self) -> Option<&RecoveryBundleAssembler<K, V>> {
        self.bundle.as_ref()
    }

    pub fn staged(&self) -> Option<&StagedRecovery<K, V>> {
        self.staged_recovery.as_ref()
    }

    pub fn live_checkpoint(&self) -> Option<&[u8]> {
        self.live_checkpoint.as_deref()
    }

    pub fn validate_consistent_cut(
        &self,
        checkpoint_frontiers: &[RecoveryFrontier],
        protocol_frontiers: &[RecoveryFrontier],
        suffix: &[CommittedOperation<K, V>],
    ) -> Result<(), RecoveryError> {
        let session = self
            .fault_manager
            .as_ref()
            .and_then(|manager| manager.active_recovery())
            .map(|active| active.session)
            .unwrap_or_else(|| RecoverySession {
                session_id: RecoverySessionId(0),
                target_epoch: self
                    .metadata
                    .target
                    .first()
                    .map(|target| target.epoch)
                    .unwrap_or(ConfigurationEpoch::ZERO),
                target_configuration_digest: 0,
                recovering_replica: 0,
                selected_sources: BTreeSet::new(),
                per_shard_targets: self
                    .metadata
                    .target
                    .iter()
                    .map(|target| {
                        RecoveryFrontier::new(
                            target.epoch,
                            target.shard,
                            std::iter::empty::<NodeId>(),
                        )
                    })
                    .collect(),
            });
        validate_cut(&session, checkpoint_frontiers, protocol_frontiers, suffix)
    }

    pub fn install_checkpoint(
        &mut self,
        manifest: &CheckpointManifest,
        bytes: &[u8],
    ) -> Result<(), RecoveryError> {
        self.validate_checkpoint(manifest, bytes)?;
        Err(RecoveryError::CacheRequired)
    }

    pub fn install_checkpoint_with_cache<I>(
        &mut self,
        manifest: &CheckpointManifest,
        bytes: &[u8],
        entries: I,
        cache: &VersionedCacheHandle<K, V>,
    ) -> Result<(), RecoveryError>
    where
        I: IntoIterator<Item = (Key<K>, VersionedValue<V>)>,
    {
        self.validate_checkpoint(manifest, bytes)?;
        let entries: Vec<_> = entries.into_iter().collect();
        self.validate_checkpoint_entries(manifest, &entries)?;
        let checkpoint_evidence = recovery_bytes(&(manifest, bytes));
        let cache_rebuild_evidence = recovery_bytes(&(manifest, cache_entries(&entries)));
        self.stage_checkpoint(manifest, bytes, &entries)?;
        self.cache_install(cache, &entries)?;
        self.install_checkpoint_ready(manifest, checkpoint_evidence, cache_rebuild_evidence)
    }

    pub fn install_suffix_with_cache<I>(
        &mut self,
        epoch: ConfigurationEpoch,
        operations: I,
        cache: &VersionedCacheHandle<K, V>,
    ) -> Result<(), RecoveryError>
    where
        I: IntoIterator<Item = CommittedOperation<K, V>>,
    {
        let operations: Vec<_> = operations.into_iter().collect();
        let mut next = self.installed.clone();
        let mut next_by_origin = self.installed_by_origin.clone();
        self.validate_suffix(epoch, &operations, &mut next, &mut next_by_origin)?;
        let entries: Vec<_> = operations
            .iter()
            .map(|operation| {
                (
                    operation.key,
                    VersionedValue::new(operation.commit_id(), operation.value),
                )
            })
            .collect();
        self.stage_suffix(&operations, &entries)?;
        self.cache_install(cache, &entries)?;
        let cache_rebuild_evidence =
            recovery_bytes(&(self.cache_rebuild_evidence.clone(), cache_entries(&entries)));
        self.record_installed_frontiers(&operations);
        self.install_suffix_ready(operations, cache_rebuild_evidence, next, next_by_origin)
    }

    pub fn install_checkpoint_atomic(
        &mut self,
        _path: impl AsRef<Path>,
        manifest: &CheckpointManifest,
        bytes: &[u8],
    ) -> Result<(), RecoveryError> {
        self.validate_checkpoint(manifest, bytes)?;
        Err(RecoveryError::CacheRequired)
    }

    pub fn install_checkpoint_atomic_with_cache<I>(
        &mut self,
        path: impl AsRef<Path>,
        manifest: &CheckpointManifest,
        bytes: &[u8],
        entries: I,
        cache: &VersionedCacheHandle<K, V>,
    ) -> Result<(), RecoveryError>
    where
        I: IntoIterator<Item = (Key<K>, VersionedValue<V>)>,
    {
        self.validate_checkpoint(manifest, bytes)?;
        let entries: Vec<_> = entries.into_iter().collect();
        self.validate_checkpoint_entries(manifest, &entries)?;
        let checkpoint_evidence = recovery_bytes(&(manifest, bytes));
        let cache_rebuild_evidence = recovery_bytes(&(manifest, cache_entries(&entries)));
        self.stage_checkpoint(manifest, bytes, &entries)?;
        self.cache_install(cache, &entries)?;
        let path = path.as_ref();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            if let Err(error) = std::fs::metadata(parent) {
                return Err(RecoveryError::Io(error.to_string()));
            }
        }
        self.staged_recovery
            .as_mut()
            .expect("checkpoint was staged")
            .set_checkpoint_path(path.to_path_buf());
        self.install_checkpoint_ready(manifest, checkpoint_evidence, cache_rebuild_evidence)
    }

    pub fn install_checkpoint_file(
        &mut self,
        path: impl AsRef<Path>,
        manifest: &CheckpointManifest,
    ) -> Result<(), RecoveryError> {
        let bytes = read_verified(path, manifest).map_err(|error| match error {
            chaapar_core::checkpoint::CheckpointError::Io(error) => {
                RecoveryError::Io(error.to_string())
            }
            chaapar_core::checkpoint::CheckpointError::Length => RecoveryError::Length,
            chaapar_core::checkpoint::CheckpointError::Checksum => RecoveryError::Checksum,
            chaapar_core::checkpoint::CheckpointError::Serialization(message) => {
                RecoveryError::Io(message)
            }
            chaapar_core::checkpoint::CheckpointError::PersistenceOutcome { message, .. } => {
                RecoveryError::Io(message)
            }
        })?;
        self.validate_checkpoint(manifest, &bytes)?;
        Err(RecoveryError::CacheRequired)
    }

    pub fn install_checkpoint_file_with_cache<I>(
        &mut self,
        path: impl AsRef<Path>,
        manifest: &CheckpointManifest,
        entries: I,
        cache: &VersionedCacheHandle<K, V>,
    ) -> Result<(), RecoveryError>
    where
        I: IntoIterator<Item = (Key<K>, VersionedValue<V>)>,
    {
        let bytes = read_verified(path, manifest).map_err(|error| match error {
            chaapar_core::checkpoint::CheckpointError::Io(error) => {
                RecoveryError::Io(error.to_string())
            }
            chaapar_core::checkpoint::CheckpointError::Length => RecoveryError::Length,
            chaapar_core::checkpoint::CheckpointError::Checksum => RecoveryError::Checksum,
            chaapar_core::checkpoint::CheckpointError::Serialization(message) => {
                RecoveryError::Io(message)
            }
            chaapar_core::checkpoint::CheckpointError::PersistenceOutcome { message, .. } => {
                RecoveryError::Io(message)
            }
        })?;
        self.validate_checkpoint(manifest, &bytes)?;
        let entries: Vec<_> = entries.into_iter().collect();
        self.validate_checkpoint_entries(manifest, &entries)?;
        let checkpoint_evidence = recovery_bytes(&(manifest, &bytes));
        let cache_rebuild_evidence = recovery_bytes(&(manifest, cache_entries(&entries)));
        self.stage_checkpoint(manifest, &bytes, &entries)?;
        self.cache_install(cache, &entries)?;
        self.install_checkpoint_ready(manifest, checkpoint_evidence, cache_rebuild_evidence)
    }

    pub fn install_suffix(
        &mut self,
        epoch: ConfigurationEpoch,
        operations: impl IntoIterator<Item = CommittedOperation<K, V>>,
    ) -> Result<(), RecoveryError> {
        let operations: Vec<_> = operations.into_iter().collect();
        let mut next = self.installed.clone();
        let mut next_by_origin = self.installed_by_origin.clone();
        self.validate_suffix(epoch, &operations, &mut next, &mut next_by_origin)?;
        Err(RecoveryError::CacheRequired)
    }

    pub fn mark_progress(
        &mut self,
        _progress: MaterializationProgress,
    ) -> Result<(), RecoveryError> {
        Err(RecoveryError::CacheRequired)
    }

    pub fn suffix(&self) -> &[CommittedOperation<K, V>] {
        &self.suffix
    }

    pub fn last_admission_error(&self) -> Option<&str> {
        self.last_admission_error.as_deref()
    }

    pub fn adapter_recovery_target(&self) -> Option<u64> {
        self.adapter_recovery_target
    }

    pub fn record_staged_frontiers(
        &mut self,
        frontiers: impl IntoIterator<Item = RecoveryFrontier>,
    ) -> Result<(), RecoveryError> {
        for frontier in frontiers {
            if !self
                .metadata
                .target
                .iter()
                .any(|target| target.epoch == frontier.epoch && target.shard == frontier.shard)
            {
                return Err(RecoveryError::Manifest);
            }
            if let Some(target) = self
                .fault_manager
                .as_ref()
                .and_then(|manager| manager.active_recovery())
                .and_then(|active| {
                    active
                        .session
                        .per_shard_targets
                        .iter()
                        .find(|target| {
                            target.epoch == frontier.epoch && target.shard == frontier.shard
                        })
                        .cloned()
                })
            {
                for origin in target.contiguous_by_origin.keys() {
                    if !frontier.contiguous_by_origin.contains_key(origin) {
                        return Err(RecoveryError::MissingOrigin(*origin));
                    }
                }
                if frontier
                    .contiguous_by_origin
                    .keys()
                    .any(|origin| !target.contiguous_by_origin.contains_key(origin))
                {
                    return Err(RecoveryError::CutMismatch);
                }
            }
            let stream = (frontier.epoch, frontier.shard);
            for (&origin, &contiguous) in &frontier.contiguous_by_origin {
                self.installed_by_origin
                    .entry((stream.0, stream.1, origin))
                    .and_modify(|installed| *installed = (*installed).max(contiguous))
                    .or_insert(contiguous);
            }
            self.staged_frontiers.insert(stream, frontier);
        }
        self.try_admit();
        Ok(())
    }

    fn try_admit(&mut self) {
        let was_serving = self.can_serve();
        let progress: Vec<_> = self
            .installed
            .iter()
            .map(
                |((epoch, shard), contiguous_index)| MaterializationProgress {
                    epoch: *epoch,
                    shard: *shard,
                    contiguous_index: *contiguous_index,
                },
            )
            .collect();
        let target_streams: BTreeSet<_> = self
            .metadata
            .target
            .iter()
            .map(|target| (target.epoch, target.shard))
            .collect();
        if self
            .bundle
            .as_ref()
            .is_some_and(|bundle| bundle.is_invalidated())
        {
            return;
        }
        if !self.protocol_only
            && (!self.checkpoint_valid
                || !target_streams
                    .iter()
                    .all(|stream| self.cache_rebuilt.contains(stream))
                || !target_streams
                    .iter()
                    .all(|stream| self.target_suffix_complete.contains(stream))
                || !self.metadata.ready(&progress))
        {
            return;
        }
        let Some(fault_manager) = self.fault_manager.clone() else {
            return;
        };
        let epoch = self
            .metadata
            .target
            .first()
            .map(|target| target.epoch)
            .unwrap_or_else(|| fault_manager.active_epoch());
        if !self.adapter_validated {
            let Some(adapter) = &self.adapter else {
                return;
            };
            match fault_manager.run_recovery_hooks_for_target(
                adapter.as_ref(),
                epoch,
                &self.metadata.target,
            ) {
                Ok((target, adapter_validation, evidence)) => {
                    self.adapter_recovery_target = Some(target);
                    if !adapter_validation.adapter_validated {
                        let error =
                            FaultError::Recovery("adapter did not validate recovered state".into());
                        self.last_admission_error = Some(error.to_string());
                        self.fatal_admission_error = Some(error.to_string());
                        return;
                    }
                    self.hook_evidence = Some(evidence);
                }
                Err(error) => {
                    let message = error.to_string();
                    self.last_admission_error = Some(message.clone());
                    if is_retryable_admission_error(&error) {
                        self.reset_producer_evidence();
                    } else {
                        self.fatal_admission_error = Some(message);
                    }
                    return;
                }
            }
            self.adapter_validated = true;
        }
        let validation = RecoveryValidation::new(
            self.checkpoint_valid,
            target_streams
                .iter()
                .all(|stream| self.target_suffix_complete.contains(stream)),
            target_streams
                .iter()
                .all(|stream| self.cache_rebuilt.contains(stream)),
            self.adapter_validated,
            self.recovery_pins_held,
        );
        let Some(evidence) = self.hook_evidence.clone() else {
            let error = FaultError::IncompleteRecovery;
            self.last_admission_error = Some(error.to_string());
            self.fatal_admission_error = Some(error.to_string());
            return;
        };
        match self.admit_with_evidence(&fault_manager, validation, evidence) {
            Ok(()) => {
                if fault_manager.is_serving() {
                    self.metadata.state = RecoveryState::Serving;
                    if !was_serving {
                        logger_for("recovery").info_event("recovery_complete", &[]);
                    }
                    self.release_recovery_pin();
                    if fault_manager.is_serving() {
                        self.last_admission_error = None;
                        self.fatal_admission_error = None;
                    } else {
                        self.metadata.state = RecoveryState::Recovering;
                        self.retain_recovery_pin();
                        self.last_admission_error = Some(
                            FaultError::RecoveryPending(
                                "fault manager changed state during recovery admission".into(),
                            )
                            .to_string(),
                        );
                    }
                } else {
                    self.metadata.state = RecoveryState::Recovering;
                    self.retain_recovery_pin();
                    self.last_admission_error = Some(
                        FaultError::RecoveryPending(
                            "fault manager changed state during recovery admission".into(),
                        )
                        .to_string(),
                    );
                }
            }
            Err(error) => {
                let message = error.to_string();
                self.last_admission_error = Some(message.clone());
                if is_retryable_admission_error(&error) {
                    if message.contains("cache") {
                        self.publication_error = Some(message.clone());
                    }
                    fault_manager.reset_recovery_for_retry();
                    self.reset_producer_evidence();
                } else {
                    self.fatal_admission_error = Some(message);
                    self.retain_recovery_pin();
                }
            }
        }
    }

    pub async fn admit_with_context(
        &mut self,
        context: &ReplicationContext<K, V>,
    ) -> Result<(), RecoveryError> {
        let progress: Vec<_> = self
            .installed
            .iter()
            .map(
                |((epoch, shard), contiguous_index)| MaterializationProgress {
                    epoch: *epoch,
                    shard: *shard,
                    contiguous_index: *contiguous_index,
                },
            )
            .collect();
        let target_streams: BTreeSet<_> = self
            .metadata
            .target
            .iter()
            .map(|target| (target.epoch, target.shard))
            .collect();
        if !self.protocol_only
            && (!self.checkpoint_valid
                || !target_streams
                    .iter()
                    .all(|stream| self.cache_rebuilt.contains(stream))
                || !target_streams
                    .iter()
                    .all(|stream| self.target_suffix_complete.contains(stream))
                || !self.metadata.ready(&progress))
        {
            return Err(RecoveryError::Admission(
                "checkpoint and target materialization are incomplete".into(),
            ));
        }
        let fault_manager = self
            .fault_manager
            .clone()
            .ok_or_else(|| RecoveryError::Admission("FaultManager is required".into()))?;
        let adapter = self
            .adapter
            .clone()
            .ok_or_else(|| RecoveryError::Admission("protocol adapter is required".into()))?;
        let epoch = self
            .metadata
            .target
            .first()
            .map(|target| target.epoch)
            .unwrap_or(context.epoch);
        if epoch != context.epoch {
            return Err(RecoveryError::Admission(
                "recovery context epoch does not match the target".into(),
            ));
        }
        let validation = if self.protocol_only {
            RecoveryValidation::new(true, true, true, false, true)
        } else {
            RecoveryValidation::new(
                self.checkpoint_valid,
                target_streams
                    .iter()
                    .all(|stream| self.target_suffix_complete.contains(stream)),
                target_streams
                    .iter()
                    .all(|stream| self.cache_rebuilt.contains(stream)),
                false,
                self.recovery_pins_held,
            )
        };
        let evidence = match fault_manager
            .admit_recovered_with_context(
                adapter.as_ref(),
                context,
                &self.metadata.target,
                validation,
            )
            .await
        {
            Ok(evidence) => evidence,
            Err(error) => {
                let message = error.to_string();
                self.last_admission_error = Some(message.clone());
                if is_retryable_admission_error(&error) {
                    self.reset_producer_evidence();
                } else {
                    self.fatal_admission_error = Some(message.clone());
                    self.retain_recovery_pin();
                }
                return Err(RecoveryError::Admission(message));
            }
        };
        self.adapter_validated = true;
        self.hook_evidence = Some(evidence.clone());
        let (checkpoint_installed, target_suffix_complete, cache_rebuilt) = if self.protocol_only {
            (true, true, true)
        } else {
            (
                self.checkpoint_valid,
                target_streams
                    .iter()
                    .all(|stream| self.target_suffix_complete.contains(stream)),
                target_streams
                    .iter()
                    .all(|stream| self.cache_rebuilt.contains(stream)),
            )
        };
        let validation = RecoveryValidation::new(
            checkpoint_installed,
            target_suffix_complete,
            cache_rebuilt,
            true,
            self.recovery_pins_held,
        );
        match self.admit_with_evidence(&fault_manager, validation, evidence) {
            Ok(()) => {
                self.metadata.state = RecoveryState::Serving;
                self.last_admission_error = None;
                self.fatal_admission_error = None;
                self.release_recovery_pin();
                Ok(())
            }
            Err(error) => {
                let message = error.to_string();
                self.last_admission_error = Some(message.clone());
                if is_retryable_admission_error(&error) {
                    fault_manager.reset_recovery_for_retry();
                } else {
                    self.fatal_admission_error = Some(message.clone());
                }
                self.retain_recovery_pin();
                Err(RecoveryError::Admission(message))
            }
        }
    }

    fn admit_with_evidence(
        &mut self,
        fault_manager: &FaultManager,
        validation: RecoveryValidation,
        evidence: RecoveryHookEvidence,
    ) -> Result<(), FaultError> {
        if !validation.is_complete() {
            return Err(FaultError::IncompleteRecovery);
        }
        let token = evidence.token();
        fault_manager.revalidate_recovery(token)?;
        let active = fault_manager
            .active_recovery()
            .ok_or(FaultError::StaleRecoverySession)?;
        let checkpoint_evidence = self
            .checkpoint_evidence
            .clone()
            .ok_or(FaultError::IncompleteRecovery)?;
        let cache_rebuild_evidence = self
            .cache_rebuild_evidence
            .clone()
            .ok_or(FaultError::IncompleteRecovery)?;
        let host_progress_evidence = recovery_bytes(&self.installed);
        let suffix_evidence = recovery_bytes(&self.suffix);
        let protocol_snapshot_evidence = evidence.protocol_snapshot_bytes().to_vec();
        if let Some(staged) = &mut self.staged_recovery {
            staged.protocol_snapshot = bincode::deserialize(&protocol_snapshot_evidence).ok();
        }
        let installed_frontiers = self.installed_frontiers(&active.session);
        fault_manager.record_accepted_recovery_chunk_with_bytes(
            token,
            RecoveryArtifact::Checkpoint,
            0,
            checkpoint_evidence.clone(),
        )?;
        fault_manager.record_accepted_recovery_chunk_with_bytes(
            token,
            RecoveryArtifact::HostProgress,
            0,
            host_progress_evidence,
        )?;
        fault_manager.record_accepted_recovery_chunk_with_bytes(
            token,
            RecoveryArtifact::CommittedSuffix,
            0,
            suffix_evidence.clone(),
        )?;
        fault_manager.record_accepted_recovery_chunk_with_bytes(
            token,
            RecoveryArtifact::ProtocolSnapshot,
            0,
            protocol_snapshot_evidence.clone(),
        )?;
        fault_manager
            .record_accepted_cache_rebuild_with_bytes(token, cache_rebuild_evidence.clone())?;
        fault_manager.record_accepted_recovery_validation(
            token,
            evidence.protocol_validation_certificate().to_vec(),
            installed_frontiers.clone(),
        )?;
        fault_manager.record_recovery_pin(token)?;
        let proof = RecoveryProof {
            session_id: active.session.session_id,
            configuration_digest: active.session.target_configuration_digest,
            checkpoint_digest: checksum(&checkpoint_evidence),
            recovery_cut_digest: checksum(&recovery_bytes(&installed_frontiers)),
            per_shard_installed_frontiers: installed_frontiers,
            committed_suffix_digest: checksum(&suffix_evidence),
            protocol_snapshot_digest: checksum(&protocol_snapshot_evidence),
            protocol_validation_certificate: evidence.protocol_validation_certificate().to_vec(),
            cache_rebuild_digest: checksum(&cache_rebuild_evidence),
            recovery_pins_held: self.recovery_pins_held,
        };
        fault_manager.admit_recovered_with_publication(token, proof, || self.publish_staged())
    }

    fn record_installed_frontiers(&mut self, operations: &[CommittedOperation<K, V>]) {
        for operation in operations {
            self.observed_sequences
                .entry((operation.identity.epoch, operation.identity.shard))
                .or_default()
                .insert(operation.identity.recovery);
        }
    }

    fn installed_frontiers(&self, session: &RecoverySession) -> Vec<RecoveryFrontier> {
        session
            .per_shard_targets
            .iter()
            .map(|target| {
                let stream = (target.epoch, target.shard);
                let mut installed =
                    self.staged_frontiers
                        .get(&stream)
                        .cloned()
                        .unwrap_or_else(|| {
                            RecoveryFrontier::new(
                                target.epoch,
                                target.shard,
                                target.contiguous_by_origin.keys().copied(),
                            )
                        });
                if !self.staged_frontiers.contains_key(&stream)
                    && target.contiguous_by_origin.len() == 1
                {
                    let origin = *target.contiguous_by_origin.keys().next().unwrap();
                    let checkpoint = self.checkpoint_progress.get(&stream).copied().unwrap_or(0);
                    for sequence in 1..=checkpoint {
                        installed.observe(chaapar_core::RecoverySequence::new(origin, sequence));
                    }
                }
                for sequence in self
                    .observed_sequences
                    .get(&stream)
                    .into_iter()
                    .flatten()
                    .copied()
                {
                    installed.observe(sequence);
                }
                installed
            })
            .collect()
    }

    fn retain_recovery_pin(&mut self) {
        if !self.recovery_pins_held {
            if let (Some(committed_log), Some((replica, pin))) =
                (&self.committed_log, self.recovery_pin)
            {
                committed_log.lock().require_for_recovery(replica, pin);
            }
            self.recovery_pins_held = true;
        }
        if let (Some(committed_log), Some((session_id, cut))) =
            (&self.committed_log, &self.recovery_cut_pin)
        {
            committed_log.lock().pin_recovery_cut(*session_id, cut);
        }
    }

    fn reset_producer_evidence(&mut self) {
        // Keep the immutable transfer and its log pins; only adapter evidence
        // must be refreshed after a retryable admission failure.
        self.adapter_validated = false;
        self.hook_evidence = None;
        self.adapter_recovery_target = None;
    }

    fn release_recovery_pin(&mut self) {
        if let Some(committed_log) = &self.committed_log {
            let mut committed_log = committed_log.lock();
            if self.recovery_pins_held {
                if let Some((replica, _)) = self.recovery_pin {
                    committed_log.release_recovery(replica);
                }
            }
            if let Some((session_id, _)) = self.recovery_cut_pin {
                committed_log.release_recovery_cut(session_id);
            }
        }
        self.recovery_pins_held = false;
    }

    fn take_fatal_admission_error(&mut self) -> Result<(), RecoveryError> {
        self.fatal_admission_error
            .take()
            .map_or(Ok(()), |error| Err(RecoveryError::Admission(error)))
    }

    fn take_install_error(&mut self) -> Result<(), RecoveryError> {
        if let Err(error) = self.take_fatal_admission_error() {
            return Err(error);
        }
        self.publication_error
            .take()
            .map_or(Ok(()), |error| Err(RecoveryError::Cache(error)))
    }

    fn stage_checkpoint(
        &mut self,
        manifest: &CheckpointManifest,
        bytes: &[u8],
        entries: &[(Key<K>, VersionedValue<V>)],
    ) -> Result<(), RecoveryError> {
        self.staged_checkpoint_manifest = Some(manifest.clone());
        self.staged_recovery = Some(StagedRecovery::new(
            bytes.to_vec(),
            entries.to_vec(),
            self.suffix.clone(),
            None,
            entries.to_vec(),
            self.installed_frontiers_for_stage(),
        )?);
        Ok(())
    }

    fn stage_suffix(
        &mut self,
        operations: &[CommittedOperation<K, V>],
        entries: &[(Key<K>, VersionedValue<V>)],
    ) -> Result<(), RecoveryError> {
        if self.staged_recovery.is_none() {
            self.staged_recovery = Some(StagedRecovery::new(
                Vec::new(),
                Vec::new(),
                Vec::new(),
                None,
                Vec::new(),
                self.installed_frontiers_for_stage(),
            )?);
        }
        let staged = self
            .staged_recovery
            .as_mut()
            .expect("suffix staging was initialized");
        staged.suffix.extend_from_slice(operations);
        staged.cache_entries.extend_from_slice(entries);
        staged.cache_entries = canonical_cache_entries(staged.cache_entries.clone())?;
        staged.cache = VersionedCache::from_snapshot(&staged.cache_entries)
            .map_err(|error| RecoveryError::Cache(error.to_string()))?;
        Ok(())
    }

    fn installed_frontiers_for_stage(&self) -> Vec<RecoveryFrontier> {
        self.fault_manager
            .as_ref()
            .and_then(|manager| manager.active_recovery())
            .map(|active| active.session.per_shard_targets)
            .unwrap_or_else(|| {
                self.metadata
                    .target
                    .iter()
                    .map(|target| RecoveryFrontier::new(target.epoch, target.shard, []))
                    .collect()
            })
    }

    fn install_checkpoint_ready(
        &mut self,
        manifest: &CheckpointManifest,
        checkpoint_evidence: Vec<u8>,
        cache_rebuild_evidence: Vec<u8>,
    ) -> Result<(), RecoveryError> {
        let mut installed = self.installed.clone();
        for (shard, index) in &manifest.per_shard_index {
            installed.insert((manifest.epoch, *shard), *index);
            self.checkpoint_progress
                .insert((manifest.epoch, *shard), *index);
        }
        self.installed = installed;
        self.checkpoint_valid = true;
        self.checkpoint_digest = Some(checksum(&checkpoint_evidence));
        self.cache_rebuild_digest = Some(checksum(&cache_rebuild_evidence));
        self.checkpoint_evidence = Some(checkpoint_evidence);
        self.cache_rebuild_evidence = Some(cache_rebuild_evidence);
        for target in &self.metadata.target {
            let stream = (target.epoch, target.shard);
            if manifest
                .per_shard_index
                .get(&target.shard)
                .is_some_and(|index| *index >= target.contiguous_index)
            {
                self.cache_rebuilt.insert(stream);
                self.target_suffix_complete.insert(stream);
            }
        }
        self.try_admit();
        self.take_install_error()
    }

    fn install_suffix_ready(
        &mut self,
        operations: Vec<CommittedOperation<K, V>>,
        cache_rebuild_evidence: Vec<u8>,
        installed: BTreeMap<(ConfigurationEpoch, u32), u64>,
        installed_by_origin: BTreeMap<(ConfigurationEpoch, u32, NodeId), u64>,
    ) -> Result<(), RecoveryError> {
        self.installed = installed;
        self.installed_by_origin = installed_by_origin;
        self.suffix.extend(operations);
        self.cache_rebuild_digest = Some(checksum(&cache_rebuild_evidence));
        self.cache_rebuild_evidence = Some(cache_rebuild_evidence);
        for target in &self.metadata.target {
            let stream = (target.epoch, target.shard);
            if self.installed.get(&stream).copied().unwrap_or(0) >= target.contiguous_index {
                self.cache_rebuilt.insert(stream);
                self.target_suffix_complete.insert(stream);
            }
        }
        self.try_admit();
        self.take_install_error()
    }

    fn validate_checkpoint(
        &self,
        manifest: &CheckpointManifest,
        bytes: &[u8],
    ) -> Result<(), RecoveryError> {
        if bytes.len() as u64 != manifest.byte_len {
            return Err(RecoveryError::Length);
        }
        if checksum(bytes) != manifest.checksum {
            return Err(RecoveryError::Checksum);
        }
        for target in &self.metadata.target {
            if !manifest.per_shard_index.contains_key(&target.shard) {
                return Err(RecoveryError::Manifest);
            }
            if target.epoch != manifest.epoch {
                return Err(RecoveryError::Manifest);
            }
        }
        Ok(())
    }

    fn validate_checkpoint_entries(
        &self,
        manifest: &CheckpointManifest,
        entries: &[(Key<K>, VersionedValue<V>)],
    ) -> Result<(), RecoveryError> {
        if self
            .metadata
            .target
            .iter()
            .any(|target| target.contiguous_index > 0)
            && entries.is_empty()
        {
            return Err(RecoveryError::CacheIncomplete);
        }
        let mut seen = BTreeSet::new();
        for (_, value) in entries {
            let index = manifest
                .per_shard_index
                .get(&value.commit.shard)
                .copied()
                .unwrap_or(0);
            if value.commit.epoch != manifest.epoch
                || value.commit.index == 0
                || value.commit.index > index
                || !seen.insert((value.commit.epoch, value.commit.shard, value.commit.index))
            {
                return Err(RecoveryError::CacheIncomplete);
            }
        }
        for (&shard, &index) in &manifest.per_shard_index {
            for required in 1..=index {
                if !seen.contains(&(manifest.epoch, shard, required)) {
                    return Err(RecoveryError::CacheIncomplete);
                }
            }
        }
        Ok(())
    }

    fn validate_suffix(
        &self,
        epoch: ConfigurationEpoch,
        operations: &[CommittedOperation<K, V>],
        next: &mut BTreeMap<(ConfigurationEpoch, u32), u64>,
        next_by_origin: &mut BTreeMap<(ConfigurationEpoch, u32, NodeId), u64>,
    ) -> Result<(), RecoveryError> {
        if self
            .metadata
            .target
            .iter()
            .any(|target| target.epoch != epoch)
        {
            return Err(RecoveryError::Epoch);
        }
        let configured_frontiers: Vec<_> = self
            .fault_manager
            .as_ref()
            .and_then(|manager| manager.active_recovery())
            .map(|active| active.session.per_shard_targets)
            .unwrap_or_default();
        for frontier in &configured_frontiers {
            for (&origin, &contiguous) in &frontier.contiguous_by_origin {
                next_by_origin
                    .entry((frontier.epoch, frontier.shard, origin))
                    .or_insert(contiguous);
            }
        }
        for frontier in self.staged_frontiers.values() {
            for (&origin, &contiguous) in &frontier.contiguous_by_origin {
                next_by_origin
                    .entry((frontier.epoch, frontier.shard, origin))
                    .and_modify(|installed| *installed = (*installed).max(contiguous))
                    .or_insert(contiguous);
            }
        }
        for operation in operations {
            if operation.identity.epoch != epoch {
                return Err(RecoveryError::Epoch);
            }
            let stream = (operation.identity.epoch, operation.identity.shard);
            let Some(target) = self
                .metadata
                .target
                .iter()
                .find(|target| (target.epoch, target.shard) == stream)
            else {
                return Err(RecoveryError::Manifest);
            };
            let sequence = operation.identity.recovery;
            let origin_key = (stream.0, stream.1, sequence.origin);
            let origin_tracking = next_by_origin
                .keys()
                .any(|(entry_epoch, entry_shard, _)| (*entry_epoch, *entry_shard) == stream);
            let expected = next_by_origin
                .get(&origin_key)
                .copied()
                .map(|installed| installed.saturating_add(1))
                .unwrap_or_else(|| {
                    if origin_tracking {
                        1
                    } else {
                        next.get(&stream).copied().unwrap_or(0).saturating_add(1)
                    }
                });
            let configured = configured_frontiers
                .iter()
                .find(|frontier| (frontier.epoch, frontier.shard) == stream);
            let target_limit = configured
                .and_then(|frontier| frontier.contiguous_by_origin.get(&sequence.origin))
                .copied()
                .map(|contiguous| {
                    let highest_known_hole = configured
                        .into_iter()
                        .flat_map(|frontier| frontier.known_holes.iter())
                        .filter(|hole| hole.origin == sequence.origin)
                        .map(|hole| hole.sequence)
                        .max()
                        .unwrap_or(0);
                    contiguous.max(highest_known_hole.saturating_add(1))
                })
                .or_else(|| {
                    if configured.is_some() {
                        None
                    } else {
                        Some(target.contiguous_index)
                    }
                });
            let skipped_sequences_are_known_holes = configured.is_some_and(|frontier| {
                sequence.sequence > expected
                    && (expected..sequence.sequence).all(|missing| {
                        frontier
                            .known_holes
                            .contains(&RecoverySequence::new(sequence.origin, missing))
                    })
            });
            if sequence.sequence == 0
                || sequence.sequence < expected
                || target_limit.is_none_or(|limit| sequence.sequence > limit)
                || configured.is_some_and(|frontier| {
                    frontier.known_holes.contains(&sequence)
                        || (sequence.sequence > expected && !skipped_sequences_are_known_holes)
                })
                || (configured.is_none() && sequence.sequence > expected)
            {
                return Err(RecoveryError::Gap(operation.commit_id()));
            }
            next_by_origin.insert(origin_key, sequence.sequence);
            next.entry(stream)
                .and_modify(|installed| *installed = (*installed).max(sequence.sequence))
                .or_insert(sequence.sequence);
        }
        Ok(())
    }

    fn cache_install(
        &mut self,
        cache: &VersionedCacheHandle<K, V>,
        entries: &[(Key<K>, VersionedValue<V>)],
    ) -> Result<(), RecoveryError> {
        if self.staged_recovery.is_none() {
            self.staged_recovery = Some(StagedRecovery::new(
                Vec::new(),
                Vec::new(),
                self.suffix.clone(),
                None,
                Vec::new(),
                self.installed_frontiers_for_stage(),
            )?);
        }
        let staged = self
            .staged_recovery
            .as_mut()
            .expect("cache staging was initialized");
        staged.cache_entries.extend_from_slice(entries);
        staged.cache_entries = canonical_cache_entries(staged.cache_entries.clone())?;
        staged.cache = VersionedCache::from_snapshot(&staged.cache_entries)
            .map_err(|error| RecoveryError::Cache(error.to_string()))?;
        for (key, value) in &staged.cache_entries {
            if !matches!(
                staged.cache.get_at_least(key, ReadFence::at_least(value.commit)),
                CacheLookup::Hit(cached) if cached.commit == value.commit
            ) {
                return Err(RecoveryError::CacheIncomplete);
            }
        }
        self.staged_cache_target = Some(cache.clone());
        Ok(())
    }

    fn publish_staged(&mut self) -> Result<(), FaultError> {
        let Some(staged) = self.staged_recovery.as_ref() else {
            return Ok(());
        };
        let cache_entries = staged.cache_entries.clone();
        let suffix = staged.suffix.clone();
        let checkpoint = staged.checkpoint.clone();
        let checkpoint_path = staged.checkpoint_path.clone();
        let checkpoint_manifest = self.staged_checkpoint_manifest.clone();

        if let Some(committed_log) = &self.committed_log {
            committed_log
                .lock()
                .validate_batch(&suffix)
                .map_err(|error| FaultError::RecoveryPending(error.to_string()))?;
        }
        if let Some(cache) = &self.staged_cache_target {
            cache.install_snapshot(&cache_entries).map_err(|error| {
                FaultError::RecoveryPending(format!("cache publication: {error}"))
            })?;
            for (key, value) in &cache_entries {
                if !matches!(
                    cache.get_at_least(key, ReadFence::at_least(value.commit)),
                    CacheLookup::Hit(cached) if cached.commit == value.commit
                ) {
                    return Err(FaultError::RecoveryPending(
                        "cache publication did not contain the staged value".into(),
                    ));
                }
            }
        }
        if let Some(committed_log) = &self.committed_log {
            committed_log
                .lock()
                .append_batch(suffix)
                .map_err(|error| FaultError::RecoveryPending(error.to_string()))?;
        }
        if let (Some(path), Some(manifest)) = (checkpoint_path, checkpoint_manifest) {
            match write_atomic_with_metadata(
                path,
                &checkpoint,
                manifest.epoch,
                manifest.per_shard_index.clone(),
            ) {
                Ok(written) if written == manifest => {}
                Ok(_) => {
                    return Err(FaultError::RecoveryPending(
                        "published checkpoint manifest changed".into(),
                    ));
                }
                Err(error) => {
                    return Err(FaultError::RecoveryPending(error.to_string()));
                }
            }
        }
        self.live_checkpoint = Some(checkpoint);
        self.staged_recovery = None;
        Ok(())
    }
}

fn cache_entries<const K: usize, const V: usize>(
    entries: &[(Key<K>, VersionedValue<V>)],
) -> Vec<(Vec<u8>, VersionedValue<V>)> {
    entries
        .iter()
        .map(|(key, value)| (key.to_vec(), *value))
        .collect()
}

fn recovery_bytes<T: Serialize>(value: &T) -> Vec<u8> {
    bincode::serialize(value).unwrap_or_default()
}

fn is_retryable_admission_error(error: &FaultError) -> bool {
    matches!(
        error,
        FaultError::PersistenceOutcome {
            outcome: PersistenceOutcome::NotWritten,
            ..
        } | FaultError::RecoveryPending(_)
            | FaultError::Transitioning
            | FaultError::StaleToken
            | FaultError::StaleEpoch { .. }
            | FaultError::LeaseExpired
            | FaultError::NotServing(_)
    )
}

/* recovery.rs ends here */
