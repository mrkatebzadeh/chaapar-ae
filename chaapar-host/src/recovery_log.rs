/* recovery_log.rs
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

use chaapar_core::logging::logger_for;
use chaapar_core::{CommittedOperation, NodeId, OperationDigest, RecoveryFrontier, RetentionAck};
use crc32fast::Hasher;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum RecoveryLogError {
    #[error("recovery log I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("recovery log serialization error: {0}")]
    Serialization(String),
    #[error("recovery log checksum mismatch")]
    Checksum,
    #[error("recovery log corruption: {0}")]
    Corruption(String),
    #[error("retention digest does not match the committed operation")]
    DigestMismatch,
}

#[derive(Debug, Clone)]
pub struct Replay<const K: usize, const V: usize> {
    pub operations: Vec<CommittedOperation<K, V>>,
    pub progress: Vec<RecoveryFrontier>,
}

pub struct RecoveryLog<const K: usize, const V: usize> {
    path: PathBuf,
    file: File,
    index: Arc<Mutex<Option<RecoveryIndex<K, V>>>>,
}

// Append installs index entries only after sync_data. Readers can observe the
// last published batch while the log owner syncs its next batch or progress.
pub(crate) struct PublishedLog<const K: usize, const V: usize>(
    Arc<Mutex<Option<RecoveryIndex<K, V>>>>,
);

impl<const K: usize, const V: usize> PublishedLog<K, V> {
    pub(crate) fn get(&self, key: &[u8; K]) -> Option<[u8; V]> {
        self.0
            .lock()
            .expect("recovery index mutex poisoned")
            .as_ref()
            .and_then(|index| index.latest.get(key))
            .map(|op| op.value)
    }
}

type ProtocolGroup<const K: usize> = (chaapar_core::ConfigurationEpoch, u32, [u8; K]);

struct ProtocolGroupIndex<const K: usize, const V: usize> {
    representative: CommittedOperation<K, V>,
    positions: HashMap<chaapar_core::ProtocolPosition, CommittedOperation<K, V>>,
}

struct RecoveryIndex<const K: usize, const V: usize> {
    log_len: u64,
    latest: BTreeMap<[u8; K], CommittedOperation<K, V>>,
    groups: HashMap<ProtocolGroup<K>, ProtocolGroupIndex<K, V>>,
}

impl<const K: usize, const V: usize> RecoveryIndex<K, V> {
    fn new(log_len: u64) -> Self {
        Self {
            log_len,
            latest: BTreeMap::new(),
            groups: HashMap::new(),
        }
    }

    fn validate(&self, operation: &CommittedOperation<K, V>) -> Result<(), RecoveryLogError> {
        let group_key = (
            operation.identity.epoch,
            operation.identity.shard,
            operation.key,
        );
        if let Some(group) = self.groups.get(&group_key) {
            if group
                .representative
                .protocol_position
                .precedes_same_protocol(operation.protocol_position)
                .is_none()
            {
                return Err(RecoveryLogError::Corruption(
                    "same-key operations have incomparable protocol positions".into(),
                ));
            }
            if group
                .positions
                .get(&operation.protocol_position)
                .is_some_and(|existing| existing != operation)
            {
                return Err(RecoveryLogError::Corruption(
                    "same-key operations have incomparable protocol positions".into(),
                ));
            }
        }
        if let Some(current) = self.latest.get(&operation.key) {
            operation_order(current, operation)?;
        }
        Ok(())
    }

    fn insert(&mut self, operation: &CommittedOperation<K, V>) -> Result<(), RecoveryLogError> {
        self.validate(operation)?;
        let group_key = (
            operation.identity.epoch,
            operation.identity.shard,
            operation.key,
        );
        let group = self.groups.entry(group_key).or_insert_with(|| {
            let mut positions = HashMap::new();
            positions.insert(operation.protocol_position, operation.clone());
            ProtocolGroupIndex {
                representative: operation.clone(),
                positions,
            }
        });
        group
            .positions
            .entry(operation.protocol_position)
            .or_insert_with(|| operation.clone());

        match self.latest.get(&operation.key) {
            Some(current) if operation_order(current, operation)? != Ordering::Less => {}
            _ => {
                self.latest.insert(operation.key, operation.clone());
            }
        }
        Ok(())
    }
}

impl<const K: usize, const V: usize> RecoveryLog<K, V> {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, RecoveryLogError> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&path)
            .map_err(|error| {
                logger_for("recovery").error_event(
                    "open_error",
                    &[
                        ("path", path.display().to_string()),
                        ("error", error.to_string()),
                    ],
                );
                error
            })?;
        logger_for("recovery").info_event("open", &[("path", path.display().to_string())]);
        Ok(Self {
            path,
            file,
            index: Arc::new(Mutex::new(None)),
        })
    }

    pub(crate) fn published(&self) -> PublishedLog<K, V> {
        PublishedLog(self.index.clone())
    }

    pub fn append(&mut self, operation: &CommittedOperation<K, V>) -> Result<(), RecoveryLogError> {
        self.append_batch(std::slice::from_ref(operation))
    }

    pub fn append_batch(
        &mut self,
        operations: &[CommittedOperation<K, V>],
    ) -> Result<(), RecoveryLogError> {
        let log = logger_for("recovery");
        self.refresh_index()?;
        let mut batch_index = RecoveryIndex::new(0);
        let mut records = Vec::new();
        {
            let index = self.index.lock().expect("recovery index mutex poisoned");
            let index = index
                .as_ref()
                .expect("refresh_index initializes the recovery index");
            for operation in operations {
                index.validate(operation)?;
                batch_index.insert(operation)?;
                let payload = bincode::serialize(operation).map_err(|error| {
                    log.error_event("append_batch_error", &[("error", error.to_string())]);
                    RecoveryLogError::Serialization(error.to_string())
                })?;
                let length = u32::try_from(payload.len()).map_err(|error| {
                    log.error_event("append_batch_error", &[("error", error.to_string())]);
                    RecoveryLogError::Serialization("record is too large".into())
                })?;
                let checksum = checksum(&payload);
                records.extend_from_slice(&length.to_be_bytes());
                records.extend_from_slice(&checksum.to_be_bytes());
                records.extend_from_slice(&payload);
            }
        }
        self.file.write_all(&records).map_err(|error| {
            log.error_event("append_batch_error", &[("error", error.to_string())]);
            error
        })?;
        self.file.sync_data().map_err(|error| {
            log.error_event("append_batch_error", &[("error", error.to_string())]);
            error
        })?;
        let mut index = self.index.lock().expect("recovery index mutex poisoned");
        let index = index
            .as_mut()
            .expect("refresh_index initializes the recovery index");
        for operation in operations {
            index.insert(operation)?;
        }
        index.log_len = index.log_len.saturating_add(records.len() as u64);
        Ok(())
    }

    pub fn retain(
        &mut self,
        operation: CommittedOperation<K, V>,
        digest: OperationDigest,
        replica: NodeId,
    ) -> Result<RetentionAck, RecoveryLogError> {
        if operation.digest() != digest {
            return Err(RecoveryLogError::DigestMismatch);
        }
        self.append(&operation)?;
        Ok(RetentionAck {
            identity: operation.identity,
            digest,
            replica,
        })
    }

    pub fn replay(&self) -> Result<Replay<K, V>, RecoveryLogError> {
        let log = logger_for("recovery");
        let mut file = File::open(&self.path).map_err(|error| {
            log.error_event(
                "replay_error",
                &[
                    ("operation", "open".to_owned()),
                    ("error", error.to_string()),
                ],
            );
            error
        })?;
        file.seek(SeekFrom::Start(0)).map_err(|error| {
            log.error_event(
                "replay_error",
                &[
                    ("operation", "seek".to_owned()),
                    ("error", error.to_string()),
                ],
            );
            error
        })?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).map_err(|error| {
            log.error_event(
                "replay_error",
                &[
                    ("operation", "read".to_owned()),
                    ("error", error.to_string()),
                ],
            );
            error
        })?;
        let mut offset = 0usize;
        let mut operations = Vec::new();
        while bytes.len().saturating_sub(offset) >= 8 {
            let length = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
            let expected = u32::from_be_bytes(bytes[offset + 4..offset + 8].try_into().unwrap());
            let end = offset.saturating_add(8).saturating_add(length);
            if end > bytes.len() {
                let file = self.file.try_clone()?;
                file.set_len(offset as u64)?;
                file.sync_data()?;
                logger_for("recovery").warn_event(
                    "replay_skip",
                    &[
                        ("offset", offset.to_string()),
                        (
                            "remaining_bytes",
                            bytes.len().saturating_sub(offset).to_string(),
                        ),
                    ],
                );
                break;
            }
            let payload = &bytes[offset + 8..end];
            if checksum(payload) != expected {
                logger_for("recovery").error_event(
                    "replay_error",
                    &[
                        ("error", "checksum mismatch".to_owned()),
                        ("offset", offset.to_string()),
                    ],
                );
                return Err(RecoveryLogError::Checksum);
            }
            let operation = bincode::deserialize(payload).map_err(|error| {
                logger_for("recovery").error_event(
                    "replay_error",
                    &[("error", error.to_string()), ("offset", offset.to_string())],
                );
                RecoveryLogError::Serialization(error.to_string())
            })?;
            operations.push(operation);
            offset = end;
        }
        let mut index = RecoveryIndex::new(bytes.len() as u64);
        for operation in &operations {
            index.insert(operation)?;
        }
        if offset < bytes.len() {
            let file = self.file.try_clone()?;
            file.set_len(offset as u64)?;
            file.sync_data()?;
        }
        index.log_len = self.path.metadata()?.len();
        let progress = self.load_progress().map_err(|error| {
            logger_for("recovery").error_event("progress_error", &[("error", error.to_string())]);
            error
        })?;
        *self.index.lock().expect("recovery index mutex poisoned") = Some(index);
        let replay = Replay {
            operations,
            progress,
        };
        logger_for("recovery").debug_event(
            "replay_complete",
            &[
                ("records", replay.operations.len().to_string()),
                ("progress", replay.progress.len().to_string()),
            ],
        );
        Ok(replay)
    }

    pub fn latest_for_key(
        &self,
        key: &chaapar_core::Key<K>,
    ) -> Result<Option<CommittedOperation<K, V>>, RecoveryLogError> {
        self.refresh_index()?;
        Ok(self
            .index
            .lock()
            .expect("recovery index mutex poisoned")
            .as_ref()
            .and_then(|index| index.latest.get(key).cloned()))
    }

    fn refresh_index(&self) -> Result<(), RecoveryLogError> {
        let log_len = self.path.metadata()?.len();
        let stale = self
            .index
            .lock()
            .expect("recovery index mutex poisoned")
            .as_ref()
            .is_none_or(|index| index.log_len != log_len);
        if stale {
            self.replay()?;
        } else {
            self.load_progress()?;
        }
        Ok(())
    }

    pub fn persist_progress(&self, progress: &[RecoveryFrontier]) -> Result<(), RecoveryLogError> {
        let log = logger_for("recovery");
        let path = self.progress_path();
        let temporary = path.with_extension("progress.tmp");
        let payload = bincode::serialize(progress)
            .map_err(|error| RecoveryLogError::Serialization(error.to_string()))?;
        let mut file = File::create(&temporary)?;
        file.write_all(&checksum(&payload).to_be_bytes())?;
        file.write_all(&payload)?;
        file.sync_all()?;
        fs::rename(&temporary, &path)?;
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        File::open(parent)?.sync_all()?;
        log.debug_event(
            "progress_persisted",
            &[("count", progress.len().to_string())],
        );
        Ok(())
    }

    fn load_progress(&self) -> Result<Vec<RecoveryFrontier>, RecoveryLogError> {
        let path = self.progress_path();
        if !path.exists() {
            return Ok(Vec::new());
        }
        let bytes = fs::read(path)?;
        if bytes.len() < 4 {
            return Err(RecoveryLogError::Checksum);
        }
        let expected = u32::from_be_bytes(bytes[..4].try_into().unwrap());
        let payload = &bytes[4..];
        if checksum(payload) != expected {
            return Err(RecoveryLogError::Checksum);
        }
        bincode::deserialize(payload)
            .map_err(|error| RecoveryLogError::Serialization(error.to_string()))
    }

    fn progress_path(&self) -> PathBuf {
        self.path.with_extension("progress")
    }
}

fn operation_order<const K: usize, const V: usize>(
    left: &CommittedOperation<K, V>,
    right: &CommittedOperation<K, V>,
) -> Result<Ordering, RecoveryLogError> {
    if left == right {
        return Ok(Ordering::Equal);
    }
    if left.key != right.key
        || left.identity.epoch != right.identity.epoch
        || left.identity.shard != right.identity.shard
    {
        return Ok((
            left.identity.epoch,
            left.identity.shard,
            left.identity.recovery.origin,
            left.identity.recovery.sequence,
        )
            .cmp(&(
                right.identity.epoch,
                right.identity.shard,
                right.identity.recovery.origin,
                right.identity.recovery.sequence,
            )));
    }
    match left
        .protocol_position
        .precedes_same_protocol(right.protocol_position)
    {
        Some(true) => Ok(Ordering::Less),
        Some(false)
            if right
                .protocol_position
                .precedes_same_protocol(left.protocol_position)
                == Some(true) =>
        {
            Ok(Ordering::Greater)
        }
        Some(false) | None => Err(RecoveryLogError::Corruption(
            "same-key operations have incomparable protocol positions".into(),
        )),
    }
}

fn checksum(payload: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(payload);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chaapar_core::{
        ClientRequestId, ConfigurationEpoch, OperationIdentity, ProtocolPosition, RecoverySequence,
    };

    fn operation(sequence: u64, position: u64, value: u8) -> CommittedOperation<8, 8> {
        CommittedOperation {
            identity: OperationIdentity::new(
                ConfigurationEpoch(1),
                0,
                ClientRequestId {
                    client: 1,
                    sequence,
                },
                RecoverySequence::new(1, sequence),
            ),
            protocol_position: ProtocolPosition::Raft {
                term: 1,
                index: position,
            },
            key: [7; 8],
            value: [value; 8],
        }
    }

    #[test]
    fn latest_for_key_uses_protocol_order_after_incremental_appends() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("host-recovery.log");
        let mut log = RecoveryLog::<8, 8>::open(&path).unwrap();
        let protocol_latest = operation(1, 2, 1);
        log.append(&protocol_latest).unwrap();
        log.append(&operation(2, 1, 2)).unwrap();

        assert_eq!(log.latest_for_key(&[7; 8]).unwrap(), Some(protocol_latest));
        assert_eq!(log.replay().unwrap().operations.len(), 2);
    }

    #[test]
    fn incremental_validation_rejects_incomparable_protocol_positions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("host-recovery.log");
        let mut log = RecoveryLog::<8, 8>::open(&path).unwrap();
        let first = operation(1, 1, 1);
        log.append(&first).unwrap();
        let mut incomparable = operation(2, 2, 2);
        incomparable.protocol_position = ProtocolPosition::MultiPaxos { ballot: 1, slot: 2 };

        assert!(log.append(&incomparable).is_err());
        assert_eq!(log.replay().unwrap().operations, vec![first.clone()]);
        assert_eq!(log.latest_for_key(&first.key).unwrap(), Some(first));
    }
}

/* recovery_log.rs ends here */
