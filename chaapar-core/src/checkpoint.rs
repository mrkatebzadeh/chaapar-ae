/* checkpoint.rs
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

use crate::semantics::{CommittedOperation, ConfigurationEpoch};
use crate::PersistenceOutcome;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::Path;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointManifest {
    pub epoch: ConfigurationEpoch,
    pub per_shard_index: BTreeMap<u32, u64>,
    pub byte_len: u64,
    pub checksum: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecoveryMessage<const K: usize, const V: usize> {
    CheckpointManifest(CheckpointManifest),
    CheckpointChunk { offset: u64, bytes: Vec<u8> },
    SuffixRequest { after: BTreeMap<u32, u64> },
    Suffix(Vec<CommittedOperation<K, V>>),
    Ready { epoch: ConfigurationEpoch },
}

#[derive(Debug, Error)]
pub enum CheckpointError {
    #[error("checkpoint I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("checkpoint serialization error: {0}")]
    Serialization(String),
    #[error("checkpoint length mismatch")]
    Length,
    #[error("checkpoint checksum mismatch")]
    Checksum,
    #[error("checkpoint persistence failed ({outcome:?}): {message}")]
    PersistenceOutcome {
        outcome: PersistenceOutcome,
        message: String,
    },
}

pub fn checksum(bytes: &[u8]) -> u32 {
    crc32fast::hash(bytes)
}

pub fn write_atomic(
    path: impl AsRef<Path>,
    bytes: &[u8],
) -> Result<CheckpointManifest, CheckpointError> {
    write_atomic_with_metadata(path, bytes, ConfigurationEpoch::ZERO, BTreeMap::new())
}

pub fn write_atomic_with_metadata(
    path: impl AsRef<Path>,
    bytes: &[u8],
    epoch: ConfigurationEpoch,
    per_shard_index: BTreeMap<u32, u64>,
) -> Result<CheckpointManifest, CheckpointError> {
    let path = path.as_ref();
    let temporary = path.with_extension("tmp");
    let mut file =
        File::create(&temporary).map_err(|error| CheckpointError::PersistenceOutcome {
            outcome: PersistenceOutcome::NotWritten,
            message: error.to_string(),
        })?;
    file.write_all(bytes)
        .map_err(|error| CheckpointError::PersistenceOutcome {
            outcome: PersistenceOutcome::NotWritten,
            message: error.to_string(),
        })?;
    file.sync_all()
        .map_err(|error| CheckpointError::PersistenceOutcome {
            outcome: PersistenceOutcome::NotWritten,
            message: error.to_string(),
        })?;
    fs::rename(&temporary, path).map_err(|error| CheckpointError::PersistenceOutcome {
        outcome: PersistenceOutcome::Indeterminate,
        message: error.to_string(),
    })?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| CheckpointError::PersistenceOutcome {
            outcome: PersistenceOutcome::Indeterminate,
            message: error.to_string(),
        })?;
    Ok(CheckpointManifest {
        epoch,
        per_shard_index,
        byte_len: bytes.len() as u64,
        checksum: checksum(bytes),
    })
}

pub fn read_verified(
    path: impl AsRef<Path>,
    manifest: &CheckpointManifest,
) -> Result<Vec<u8>, CheckpointError> {
    let mut bytes = Vec::new();
    File::open(path)?.read_to_end(&mut bytes)?;
    if bytes.len() as u64 != manifest.byte_len {
        return Err(CheckpointError::Length);
    }
    if checksum(&bytes) != manifest.checksum {
        return Err(CheckpointError::Checksum);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::{read_verified, write_atomic, CheckpointManifest};

    #[test]
    fn relative_checkpoint_path_syncs_the_current_directory() {
        let path = format!(
            "chaapar-relative-checkpoint-{}-{}",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        );
        let _ = std::fs::remove_file(&path);
        let manifest = write_atomic(&path, b"checkpoint").unwrap();
        assert_eq!(
            read_verified(&path, &CheckpointManifest { ..manifest }).unwrap(),
            b"checkpoint"
        );
        std::fs::remove_file(path).unwrap();
    }
}

/* checkpoint.rs ends here */
