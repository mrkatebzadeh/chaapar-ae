/* error.rs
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

use thiserror::Error;

use crate::PersistenceOutcome;

#[derive(Error, Debug)]
pub enum ChaaparError {
    #[error("Cache miss for key {0}")]
    CacheMiss(String),
    #[error("Consensus failed: {0}")]
    ConsensusFailure(String),
    #[error("Sender rejected: {0}")]
    SenderRejected(String),
    #[error("Network error: {0}")]
    Network(String),
    #[error("Serialization error: {0}")]
    Serde(String),
    #[error("Persistence failed ({outcome:?}): {message}")]
    PersistenceOutcome {
        outcome: PersistenceOutcome,
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::ChaaparError;

    #[test]
    fn displays_expected_messages() {
        let err = ChaaparError::CacheMiss("alpha".to_string());
        assert_eq!(err.to_string(), "Cache miss for key alpha");

        let err = ChaaparError::ConsensusFailure("term mismatch".to_string());
        assert_eq!(err.to_string(), "Consensus failed: term mismatch");

        let err = ChaaparError::Network("timeout".to_string());
        assert_eq!(err.to_string(), "Network error: timeout");

        let err = ChaaparError::Serde("decode".to_string());
        assert_eq!(err.to_string(), "Serialization error: decode");
    }
}

/* error.rs ends here */
