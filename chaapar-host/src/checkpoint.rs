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

use chaapar_core::checkpoint::{read_verified, write_atomic, CheckpointError, CheckpointManifest};
use std::path::Path;

pub fn create(path: impl AsRef<Path>, bytes: &[u8]) -> Result<CheckpointManifest, CheckpointError> {
    write_atomic(path, bytes)
}

pub fn install(
    path: impl AsRef<Path>,
    manifest: &CheckpointManifest,
) -> Result<Vec<u8>, CheckpointError> {
    read_verified(path, manifest)
}

/* checkpoint.rs ends here */
