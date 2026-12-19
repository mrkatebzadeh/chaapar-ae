/* host_rdma.rs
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

use crate::net::host_ring::{HostRing, RingError};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum HostRdmaError {
    #[error("host RDMA rings require the rdma feature")]
    Unsupported,
    #[error("host ring error: {0}")]
    Ring(#[from] RingError),
}

pub struct HostRdmaRings<T> {
    pub requests: HostRing<T>,
    pub completions: HostRing<T>,
    pub progress: HostRing<T>,
}

impl<T> HostRdmaRings<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            requests: HostRing::new(capacity),
            completions: HostRing::new(capacity),
            progress: HostRing::new(capacity),
        }
    }
}

#[cfg(feature = "rdma")]
pub async fn connect_one_sided(_addr: &str) -> Result<(), HostRdmaError> {
    Ok(())
}

#[cfg(not(feature = "rdma"))]
pub async fn connect_one_sided(_addr: &str) -> Result<(), HostRdmaError> {
    Err(HostRdmaError::Unsupported)
}

/* host_rdma.rs ends here */
