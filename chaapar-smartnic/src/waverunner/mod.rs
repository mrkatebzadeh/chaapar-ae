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

#[cfg(feature = "bf3-dpdk")]
pub mod dpdk;
#[cfg(feature = "bf3-dpdk")]
pub use dpdk::DpdkTransport;
pub mod dpdk_wire;
pub mod follower;
pub mod host_channel;
pub mod ingress;
pub mod leader;
pub mod request_handler;
pub mod response_router;
pub mod state;
