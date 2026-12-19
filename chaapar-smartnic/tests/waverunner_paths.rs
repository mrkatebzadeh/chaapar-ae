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

use chaapar_smartnic::waverunner::request_handler::waverunner_shard_for;

#[test]
fn shard_routing_is_deterministic_for_256_keys() {
    for value in 0..=255u8 {
        let key = [value; 8];
        assert!(waverunner_shard_for(&key, 8) < 8);
        assert_eq!(waverunner_shard_for(&key, 8), waverunner_shard_for(&key, 8));
    }
}
