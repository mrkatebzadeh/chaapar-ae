/* paper_conformance.rs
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

use chaapar_core::types::{Key, Value};
use chaapar_smartnic::cache::{CacheBackend, NoCache};

#[test]
fn current_public_cache_contract_remains_usable() {
    let cache = NoCache::<8, 47>;
    let key: Key<8> = [1; 8];
    let value: Value<47> = [2; 47];
    cache.put(key, value);
    assert_eq!(cache.get(&key), None);
}
