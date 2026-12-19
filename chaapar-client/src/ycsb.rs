/* ycsb.rs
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

use chaapar_core::{Key, Value};
use rand::{rngs::StdRng, Rng, SeedableRng};
use rand_distr::{Distribution, Zipf};

#[derive(Clone, Copy, Debug)]
pub enum WorkloadKind {
    A,
    B,
    C,
}

#[derive(Clone)]
pub struct Workload<const K: usize, const V: usize> {
    keyspace: u64,
    value_size: usize,
    read_pct: u8,
    rng: StdRng,
    dist: KeyDist,
}

#[derive(Clone)]
pub enum KeyDist {
    Uniform,
    Zipfian { s: f64 },
    Latest,
}

impl<const K: usize, const V: usize> Workload<K, V> {
    pub fn new(
        _kind: WorkloadKind,
        keyspace: u64,
        value_size: usize,
        read_pct: u8,
        _write_pct: u8,
        seed: u64,
    ) -> Self {
        Self {
            keyspace,
            value_size,
            read_pct,
            rng: StdRng::seed_from_u64(seed),
            dist: KeyDist::Uniform,
        }
    }
    pub fn from_kind(kind: WorkloadKind, keyspace: u64, value_size: usize, seed: u64) -> Self {
        match kind {
            WorkloadKind::A => Self::new(kind, keyspace, value_size, 50, 50, seed),
            WorkloadKind::B => Self::new(kind, keyspace, value_size, 95, 5, seed),
            WorkloadKind::C => Self::new(kind, keyspace, value_size, 100, 0, seed),
        }
    }
    pub fn set_distribution(&mut self, d: KeyDist) {
        self.dist = d;
    }
    pub fn gen_key(&mut self) -> Key<K> {
        let n: u64 = match self.dist {
            KeyDist::Uniform => self.rng.gen_range(0..self.keyspace),
            KeyDist::Zipfian { s } => {
                let n_items = self.keyspace;
                let zipf = Zipf::new(n_items, s)
                    .unwrap_or_else(|_| Zipf::new(n_items.max(1), 1.03).unwrap());
                let v_f: f64 = zipf.sample(&mut self.rng);
                let v = v_f as u64;
                v.saturating_sub(1)
            }
            KeyDist::Latest => {
                // Bias towards latest keys (higher indices): use exponential decay from the end
                let u: f64 = self.rng.gen();
                let decay = 0.01; // tweak for skew; smaller = more skew
                let offset = (-u.ln() / decay) as u64;
                self.keyspace.saturating_sub(1 + offset)
            }
        };
        let mut key = [0u8; K];
        let bytes = n.to_le_bytes();
        let len = K.min(bytes.len());
        key[..len].copy_from_slice(&bytes[..len]);
        key
    }
    pub fn gen_value(&mut self) -> Value<V> {
        let mut value = [0u8; V];
        let fill = self.value_size.min(V);
        for b in value.iter_mut().take(fill) {
            *b = b'v';
        }
        value
    }
    pub fn next_is_read(&mut self) -> bool {
        let x: u8 = self.rng.gen_range(0..100);
        x < self.read_pct
    }
}

/* ycsb.rs ends here */

#[cfg(test)]
mod tests {
    use super::*;
    use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};

    const K: usize = KEY_SIZE;
    const V: usize = VALUE_SIZE;

    fn num_from_key(key: &Key<K>) -> u64 {
        let mut bytes = [0u8; 8];
        let len = K.min(bytes.len());
        bytes[..len].copy_from_slice(&key[..len]);
        u64::from_le_bytes(bytes)
    }

    #[test]
    fn gen_key_within_bounds_uniform() {
        let mut wl = Workload::<K, V>::from_kind(WorkloadKind::A, 100, 4, 42);
        wl.set_distribution(KeyDist::Uniform);
        for _ in 0..100 {
            let k = wl.gen_key();
            let n = num_from_key(&k);
            assert!(n < 100);
        }
    }

    #[test]
    fn gen_key_within_bounds_zipf_latest() {
        let mut wl = Workload::<K, V>::from_kind(WorkloadKind::B, 50, 8, 7);
        wl.set_distribution(KeyDist::Zipfian { s: 1.2 });
        let k1 = wl.gen_key();
        let n1 = num_from_key(&k1);
        assert!(n1 < 50);

        wl.set_distribution(KeyDist::Latest);
        let k2 = wl.gen_key();
        let n2 = num_from_key(&k2);
        assert!(n2 < 50);
    }

    #[test]
    fn gen_value_len_matches() {
        let mut wl = Workload::<K, V>::from_kind(WorkloadKind::C, 10, 16, 100);
        let v = wl.gen_value();
        assert_eq!(v[..16], [b'v'; 16]);
    }

    #[test]
    fn distribution_uniform_spread() {
        let mut wl = Workload::<K, V>::from_kind(WorkloadKind::A, 100, 8, 1234);
        wl.set_distribution(KeyDist::Uniform);
        let mut seen = std::collections::HashSet::new();
        for _ in 0..10_000 {
            let k = wl.gen_key();
            seen.insert(k);
        }
        // Expect broad coverage: at least 80 distinct keys out of 100
        assert!(seen.len() >= 80, "insufficient spread: {}", seen.len());
    }

    #[test]
    fn distribution_zipf_skewed() {
        let mut wl = Workload::<K, V>::from_kind(WorkloadKind::A, 100, 8, 4321);
        wl.set_distribution(KeyDist::Zipfian { s: 1.2 });
        let mut counts = vec![0usize; 100];
        for _ in 0..20_000 {
            let k = wl.gen_key();
            let idx = num_from_key(&k) as usize;
            counts[idx] += 1;
        }
        counts.sort_unstable_by(|a, b| b.cmp(a));
        let top10_sum: usize = counts.iter().take(10).sum();
        let total: usize = counts.iter().sum();
        // Expect top 10% to account for a substantial share (at least 30%)
        assert!(top10_sum * 100 / total >= 30, "zipf skew too weak");
    }
}
