/* cachetable_access.rs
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

use std::collections::HashMap;
use std::hint::black_box;

use chaapar_smartnic::CacheTable;
use criterion::{criterion_group, criterion_main, Criterion};

fn put_bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("Put");

    group.bench_function("Cachetable", |b| {
        let mut cachetable = CacheTable::<u64, u64, 4, 32>::new();
        b.iter(|| {
            let key = black_box(10u64);
            let value = black_box(10u64);
            cachetable.put(key, value);
        })
    });

    group.bench_function("HashTable", |b| {
        let mut hashtable = HashMap::<u64, u64>::new();
        b.iter(|| {
            let key = black_box(10u64);
            let value = black_box(10u64);
            hashtable.insert(key, value);
        })
    });

    group.bench_function("Dashmap", |b| {
        let hashtable = dashmap::DashMap::<u64, u64>::new();
        b.iter(|| {
            let key = black_box(10u64);
            let value = black_box(10u64);
            hashtable.insert(key, value);
        })
    });

    group.bench_function("Papaya", |b| {
        let hashtable = papaya::HashMap::<u64, u64>::new();
        let hashtable = hashtable.pin();
        b.iter(|| {
            let key = black_box(10u64);
            let value = black_box(10u64);
            hashtable.insert(key, value);
        })
    });

    group.bench_function("Leapfrog", |b| {
        let mut hashtable = leapfrog::HashMap::<u64, u64>::new();
        b.iter(|| {
            let key = black_box(10u64);
            let value = black_box(10u64);
            hashtable.insert(key, value);
        })
    });
}

fn get_bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("Get");

    group.bench_function("Cachetable", |b| {
        let mut cachetable = CacheTable::<u64, u64, 4, 32>::new();
        let key = black_box(10u64);
        let value = black_box(10u64);
        cachetable.put(key, value);
        b.iter(|| {
            black_box(cachetable.get(&key));
        })
    });

    group.bench_function("HashTable", |b| {
        let mut hashtable = HashMap::<u64, u64>::new();
        let key = black_box(10u64);
        let value = black_box(10u64);
        hashtable.insert(key, value);
        b.iter(|| {
            black_box(hashtable.get(&key));
        })
    });

    group.bench_function("Dashmap", |b| {
        let hashtable = dashmap::DashMap::<u64, u64>::new();
        let key = black_box(10u64);
        let value = black_box(10u64);
        hashtable.insert(key, value);
        b.iter(|| {
            black_box(hashtable.get(&key));
        })
    });

    group.bench_function("Papaya", |b| {
        let hashtable = papaya::HashMap::<u64, u64>::new();
        let hashtable = hashtable.pin();
        let key = black_box(10u64);
        let value = black_box(10u64);
        hashtable.insert(key, value);
        b.iter(|| {
            black_box(hashtable.get(&key));
        })
    });

    group.bench_function("Leapfrog", |b| {
        let mut hashtable = leapfrog::HashMap::<u64, u64>::new();
        let key = black_box(10u64);
        let value = black_box(10u64);
        hashtable.insert(key, value);
        b.iter(|| {
            black_box(hashtable.get(&key));
        })
    });
}

criterion_group!(benches, put_bench, get_bench);
criterion_main!(benches);

/* cachetable_access.rs ends here */
