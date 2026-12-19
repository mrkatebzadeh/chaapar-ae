/* loadgen.rs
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

use chaapar_client::net::{NetKind, Proto};
use chaapar_client::{ClientBuilder, ClientConfig, ReplicaSelector, Workload, WorkloadKind};
use chaapar_core::logging::{init, level_from_verbosity, logger_for};
use chaapar_core::params::{KEY_SIZE, VALUE_SIZE};
use chaapar_core::ConfigurationEpoch;
use clap::Parser;
use hdrhistogram::Histogram;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Parser, Debug)]
#[command(version, about = "Chaapar load generator", long_about = None)]
struct Args {
    /// Path to client config TOML
    #[arg(short, long, default_value = "client.toml")]
    config: String,

    /// Verbosity level (increase with -v)
    #[arg(short = 'v', action = clap::ArgAction::Count)]
    verbose: u8,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    const K: usize = KEY_SIZE;
    const V: usize = VALUE_SIZE;

    let args = Args::parse();
    init(level_from_verbosity(args.verbose));
    let log = logger_for("loadgen");
    log.info_event("startup", &[("config", args.config.clone())]);
    let cfg = ClientConfig::load_from(&args.config);

    // Build client
    let net = match cfg.network.as_deref() {
        Some("tcp") | None => NetKind::Tcp,
        Some("udp") => NetKind::Udp,
        Some("unix") => NetKind::Unix,
        Some("rdma") => NetKind::Rdma,
        Some(_) => NetKind::Tcp,
    };
    let proto = match cfg.client_protocol.as_deref() {
        Some("bincode") => Proto::Bincode,
        _ => Proto::Json,
    };
    let selector = match cfg.selector.as_deref() {
        Some("round_robin") => ReplicaSelector::RoundRobin,
        Some("all") => ReplicaSelector::All,
        _ => ReplicaSelector::Any,
    };
    let mut builder = ClientBuilder::<K, V>::new(net, proto, cfg.replicas.clone(), selector)
        .with_shards(cfg.shards.unwrap_or(1))
        .with_epoch(ConfigurationEpoch(cfg.epoch.unwrap_or(0)));
    if cfg.mode.as_deref() == Some("Waverunner") {
        builder = builder.with_waverunner_leaders(
            cfg.shard_leaders
                .clone()
                .unwrap_or_else(|| cfg.replicas.clone()),
        );
    }
    let client = match builder.build().await {
        Ok(client) => Arc::new(client),
        Err(error) => {
            log.error_event("client_build_failed", &[("error", error.to_string())]);
            return Err(error.into());
        }
    };

    // Build workload
    let kind = match cfg.workload.kind.as_str() {
        "A" | "a" => WorkloadKind::A,
        "B" | "b" => WorkloadKind::B,
        "C" | "c" => WorkloadKind::C,
        _ => WorkloadKind::B,
    };
    let keyspace = cfg.workload.keyspace.unwrap_or(100_000);
    let value_size = cfg.workload.value_size.unwrap_or(128);
    let mut wl = Workload::<K, V>::from_kind(kind, keyspace, value_size, 42);
    if let (Some(r), Some(w)) = (cfg.workload.read_pct, cfg.workload.write_pct) {
        wl = Workload::<K, V>::new(kind, keyspace, value_size, r, w, 42);
    }
    if let Some(d) = cfg.workload.distribution.as_deref() {
        match d {
            "zipfian" => wl.set_distribution(chaapar_client::ycsb::KeyDist::Zipfian { s: 1.03 }),
            "latest" => wl.set_distribution(chaapar_client::ycsb::KeyDist::Latest),
            _ => wl.set_distribution(chaapar_client::ycsb::KeyDist::Uniform),
        }
    }

    // Saturating load
    let conc = cfg.concurrency.unwrap_or(256);
    let dur = Duration::from_secs(cfg.duration_secs.unwrap_or(30));
    let stop_at = Instant::now() + dur;
    let ops = Arc::new(AtomicU64::new(0));

    log.info_event(
        "load_started",
        &[
            ("replica_count", cfg.replicas.len().to_string()),
            ("concurrency", conc.to_string()),
            ("duration_secs", format!("{:.2}", dur.as_secs_f64())),
            ("workload", cfg.workload.kind.clone()),
        ],
    );

    let mut tasks = Vec::with_capacity(conc);
    for i in 0..conc {
        let client_ref = client.clone();
        let ops = ops.clone();
        let mut loc_wl = wl.clone();
        let h = tokio::spawn(async move {
            log.debug_event("worker_started", &[("worker", i.to_string())]);
            let mut hist = Histogram::<u64>::new(3).unwrap(); // 3 sigfigs
            hist.auto(true);
            let mut _i = i;
            let mut completed = 0u64;
            while Instant::now() < stop_at {
                let t0 = Instant::now();
                let (operation, result) = if loc_wl.next_is_read() {
                    let key = loc_wl.gen_key();
                    ("get", client_ref.get(&key).await.map(|_| ()))
                } else {
                    let key = loc_wl.gen_key();
                    let val = loc_wl.gen_value();
                    ("put", client_ref.put(key, val).await)
                };
                if let Err(error) = result {
                    log.warn_event(
                        "operation_failed",
                        &[
                            ("worker", i.to_string()),
                            ("operation", operation.to_owned()),
                            ("error", error.to_string()),
                        ],
                    );
                }
                let dt = t0.elapsed().as_micros() as u64;
                let _ = hist.record(dt);
                ops.fetch_add(1, Ordering::Relaxed);
                completed += 1;
                _i += 1;
            }
            log.debug_event(
                "worker_completed",
                &[
                    ("worker", i.to_string()),
                    ("operations", completed.to_string()),
                ],
            );
            hist
        });
        tasks.push(h);
    }
    let mut agg = Histogram::<u64>::new(3).unwrap();
    agg.auto(true);
    for t in tasks {
        let h = t.await.unwrap();
        let _ = agg.add(&h);
    }

    let total = ops.load(Ordering::Relaxed);
    let tps = (total as f64) / (dur.as_secs_f64());
    println!(
        "Completed ops: {} in {:?} -> {:.2} ops/sec",
        total, dur, tps
    );
    println!(
        "Latency (usec): p50={} p95={} p99={}",
        agg.value_at_quantile(0.50),
        agg.value_at_quantile(0.95),
        agg.value_at_quantile(0.99)
    );
    Ok(())
}

/* loadgen.rs ends here */
