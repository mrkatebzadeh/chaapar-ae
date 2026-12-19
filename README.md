# Chaapar

Source code for *Chaapar: An Extensible SmartNIC-Based Architecture for Replication Protocols* (NSDI ’27). Chaapar runs replication and caching on a SmartNIC while keeping the datastore on the host.

## Getting Started Instructions

On Linux, install Python 3, a C toolchain, and Rust via [rustup](https://rustup.rs/). This repository selects nightly Rust. From the repository root, run:

```sh
cargo fetch --locked --target host-tuple
python3 scripts/unix_e2e.py 100
```

The first command fills the Cargo cache for the script’s offline build. The script starts three Multi-Paxos replicas on one machine, checks 100 writes and reads, and verifies the leader’s host log. Look for `PASS: three-node Multi-Paxos Unix e2e`.

## Detailed Instructions

Run these end-to-end checks after the quick start. They use the paper’s one-client, three-replica layout, with one controller and one host datastore manager per replica. All seven processes run on one Linux machine. The client, replicas, and host managers communicate over loopback TCP.

```sh
for protocol in multipaxos hermes zab craq; do
    python3 scripts/unix_e2e.py --no-build --ingress tcp --protocol "$protocol" 100 || exit 1
done
```

Each run writes 100 distinct keys through replica 1 and reads back each value from the same replica. Replica 1 is the leader for Multi-Paxos and ZAB, the write coordinator for Hermes, and the chain head for CRAQ. After writeback drains, the script reopens replica 1’s stopped host log and checks the values and persisted materialization frontier. Expect `verified_puts=100 verified_gets=100`, `distinct_materialized_keys=100`, and a `PASS` line for each protocol. A failed run leaves its logs and configs in the temporary directory it prints. Omit `--no-build` if you skipped the quick start.

These checks use in-memory backends and do not test follower reads or failover. Raft is not included: the ordinary controller’s Raft path rejects the test write while validating remote retention acknowledgements. The paper used NVIDIA BlueField-3 SmartNICs; no testbed is provided, and these checks do not exercise the hardware data path or reproduce performance results.

For the software test suite, run `cargo test --locked`. Example service configurations are in [`configs/`](configs/).

### CPU-only experiments inspired by Figures 6 and 7

```sh
cargo fetch --locked --target host-tuple
python3 scripts/run_cpu_experiments.py target/cpu-experiments

python3 -m venv target/plot-venv
. target/plot-venv/bin/activate
python -m pip install matplotlib
python scripts/plot_cpu_experiments.py target/cpu-experiments/summary.csv
```

Choose a new output directory for each run. The runner saves one request CSV, the service configs, and logs per case, plus `summary.csv` and `environment.json`. The plotting command writes `fig6-cpu-protocol-latency.png` and `fig7-cpu-latency-throughput.png` next to the summary.

- **Protocol latency:** Multi-Paxos, Hermes, ZAB, and CRAQ at 40 offered operations/s, with 50/50 and 95/5 read/write mixes.
- **Latency under load:** Hermes and Multi-Paxos at 40, 75, 125, and 250 offered operations/s with the 50/50 mix. The x-axis counts successful operations only.

Each case starts a fresh three-replica cluster and preloads 64 keys. One client uses eight TCP connections to replica 1 and checks values on reads. Each case schedules 400 requests by default. Use `--requests` to change that count and `--low-rate` or `--load-rates` to change the offered rates. The protocol chart shows dispatch-to-reply latency; the load chart starts the clock at the scheduled arrival, so it includes client-side queueing. The CSV counts wrong or missing values and request errors as failures, and full client queues as drops. Neither failures nor drops enter latency percentiles.

These are single-run, warm-key experiments on one machine, not the paper's hardware baselines, a cache-hit sweep, or a claim about reproduced performance. Timer granularity and competition between the local processes can affect the curves.
