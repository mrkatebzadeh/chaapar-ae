#!/usr/bin/env python3
# Copyright (C) 2025 M.R. Siavash Katebzadeh <mr@katebzadeh.xyz>
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program. If not, see <https://www.gnu.org/licenses/>.

"""Collect CPU-only data for analogues of Chaapar Figs. 6 and 7."""

import argparse
import csv
import json
import math
import os
from pathlib import Path
import platform
import subprocess

from unix_e2e import ROOT, show_diagnostics, start_cluster, stop_all

PROTOCOLS = ("multipaxos", "hermes", "zab", "craq")
CONNECTIONS = 8
FIELDS = ("experiment", "protocol", "mix", "offered_ops_s", "achieved_ops_s",
          "requested", "gets", "puts", "ok", "failed", "dropped",
          "elapsed_s", "p50_us", "p99_us", "sample_file")


def summarize(path, output, experiment, protocol, mix, rate, requests):
    with path.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    if [int(row["index"]) for row in rows] != list(range(requests)):
        raise RuntimeError(f"missing or reordered request records in {path}")

    # At low load compare request RTTs, not the client timer's wake-up delay.
    start_field = "dispatched_us" if experiment == "protocol" else "scheduled_us"
    latencies = sorted(int(row["completed_us"]) - int(row[start_field])
                       for row in rows if row["status"] == "ok")
    if latencies and latencies[0] < 0:
        raise RuntimeError(f"negative latency in {path}")
    gets = sum(row["operation"] == "get" for row in rows)
    if gets != requests * (50 if mix == "A" else 95) // 100:
        raise RuntimeError(f"unexpected operation mix in {path}")
    dropped = sum(row["status"] == "dropped" for row in rows)
    elapsed = max(requests / rate, max(int(row["completed_us"]) for row in rows) / 1e6)

    def quantile(q):
        return latencies[math.ceil(q * len(latencies)) - 1] if latencies else ""

    return dict(experiment=experiment, protocol=protocol, mix=mix, offered_ops_s=rate,
                achieved_ops_s=round(len(latencies) / elapsed, 3), requested=requests,
                gets=gets, puts=requests - gets, ok=len(latencies),
                failed=requests - len(latencies) - dropped, dropped=dropped,
                elapsed_s=round(elapsed, 6), p50_us=quantile(0.50), p99_us=quantile(0.99),
                sample_file=str(path.relative_to(output)))


def run_case(output, case, requests, controller, manager, client):
    experiment, protocol, mix, rate = case
    workdir = output / f"{experiment}-{protocol}-{mix}-{rate}"
    workdir.mkdir()
    # The benchmark uses TCP endpoints; pass absolute diagnostic paths to the services.
    args = argparse.Namespace(protocol=protocol, ingress="tcp", host_batch_size=1,
                              startup_timeout=30.0)
    processes = []
    path = workdir / "requests.csv"
    try:
        endpoints, _ = start_cluster(workdir, args, controller, manager, processes)
        with (workdir / "client.log").open("w") as log:
            subprocess.run([str(client), endpoints[0], mix.lower(), str(rate), str(requests),
                            str(CONNECTIONS), str(path)],
                           cwd=ROOT, check=True, timeout=requests / rate + 30,
                           stdout=log, stderr=subprocess.STDOUT)
        if any(proc.poll() is not None for _, proc, _, _ in processes):
            raise RuntimeError("a cluster process exited before the end of the run")
        return summarize(path, output, *case, requests)
    except Exception:
        show_diagnostics(processes)
        print(f"See {workdir} for configs and logs.", flush=True)
        raise
    finally:
        stop_all(processes)
        for _, _, log, _ in processes:
            log.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for logs, configs, and CSVs")
    parser.add_argument("--requests", type=int, default=400,
                        help="requests per case, a positive multiple of 20 (default: 400)")
    parser.add_argument("--low-rate", type=int, default=40, help="protocol comparison offered ops/s")
    parser.add_argument("--load-rates", type=int, nargs=4, default=(40, 75, 125, 250),
                        help="four increasing offered rates for the load sweep")
    parser.add_argument("--no-build", action="store_true")
    args = parser.parse_args()
    if not 20 <= args.requests <= 10000 or args.requests % 20:
        parser.error("--requests must be a multiple of 20 from 20 to 10000")
    if args.low_rate < 1 or sorted(set(args.load_rates)) != list(args.load_rates) or args.load_rates[0] < 1:
        parser.error("offered rates must be positive and load rates strictly increasing")

    if not args.no_build:
        subprocess.run(["cargo", "build", "--release", "--locked", "--offline",
                        "-p", "chaapar-smartnic", "--bin", "chaapar-controller",
                        "--example", "cpu_experiment_client",
                        "-p", "chaapar-host", "--bin", "chaapar-datastore-manager"],
                       cwd=ROOT, check=True)
    release = ROOT / "target/release"
    binaries = (release / "chaapar-controller", release / "chaapar-datastore-manager",
                release / "examples/cpu_experiment_client")
    if not all(path.is_file() for path in binaries):
        parser.error("missing release executables; rerun without --no-build")

    output = args.output.resolve()
    output.mkdir(parents=True)
    os.environ["TOKIO_WORKER_THREADS"] = "2"
    (output / "environment.json").write_text(json.dumps({
        "platform": platform.platform(), "logical_cpus": os.cpu_count(),
        "connections": CONNECTIONS, "tokio_workers_per_service": 2,
        "transport": "loopback TCP", "requests_per_case": args.requests,
    }, indent=2) + "\n", encoding="utf-8")

    cases = [("protocol", protocol, mix, args.low_rate)
             for protocol in PROTOCOLS for mix in ("A", "B")]
    cases += [("load", protocol, "A", rate) for protocol in ("hermes", "multipaxos")
              for rate in args.load_rates]
    with (output / "summary.csv").open("x", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=FIELDS)
        writer.writeheader()
        for case in cases:
            print(*case, flush=True)
            summary = run_case(output, case, args.requests, *binaries)
            writer.writerow(summary)
            stream.flush()
            print(f"  {summary['ok']}/{args.requests} successful, "
                  f"{summary['failed']} failed, {summary['dropped']} dropped; "
                  f"{summary['achieved_ops_s']} successful ops/s", flush=True)
    print(f"Wrote {output / 'summary.csv'}")


if __name__ == "__main__":
    main()
