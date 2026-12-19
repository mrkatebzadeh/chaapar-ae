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

"""Plot the summary CSV from run_cpu_experiments.py."""

import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

LABELS = {"multipaxos": "Multi-Paxos", "hermes": "Hermes", "zab": "ZAB", "craq": "CRAQ"}


def latency(row, metric):
    return float(row[metric]) if row[metric] else float("nan")


def lost(row):
    return int(row["failed"]) + int(row["dropped"])


def protocol_plot(rows, output):
    fig, axes = plt.subplots(1, 2, figsize=(9, 4), sharey=True, layout="constrained")
    for ax, mix in zip(axes, ("A", "B")):
        cases = [row for row in rows if row["experiment"] == "protocol" and row["mix"] == mix]
        x = range(len(cases))
        for offset, metric, color in ((-0.18, "p50_us", "#3b6eaa"), (0.18, "p99_us", "#ec9638")):
            ax.bar([i + offset for i in x], [latency(row, metric) for row in cases],
                   width=0.36, label=metric.split("_")[0], color=color)
        ax.set_xticks(x, [LABELS[row["protocol"]] + ("*" if lost(row) else "") for row in cases])
        ax.set_title(f"Mix {mix} ({'50/50' if mix == 'A' else '95/5'} read/write)")
        ax.grid(axis="y", alpha=0.25)
    axes[0].set_ylabel("Client round-trip latency (µs)")
    axes[0].legend()
    rate = next(row["offered_ops_s"] for row in rows if row["experiment"] == "protocol")
    fig.suptitle(f"Protocol latency at {rate} offered ops/s — CPU-only loopback TCP\n"
                 "* Some requests failed or dropped; latency is for successful requests only")
    fig.savefig(output / "fig6-cpu-protocol-latency.png", dpi=160)
    plt.close(fig)


def load_plot(rows, output):
    fig, axes = plt.subplots(1, 2, figsize=(9, 4), sharex=True, layout="constrained")
    for ax, metric in zip(axes, ("p50_us", "p99_us")):
        for protocol, color in (("hermes", "#3b6eaa"), ("multipaxos", "#ec9638")):
            cases = sorted((row for row in rows
                            if row["experiment"] == "load" and row["protocol"] == protocol),
                           key=lambda row: int(row["offered_ops_s"]))
            x = [float(row["achieved_ops_s"]) for row in cases]
            y = [latency(row, metric) for row in cases]
            ax.plot(x, y, "o-", label=LABELS[protocol], color=color)
            for xx, yy, row in zip(x, y, cases):
                if lost(row):
                    ax.scatter(xx, yy, marker="x", color="black", zorder=3)
        ax.set_xlabel("Successful operations per second")
        ax.set_ylabel(f"{metric.split('_')[0]} latency (µs)")
        ax.grid(alpha=0.25)
    axes[0].legend()
    fig.suptitle("Scheduled-to-completion latency, mix A — CPU-only loopback TCP\n"
                 "× Some requests failed or dropped; see summary.csv for offered rates and counts")
    fig.savefig(output / "fig7-cpu-latency-throughput.png", dpi=160)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=Path)
    args = parser.parse_args()
    with args.summary.open(newline="", encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    counts = {name: sum(row["experiment"] == name for row in rows) for name in ("protocol", "load")}
    if counts != {"protocol": 8, "load": 8}:
        parser.error(f"incomplete run: {counts}; expected eight cases per experiment")
    protocol_plot(rows, args.summary.parent)
    load_plot(rows, args.summary.parent)


if __name__ == "__main__":
    main()
