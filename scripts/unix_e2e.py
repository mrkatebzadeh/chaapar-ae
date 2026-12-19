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

"""Check a three-replica Chaapar deployment on one Linux machine."""

import argparse
from contextlib import ExitStack
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def unused_tcp_ports(count):
    with ExitStack() as stack:
        listeners = [stack.enter_context(socket.socket()) for _ in range(count)]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        return [listener.getsockname()[1] for listener in listeners]


def write_configs(workdir, host_ports, repl_ports, endpoints, args):
    configs = []
    peers = ",\n".join(
        f'  {{ id = {node}, addr = "127.0.0.1:{repl_ports[node - 1]}" }}'
        for node in range(1, 4)
    )
    for node in range(1, 4):
        manager_cfg = workdir / f"manager-{node}.toml"
        manager_cfg.write_text(
            f'''bind = "127.0.0.1:{host_ports[node - 1]}"\n'''
            f'''protocol = "tcp"\nnode_id = {node}\n'''
            f'''recovery_log = "{workdir / f'host-{node}.recovery'}"\n'''
            f'''[backend]\nkind = "memory"\n''',
            encoding="utf-8",
        )
        controller_cfg = workdir / f"controller-{node}.toml"
        protocol_config = {
            "multipaxos": "[multipaxos]\nleader_id = 1\nballot = 1\n",
            "zab": "[zab]\nleader_id = 1\n",
            "craq": (f"[craq]\nhead_id = 1\ntail_id = 3\n"
                     f"predecessor_id = {node - 1}\nsuccessor_id = {node + 1 if node < 3 else 0}\n"),
        }.get(args.protocol, "")
        controller_cfg.write_text(
            f'''node_id = {node}\ncoordinator_id = 1\nclient_protocol = "bincode"\n'''
            f'''[network]\nprotocol = "{args.ingress}"\nbind = "{endpoints[node - 1]}"\n'''
            f'''[cache]\nshards = 1\n'''
            f'''[datastore_manager]\naddr = "127.0.0.1:{host_ports[node - 1]}"\ntransport = "tcp"\n'''
            f'''[log]\ncapacity = 1024\nbatch_size = {args.host_batch_size}\nbatch_timeout_ms = 1\n'''
            f'''[replication]\nprotocol = "{args.protocol}"\ntransport = "tcp"\n'''
            f'''bind = "127.0.0.1:{repl_ports[node - 1]}"\npeers = [\n{peers}\n]\n'''
            + protocol_config,
            encoding="utf-8",
        )
        configs.append((manager_cfg, controller_cfg))
    return configs


def start(name, command, log_path, processes):
    log = log_path.open("wb")
    try:
        proc = subprocess.Popen(
            command,
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    except Exception:
        log.close()
        raise
    processes.append((name, proc, log, log_path))
    return proc


def wait_ready(name, proc, log_path, marker, deadline):
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"{name} exited early with status {proc.returncode}")
        try:
            text = log_path.read_text(errors="replace")
        except OSError:
            text = ""
        if marker in text:
            return
        time.sleep(0.05)
    raise TimeoutError(f"timed out waiting for {name} startup marker {marker!r}")


def stop_all(processes):
    children = [proc for _, proc, _, _ in reversed(processes)]
    for sig, grace in ((signal.SIGINT, 2), (signal.SIGTERM, 1), (signal.SIGKILL, 0)):
        for proc in children:
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, sig)
                except ProcessLookupError:
                    pass
        # Give the whole cluster a grace period rather than waiting per process.
        deadline = time.monotonic() + grace
        for proc in children:
            if proc.poll() is None and grace:
                try:
                    proc.wait(timeout=max(0, deadline - time.monotonic()))
                except subprocess.TimeoutExpired:
                    pass
    for proc in children:
        proc.wait()


def show_diagnostics(processes):
    print("\n--- process diagnostics ---", file=sys.stderr)
    for name, proc, _, path in processes:
        print(f"\n[{name}] exit={proc.poll()} log={path}", file=sys.stderr)
        try:
            lines = path.read_text(errors="replace").splitlines()
            print("\n".join(lines[-50:]) or "(empty log)", file=sys.stderr)
        except OSError as error:
            print(f"cannot read log: {error}", file=sys.stderr)


def start_cluster(workdir, args, controller, manager, processes):
    ports = unused_tcp_ports(9 if args.ingress == "tcp" else 6)
    endpoints = ([f"127.0.0.1:{port}" for port in ports[6:]] if args.ingress == "tcp"
                 else [workdir / f"controller-{node}.sock" for node in range(1, 4)])
    configs = write_configs(workdir, ports[:3], ports[3:6], endpoints, args)
    print(f"Host writeback: batch_size={args.host_batch_size}, timeout=1 ms", flush=True)

    managers = []
    for node, (manager_cfg, _) in enumerate(configs, 1):
        log = workdir / f"manager-{node}.log"
        proc = start(f"manager-{node}", [str(manager), "--config", str(manager_cfg)], log, processes)
        managers.append((proc, log))
    deadline = time.monotonic() + args.startup_timeout
    for node, (proc, log) in enumerate(managers, 1):
        wait_ready(f"manager-{node}", proc, log, "event=listening", deadline)

    controllers = []
    for node, (_, controller_cfg) in enumerate(configs, 1):
        log = workdir / f"controller-{node}.log"
        proc = start(f"controller-{node}", [str(controller), "--config", str(controller_cfg)],
                     log, processes)
        controllers.append((proc, log))
    deadline = time.monotonic() + args.startup_timeout
    for node, (proc, log) in enumerate(controllers, 1):
        wait_ready(f"controller-{node}", proc, log, "event=listener_started", deadline)
    for peer in (2, 3):
        wait_ready(f"replica 1 link to replica {peer}", controllers[0][0],
                   controllers[0][1], f"event=connected peer={peer}", deadline)
    time.sleep(0.5)
    return endpoints, controllers


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("measurements", nargs="?", type=int, default=100,
                        help="measurement count passed to unix_e2e_client (default: 100)")
    parser.add_argument("--ingress", choices=("unix", "tcp"), default="unix")
    parser.add_argument("--protocol", choices=("multipaxos", "hermes", "zab", "craq"),
                        default="multipaxos")
    parser.add_argument("--startup-timeout", type=float, default=30.0)
    parser.add_argument("--client-timeout", type=float, default=120.0)
    parser.add_argument("--no-build", action="store_true",
                        help="use already-built release binaries and examples")
    parser.add_argument("--host-batch-size", type=int, default=1,
                        help="maximum operations per asynchronous host writeback (default: 1)")
    args = parser.parse_args()
    if not 1 <= args.host_batch_size <= 1024:
        parser.error("host batch size must be between 1 and the log capacity (1024)")
    if args.measurements < 1:
        parser.error("measurements must be positive")
    if args.startup_timeout <= 0 or args.client_timeout <= 0:
        parser.error("timeouts must be positive")

    client_example = ROOT / "chaapar-smartnic/examples/unix_e2e_client.rs"
    verifier_example = ROOT / "chaapar-host/examples/verify_unix_e2e.rs"
    build = ["cargo", "build", "--release", "--offline", "--locked", "-p", "chaapar-smartnic",
             "--bin", "chaapar-controller", "-p", "chaapar-host",
             "--bin", "chaapar-datastore-manager"]
    if client_example.exists():
        build += ["-p", "chaapar-smartnic", "--example", "unix_e2e_client"]
    if verifier_example.exists():
        build += ["-p", "chaapar-host", "--example", "verify_unix_e2e"]

    if not args.no_build:
        print("Building release binaries offline...", flush=True)
        result = subprocess.run(build, cwd=ROOT)
        if result.returncode:
            raise RuntimeError(f"release build failed with status {result.returncode}")

    controller = ROOT / "target/release/chaapar-controller"
    manager = ROOT / "target/release/chaapar-datastore-manager"
    client = ROOT / "target/release/examples/unix_e2e_client"
    verifier = ROOT / "target/release/examples/verify_unix_e2e"
    missing = [str(path) for path in (controller, manager, client, verifier) if not path.is_file()]
    if missing:
        raise RuntimeError("required release executable(s) missing: " + ", ".join(missing)
                           + "; the client and verifier examples are supplied separately")

    workdir = Path(tempfile.mkdtemp(prefix="chaapar-unix-e2e-"))
    processes = []
    passed = False
    try:
        endpoints, controllers = start_cluster(workdir, args, controller, manager, processes)

        print(f"Checking {args.protocol}: one {args.ingress} client, three TCP replicas", flush=True)
        command = [str(client), str(endpoints[0]), str(args.measurements)]
        if args.ingress == "tcp":
            command.append("tcp")
        result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True,
                                timeout=args.client_timeout)
        (workdir / "client.stdout").write_text(result.stdout, encoding="utf-8")
        (workdir / "client.stderr").write_text(result.stderr, encoding="utf-8")
        if result.returncode:
            raise RuntimeError(f"unix_e2e_client exited with status {result.returncode}: {result.stderr.strip()}")
        if args.ingress == "unix":
            print(result.stdout, end="")
            print(result.stderr, end="", file=sys.stderr)
        else:
            print(f"verified_puts={args.measurements} verified_gets={args.measurements}")

        leader_log = workdir / "host-1.recovery"
        leader_progress = leader_log.with_suffix(".progress")
        probe_dir = workdir / "materialization-probe"
        probe_dir.mkdir()
        probe_log = probe_dir / leader_log.name
        probe_progress = probe_log.with_suffix(".progress")
        materialize_deadline = time.monotonic() + min(args.client_timeout, 10.0)
        last_verification_error = "no host log/frontier snapshot was available"
        while time.monotonic() < materialize_deadline:
            if leader_log.exists() and leader_progress.exists():
                try:
                    shutil.copyfile(leader_log, probe_log)
                    shutil.copyfile(leader_progress, probe_progress)
                except OSError as error:
                    last_verification_error = str(error)
                else:
                    checked = subprocess.run(
                        [str(verifier), str(probe_log), str(args.measurements)],
                        cwd=ROOT, capture_output=True, text=True,
                        timeout=min(args.client_timeout, 5.0),
                    )
                    if checked.returncode == 0:
                        break
                    last_verification_error = checked.stderr.strip() or checked.stdout.strip()
            for node, (proc, _) in enumerate(controllers, 1):
                if proc.poll() is not None:
                    raise RuntimeError(f"controller-{node} exited with status {proc.returncode}")
            time.sleep(0.05)
        else:
            raise RuntimeError("leader host log has not materialized every measured key with frontier coverage: "
                               + last_verification_error)

        stop_all(processes)
        snapshot_dir = workdir / "quiescent"
        snapshot_dir.mkdir()
        verifier_input = snapshot_dir / leader_log.name
        verifier_progress = verifier_input.with_suffix(".progress")
        shutil.copyfile(leader_log, verifier_input)
        shutil.copyfile(leader_progress, verifier_progress)
        checked = subprocess.run(
            [str(verifier), str(verifier_input), str(args.measurements)],
            cwd=ROOT, capture_output=True, text=True,
            timeout=args.client_timeout,
        )
        if checked.stdout:
            print(checked.stdout, end="" if checked.stdout.endswith("\n") else "\n")
        if checked.stderr:
            print(checked.stderr, end="" if checked.stderr.endswith("\n") else "\n", file=sys.stderr)
        if checked.returncode:
            raise RuntimeError("verify_unix_e2e rejected the stopped leader log/frontier copy: "
                               + checked.stderr.strip())

        passed = True
        protocol = "Multi-Paxos" if args.protocol == "multipaxos" else args.protocol
        ingress = "Unix" if args.ingress == "unix" else "TCP"
        print(f"PASS: three-node {protocol} {ingress} e2e; verified node 1 host log and frontier")
    except subprocess.TimeoutExpired as error:
        raise RuntimeError(f"process deadline exceeded: {error}") from error
    except Exception:
        show_diagnostics(processes)
        print(f"Temporary experiment files retained at {workdir}", file=sys.stderr)
        raise
    finally:
        stop_all(processes)
        for _, _, log, _ in processes:
            log.close()
        if passed:
            shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"unix_e2e: {error}", file=sys.stderr)
        sys.exit(1)
