#!/usr/bin/env bash
set -euo pipefail

# Sweep client keyspace to vary cache hit rate; collect perf CPU stats on server.
# Requirements: Linux, perf, cargo, Redis/Memcached optional (default in-memory datastore).

KEYSPACES=${KEYSPACES:-"100000 500000 1000000"}
DURATION=${DURATION:-20}
SERVER_ADDR=${SERVER_ADDR:-127.0.0.1:4000}
DATASTORE_ADDR=${DATASTORE_ADDR:-127.0.0.1:7777}
DIST=${DIST:-uniform}   # uniform|zipfian|latest
CONCURRENCY=${CONCURRENCY:-256}

ROOT=$(cd "$(dirname "$0")"/.. && pwd)

echo "[build]"
cargo build -q -p chaapar-host --bin chaapar-datastore-manager
cargo build -q -p chaapar-smartnic --example serve
cargo build -q -p chaapar-client --bin chaapar-loadgen

echo "[start datastore-manager]"
pushd "$ROOT/configs" >/dev/null
"$ROOT/target/debug/chaapar-datastore-manager" --config datastore.toml > /tmp/chaapar-ds.log 2>&1 &
DS_PID=$!
popd >/dev/null
sleep 1

echo "[start server]"
CHAAPAR_DATASTORE_MANAGER_ADDR="$DATASTORE_ADDR" \
  "$ROOT/target/debug/examples/serve" > /tmp/chaapar-server.log 2>&1 &
SRV_PID=$!
sleep 1
echo "server pid=$SRV_PID"

TMP_CLIENT=/tmp/chaapar-client.toml

for KS in $KEYSPACES; do
  cat > "$TMP_CLIENT" <<EOF
network = "tcp"
client_protocol = "bincode"
replicas = ["$SERVER_ADDR"]
selector = "any"
concurrency = $CONCURRENCY
duration_secs = $DURATION

[workload]
kind = "B"
keyspace = $KS
value_size = 128
distribution = "$DIST"
EOF

  echo "\n=== keyspace=$KS ==="
  # Run perf in the background for the server pid while loadgen runs.
  (perf stat -p "$SRV_PID" -- sleep "$DURATION") 2> \
    "/tmp/perf_${KS}.txt" & PERF_PID=$!

  "$ROOT/target/debug/chaapar-loadgen" --config "$TMP_CLIENT" || true
  wait "$PERF_PID" || true
  echo "[perf] $(tail -n +1 "/tmp/perf_${KS}.txt" | tr '\n' ' ' | sed 's/  */ /g')"
done

echo "[stop]"
kill "$SRV_PID" "$DS_PID" 2>/dev/null || true
wait "$SRV_PID" "$DS_PID" 2>/dev/null || true
echo "done"
