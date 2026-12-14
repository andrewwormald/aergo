#!/usr/bin/env bash
# Runs the live tests against a Java cluster started from aeron-vanilla
# (single-node echo cluster, JDK 21+). Usage: testdata/live/run.sh [aeron-vanilla dir]
set -euo pipefail
VANILLA="${1:-$HOME/dev/aeron-vanilla}"
LOG="$(mktemp -t aergo-cluster-log)"
cd "$VANILLA"
./gradlew run --console=plain >"$LOG" 2>&1 &
GRADLE=$!
trap 'kill $GRADLE 2>/dev/null || true; pkill -f cluster.EchoClusterNode 2>/dev/null || true' EXIT
for _ in $(seq 1 120); do grep -q "role change: LEADER" "$LOG" && break; sleep 1; done
grep -q "role change: LEADER" "$LOG" || { echo "cluster did not become leader"; tail -30 "$LOG"; exit 1; }
DIR="$(sed -n 's/.*aeron dir (media driver shared memory): //p' "$LOG" | head -1)"
cd - >/dev/null
AERGO_CLUSTER_DIR="$DIR" AERGO_CLUSTER_LOG="$LOG" go test -count=1 -v -run 'TestLiveJavaCluster' .
