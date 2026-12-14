#!/usr/bin/env bash
# Runs the authenticated live tests against a Java cluster that demands a
# challenge response (AuthClusterNode.java). Needs JDK 21 and network on first run.
# Usage: testdata/live/run-auth.sh
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
# Agrona 1.47 does not run on JDK 25, so JAVA_HOME is ignored: set AERGO_JAVA_HOME
# to use a different JDK 21.
JAVA_HOME="${AERGO_JAVA_HOME:-$(/usr/libexec/java_home -v 21 2>/dev/null || true)}"
[ -x "$JAVA_HOME/bin/java" ] || { echo "need JDK 21 (set AERGO_JAVA_HOME)"; exit 1; }
WORK="$(mktemp -d -t aergo-auth)"
JAR="$WORK/aeron-all-1.47.0.jar"
curl -sSfL -o "$JAR" https://repo1.maven.org/maven2/io/aeron/aeron-all/1.47.0/aeron-all-1.47.0.jar
"$JAVA_HOME/bin/javac" -proc:none -cp "$JAR" -d "$WORK" "$HERE/AuthClusterNode.java"
LOG="$WORK/cluster.log"
# Run in $WORK: the node writes its archive and cluster dirs to its working dir.
(cd "$WORK" && exec "$JAVA_HOME/bin/java" --add-opens java.base/jdk.internal.misc=ALL-UNNAMED -cp "$JAR:$WORK" AuthClusterNode >"$LOG" 2>&1) &
NODE=$!
trap 'kill $NODE 2>/dev/null || true' EXIT
for _ in $(seq 1 120); do grep -q "role change: LEADER" "$LOG" && break; sleep 1; done
grep -q "role change: LEADER" "$LOG" || { echo "cluster did not become leader"; tail -30 "$LOG"; exit 1; }
DIR="$(sed -n 's/.*aeron dir (media driver shared memory): //p' "$LOG" | head -1)"
cd "$HERE/../.."
AERGO_CLUSTER_DIR="$DIR" AERGO_CLUSTER_LOG="$LOG" AERGO_CLUSTER_ANSWER=secret \
  go test -count=1 -v -run 'TestLiveJavaClusterAuth|TestLiveJavaClusterSession' .
