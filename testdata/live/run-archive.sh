#!/usr/bin/env bash
# Runs the TestLiveArchive* tests against a real Java archive (aeron-all) that
# records aeron:ipc streams 4410 to 4419.
#
#   AERGO_AERON_JAR   path to aeron-all-<version>.jar (required)
#   AERGO_JAVA_HOME   a JDK 21 (Agrona 1.47 does not run on JDK 25)
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
: "${AERGO_AERON_JAR:?set AERGO_AERON_JAR to aeron-all-<version>.jar}"
JAVA_BIN="${AERGO_JAVA_HOME:+$AERGO_JAVA_HOME/bin/}"
WORK="$(mktemp -d)"
NODE_PID=""
trap '[ -n "$NODE_PID" ] && kill "$NODE_PID" 2>/dev/null; rm -rf "$WORK"' EXIT
"${JAVA_BIN}javac" -cp "$AERGO_AERON_JAR" -d "$WORK/classes" "$HERE/ArchiveNode.java"
PORT="$(python3 -c 'import socket; s=socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')"
mkfifo "$WORK/stdin"
"${JAVA_BIN}java" -cp "$WORK/classes:$AERGO_AERON_JAR" \
  --add-exports java.base/jdk.internal.misc=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
  ArchiveNode "$WORK/aeron" "$WORK/archive" "$PORT" 4410 4411 4412 4413 \
  <"$WORK/stdin" >"$WORK/node.log" 2>&1 &
NODE_PID=$!
exec 3>"$WORK/stdin" # holds the node's stdin open until this script exits
for _ in $(seq 1 100); do grep -q READY "$WORK/node.log" && break; sleep 0.2; done
grep -q READY "$WORK/node.log" || { echo "archive did not start"; cat "$WORK/node.log"; exit 1; }
# A second node whose archive challenges every connect (for the challenge test).
AUTH_PORT="$(python3 -c 'import socket; s=socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')"
mkfifo "$WORK/stdin2"
"${JAVA_BIN}java" -Daergo.challenge=true -cp "$WORK/classes:$AERGO_AERON_JAR" \
  --add-exports java.base/jdk.internal.misc=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
  ArchiveNode "$WORK/aeron2" "$WORK/archive2" "$AUTH_PORT" \
  <"$WORK/stdin2" >"$WORK/node2.log" 2>&1 &
NODE2_PID=$!
trap '[ -n "$NODE_PID" ] && kill "$NODE_PID" 2>/dev/null; kill "$NODE2_PID" 2>/dev/null; rm -rf "$WORK"' EXIT
exec 4>"$WORK/stdin2"
for _ in $(seq 1 100); do grep -q READY "$WORK/node2.log" && break; sleep 0.2; done
grep -q READY "$WORK/node2.log" || { echo "challenging archive did not start"; cat "$WORK/node2.log"; exit 1; }
cd "$HERE/../.."
AERGO_ARCHIVE_AUTH_DIR="$WORK/aeron2" AERGO_ARCHIVE_AUTH_CONTROL="aeron:udp?endpoint=127.0.0.1:$AUTH_PORT" \
AERGO_ARCHIVE_NODE_DIR="$WORK/aeron" AERGO_ARCHIVE_NODE_CONTROL="aeron:udp?endpoint=127.0.0.1:$PORT" \
  go test -count=1 -v -timeout 300s -run 'TestLiveArchive' .
