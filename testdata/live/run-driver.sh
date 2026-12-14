#!/usr/bin/env bash
# Runs the TestLiveDriver* tests against a real Java media driver (the one in
# aeron-all). The driver gets a temporary directory that is removed on exit.
#
#   AERGO_AERON_JAR   path to aeron-all-<version>.jar (required)
#   AERGO_JAVA_HOME   a JDK 21 (Agrona 1.47 does not run on JDK 25)
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
: "${AERGO_AERON_JAR:?set AERGO_AERON_JAR to aeron-all-<version>.jar}"
JAVA="${AERGO_JAVA_HOME:+$AERGO_JAVA_HOME/bin/}java"
WORK="$(mktemp -d)"
DRIVER_PID=""
trap '[ -n "$DRIVER_PID" ] && kill "$DRIVER_PID" 2>/dev/null; rm -rf "$WORK"' EXIT
DIR="$WORK/aeron"
"$JAVA" -cp "$AERGO_AERON_JAR" -Daeron.dir="$DIR" \
  -Daeron.publication.linger.timeout=1000000000 \
  --add-exports java.base/jdk.internal.misc=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
  io.aeron.driver.MediaDriver >"$WORK/driver.log" 2>&1 &
DRIVER_PID=$!
for _ in $(seq 1 50); do [ -f "$DIR/cnc.dat" ] && break; sleep 0.2; done
[ -f "$DIR/cnc.dat" ] || { echo "driver did not start"; cat "$WORK/driver.log"; exit 1; }
cd "$HERE/../.."
AERGO_DRIVER_DIR="$DIR" go test -count=1 -v -run 'TestLiveDriver' .
