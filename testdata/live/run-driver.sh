#!/usr/bin/env bash
# Runs the TestLiveDriver* tests against a real Java media driver (the one in
# aeron-all). The driver gets a temporary directory that is removed on exit.
#
#   AERGO_AERON_JAR   path to aeron-all-<version>.jar (Java driver)
#   AERGO_JAVA_HOME   a JDK 21 (Agrona 1.47 does not run on JDK 25)
#   AERGO_AERONMD     path to the C driver (build/aeron/bin/aeronmd) instead of
#                     the Java one; its lib dir is taken to be ../lib
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
if [ -z "${AERGO_AERONMD:-}" ]; then
  : "${AERGO_AERON_JAR:?set AERGO_AERON_JAR to aeron-all-<version>.jar, or AERGO_AERONMD}"
fi
JAVA="${AERGO_JAVA_HOME:+$AERGO_JAVA_HOME/bin/}java"
WORK="$(mktemp -d)"
DRIVER_PID=""
trap '[ -n "$DRIVER_PID" ] && kill "$DRIVER_PID" 2>/dev/null; rm -rf "$WORK"' EXIT
DIR="$WORK/aeron"
if [ -n "${AERGO_AERONMD:-}" ]; then
  LIB="$(cd "$(dirname "$AERGO_AERONMD")/../lib" && pwd)"
  DYLD_LIBRARY_PATH="$LIB" LD_LIBRARY_PATH="$LIB" AERON_DIR="$DIR" \
    AERON_PUBLICATION_LINGER_TIMEOUT=1000000000 \
    AERON_PUBLICATION_UNBLOCK_TIMEOUT=6000000000 AERON_CLIENT_LIVENESS_TIMEOUT=4000000000 \
    AERON_TERM_BUFFER_SPARSE_FILE=true AERON_FILE_PAGE_SIZE=2097152 \
    "$AERGO_AERONMD" >"$WORK/driver.log" 2>&1 &
else
  "$JAVA" -cp "$AERGO_AERON_JAR" -Daeron.dir="$DIR" \
    -Daeron.publication.linger.timeout=1000000000 \
    -Daeron.publication.unblock.timeout=6000000000 -Daeron.client.liveness.timeout=4000000000 \
    -Daeron.term.buffer.sparse.file=true -Daeron.file.page.size=2097152 \
    --add-exports java.base/jdk.internal.misc=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
    io.aeron.driver.MediaDriver >"$WORK/driver.log" 2>&1 &
fi
DRIVER_PID=$!
for _ in $(seq 1 50); do [ -f "$DIR/cnc.dat" ] && break; sleep 0.2; done
[ -f "$DIR/cnc.dat" ] || { echo "driver did not start"; cat "$WORK/driver.log"; exit 1; }
cd "$HERE/../.."
AERGO_DRIVER_DIR="$DIR" go test -count=1 -v -run 'TestLiveDriver' .
