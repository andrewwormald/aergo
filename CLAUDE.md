# Aergo

Pure Go Aeron cluster client using shared memory (no C library, no CGO).

## Build

```bash
go build ./...
```

## Run

```bash
# Start an upstream media driver (C aeronmd or Java), same directory as below
AERON_DIR=/tmp/aergo-media-driver aeronmd

# Cluster connect
go run ./cmd/aergo -dir /tmp/aergo-media-driver -endpoint localhost:10000
```

## Test

```bash
go test ./...
```

CI (`.github/workflows/test.yml`) runs gofmt, `go vet` for both amd64 and arm64,
the suite natively on linux-amd64 and linux-arm64, then `-race` and
`-tags aergo_noasm`. Run those locally before a PR. Live tests against a real
Java or C driver and archive skip unless configured: see `testdata/live/*.sh`.

## Architecture

```
syscall.Mmap(cnc.dat)
    |
package aergo (repo root, single package)
    |-- AtomicBuffer, ManyToOneRingBuffer,   -- pure Go shared memory protocol
    |   BroadcastReceiver, Conductor,
    |   Publication, Subscription
    |
    |-- Cluster, AeronCluster, ClusterConfig -- Aeron cluster protocol built on
    |   SBE codecs, EgressListener              the above (session connect,
    |                                            leader tracking, reconnection)
    |
    `-- Archive* messages (archive_messages.go) -- Aeron Archive control protocol
        (schema 101): connect, list recordings, positions, replay start/stop
```

## Key conventions

- Single package (`aergo`) at repo root -- no `pkg/` or `cluster/` subpackages. Cluster-specific exports (`ClusterConfig`, `ClusterState`, `NewCluster`, ...) are prefixed to stay unambiguous once merged into the flat namespace; types that are already unambiguous in context (`SessionEvent`, `Challenge`, `EgressListener`) are not.
- `Cluster` interface decouples consumers from the concrete `AeronCluster` type
- Aeron-idiomatic naming: `Aeron`, `Connect`, `Context`, `Publication`, `Subscription`, `Image`, `FragmentHandler`, `Conductor`
- Zero external dependencies -- pure Go standard library only
- All shared memory access via `sync/atomic` and `unsafe.Pointer` on mmap'd files. The one exception is the release (ordered) store on amd64: `atomic_store_amd64.s` is a plain `MOV`, because x86 stores are already release stores and `sync/atomic`'s `XCHG` would wait for the whole message payload to drain first (as Java's `putOrdered` does not). On arm64 `sync/atomic` already compiles to a single inlined `STLR`, which is what Java emits, so arm64 deliberately has no assembly (it would only add a call). `-race` builds and `-tags aergo_noasm` use `sync/atomic` everywhere (`atomic_store_other.go`). amd64 and arm64 are both supported and CI runs the suite natively on each. Still no CGO.
- No internal logging: the library never writes to a process-global logger. Synchronous failures are returned as errors; the poll-driven cluster state machine (which has no synchronous caller to return to) reports failures via `EgressListener.OnError` instead. Callers decide whether/where to log.
