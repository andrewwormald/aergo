# Hotpath benchmarks

Aergo ships benchmarks for every step on the per-message send/receive hotpath,
plus one composite end-to-end benchmark. They run entirely in-process against
heap-allocated buffers — no `aeronmd` driver is required.

## Run

```sh
make bench-quick        # ~60s smoke run
make bench              # full baseline (10 counts × 2s) → bench/baseline.txt (overwrites it: only for a deliberate re-baseline)
```

To target one benchmark:

```sh
go test -bench=BenchmarkPublicationOffer -benchmem ./
```

## Coverage

Send path:

- `BenchmarkMessageHeaderEncode`, `BenchmarkSessionMessageHeaderEncode` — SBE encode (cluster)
- `BenchmarkAtomicBuffer*` — plain, ordered, CAS, fetch-add primitives
- `BenchmarkRingBufferWrite` — to-driver MPSC ring (sub-bench by payload size)
- `BenchmarkTermAppenderAppend`, `BenchmarkPublicationOffer` — log buffer write (sub-bench by payload size)

Receive path:

- `BenchmarkBroadcastReceiveNext`, `BenchmarkCopyBroadcastReceive` — to-clients broadcast buffer
- `BenchmarkReadTerm`, `BenchmarkSubscriptionPoll` — log buffer read + fragment dispatch
- `BenchmarkMessageHeaderDecode`, `BenchmarkSessionMessageHeaderDecode` — SBE decode

Composite:

- `BenchmarkEndToEndSendReceive` — encode → Offer → Poll → decode in one process (sub-bench by payload size)

## Comparing runs

Install `benchstat` once:

```sh
go install golang.org/x/perf/cmd/benchstat@latest
```

Then compare a working copy against the committed baseline:

```sh
make bench-new                     # writes bench/new.txt, leaves the baseline alone
benchstat bench/baseline.txt bench/new.txt
```

Convention: any PR that touches code on the hotpath should include a
`benchstat` diff in the description.

## Allocations

The hot path allocates nothing: `SubscriptionPoll`, `PublicationOffer`,
`EndToEndSendReceive` and the atomic and ring benchmarks report `0 allocs/op`
in `bench/baseline.txt`. The few that allocate do so on purpose:
`ReadTerm` and `PublicationOffer_BuildThenSend` build a message per op, and
`PoolAcrossGC/sync.Pool` measures the pool itself. Any other benchmark that
starts to allocate is a regression.
