<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/logo-light.svg">
    <img alt="Aergo" src="assets/logo-light.svg" width="320">
  </picture>
</p>

# Aergo

Aergo is a pure Go client for [Aeron Transport, Aeron Archive, and Aeron Cluster](https://aeron.io/docs/). It uses the Go standard library and connects to a local Aeron Media Driver through the command-and-control file (`cnc.dat`) and memory-mapped log buffers. Go applications using Aergo build without cgo or a C library.

| Component | Use it to |
| --- | --- |
| [Aeron Transport](#aeron-transport) | Send and receive messages through publications and subscriptions over IPC or UDP. |
| [Aeron Archive](#aeron-archive) | Find existing recordings, query recording positions, replay recorded streams, and catch up to a live subscription. |
| [Aeron Cluster](#aeron-cluster) | Open a cluster session, send ingress messages, and receive egress messages and session events. |

## Getting started

Use Go 1.26 or later. CI runs the test suite on Linux amd64 and arm64 (also `-race` and a pure-Go `-tags aergo_noasm` build). macOS on arm64 works but is not in CI. Aergo reads a little-endian shared-memory layout.

Add Aergo to your Go module.

```sh
go get github.com/andrewwormald/aergo
```

Start an upstream Aeron Media Driver on the same host and give the client the same Aeron directory. The C Media Driver uses `AERON_DIR`. The Java Media Driver uses the `aeron.dir` system property. See the [Aeron Media Driver setup guide](https://aeron.io/docs/aeron/media-driver/).

For example, with `aeronmd` on your path, run the driver in one terminal.

```sh
AERON_DIR=/tmp/aergo-media-driver aeronmd
```

## Aeron Transport

A publication sends on a channel and stream ID. A subscription receives fragments from the matching publication sessions, represented by Images. See [Aeron Publications and Subscriptions](https://aeron.io/docs/aeron/publications-subscriptions/).

Save this IPC example as `main.go` and run `AERON_DIR=/tmp/aergo-media-driver go run .` in the client terminal.

```go
package main

import (
	"fmt"
	"log"
	"os"
	"time"

	"github.com/andrewwormald/aergo"
)

func main() {
	if err := sendAndReceive(os.Getenv("AERON_DIR")); err != nil {
		log.Fatal(err)
	}
}

func sendAndReceive(dir string) error {
	client, err := aergo.Connect(aergo.WithDir(dir))
	if err != nil {
		return err
	}
	defer client.Close()

	const channel = "aeron:ipc"
	const streamID = 1001
	sub, err := client.AddSubscription(channel, streamID)
	if err != nil {
		return err
	}
	defer sub.Close()

	pub, err := client.AddPublication(channel, streamID)
	if err != nil {
		return err
	}
	defer pub.Close()

	message := []byte("hello Aeron")
	deadline := time.Now().Add(5 * time.Second)
	offered := false
	for time.Now().Before(deadline) {
		if !offered {
			position, err := pub.Offer(message)
			if err != nil {
				return err
			}
			offered = position > 0
			if !offered && position != aergo.NotConnected && !aergo.OfferRetryable(position) {
				return fmt.Errorf("offer: %s", aergo.OfferResultName(position))
			}
		}

		if sub.Poll(func(fragment []byte, _ *aergo.Header) {
			fmt.Println(string(fragment))
		}, 10) > 0 {
			return nil
		}
		time.Sleep(time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for the IPC message")
}
```

For UDP, use a channel such as `aeron:udp?endpoint=127.0.0.1:40123` and the same stream ID at each end. The endpoint is the receiving address.

### Polling, back pressure, and fragments

- `Connect` starts a conductor goroutine that talks to the driver (replies, new images, keepalives), as Java does by default. It sleeps 16 ms when idle; pass `WithIdleStrategy` to change that. Messages do not go through it: `Offer` and `Poll` use the log buffers directly. To drive the conductor yourself, pass `WithConductorAgentInvoker()` and call `Aeron.DoWork()` about every millisecond. The error and image handlers run on the conductor goroutine, or on the goroutine that calls `DoWork` in that mode, so keep them short. Call `Subscription.Poll` from one goroutine per subscription. A fragment handler receives a borrowed, read-only view. Copy data before retaining it or passing it to another goroutine.
- `Publication.Offer` returns the new stream position when the message is appended to the publication log. Use an application response or acknowledgement when you need confirmation that the subscriber processed the message.
- Negative offer results represent Aeron publication statuses. Retry `BackPressured` and `AdminAction` with an idle strategy or backoff, and allow for `NotConnected` while waiting for a subscriber. Handle `Closed` and `MaxPositionExceeded` by retiring the publication.
- `AddPublication` creates a concurrent publication. Use `AddExclusivePublication` when one goroutine writes to the publication. With either type, `TryClaim` lets you write a single frame directly into the log buffer. Commit or abort every successful claim.
- `Offer` fragments messages larger than `MaxPayloadLength()`. Poll with `aergo.NewFragmentAssembler(handler).OnFragment` to receive complete messages. `MaxMessageLength()` limits fragmented messages. Check `errors.Is(err, aergo.ErrMessageTooLong)` to detect an oversized offer.

## Aeron Archive

[Aeron Archive](https://aeron.io/docs/aeron-archive/overview/) records streams and replays recordings. Use an existing Archive service, for example one started with Aeron’s `ArchivingMediaDriver`. Use an upstream Archive client to start, extend, stop, or replicate recordings. Aergo’s Archive API focuses on querying and replaying existing recordings.

| Task | Aergo API |
| --- | --- |
| Open an Archive control session | `ConnectArchive` |
| List recordings by channel fragment and stream ID | `ListRecordingsForUri` |
| Find the last recording for a channel fragment, stream ID, and session ID | `FindLastMatchingRecording` |
| Query active or maximum recorded positions | `RecordingPosition`, `MaxRecordedPosition` |
| Replay a recording from a position | `Replay` adds a session-filtered subscription. `StartReplay` lets you manage the replay subscription yourself. |
| Stop a replay | `StopReplay`, `StopAllReplays` |
| Catch up from a saved position and switch to live consumption | `CatchUp` |

An Archive control session uses separate request and response channels. For UDP, the request endpoint is where the Archive listens and the response endpoint is a concrete client address the Archive can reach. Set the stream IDs if the Archive configuration differs from Aergo’s defaults of 10 for requests and 20 for responses.

```go
package example

import (
	"context"

	"github.com/andrewwormald/aergo"
)

func listRecordings(ctx context.Context, client *aergo.Aeron) ([]aergo.ArchiveRecordingDescriptor, error) {
	archive, err := aergo.ConnectArchive(ctx, client, aergo.ArchiveConfig{
		ControlRequestChannel:  "aeron:udp?endpoint=127.0.0.1:8010",
		ControlResponseChannel: "aeron:udp?endpoint=127.0.0.1:8020",
	})
	if err != nil {
		return nil, err
	}
	defer archive.Close()

	return archive.ListRecordingsForUri(ctx, 0, 100, "", 1001)
}
```

- While a control request waits for a response, the Archive client drives the conductor. When consuming a replay, poll the replay subscription in your loop (and call `Aeron.DoWork()` if you use `WithConductorAgentInvoker()`). Close the subscription when finished and use its replay session ID to stop an active replay.
- `CatchUp` requires a live subscription to the recorded stream. It buffers live fragments separately and switches to the live stream by position when replay catches up. Drive it from one goroutine, use `Merged()` to check when it reaches live, and save `Position()` after processing the corresponding fragments.
- On an authenticated Archive, set `ArchiveConfig.Credentials` and supply `ChallengeResponder` if the Archive requires a challenge response.

## Aeron Cluster

Use `NewCluster` to create an `AeronCluster` client for a running cluster. Configure the member IDs and their ingress endpoints in `ClusterConfig.Members`, and set an egress channel reachable from the cluster. The default ingress and egress stream IDs are 101 and 102. The default egress endpoint is `localhost:19876`. For a remote cluster, configure an address on the client host, optionally with port `0` to let the driver choose a port. See the [Aeron Cluster client documentation](https://aeron.io/docs/aeron-cluster/cluster-clients/).

1. Set `ClusterConfig.Listener` to receive application messages, session events, leader changes, and errors. For an authenticated cluster, set `ClusterConfig.Credentials` and implement `EgressListener.OnChallenge` if needed. Copy egress payloads before retaining them beyond the callback.
2. Call `Connect()` to begin opening the session. Keep calling `Poll()` to progress the handshake, receive egress, and send keepalives. Bound the wait for `StateConnected` and handle `StateClosed`.
3. Call `Offer` to send ingress once connected. Encode the payload for the clustered service’s application protocol, and handle publication statuses as with Transport. Keep polling even when there is no ingress to send.
4. Call `Close()` to release the client. Run the client on one goroutine, including `Close()`. The default configuration locks the polling goroutine to its OS thread.

The [cluster client example](cmd/aergo/main.go) can be run from this repository against a local cluster with member ID 0 at the given ingress endpoint. After connecting, it sends a sample text payload periodically.

```sh
go run ./cmd/aergo -dir /tmp/aergo-media-driver -endpoint 127.0.0.1:10000
```

## Testing and reference

```sh
go test ./...
```

The repository includes opt-in live tests for the [Media Driver](testdata/live/run-driver.sh), [an authenticated Cluster](testdata/live/run-auth.sh), and [Archive control sessions](archive_connect_real_test.go). See [benchmark instructions](docs/BENCHMARKS.md) and the [Aeron expert reference](.claude/skills/aeron-expert/SKILL.md) for deeper protocol and layout details.

## License

MIT
