package aergo

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

// Live tests of the catch-up against a real Java archive that records aeron:ipc
// streams 4410 to 4413. They need testdata/live/run-archive.sh.

type liveArchive struct {
	t        *testing.T
	ac       *Aeron
	a        *Archive
	ctx      context.Context
	replayCh func() string
}

func newLiveArchive(t *testing.T) *liveArchive {
	t.Helper()
	dir := os.Getenv("AERGO_ARCHIVE_NODE_DIR")
	if dir == "" {
		t.Skip("set AERGO_ARCHIVE_NODE_DIR (see testdata/live/run-archive.sh) to run against a real archive")
	}
	ac, err := Connect(WithDir(dir))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ac.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	a, err := ConnectArchive(ctx, ac, ArchiveConfig{
		ControlRequestChannel:  os.Getenv("AERGO_ARCHIVE_NODE_CONTROL"),
		ControlResponseChannel: fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d", freeUDPPort(t)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	return &liveArchive{t: t, ac: ac, a: a, ctx: ctx, replayCh: func() string {
		return fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d", freeUDPPort(t))
	}}
}

// publisher adds an exclusive publication on stream, waits for the archive to
// record it, offers n messages, and waits until they are all recorded. It
// returns the publication, the recording id and the recorded position.
func (l *liveArchive) publisher(stream int32, n int) (*Publication, int64, int64) {
	t := l.t
	t.Helper()
	pub, err := l.ac.AddExclusivePublication("aeron:ipc", stream)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pub.Close)
	deadline := time.Now().Add(10 * time.Second)
	for !pub.IsConnected() && time.Now().Before(deadline) {
		l.ac.DoWork()
		time.Sleep(time.Millisecond)
	}
	var last int64
	for i := 0; i < n; i++ {
		last = l.offer(pub, i)
	}
	var rec int64 = ArchiveNullValue
	for rec == ArchiveNullValue && time.Now().Before(deadline) {
		var err error
		if rec, err = l.a.FindLastMatchingRecording(l.ctx, 0, "aeron:ipc", stream, pub.SessionID()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if rec == ArchiveNullValue {
		t.Fatalf("no recording of stream %d", stream)
	}
	var pos int64
	for time.Now().Before(deadline) {
		var err error
		if pos, err = l.a.MaxRecordedPosition(l.ctx, rec); err != nil {
			t.Fatal(err)
		}
		if pos >= last {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return pub, rec, pos
}

func (l *liveArchive) offer(pub *Publication, i int) int64 {
	l.t.Helper()
	msg := make([]byte, 100)
	msg[0] = byte(i)
	deadline := time.Now().Add(10 * time.Second)
	for {
		res, err := pub.Offer(msg)
		if err != nil {
			l.t.Fatal(err)
		}
		if res > 0 {
			return res
		}
		if time.Now().After(deadline) {
			l.t.Fatalf("offer %d: %d", i, res)
		}
		l.ac.DoWork()
		time.Sleep(time.Millisecond)
	}
}

// liveSub subscribes to stream and waits for its image.
func (l *liveArchive) liveSub(stream int32) *Subscription {
	l.t.Helper()
	sub, err := l.ac.AddSubscription("aeron:ipc", stream)
	if err != nil {
		l.t.Fatal(err)
	}
	l.t.Cleanup(sub.Close)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		l.ac.DoWork()
		if _, ok := sub.livePosition(); ok {
			return sub
		}
		time.Sleep(time.Millisecond)
	}
	l.t.Fatal("live image never appeared")
	return nil
}

// poll drives c until done, an error, or the timeout.
func (l *liveArchive) poll(c *ArchiveCatchUp, got *[]byte, done func() bool, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for !done() && time.Now().Before(deadline) {
		l.ac.DoWork()
		n, err := c.Poll(func(b []byte, _ *Header) { *got = append(*got, b[0]) }, 16)
		if err != nil {
			return err
		}
		if n == 0 {
			time.Sleep(200 * time.Microsecond)
		}
	}
	return nil
}

// C1: caught up, and nothing is being published.
func TestLiveArchiveCatchUpIdleLiveStream(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stream    int32
		fromStart bool
	}{
		{"from the start", 4410, true},
		{"from the end", 4412, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newLiveArchive(t)
			pub, rec, end := l.publisher(tc.stream, 10)
			live := l.liveSub(tc.stream)

			start, want := end, 0
			if tc.fromStart {
				start, want = 0, 10
			}
			c, err := l.a.CatchUp(l.ctx, live, ArchiveCatchUpConfig{
				RecordingId: rec, StartPosition: start, ReplayChannel: l.replayCh(), ReplayStreamId: 4420,
				StallTimeout: 4 * time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			var got []byte
			if err := l.poll(c, &got, c.Merged, 8*time.Second); err != nil {
				t.Fatalf("catch-up failed: %v (delivered %d)", err, len(got))
			}
			if !c.Merged() {
				t.Fatal("never merged with an idle live stream")
			}
			if len(got) != want {
				t.Fatalf("delivered %d messages, want %d", len(got), want)
			}
			for i, b := range got {
				if int(b) != i {
					t.Fatalf("message %d is %d", i, b)
				}
			}
			if c.Position() != end {
				t.Errorf("Position %d, want %d", c.Position(), end)
			}

			// A new message after the merge arrives from the live stream.
			l.offer(pub, 99)
			got = nil
			if err := l.poll(c, &got, func() bool { return len(got) > 0 }, 5*time.Second); err != nil || len(got) != 1 || got[0] != 99 {
				t.Fatalf("live message after the merge: %v, err %v", got, err)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// C2: a recording with nothing in it.
func TestLiveArchiveCatchUpEmptyRecording(t *testing.T) {
	l := newLiveArchive(t)
	pub, rec, end := l.publisher(4411, 0)
	live := l.liveSub(4411)
	if end != 0 {
		t.Logf("empty recording is at position %d", end)
	}

	c, err := l.a.CatchUp(l.ctx, live, ArchiveCatchUpConfig{
		RecordingId: rec, StartPosition: ArchiveNullPosition, ReplayChannel: l.replayCh(), ReplayStreamId: 4421,
		StallTimeout: 4 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var got []byte
	if err := l.poll(c, &got, c.Merged, 8*time.Second); err != nil {
		t.Fatalf("catch-up failed: %v", err)
	}
	if !c.Merged() || len(got) != 0 {
		t.Fatalf("merged=%v delivered=%d", c.Merged(), len(got))
	}

	l.offer(pub, 5)
	if err := l.poll(c, &got, func() bool { return len(got) > 0 }, 5*time.Second); err != nil || len(got) != 1 || got[0] != 5 {
		t.Fatalf("live message after the merge: %v, err %v", got, err)
	}
}
