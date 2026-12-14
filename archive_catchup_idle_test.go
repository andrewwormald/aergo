package aergo

import (
	"context"
	"errors"
	"testing"
	"time"
)

// idleLive is a live stream with no frames that joined at position pos.
func idleLive(pos int64) *scriptedPoller {
	return &scriptedPoller{perPoll: 1000, position: func() int64 { return pos }}
}

func pollCatchUp(t *testing.T, c *ArchiveCatchUp, d *delivered, done func() bool, limit time.Duration) error {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) && !done() {
		if _, err := c.Poll(d.handler(t), 8); err != nil {
			return err
		}
		time.Sleep(100 * time.Microsecond)
	}
	return nil
}

// C1: the consumer is caught up and nothing is being published. The live stream
// delivers no frame to merge on, so the merge has to use positions: the replay
// has reached where the live stream was joined. Before, this stalled for the
// stall timeout and failed.
func TestCatchUpMergesWhenTheLiveStreamIsIdle(t *testing.T) {
	live := idleLive(10 * testFrameBytes) // joined at the end of frame 10; idle since
	replay := replayOf(1, 10, 3)
	var stops int
	c := newTestCatchUp(live, replay, ArchiveCatchUpConfig{StartPosition: 0, StallTimeout: 200 * time.Millisecond}, &stops)
	d := &delivered{}

	if err := pollCatchUp(t, c, d, func() bool { return c.Merged() }, 2*time.Second); err != nil {
		t.Fatalf("poll: %v", err)
	}
	if !c.Merged() {
		t.Fatal("never merged with an idle live stream")
	}
	requireContiguous(t, d.ks, 1)
	if len(d.ks) != 10 {
		t.Fatalf("delivered %d frames, want 10", len(d.ks))
	}

	// ... and the live stream carries on from there.
	live.add(11)
	live.position = func() int64 { return 11 * testFrameBytes }
	if err := pollCatchUp(t, c, d, func() bool { return len(d.ks) == 11 }, time.Second); err != nil {
		t.Fatalf("poll after the merge: %v", err)
	}
	requireContiguous(t, d.ks, 1)
	if len(d.ks) != 11 {
		t.Errorf("delivered %d frames, want 11", len(d.ks))
	}
	c.Close()
	if stops != 1 || !replay.closed {
		t.Errorf("stops=%d replayClosed=%v", stops, replay.closed)
	}
}

// C2: a recording with nothing in it, started at position 0, against an idle
// live stream that joined at 0.
func TestCatchUpMergesAnEmptyRecording(t *testing.T) {
	c := newTestCatchUp(idleLive(0), &scriptedPoller{}, ArchiveCatchUpConfig{StartPosition: 0, StallTimeout: 200 * time.Millisecond}, new(int))
	d := &delivered{}
	if err := pollCatchUp(t, c, d, func() bool { return c.Merged() }, 2*time.Second); err != nil {
		t.Fatalf("poll: %v", err)
	}
	if !c.Merged() {
		t.Fatal("an empty recording never merged")
	}
	c.Close()
}

// The replay has not reached the live stream's position: no merge yet.
func TestCatchUpDoesNotMergeBeforeTheReplayReachesTheLivePosition(t *testing.T) {
	live := idleLive(10 * testFrameBytes)
	replay := replayOf(1, 6, 6)
	c := newTestCatchUp(live, replay, ArchiveCatchUpConfig{StartPosition: 0, StallTimeout: time.Hour}, new(int))
	d := &delivered{}
	for i := 0; i < 20; i++ {
		if _, err := c.Poll(d.handler(t), 8); err != nil {
			t.Fatal(err)
		}
	}
	if c.Merged() || len(d.ks) != 6 {
		t.Fatalf("merged=%v after %d of 6 frames, with the live stream at frame 10", c.Merged(), len(d.ks))
	}
	for k := int64(7); k <= 10; k++ {
		replay.add(k)
	}
	if err := pollCatchUp(t, c, d, func() bool { return c.Merged() }, time.Second); err != nil {
		t.Fatal(err)
	}
	requireContiguous(t, d.ks, 1)
	if !c.Merged() {
		t.Error("did not merge once the replay reached the live position")
	}
	c.Close()
}

// C3: a catch-up that fails must not leave the replay running.
func TestFailedCatchUpReleasesTheReplay(t *testing.T) {
	for name, tc := range map[string]struct {
		replay *scriptedPoller
		stall  time.Duration
		want   func(error) bool
	}{
		"replay skips frames": {
			replay: func() *scriptedPoller { r := replayOf(1, 3, 3); r.add(7); return r }(),
			stall:  time.Hour,
			want:   func(err error) bool { var g *ArchiveGapError; return errors.As(err, &g) },
		},
		"stall": {
			replay: &scriptedPoller{},
			stall:  20 * time.Millisecond,
			want:   func(err error) bool { return errors.Is(err, ErrArchiveCatchUpStalled) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			var stops int
			c := newTestCatchUp(&scriptedPoller{}, tc.replay, ArchiveCatchUpConfig{StartPosition: 0, StallTimeout: tc.stall}, &stops)
			d := &delivered{}
			var err error
			deadline := time.Now().Add(2 * time.Second)
			for err == nil && time.Now().Before(deadline) {
				_, err = c.Poll(d.handler(t), 8)
				time.Sleep(time.Millisecond)
			}
			if !tc.want(err) {
				t.Fatalf("err = %v", err)
			}
			// Without calling Close: the failure itself releases the replay.
			c.stopping.Wait()
			if !tc.replay.closed || stops != 1 {
				t.Errorf("replayClosed=%v stops=%d after a failed catch-up, want true and 1", tc.replay.closed, stops)
			}
			c.Close()
			if stops != 1 {
				t.Errorf("stops=%d after Close, want still 1", stops)
			}
		})
	}
}

// C4: telling the archive to stop the replay waits for its answer. Poll must
// not wait with it.
func TestMergeDoesNotBlockPollOnStoppingTheReplay(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})
	stop := func() error {
		close(started)
		<-release
		return nil
	}
	c := newArchiveCatchUp(idleLive(2*testFrameBytes), replayOf(1, 2, 2), stop, ArchiveCatchUpConfig{StartPosition: 0})
	d := &delivered{}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for !c.Merged() {
			if _, err := c.Poll(d.handler(t), 8); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("Poll was blocked by the replay stop")
	}
	<-started // the stop was asked for, and is still waiting
	closed := make(chan struct{})
	go func() { c.Close(); close(closed) }()
	select {
	case <-closed:
		t.Error("Close returned before the stop was answered")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close never returned")
	}
}

// C2, the other half: a null start position is resolved to where the recording
// starts, as the archive says, so that an empty recording has a position to merge at.
func TestCatchUpResolvesANullStartFromTheArchive(t *testing.T) {
	a, f := newConnectedArchive(t)
	answers(f, TemplateIdArchiveListRecordingsForUriRequest, func(corr int64) [][]byte {
		d := encodeArchiveRecordingDescriptor(ArchiveRecordingDescriptor{
			ControlSessionId: testControlSessionId, CorrelationId: corr, RecordingId: 7,
			StartPosition: 4096, StopPosition: ArchiveNullValue, StreamId: 4410,
			StrippedChannel: "aeron:ipc", OriginalChannel: "aeron:ipc",
		})
		return [][]byte{d}
	})
	answers(f, TemplateIdArchiveReplayRequest, func(corr int64) [][]byte { return [][]byte{okResponse(corr, 99)} })

	live := NewLoopbackSubscription(NewLoopbackLogBuffers(64*1024), 4410)
	c, err := a.CatchUp(context.Background(), live, ArchiveCatchUpConfig{
		RecordingId: 7, StartPosition: ArchiveNullPosition, ReplayChannel: "aeron:udp?endpoint=localhost:20123", ReplayStreamId: 4411,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.Position() != 4096 {
		t.Errorf("Position = %d, want the recording's start position 4096", c.Position())
	}
	var replayReq []byte
	for _, r := range f.pub.requests() {
		if templateOf(r) == TemplateIdArchiveReplayRequest {
			replayReq = r
		}
	}
	if replayReq == nil {
		t.Fatal("no replay request")
	}
	if got := getInt64(replayReq, HeaderSize+24); got != 4096 {
		t.Errorf("replay requested from position %d, want 4096", got)
	}
}

// If the archive cannot say where the recording starts, the catch-up still
// starts, and learns the position from the first frame.
func TestCatchUpWithANullStartTheArchiveCannotResolve(t *testing.T) {
	a, f := newConnectedArchive(t)
	answers(f, TemplateIdArchiveListRecordingsForUriRequest, func(corr int64) [][]byte {
		return [][]byte{codeResponse(corr, ArchiveControlResponseRecordingUnknown, "")}
	})
	answers(f, TemplateIdArchiveReplayRequest, func(corr int64) [][]byte { return [][]byte{okResponse(corr, 99)} })
	live := NewLoopbackSubscription(NewLoopbackLogBuffers(64*1024), 4410)
	c, err := a.CatchUp(context.Background(), live, ArchiveCatchUpConfig{
		RecordingId: 7, StartPosition: ArchiveNullPosition, ReplayChannel: "aeron:udp?endpoint=localhost:20123", ReplayStreamId: 4411,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.Position() != -1 {
		t.Errorf("Position = %d, want -1", c.Position())
	}
}

// answers is reply for several templates at once: each call adds one.
func answers(f *fakeArchiveAeron, template uint16, build func(correlationId int64) [][]byte) {
	prev := f.pub.onRequest
	f.pub.onRequest = func(buf []byte) {
		if prev != nil {
			prev(buf)
		}
		if templateOf(buf) != template {
			return
		}
		for _, m := range build(getInt64(buf, HeaderSize+8)) {
			f.sub.push(m)
		}
	}
}
