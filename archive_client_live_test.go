package aergo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"
)

// A2c: each Archive has its own request publication, as Java's AeronArchive does.
// With one shared publication both clients would show the same session id.
func TestLiveArchiveRequestPublicationsAreExclusive(t *testing.T) {
	l := newLiveArchive(t)
	second, err := ConnectArchive(l.ctx, l.ac, ArchiveConfig{
		ControlRequestChannel:  os.Getenv("AERGO_ARCHIVE_NODE_CONTROL"),
		ControlResponseChannel: fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d", freeUDPPort(t)),
	})
	if err != nil {
		t.Fatal(err)
	}
	p1, ok1 := l.a.pub.(*Publication)
	p2, ok2 := second.pub.(*Publication)
	if !ok1 || !ok2 {
		t.Fatalf("request publications are %T and %T", l.a.pub, second.pub)
	}
	if p1.SessionID() == p2.SessionID() {
		t.Fatalf("both clients share request publication session %d", p1.SessionID())
	}
	// Closing one session leaves the other working.
	second.Close()
	if _, err := l.a.ListRecordingsForUri(l.ctx, 0, 1, "", 0); err != nil && !errors.Is(err, ErrArchiveTimeout) {
		t.Fatalf("first client after the second closed: %v", err)
	}
}

// A5c: an archive that challenges every connect is answered with empty
// credentials, as Java's default credentials supplier does. Needs the archive
// started with -Daergo.challenge=true (run-archive.sh does this on a second node).
func TestLiveArchiveChallengeAnsweredWithEmptyCredentials(t *testing.T) {
	dir, control := os.Getenv("AERGO_ARCHIVE_AUTH_DIR"), os.Getenv("AERGO_ARCHIVE_AUTH_CONTROL")
	if dir == "" {
		t.Skip("set AERGO_ARCHIVE_AUTH_DIR (see testdata/live/run-archive.sh)")
	}
	ac, err := Connect(WithDir(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer ac.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a, err := ConnectArchive(ctx, ac, ArchiveConfig{
		ControlRequestChannel:  control,
		ControlResponseChannel: fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d", freeUDPPort(t)),
	})
	if err != nil {
		t.Fatalf("connect to a challenging archive without a responder: %v", err)
	}
	defer a.Close()

	// A responder that answers with credentials the archive refuses is rejected.
	_, err = ConnectArchive(ctx, ac, ArchiveConfig{
		ControlRequestChannel:  control,
		ControlResponseChannel: fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d", freeUDPPort(t)),
		ChallengeResponder:     func([]byte) ([]byte, error) { return []byte("wrong"), nil },
	})
	var ae *ArchiveError
	if !errors.As(err, &ae) {
		t.Fatalf("wrong credentials: err = %v, want an ArchiveError", err)
	}
}
