package aergo

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// liveListener records what a real cluster sends.
type liveListener struct {
	NoopListener
	events []SessionEvent
	errs   []error
	answer []byte // credentials for a challenge (AERGO_CLUSTER_ANSWER)
}

func (l *liveListener) OnChallenge(_ Cluster, _ *Challenge) []byte { return l.answer }

func (l *liveListener) OnSessionEvent(_ Cluster, e *SessionEvent) { l.events = append(l.events, *e) }
func (l *liveListener) OnError(_ Cluster, err error)              { l.errs = append(l.errs, err) }

// TestLiveJavaClusterSession runs the client against a real Java cluster (the
// single-node echo cluster in testdata/live). It is skipped unless
// AERGO_CLUSTER_DIR is set:
//
//	AERGO_CLUSTER_DIR        media driver directory the cluster prints
//	AERGO_CLUSTER_ENDPOINT   ingress endpoint, default localhost:10000
//	AERGO_CLUSTER_ANSWER     credentials to answer a challenge with, if the cluster sends one
//	AERGO_CLUSTER_LOG        the cluster's stdout file; when set, the test also
//	                         checks the cluster saw our message and closed the
//	                         session on our request
//
// See testdata/live/run.sh.
func TestLiveJavaClusterSession(t *testing.T) {
	dir := os.Getenv("AERGO_CLUSTER_DIR")
	if dir == "" {
		t.Skip("set AERGO_CLUSTER_DIR to run against a real Java cluster")
	}
	endpoint := os.Getenv("AERGO_CLUSTER_ENDPOINT")
	if endpoint == "" {
		endpoint = "localhost:10000"
	}

	l := &liveListener{answer: []byte(os.Getenv("AERGO_CLUSTER_ANSWER"))}
	cfg := DefaultClusterConfig()
	cfg.AeronDir = dir
	cfg.Members = []ClusterMember{{MemberId: 0, Endpoint: endpoint}}
	cfg.Listener = l
	cfg.AutoReconnect = false
	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	pollUntil := func(what string, d time.Duration, done func() bool) {
		t.Helper()
		deadline := time.Now().Add(d)
		for !done() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s (state %d, errors %v)", what, c.State(), l.errs)
			}
			c.Poll()
			time.Sleep(5 * time.Millisecond)
		}
	}

	c.Connect()
	pollUntil("connect", 15*time.Second, func() bool { return c.State() == StateConnected })
	session := c.ClusterSessionId()
	t.Logf("connected: session=%d term=%d leader=%d", session, c.LeadershipTermId(), c.LeaderMemberId())

	// The connect reply is a schema v12 SessionEvent: block 36 with the cluster
	// protocol version at offset 32.
	var ok *SessionEvent
	for i := range l.events {
		if l.events[i].Code == EventCodeOK {
			ok = &l.events[i]
		}
	}
	if ok == nil {
		t.Fatalf("no OK session event reached the listener: %+v", l.events)
	}
	if ok.Version == 0 {
		t.Errorf("SessionEvent.Version = 0, want the cluster protocol version")
	}
	t.Logf("SessionEvent: %+v", *ok)

	msg := []byte(fmt.Sprintf("live-check-%d", time.Now().UnixNano()))
	if r, err := c.Offer(msg); err != nil || r <= 0 {
		t.Fatalf("offer: %d, %v", r, err)
	}
	logPath := os.Getenv("AERGO_CLUSTER_LOG")
	waitLog := func(want string) {
		t.Helper()
		if logPath == "" {
			return
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			b, _ := os.ReadFile(logPath)
			if strings.Contains(string(b), want) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("cluster never logged %q", want)
			}
			c.Poll()
			time.Sleep(50 * time.Millisecond)
		}
	}
	// The service logs each ingress message; seeing ours proves the
	// SessionMessageHeader (term and session ids) was accepted.
	waitLog(fmt.Sprintf("session message: id=%d message=%s", session, msg))

	// A correct SessionCloseRequest makes the cluster close the session at once
	// with CLIENT_ACTION. With the term and session swapped it is ignored and
	// the session only ends when it times out (TIMEOUT, after 10 s).
	c.GracefulClose()
	pollUntil("close", 10*time.Second, func() bool { return c.State() == StateClosed })

	waitLog(fmt.Sprintf("session close: id=%d reason=CLIENT_ACTION", session))
}
