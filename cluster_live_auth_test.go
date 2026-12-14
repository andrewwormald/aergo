package aergo

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// authListener answers a challenge with a fixed credential.
type authListener struct {
	liveListener
	answer     []byte
	challenges []Challenge
}

func (a *authListener) OnError(_ Cluster, err error) { a.errs = append(a.errs, err) }

func (a *authListener) OnChallenge(_ Cluster, c *Challenge) []byte {
	a.challenges = append(a.challenges, *c)
	return a.answer
}

func liveAuthCluster(t *testing.T, answer []byte, opts ...func(*ClusterConfig)) (*AeronCluster, *authListener) {
	t.Helper()
	dir := os.Getenv("AERGO_CLUSTER_DIR")
	if dir == "" {
		t.Skip("set AERGO_CLUSTER_DIR (see testdata/live/run-auth.sh) to run against a Java cluster that challenges")
	}
	endpoint := os.Getenv("AERGO_CLUSTER_ENDPOINT")
	if endpoint == "" {
		endpoint = "localhost:10000"
	}
	l := &authListener{answer: answer}
	cfg := DefaultClusterConfig()
	cfg.AeronDir = dir
	cfg.Members = []ClusterMember{{MemberId: 0, Endpoint: endpoint}}
	cfg.Listener = l
	cfg.AutoReconnect = false
	cfg.ConnectTimeoutMs = 8000
	for _, o := range opts {
		o(&cfg)
	}
	c, err := NewCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c, l
}

func pollFor(t *testing.T, c *AeronCluster, what string, d time.Duration, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s (state %d)", what, c.State())
		}
		c.Poll()
		time.Sleep(5 * time.Millisecond)
	}
}

func clusterLogHas(t *testing.T, c *AeronCluster, want string) {
	t.Helper()
	path := os.Getenv("AERGO_CLUSTER_LOG")
	if path == "" {
		return
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		b, _ := os.ReadFile(path)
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

// A cluster that challenges a connecting client must be able to authenticate
// it: the challenge arrives during the connect handshake, the listener answers,
// and the session opens.
func TestLiveJavaClusterAuthChallengeAccepted(t *testing.T) {
	c, l := liveAuthCluster(t, []byte("secret"))
	c.Connect()
	pollFor(t, c, "connect", 12*time.Second, func() bool { return c.State() == StateConnected })

	if len(l.challenges) != 1 || string(l.challenges[0].ChallengeData) != "nonce" {
		t.Fatalf("challenges seen by listener: %+v", l.challenges)
	}
	session := c.ClusterSessionId()
	msg := fmt.Sprintf("auth-live-%d", time.Now().UnixNano())
	if r, err := c.Offer([]byte(msg)); err != nil || r <= 0 {
		t.Fatalf("offer: %d, %v", r, err)
	}
	clusterLogHas(t, c, fmt.Sprintf("auth challenge response: session=%d ok=true", session))
	clusterLogHas(t, c, fmt.Sprintf("session message: id=%d message=%s", session, msg))
}

// A wrong answer must end the connect attempt with the cluster's rejection,
// not leave the client waiting.
func TestLiveJavaClusterAuthChallengeRejected(t *testing.T) {
	// AutoReconnect stays on: a rejection must still end the client, not
	// retry the same credentials for ever.
	c, l := liveAuthCluster(t, []byte("wrong"), func(cfg *ClusterConfig) { cfg.AutoReconnect = true })
	c.Connect()
	pollFor(t, c, "the client to close", 12*time.Second, func() bool { return c.State() == StateClosed })

	rejected := false
	for _, e := range l.events {
		rejected = rejected || e.Code == EventCodeAuthenticationRejected
	}
	if !rejected {
		t.Errorf("listener never saw the rejection: %+v", l.events)
	}
	found := false
	for _, err := range l.errs {
		found = found || errors.Is(err, ErrAuthenticationRejected)
	}
	if !found {
		t.Errorf("errors %v do not match ErrAuthenticationRejected", l.errs)
	}
	// Still closed after the reconnect backoff would have fired.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		c.Poll()
		time.Sleep(20 * time.Millisecond)
	}
	if c.State() != StateClosed {
		t.Fatalf("state %d after the rejection: the client reconnected", c.State())
	}
}

// Credentials in the config go in the connect request, so a cluster that
// checks them up front lets the client in with no challenge.
func TestLiveJavaClusterCredentialsUpFront(t *testing.T) {
	c, l := liveAuthCluster(t, nil, func(cfg *ClusterConfig) { cfg.Credentials = []byte("secret") })
	c.Connect()
	pollFor(t, c, "connect", 12*time.Second, func() bool { return c.State() == StateConnected })
	if len(l.challenges) != 0 {
		t.Errorf("challenged %d times despite credentials up front", len(l.challenges))
	}
	clusterLogHas(t, c, fmt.Sprintf("auth accepted up front: session=%d", c.ClusterSessionId()))
}

// A config with no listener must not panic the first time the cluster calls
// it (the connect reply does).
func TestLiveJavaClusterNilListener(t *testing.T) {
	c, _ := liveAuthCluster(t, nil, func(cfg *ClusterConfig) {
		cfg.Credentials = []byte("secret")
		cfg.Listener = nil
	})
	c.Connect()
	pollFor(t, c, "connect", 12*time.Second, func() bool { return c.State() == StateConnected })
}

// endpoint=host:0 asks the driver for any free port, and the cluster must be
// told which one it got, or it replies to port 0. Two clients on one host
// cannot both have the default fixed port; with a wildcard both connect.
func TestLiveJavaClusterEphemeralEgressPort(t *testing.T) {
	var clients []*AeronCluster
	for i := 0; i < 2; i++ {
		c, _ := liveAuthCluster(t, nil, func(cfg *ClusterConfig) {
			cfg.Credentials = []byte("secret")
			cfg.EgressChannel = "aeron:udp?endpoint=localhost:0"
		})
		c.Connect()
		clients = append(clients, c)
	}
	deadline := time.Now().Add(12 * time.Second)
	for {
		all := true
		for _, c := range clients {
			c.Poll()
			all = all && c.State() == StateConnected
		}
		if all {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("states %d and %d: both clients must connect", clients[0].State(), clients[1].State())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if clients[0].ClusterSessionId() == clients[1].ClusterSessionId() {
		t.Fatal("two clients, one session")
	}
	t.Logf("egress channels: %q and %q", clients[0].egressChannel, clients[1].egressChannel)
	if clients[0].egressChannel == clients[1].egressChannel || strings.HasSuffix(clients[0].egressChannel, ":0") {
		t.Errorf("egress channels not resolved to distinct ports: %q %q", clients[0].egressChannel, clients[1].egressChannel)
	}
}

// Close, with no GracefulClose, still ends the session at the cluster now.
func TestLiveJavaClusterCloseSendsCloseRequest(t *testing.T) {
	c, _ := liveAuthCluster(t, nil, func(cfg *ClusterConfig) { cfg.Credentials = []byte("secret") })
	c.Connect()
	pollFor(t, c, "connect", 12*time.Second, func() bool { return c.State() == StateConnected })
	session := c.ClusterSessionId()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	path := os.Getenv("AERGO_CLUSTER_LOG")
	if path == "" {
		t.Skip("AERGO_CLUSTER_LOG not set: cannot see the cluster side of the close")
	}
	want := fmt.Sprintf("session close: id=%d reason=CLIENT_ACTION", session)
	deadline := time.Now().Add(5 * time.Second)
	for {
		b, _ := os.ReadFile(path)
		if strings.Contains(string(b), want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("cluster never logged %q: Close did not end the session", want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
