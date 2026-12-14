package aergo

import (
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

func (a *authListener) OnChallenge(_ Cluster, c *Challenge) []byte {
	a.challenges = append(a.challenges, *c)
	return a.answer
}

func liveAuthCluster(t *testing.T, answer []byte) (*AeronCluster, *authListener) {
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
	c, l := liveAuthCluster(t, []byte("wrong"))
	c.Connect()
	pollFor(t, c, "rejection", 12*time.Second, func() bool {
		for _, e := range l.events {
			if e.Code == EventCodeAuthenticationRejected {
				return true
			}
		}
		return false
	})
	if c.State() == StateConnected {
		t.Fatal("connected with the wrong credentials")
	}
}
