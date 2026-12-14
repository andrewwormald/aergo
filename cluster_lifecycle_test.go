package aergo

import (
	"bytes"
	"errors"
	"testing"
)

type errListener struct {
	goldenListener
	errs []error
}

func (e *errListener) OnError(_ Cluster, err error) { e.errs = append(e.errs, err) }

func (e *errListener) has(target error) bool {
	for _, err := range e.errs {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

func connectReplyRig(t *testing.T) (*connectRig, *errListener) {
	t.Helper()
	r := newConnectRig(t, 0)
	l := &errListener{}
	r.c.cfg.Listener = l
	r.c.cfg.AutoReconnect = true // a rejection must still not reconnect
	r.c.state = StateAwaitConnectReply
	r.c.correlationId = 42
	return r, l
}

func offerEvent(t *testing.T, r *connectRig, e SessionEvent) {
	t.Helper()
	buf := make([]byte, 256)
	n := e.Encode(buf, 0)
	if res, err := r.egress.Offer(buf[:n]); err != nil || res <= 0 {
		t.Fatalf("offer: %d, %v", res, err)
	}
}

// A rejected login or an ERROR answer is final. Reconnecting would send the
// same credentials and get the same answer, for ever.
func TestConnectRejectionEndsTheClientWithoutReconnecting(t *testing.T) {
	for _, tc := range []struct {
		name string
		code EventCode
		want error
	}{
		{"authentication rejected", EventCodeAuthenticationRejected, ErrAuthenticationRejected},
		{"error", EventCodeError, ErrConnectRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, l := connectReplyRig(t)
			offerEvent(t, r, SessionEvent{CorrelationId: 42, Code: tc.code, Detail: "no"})
			r.poll()

			if r.c.state != StateClosed {
				t.Fatalf("state = %d, want StateClosed (Disconnected would mean it reconnects)", r.c.state)
			}
			if !l.has(tc.want) {
				t.Errorf("errors %v do not match %v", l.errs, tc.want)
			}
			if len(l.events) != 1 || l.events[0].Code != tc.code {
				t.Errorf("listener events: %+v", l.events)
			}
		})
	}
}

// Too many redirects is also final.
func TestTooManyRedirectsEndsTheClient(t *testing.T) {
	r, l := connectReplyRig(t)
	r.c.redirectAttempts = maxRedirectAttempts
	offerEvent(t, r, SessionEvent{CorrelationId: 42, Code: EventCodeRedirect, LeaderMemberId: 1})
	r.poll()
	if r.c.state != StateClosed || !l.has(ErrConnectRejected) {
		t.Fatalf("state %d errors %v", r.c.state, l.errs)
	}
}

// A redirect names the leader and lists the members. The client had no
// publication to a member it was not configured with, and must make one.
func TestRedirectAddsPublicationsForListedMembers(t *testing.T) {
	r, _ := connectReplyRig(t)
	var uris []string
	r.c.addIngress = func(uri string) (*Publication, error) {
		uris = append(uris, uri)
		p, _, _ := newFragPair(fragTestTermLen)
		return p, nil
	}
	offerEvent(t, r, SessionEvent{CorrelationId: 42, Code: EventCodeRedirect, LeaderMemberId: 1, Detail: "0=a:1,1=b:2,junk,x=y:3"})
	r.poll()

	if r.c.state != StateSendConnectRequest {
		t.Fatalf("state = %d, want StateSendConnectRequest", r.c.state)
	}
	if len(uris) != 1 || uris[0] != "aeron:udp?endpoint=b:2" {
		t.Fatalf("publications created for %v, want only member 1 (member 0 is known, junk is skipped)", uris)
	}
	if got := r.c.leaderPublication(); got != r.c.ingressPubs[1] || r.c.ingressMembers[1] != 1 {
		t.Fatalf("redirect's leader is not the new publication")
	}
}

func TestParseIngressEndpoints(t *testing.T) {
	got := parseIngressEndpoints("0=h0:1, 1=h1:2 ,bad,2=,=h:3,3=h3:4")
	want := []ClusterMember{{0, "h0:1"}, {1, "h1:2"}, {3, "h3:4"}}
	if len(got) != len(want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("entry %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	if len(parseIngressEndpoints("")) != 0 {
		t.Error("empty list parsed to members")
	}
}

// The connect request carries the configured credentials and the egress
// channel the driver resolved, not the one with port 0 in it.
func TestConnectRequestCarriesCredentialsAndResolvedEgress(t *testing.T) {
	r := newConnectRig(t, 0)
	r.c.cfg.Credentials = []byte("secret")
	r.c.cfg.EgressChannel = "aeron:udp?endpoint=localhost:0"
	r.c.egressChannel = "aeron:udp?endpoint=localhost:41234"
	r.c.state = StateSendConnectRequest

	r.c.sendConnectRequest()

	sent := r.sent(0)
	if len(sent) != 1 {
		t.Fatalf("sent %d messages", len(sent))
	}
	var req SessionConnectRequest
	req.Decode(sent[0], HeaderSize)
	if req.ResponseChannel != "aeron:udp?endpoint=localhost:41234" {
		t.Errorf("response channel %q", req.ResponseChannel)
	}
	if !bytes.Equal(req.EncodedCredentials, []byte("secret")) {
		t.Errorf("credentials %q", req.EncodedCredentials)
	}
}

// Close in a session ends it at the cluster now (the close request), not when
// the session times out.
func TestCloseSendsCloseRequestWhileConnected(t *testing.T) {
	r := newConnectRig(t, 0)
	r.c.state = StateConnected
	r.c.clusterSessionId = goldenSession
	r.c.leadershipTermId = goldenTerm
	r.c.leaderMemberId = 0
	r.c.leaderKnown = true
	r.c.egressSub = nil // the rig's loopback subscription has no conductor to close it

	r.c.Close()

	sent := r.sent(0)
	if len(sent) != 1 {
		t.Fatalf("cluster received %d messages on Close, want the close request", len(sent))
	}
	if !bytes.Equal(sent[0], unhex(t, javaSessionCloseRequest)) {
		t.Errorf("close request:\n got %x\nwant %x", sent[0], unhex(t, javaSessionCloseRequest))
	}
}

func TestCloseBeforeConnectedSendsNothing(t *testing.T) {
	r := newConnectRig(t, 0)
	r.c.state = StateAwaitConnectReply
	r.c.egressSub = nil
	r.c.Close()
	if got := r.sent(0); len(got) != 0 {
		t.Errorf("sent %d messages", len(got))
	}
}
