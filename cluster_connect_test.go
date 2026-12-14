package aergo

import (
	"bytes"
	"testing"
	"time"
)

// connectRig is a client with one ingress publication per member, each backed
// by a loopback log we can read back, and an egress publication to feed it.
type connectRig struct {
	c       *AeronCluster
	egress  *Publication
	ingress []*Subscription
	lbs     []*LogBuffers
	l       *goldenListener
}

func newConnectRig(t *testing.T, memberIDs ...int32) *connectRig {
	t.Helper()
	egressPub, egressSub, _ := newFragPair(fragTestTermLen)
	r := &connectRig{egress: egressPub, l: &goldenListener{}}
	c := &AeronCluster{
		cfg: ClusterConfig{
			Listener:            r.l,
			KeepAliveIntervalMs: int64(time.Hour / time.Millisecond),
			ConnectTimeoutMs:    5000,
			EgressStreamId:      DefaultEgressStreamId,
			EgressChannel:       DefaultEgressChannel,
		},
		egressSub:       egressSub,
		sendBuf:         make([]byte, 4096),
		connectStartMs:  time.Now().UnixMilli(),
		lastKeepAliveMs: time.Now().UnixMilli(),
	}
	c.egressAssembler = NewFragmentAssembler(c.dispatchEgress)
	c.egressFragments = c.egressAssembler.OnFragment
	for _, id := range memberIDs {
		pub, sub, lb := newFragPair(fragTestTermLen)
		c.ingressPubs = append(c.ingressPubs, pub)
		c.ingressMembers = append(c.ingressMembers, id)
		r.ingress = append(r.ingress, sub)
		r.lbs = append(r.lbs, lb)
	}
	r.c = c
	return r
}

func (r *connectRig) setConnected(i int, connected bool) {
	v := int32(0)
	if connected {
		v = 1
	}
	r.lbs[i].meta.PutInt32Ordered(MetaIsConnectedOff, v)
}

// sent returns the messages offered to member i's ingress since the last call.
func (r *connectRig) sent(i int) [][]byte {
	var out [][]byte
	r.ingress[i].Poll(func(b []byte, _ *Header) { out = append(out, append([]byte(nil), b...)) }, 20)
	return out
}

func TestConnectSkipsMemberZeroWhenItIsDown(t *testing.T) {
	r := newConnectRig(t, 0, 1, 2)
	r.setConnected(0, false)
	r.c.state = StateSendConnectRequest

	r.c.sendConnectRequest()

	if r.c.state != StateAwaitConnectReply {
		t.Fatalf("state = %d, want AwaitConnectReply: the request must go to a connected member", r.c.state)
	}
	if got := r.sent(0); len(got) != 0 {
		t.Errorf("down member 0 received %d messages", len(got))
	}
	if got := r.sent(1); len(got) != 1 {
		t.Errorf("member 1 received %d messages, want the connect request", len(got))
	}
}

func TestConnectRequestGivesUpWhenNoMemberIsConnected(t *testing.T) {
	r := newConnectRig(t, 0, 1)
	r.setConnected(0, false)
	r.setConnected(1, false)
	r.c.state = StateSendConnectRequest
	r.c.cfg.ConnectTimeoutMs = 50
	r.c.connectStartMs = time.Now().UnixMilli() - 1000

	r.c.sendConnectRequest()

	if r.c.state != StateClosed { // no AutoReconnect in this config
		t.Fatalf("state = %d: connect must time out, not wait for ever", r.c.state)
	}
}

// The members that got a publication are not necessarily all of cfg.Members, so
// the leader is found by member id, not by index.
func TestLeaderPublicationIsFoundByMemberId(t *testing.T) {
	r := newConnectRig(t, 1, 2) // member 0's publication could not be created
	r.c.leaderMemberId = 2
	r.c.leaderKnown = true

	if got := r.c.leaderPublication(); got != r.c.ingressPubs[1] {
		t.Fatalf("leaderPublication is not member 2's publication (index %d)", indexOf(r.c.ingressPubs, got))
	}

	r.c.leaderMemberId = 1
	if got := r.c.leaderPublication(); got != r.c.ingressPubs[0] {
		t.Fatalf("leaderPublication is not member 1's publication (index %d)", indexOf(r.c.ingressPubs, got))
	}
}

func indexOf(pubs []*Publication, p *Publication) int {
	for i, x := range pubs {
		if x == p {
			return i
		}
	}
	return -1
}

func TestIngressChannelFor(t *testing.T) {
	for _, tc := range []struct{ template, endpoint, want string }{
		{"", "h:1", "aeron:udp?endpoint=h:1"},
		{"aeron:udp", "h:1", "aeron:udp?endpoint=h:1"},
		{"aeron:udp?term-length=64k", "h:1", "aeron:udp?term-length=64k|endpoint=h:1"},
		{"aeron:udp?endpoint=old:9|mtu=1408", "h:1", "aeron:udp?mtu=1408|endpoint=h:1"},
	} {
		if got := ingressChannelFor(tc.template, tc.endpoint); got != tc.want {
			t.Errorf("ingressChannelFor(%q, %q) = %q, want %q", tc.template, tc.endpoint, got, tc.want)
		}
	}
}

// A challenge during connect is answered with a new correlation id and the
// session id from the challenge; the session opens when the cluster's event
// carries that new id. The challenge here is the bytes Java encodes.
func TestConnectAnswersChallengeThenOpens(t *testing.T) {
	r := newConnectRig(t, 0)
	r.l.answer = []byte("secret")
	r.c.state = StateAwaitConnectReply
	r.c.correlationId = goldenTerm // the Java challenge's correlation id

	if res, err := r.egress.Offer(unhex(t, javaChallenge)); err != nil || res <= 0 {
		t.Fatalf("offer challenge: %d, %v", res, err)
	}
	r.poll()

	if len(r.l.challenges) != 1 || !bytes.Equal(r.l.challenges[0].ChallengeData, []byte{9, 8, 7}) {
		t.Fatalf("listener challenges: %+v", r.l.challenges)
	}
	sent := r.sent(0)
	if len(sent) != 1 {
		t.Fatalf("cluster received %d messages, want the challenge response", len(sent))
	}
	var hdr MessageHeader
	hdr.Decode(sent[0], 0)
	if hdr.TemplateId != TemplateIdChallengeResponse {
		t.Fatalf("sent template %d, want ChallengeResponse", hdr.TemplateId)
	}
	var resp ChallengeResponse
	resp.Decode(sent[0], HeaderSize)
	if resp.ClusterSessionId != goldenSession || !bytes.Equal(resp.ChallengeData, []byte("secret")) {
		t.Errorf("response: %+v", resp)
	}
	if resp.CorrelationId == goldenTerm || resp.CorrelationId != r.c.correlationId {
		t.Errorf("response correlation id %d: must be new (old %d) and be the one awaited (%d)", resp.CorrelationId, goldenTerm, r.c.correlationId)
	}

	// The event for the old correlation id is not ours; the new one opens the session.
	stale := SessionEvent{ClusterSessionId: goldenSession, CorrelationId: goldenTerm, Code: EventCodeOK}
	open := SessionEvent{ClusterSessionId: goldenSession, CorrelationId: resp.CorrelationId, LeadershipTermId: 4, Code: EventCodeOK}
	for _, e := range []SessionEvent{stale, open} {
		buf := make([]byte, 128)
		n := e.Encode(buf, 0)
		if res, err := r.egress.Offer(buf[:n]); err != nil || res <= 0 {
			t.Fatalf("offer event: %d, %v", res, err)
		}
	}
	r.poll()
	if r.c.state != StateConnected || r.c.clusterSessionId != goldenSession || r.c.leadershipTermId != 4 {
		t.Fatalf("state %d session %#x term %d", r.c.state, r.c.clusterSessionId, r.c.leadershipTermId)
	}
}

// A back pressured challenge response is kept and retried.
func TestChallengeResponseIsRetriedWhenBackPressured(t *testing.T) {
	r := newConnectRig(t, 0)
	r.c.state = StateAwaitConnectReply
	r.c.correlationId = goldenTerm
	r.setConnected(0, false) // Offer returns NotConnected

	r.c.answerChallenge(&Challenge{CorrelationId: goldenTerm, ClusterSessionId: goldenSession})
	if len(r.c.challengeResponse) == 0 {
		t.Fatal("response was dropped instead of kept for a retry")
	}
	r.setConnected(0, true)
	r.c.sendPendingChallengeResponse()
	if len(r.c.challengeResponse) != 0 || len(r.sent(0)) != 1 {
		t.Fatal("response was not sent once the publication connected")
	}
}

// Egress for another session on a shared channel must not be delivered, close
// this session, or move this client's leader or term.
func TestEgressIgnoresOtherSessions(t *testing.T) {
	r := newConnectRig(t, 0)
	r.c.state = StateConnected
	r.c.clusterSessionId = 7
	r.c.leadershipTermId = 3
	r.c.leaderMemberId = 0

	msgs := 0
	r.l.NoopListener = NoopListener{}
	ml := &countingListener{goldenListener: r.l, msgs: &msgs}
	r.c.cfg.Listener = ml

	other := SessionMessageHeader{LeadershipTermId: 3, ClusterSessionId: 8}
	buf := make([]byte, 64)
	n := other.Encode(buf, 0)
	closed := SessionEvent{ClusterSessionId: 8, Code: EventCodeClosed}
	buf1 := make([]byte, 128)
	n2 := closed.Encode(buf1, 0)
	leader := NewLeaderEvent{LeadershipTermId: 9, ClusterSessionId: 8, LeaderMemberId: 2}
	buf2 := make([]byte, 128)
	n3 := leader.Encode(buf2, 0)
	for _, m := range [][]byte{buf[:n], buf1[:n2], buf2[:n3]} {
		if res, err := r.egress.Offer(m); err != nil || res <= 0 {
			t.Fatalf("offer: %d, %v", res, err)
		}
	}
	r.poll()

	if msgs != 0 || len(r.l.events) != 0 || len(r.l.leaders) != 0 {
		t.Errorf("another session's egress reached the listener: %d messages, %d events, %d leaders", msgs, len(r.l.events), len(r.l.leaders))
	}
	if r.c.state != StateConnected {
		t.Errorf("state = %d: another session's CLOSED event closed this one", r.c.state)
	}
	if r.c.leadershipTermId != 3 || r.c.leaderMemberId != 0 {
		t.Errorf("term %d leader %d moved by another session's new leader event", r.c.leadershipTermId, r.c.leaderMemberId)
	}

	// Our own session is still served.
	mine := NewLeaderEvent{LeadershipTermId: 9, ClusterSessionId: 7, LeaderMemberId: 2}
	n4 := mine.Encode(buf2, 0)
	if res, err := r.egress.Offer(buf2[:n4]); err != nil || res <= 0 {
		t.Fatalf("offer: %d, %v", res, err)
	}
	r.poll()
	if r.c.leadershipTermId != 9 || r.c.leaderMemberId != 2 || len(r.l.leaders) != 1 {
		t.Errorf("own new leader event ignored: term %d leader %d", r.c.leadershipTermId, r.c.leaderMemberId)
	}
}

type countingListener struct {
	*goldenListener
	msgs *int
}

func (c *countingListener) OnMessage(_ Cluster, _ int64, _ []byte, _ int, _ int) { *c.msgs++ }

// poll runs one step of the state the client is in, without the media driver
// work Poll() does first (the rig has no driver).
func (r *connectRig) poll() {
	switch r.c.state {
	case StateAwaitConnectReply:
		r.c.awaitConnectReply()
	case StateConnected:
		r.c.pollConnected()
	}
}
