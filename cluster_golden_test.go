package aergo

import (
	"bytes"
	"encoding/hex"
	"testing"
	"time"
)

// Golden bytes from testdata/cluster-golden/Golden.java: Aeron 1.47.0's own
// encoders (schema 111 v12). The test inputs are
//
//	term = 0x1122334455667788, session = 0x0102030405060708, correlation = term
//
// so a swapped field shows up as the wrong number in the wrong place.
const (
	javaSessionCloseRequest = "100004006f000c0088776655443322110807060504030201"
	javaNewLeaderEvent      = "140006006f000c0088776655443322110807060504030201020000000d000000303d68303a312c313d68313a32"
	javaChallenge           = "100007006f000c008877665544332211080706050403020103000000090807"
	javaSessionEvent        = "240002006f000c000807060504030201887766554433221105000000000000000100000000000000000300000100000064"

	goldenTerm    int64 = 0x1122334455667788
	goldenSession int64 = 0x0102030405060708
)

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestSchemaVersionMatchesAeron147(t *testing.T) {
	if SchemaVersion != 12 {
		t.Fatalf("SchemaVersion = %d, Aeron 1.47.0 cluster schema is 12", SchemaVersion)
	}
	for name, h := range map[string]string{
		"SessionCloseRequest": javaSessionCloseRequest,
		"NewLeaderEvent":      javaNewLeaderEvent,
		"Challenge":           javaChallenge,
		"SessionEvent":        javaSessionEvent,
	} {
		var hdr MessageHeader
		hdr.Decode(unhex(t, h), 0)
		if hdr.SchemaId != SchemaId {
			t.Errorf("%s: Java schema id %d, ours %d", name, hdr.SchemaId, SchemaId)
		}
	}
}

func TestSessionCloseRequestMatchesJava(t *testing.T) {
	want := unhex(t, javaSessionCloseRequest)

	var got SessionCloseRequest
	got.Decode(want, HeaderSize)
	if got.LeadershipTermId != goldenTerm || got.ClusterSessionId != goldenSession {
		t.Errorf("decode: term %#x session %#x, want %#x / %#x", got.LeadershipTermId, got.ClusterSessionId, goldenTerm, goldenSession)
	}

	buf := make([]byte, 64)
	n := (&SessionCloseRequest{LeadershipTermId: goldenTerm, ClusterSessionId: goldenSession}).Encode(buf, 0)
	if !bytes.Equal(buf[:n], want) {
		t.Errorf("encode:\n got %x\nwant %x", buf[:n], want)
	}
}

func TestNewLeaderEventMatchesJava(t *testing.T) {
	want := unhex(t, javaNewLeaderEvent)

	var got NewLeaderEvent
	got.Decode(want, HeaderSize)
	if got.LeadershipTermId != goldenTerm || got.ClusterSessionId != goldenSession ||
		got.LeaderMemberId != 2 || got.IngressEndpoints != "0=h0:1,1=h1:2" {
		t.Errorf("decode: %+v", got)
	}

	buf := make([]byte, 128)
	n := (&NewLeaderEvent{LeadershipTermId: goldenTerm, ClusterSessionId: goldenSession, LeaderMemberId: 2, IngressEndpoints: "0=h0:1,1=h1:2"}).Encode(buf, 0)
	if !bytes.Equal(buf[:n], want) {
		t.Errorf("encode:\n got %x\nwant %x", buf[:n], want)
	}
}

func TestChallengeMatchesJava(t *testing.T) {
	want := unhex(t, javaChallenge)

	var hdr MessageHeader
	hdr.Decode(want, 0)
	if hdr.BlockLength != challengeBlockLength || challengeBlockLength != 16 {
		t.Errorf("block length: Java %d, ours %d (want 16)", hdr.BlockLength, challengeBlockLength)
	}

	var got Challenge
	got.Decode(want, HeaderSize)
	if got.CorrelationId != goldenTerm || got.ClusterSessionId != goldenSession || !bytes.Equal(got.ChallengeData, []byte{9, 8, 7}) {
		t.Errorf("decode: %+v", got)
	}

	buf := make([]byte, 64)
	n := (&Challenge{CorrelationId: goldenTerm, ClusterSessionId: goldenSession, ChallengeData: []byte{9, 8, 7}}).Encode(buf, 0)
	if !bytes.Equal(buf[:n], want) {
		t.Errorf("encode:\n got %x\nwant %x", buf[:n], want)
	}
}

func TestSessionEventMatchesJava(t *testing.T) {
	want := unhex(t, javaSessionEvent)

	var hdr MessageHeader
	hdr.Decode(want, 0)
	if hdr.BlockLength != sessionEventBlockLength || sessionEventBlockLength != 36 {
		t.Errorf("block length: Java %d, ours %d (want 36)", hdr.BlockLength, sessionEventBlockLength)
	}

	var got SessionEvent
	got.DecodeWithBlockLength(want, HeaderSize, int(hdr.BlockLength))
	exp := SessionEvent{
		ClusterSessionId: goldenSession, CorrelationId: goldenTerm, LeadershipTermId: 5,
		LeaderMemberId: 1, Code: EventCodeOK, Version: ProtocolSemanticVersion, Detail: "d",
	}
	if got != exp {
		t.Errorf("decode: %+v, want %+v", got, exp)
	}

	buf := make([]byte, 128)
	n := exp.Encode(buf, 0)
	if !bytes.Equal(buf[:n], want) {
		t.Errorf("encode:\n got %x\nwant %x", buf[:n], want)
	}
}

// A cluster older than schema v6 sends a 32 byte SessionEvent block. It must
// still decode, with Version left at zero.
func TestSessionEventDecodesPreV6Block(t *testing.T) {
	full := unhex(t, javaSessionEvent)
	// Rebuild the message with the version field cut out: block 32, then detail.
	old := append([]byte(nil), full[:HeaderSize+32]...)
	old = append(old, full[HeaderSize+36:]...)
	(&MessageHeader{BlockLength: 32, TemplateId: TemplateIdSessionEvent, SchemaId: SchemaId, Version: 5}).Encode(old, 0)

	var got SessionEvent
	got.Version = 99
	got.DecodeWithBlockLength(old, HeaderSize, 32)
	if got.Version != 0 || got.Detail != "d" || got.Code != EventCodeOK || got.LeadershipTermId != 5 {
		t.Errorf("pre-v6 decode: %+v", got)
	}
}

// goldenListener records what the egress path hands the application.
type goldenListener struct {
	NoopListener
	leaders    []NewLeaderEvent
	challenges []Challenge
	events     []SessionEvent
	answer     []byte // what OnChallenge replies with
}

func (g *goldenListener) OnNewLeader(_ Cluster, e *NewLeaderEvent) { g.leaders = append(g.leaders, *e) }
func (g *goldenListener) OnChallenge(_ Cluster, c *Challenge) []byte {
	g.challenges = append(g.challenges, *c)
	return g.answer
}
func (g *goldenListener) OnSessionEvent(_ Cluster, e *SessionEvent) { g.events = append(g.events, *e) }

// After a failover the client must adopt the new leadership term, not the
// session id. Every later offer and keepalive carries that term.
func TestEgressNewLeaderEventFromJavaSetsTerm(t *testing.T) {
	c, pub, _ := newEgressTestCluster(StateConnected)
	c.clusterSessionId = goldenSession // the event is for this session
	var uris []string
	c.addIngress = func(uri string) (*Publication, error) {
		uris = append(uris, uri)
		p, _, _ := newFragPair(fragTestTermLen)
		return p, nil
	}
	g := &goldenListener{}
	c.cfg.Listener = g

	if r, err := pub.Offer(unhex(t, javaNewLeaderEvent)); err != nil || r <= 0 {
		t.Fatalf("offer: %d, %v", r, err)
	}
	for i := 0; i < 5 && len(g.leaders) == 0; i++ {
		c.pollConnected()
	}
	if len(g.leaders) != 1 {
		t.Fatalf("listener got %d leader events", len(g.leaders))
	}
	if c.leadershipTermId != goldenTerm {
		t.Errorf("client term = %#x, want %#x (session id is %#x)", c.leadershipTermId, goldenTerm, goldenSession)
	}
	if c.leaderMemberId != 2 {
		t.Errorf("leader member = %d, want 2", c.leaderMemberId)
	}
	// The endpoint list in the event ("0=h0:1,1=h1:2") names members the client
	// had no publication to.
	if len(uris) != 2 || uris[0] != "aeron:udp?endpoint=h0:1" || uris[1] != "aeron:udp?endpoint=h1:2" {
		t.Errorf("ingress publications created for %v", uris)
	}
	if g.leaders[0].ClusterSessionId != goldenSession || g.leaders[0].LeadershipTermId != goldenTerm {
		t.Errorf("event: %+v", g.leaders[0])
	}
}

// A real 16 byte Challenge must reach the application with its ids the right
// way round, rather than being dropped as malformed.
func TestEgressChallengeFromJavaReachesListener(t *testing.T) {
	c, pub, _ := newEgressTestCluster(StateAwaitConnectReply)
	c.correlationId = goldenTerm // the challenge answers our connect request
	c.sendBuf = make([]byte, 4096)
	c.connectStartMs = time.Now().UnixMilli()
	c.cfg.ConnectTimeoutMs = int64(time.Hour / time.Millisecond)
	g := &goldenListener{}
	c.cfg.Listener = g

	if r, err := pub.Offer(unhex(t, javaChallenge)); err != nil || r <= 0 {
		t.Fatalf("offer: %d, %v", r, err)
	}
	for i := 0; i < 5 && len(g.challenges) == 0; i++ {
		c.awaitConnectReply()
	}
	if len(g.challenges) != 1 {
		t.Fatalf("listener got %d challenges (egress malformed=%v)", len(g.challenges), c.egressMalformed)
	}
	ch := g.challenges[0]
	if ch.CorrelationId != goldenTerm || ch.ClusterSessionId != goldenSession || !bytes.Equal(ch.ChallengeData, []byte{9, 8, 7}) {
		t.Errorf("challenge: %+v", ch)
	}
}
