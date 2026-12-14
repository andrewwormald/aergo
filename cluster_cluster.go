package aergo

import (
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Cluster is the interface for sending and receiving messages on an Aeron cluster.
//
// An AeronCluster is driven from one goroutine at a time: Poll, Offer and the
// other methods share state and an encoding buffer without locking, and its
// ingress publications are exclusive (single writer). Call them all from the
// same goroutine, or serialise the calls yourself.
type Cluster interface {
	Connect()
	Poll() int
	Offer(buf []byte) (int64, error)
	State() ClusterState
	GracefulClose()
	Close() error
	ClusterSessionId() int64
	LeadershipTermId() int64
	LeaderMemberId() int32
}

// ClusterState represents the cluster client connection state.
type ClusterState int

const (
	StateDisconnected ClusterState = iota
	StateCreateEgressSubscription
	StateAwaitSubscriptionConnected
	StateCreateIngressPublications
	StateAwaitPublicationConnected
	StateSendConnectRequest
	StateAwaitConnectReply
	StateConnected
	StateClosing
	StateClosed
)

const (
	DefaultIngressStreamId     = 101
	DefaultEgressStreamId      = 102
	DefaultEgressChannel       = "aeron:udp?endpoint=localhost:19876"
	DefaultKeepAliveIntervalMs = 1000
	DefaultConnectTimeoutMs    = 5000
	DefaultReconnectBackoffMs  = 1000
	DefaultMaxReconnectBackMs  = 30000
)

// maxRedirectAttempts bounds how many times a single connect handshake will
// follow a REDIRECT before giving up, guarding against a pathological loop
// if members disagree about who the leader is.
const maxRedirectAttempts = 5

type ClusterMember struct {
	MemberId int32
	Endpoint string
}

type ClusterConfig struct {
	IngressChannel        string
	IngressStreamId       int32
	EgressChannel         string
	EgressStreamId        int32
	Members               []ClusterMember
	Listener              EgressListener
	AeronDir              string
	KeepAliveIntervalMs   int64
	ConnectTimeoutMs      int64
	ReconnectBackoffMs    int64
	MaxReconnectBackoffMs int64
	MaxReconnectAttempts  int
	AutoReconnect         bool
	SendBufSize           int
	LockOSThread          bool

	// Credentials are sent in the connect request. A cluster that
	// authenticates from them lets the client straight in; one that wants a
	// challenge answered still calls Listener.OnChallenge.
	Credentials []byte
}

func DefaultClusterConfig() ClusterConfig {
	return ClusterConfig{
		IngressStreamId:       DefaultIngressStreamId,
		EgressChannel:         DefaultEgressChannel,
		EgressStreamId:        DefaultEgressStreamId,
		Listener:              &NoopListener{},
		KeepAliveIntervalMs:   DefaultKeepAliveIntervalMs,
		ConnectTimeoutMs:      DefaultConnectTimeoutMs,
		ReconnectBackoffMs:    DefaultReconnectBackoffMs,
		MaxReconnectBackoffMs: DefaultMaxReconnectBackMs,
		AutoReconnect:         true,
		SendBufSize:           4096,
		LockOSThread:          true,
	}
}

var _ Cluster = (*AeronCluster)(nil)

type AeronCluster struct {
	cfg ClusterConfig

	aeronClient *Aeron
	egressSub   *Subscription

	// egressFragments reassembles fragmented egress messages for dispatchEgress.
	// It holds partial messages, so it is replaced with each egress subscription.
	egressFragments FragmentHandler
	egressAssembler *FragmentAssembler

	// egressEnded collects the sessions whose egress image went away. The
	// notification comes from the goroutine running DoWork; the assembler belongs
	// to the one polling, so they are handed over here and freed on the next poll.
	egressEndedMu sync.Mutex
	egressEnded   []int32
	egressEndedN  atomic.Int32
	egressWork    int // messages handled by the current poll
	ingressPubs   []*Publication
	// ingressMembers[i] is the member ingressPubs[i] reaches. The slice is
	// built from the members whose publication could be created, so a member
	// is found by its id here, never by its index in cfg.Members.
	ingressMembers []int32

	// egressMalformed is set once a malformed egress message is reported, and
	// cleared by the next good one, so a flood is reported once.
	egressMalformed bool

	leaderMemberId    int32
	leaderKnown       bool // leaderMemberId was named by the cluster, not just the zero value
	leadershipTermId  int64
	clusterSessionId  int64
	correlationId     int64
	state             ClusterState
	lastKeepAliveMs   int64
	sendBuf           []byte
	connectStartMs    int64
	reconnectAttempts int
	reconnectBackoff  int64
	lastReconnectMs   int64
	osThreadLocked    bool
	redirectAttempts  int

	// egressChannel is the channel sent to the cluster to reply on: the
	// configured one with a wildcard endpoint port (host:0) resolved to the
	// port the driver bound.
	egressChannel string

	// addIngress creates an ingress publication. Nil means the Aeron client's;
	// tests replace it.
	addIngress func(uri string) (*Publication, error)

	// challengeResponse is an encoded ChallengeResponse waiting to be offered
	// (the first offer can be back pressured). It is cleared once sent.
	challengeResponse []byte
}

func NewCluster(cfg ClusterConfig) (*AeronCluster, error) {
	// Errors the client finds with no caller to return to (a log that cannot be
	// mapped, a corrupt frame, the driver or client timing out) go to the
	// listener, as the rest of the poll-driven state machine's do. The handler
	// captures cluster before it is assigned. That is safe because it is called
	// only from the conductor's DoWork (its terminate and driver-error paths)
	// and from Subscription.Poll, and the cluster runs both only inside Poll,
	// on the polling goroutine. Connect runs neither, so cluster is set by the
	// first call; the nil check is a guard, not a path in use.
	if cfg.Listener == nil {
		cfg.Listener = &NoopListener{}
	}
	var cluster *AeronCluster
	ac, err := Connect(WithDir(cfg.AeronDir), WithErrorHandler(func(err error) {
		if cluster != nil {
			cluster.cfg.Listener.OnError(cluster, err)
		}
	}))
	if err != nil {
		return nil, fmt.Errorf("create aeron client: %w", err)
	}

	bufSize := cfg.SendBufSize
	if bufSize <= 0 {
		bufSize = 4096
	}

	cluster = &AeronCluster{
		cfg:              cfg,
		aeronClient:      ac,
		state:            StateDisconnected,
		sendBuf:          make([]byte, bufSize),
		reconnectBackoff: cfg.ReconnectBackoffMs,
	}
	return cluster, nil
}

func (c *AeronCluster) Connect() {
	c.state = StateCreateEgressSubscription
	c.connectStartMs = time.Now().UnixMilli()
	c.redirectAttempts = 0
	c.leaderKnown = false
	c.challengeResponse = nil
}

func (c *AeronCluster) Poll() int {
	if c.cfg.LockOSThread && !c.osThreadLocked {
		runtime.LockOSThread()
		c.osThreadLocked = true
	}

	// Process driver responses
	c.aeronClient.DoWork()

	switch c.state {
	case StateDisconnected:
		return c.tryReconnect()
	case StateCreateEgressSubscription:
		return c.createEgressSubscription()
	case StateAwaitSubscriptionConnected:
		return c.awaitSubscriptionConnected()
	case StateCreateIngressPublications:
		return c.createIngressPublications()
	case StateAwaitPublicationConnected:
		return c.awaitPublicationConnected()
	case StateSendConnectRequest:
		return c.sendConnectRequest()
	case StateAwaitConnectReply:
		return c.awaitConnectReply()
	case StateConnected:
		return c.pollConnected()
	case StateClosing:
		return c.pollClosing()
	}
	return 0
}

// Offer sends buf to the cluster as one ingress message.
//
// The session header is gathered in front of buf inside the publication, so
// there is no copy into an intermediate buffer and no size limit of the
// client's own: as in Java's AeronCluster.offer, a message longer than one
// frame is fragmented, and one that the ingress publication cannot carry
// (see Publication.MaxMessageLength; the 32-byte session header counts
// towards it) is rejected with a *MessageTooLongError matching
// ErrMessageTooLong. Otherwise the result is the new stream position, or a
// negative NotConnected, BackPressured, AdminAction, Closed or
// MaxPositionExceeded with a nil error.
func (c *AeronCluster) Offer(buf []byte) (int64, error) {
	if c.state != StateConnected {
		return NotConnected, nil
	}

	smh := SessionMessageHeader{
		LeadershipTermId: c.leadershipTermId,
		ClusterSessionId: c.clusterSessionId,
	}
	n := smh.Encode(c.sendBuf, 0)

	pub := c.leaderPublication()
	if pub == nil {
		return NotConnected, nil
	}
	return pub.OfferParts(c.sendBuf[:n], buf)
}

func (c *AeronCluster) GracefulClose() {
	if c.state == StateConnected {
		c.sendCloseRequest()
		c.state = StateClosing
	} else {
		c.state = StateClosed
	}
}

func (c *AeronCluster) State() ClusterState     { return c.state }
func (c *AeronCluster) LeaderMemberId() int32   { return c.leaderMemberId }
func (c *AeronCluster) ClusterSessionId() int64 { return c.clusterSessionId }
func (c *AeronCluster) LeadershipTermId() int64 { return c.leadershipTermId }

// Close ends the client. A client still in a session sends a close request
// first, so the cluster ends the session now instead of when it times out, as
// Java's AeronCluster.close does. GracefulClose and polling until the state is
// StateClosed is the way to also see the cluster's reply.
func (c *AeronCluster) Close() error {
	if c.state == StateConnected {
		c.sendCloseRequest()
	}
	c.state = StateClosed
	if c.egressSub != nil {
		c.egressSub.Close()
	}
	for _, pub := range c.ingressPubs {
		pub.Close()
	}
	if c.osThreadLocked {
		runtime.UnlockOSThread()
		c.osThreadLocked = false
	}
	if c.aeronClient != nil {
		return c.aeronClient.Close()
	}
	return nil
}

// --- State machine ---

func (c *AeronCluster) createEgressSubscription() int {
	sub, err := c.aeronClient.AddSubscription(c.cfg.EgressChannel, c.cfg.EgressStreamId)
	if err != nil {
		c.cfg.Listener.OnError(c, fmt.Errorf("create egress subscription: %w", err))
		return 0
	}
	c.useEgressSubscription(sub)
	c.state = StateAwaitSubscriptionConnected
	return 1
}

// useEgressSubscription reads egress from sub, with fresh reassembly state.
func (c *AeronCluster) useEgressSubscription(sub *Subscription) {
	c.egressSub = sub
	c.egressAssembler = NewFragmentAssembler(c.dispatchEgress)
	c.egressFragments = c.egressAssembler.OnFragment
	c.egressEndedMu.Lock()
	c.egressEnded = nil // sessions of the old subscription
	c.egressEndedN.Store(0)
	c.egressEndedMu.Unlock()
	sub.SetUnavailableImageHandler(c.onEgressImageUnavailable)
}

// awaitSubscriptionConnected waits for the egress endpoint to open, so that a
// wildcard port (endpoint=host:0) has been bound and can be told to the
// cluster: it replies to the channel in the connect request, and port 0 is
// nowhere. As in Java's AsyncConnect, a channel with no wildcard port waits for
// the same thing, which is quick.
func (c *AeronCluster) awaitSubscriptionConnected() int {
	if c.egressSub == nil {
		c.handleDisconnect("no egress subscription")
		return 0
	}
	if resolved, ok := c.egressSub.TryResolveChannelEndpointPort(); ok {
		c.egressChannel = resolved
		c.state = StateCreateIngressPublications
		return 1
	}
	if c.isConnectTimedOut() {
		c.handleDisconnect("egress subscription connect timeout")
	}
	return 0
}

func (c *AeronCluster) createIngressPublications() int {
	c.ingressPubs = make([]*Publication, 0, len(c.cfg.Members)+1)
	c.ingressMembers = c.ingressMembers[:0]
	add := func(memberID int32, uri string) {
		// Exclusive, as in Java's AeronCluster: the client is driven from one
		// goroutine, so each ingress publication has a single writer.
		pub, err := c.newIngressPublication(uri)
		if err != nil {
			c.cfg.Listener.OnError(c, fmt.Errorf("create ingress publication to member %d: %w", memberID, err))
			return
		}
		c.ingressPubs = append(c.ingressPubs, pub)
		c.ingressMembers = append(c.ingressMembers, memberID)
	}
	switch {
	case len(c.cfg.Members) > 0:
		for _, member := range c.cfg.Members {
			// As in Java, IngressChannel is a template and each member's
			// endpoint is put into it.
			add(member.MemberId, ingressChannelFor(c.cfg.IngressChannel, member.Endpoint))
		}
	case c.cfg.IngressChannel != "":
		// No member list: one ingress channel, used as it is.
		add(-1, c.cfg.IngressChannel)
	}
	if len(c.ingressPubs) == 0 {
		c.handleDisconnect("no ingress publications")
		return 0
	}
	c.state = StateAwaitPublicationConnected
	return 1
}

func (c *AeronCluster) newIngressPublication(uri string) (*Publication, error) {
	if c.addIngress != nil {
		return c.addIngress(uri)
	}
	return c.aeronClient.AddExclusivePublication(uri, c.cfg.IngressStreamId)
}

// applyIngressEndpoints adds a publication for each member in an endpoint list
// ("0=host:port,1=host:port") the cluster sent in a redirect or new leader
// event, that this client has none for. As in Java, that is how a client learns
// a leader it was not configured with.
func (c *AeronCluster) applyIngressEndpoints(endpoints string) {
	for _, m := range parseIngressEndpoints(endpoints) {
		known := false
		for _, id := range c.ingressMembers {
			if id == m.MemberId {
				known = true
				break
			}
		}
		if known {
			continue
		}
		pub, err := c.newIngressPublication(ingressChannelFor(c.cfg.IngressChannel, m.Endpoint))
		if err != nil {
			c.cfg.Listener.OnError(c, fmt.Errorf("create ingress publication to member %d: %w", m.MemberId, err))
			continue
		}
		c.ingressPubs = append(c.ingressPubs, pub)
		c.ingressMembers = append(c.ingressMembers, m.MemberId)
	}
}

// parseIngressEndpoints reads "0=host:port,1=host:port". Entries that are not
// id=endpoint are skipped.
func parseIngressEndpoints(s string) []ClusterMember {
	var out []ClusterMember
	for _, kv := range strings.Split(s, ",") {
		idStr, endpoint, ok := strings.Cut(strings.TrimSpace(kv), "=")
		if !ok || endpoint == "" {
			continue
		}
		id, err := strconv.ParseInt(idStr, 10, 32)
		if err != nil {
			continue
		}
		out = append(out, ClusterMember{MemberId: int32(id), Endpoint: endpoint})
	}
	return out
}

// ingressChannelFor returns the ingress channel for a member: template with
// its endpoint set, or a plain UDP channel to the endpoint when there is no
// template.
func ingressChannelFor(template, endpoint string) string {
	if template == "" {
		return "aeron:udp?endpoint=" + endpoint
	}
	base, params, hasParams := strings.Cut(template, "?")
	kept := make([]string, 0, 4)
	if hasParams {
		for _, kv := range strings.Split(params, "|") {
			if kv != "" && !strings.HasPrefix(kv, "endpoint=") {
				kept = append(kept, kv)
			}
		}
	}
	kept = append(kept, "endpoint="+endpoint)
	return base + "?" + strings.Join(kept, "|")
}

func (c *AeronCluster) awaitPublicationConnected() int {
	for _, pub := range c.ingressPubs {
		if pub.IsConnected() {
			c.state = StateSendConnectRequest
			return 1
		}
	}
	if c.isConnectTimedOut() {
		c.handleDisconnect("publication connect timeout")
	}
	return 0
}

func (c *AeronCluster) sendConnectRequest() int {
	c.correlationId = time.Now().UnixNano()

	req := SessionConnectRequest{
		CorrelationId:      c.correlationId,
		ResponseStreamId:   c.cfg.EgressStreamId,
		Version:            ProtocolSemanticVersion,
		ResponseChannel:    c.egressChannelOrConfigured(),
		EncodedCredentials: c.cfg.Credentials,
	}
	n := req.Encode(c.sendBuf, 0)

	// leaderPublication prefers c.leaderMemberId when known (set by a prior
	// REDIRECT), falling back to the first connected member otherwise. The
	// leader isn't known on the very first attempt, so any member is asked
	// first, and later attempts target whoever REDIRECT actually named.
	if pub := c.leaderPublication(); pub != nil && pub.IsConnected() {
		result, err := pub.Offer(c.sendBuf[:n])
		if err != nil {
			c.cfg.Listener.OnError(c, fmt.Errorf("send connect request: %w", err))
			return 0
		}
		if result > 0 {
			c.state = StateAwaitConnectReply
			return 1
		}
	}
	// The member is not connected, or the offer was back pressured: try again
	// next poll, but not for ever.
	if c.isConnectTimedOut() {
		c.handleDisconnect("connect request timeout")
	}
	return 0
}

// egressChannelOrConfigured is the resolved egress channel, or the configured
// one when none was resolved (a test that skips the subscription step).
func (c *AeronCluster) egressChannelOrConfigured() string {
	if c.egressChannel != "" {
		return c.egressChannel
	}
	return c.cfg.EgressChannel
}

func (c *AeronCluster) awaitConnectReply() int {
	c.pollEgress()
	workCount := c.egressWork
	workCount += c.sendPendingChallengeResponse()

	if c.state == StateAwaitConnectReply && c.isConnectTimedOut() {
		c.handleDisconnect("connect reply timeout")
	}
	return workCount
}

func (c *AeronCluster) pollConnected() int {
	c.pollEgress()
	workCount := c.egressWork

	nowMs := time.Now().UnixMilli()
	if nowMs-c.lastKeepAliveMs >= c.cfg.KeepAliveIntervalMs {
		c.sendKeepAlive()
		c.lastKeepAliveMs = nowMs
		workCount++
	}
	return workCount
}

func (c *AeronCluster) pollClosing() int {
	c.pollEgress()
	workCount := c.egressWork
	c.state = StateClosed
	return workCount
}

func (c *AeronCluster) sendCloseRequest() {
	req := SessionCloseRequest{
		ClusterSessionId: c.clusterSessionId,
		LeadershipTermId: c.leadershipTermId,
	}
	n := req.Encode(c.sendBuf, 0)
	if pub := c.leaderPublication(); pub != nil {
		_, _ = pub.Offer(c.sendBuf[:n]) // best effort: the session times out on its own
	}
}

// pollEgress reads the egress subscription. A message longer than one frame
// arrives as fragments, so everything goes through a FragmentAssembler (Java's
// AeronCluster does the same) and the handlers only ever see whole messages.
// Each message is read for the state the client is in when it arrives, so
// messages in the same batch after a session event that moves the state are
// read for the new state: a message after the connect reply is delivered, and
// nothing after the session closes is.
func (c *AeronCluster) pollEgress() {
	if c.egressEndedN.Load() != 0 {
		c.freeEndedEgressSessions()
	}
	c.egressWork = 0
	c.egressSub.Poll(c.egressFragments, 10)
}

// onEgressImageUnavailable runs on the DoWork goroutine when an egress image
// goes away (the leader changed, or its node stopped).
func (c *AeronCluster) onEgressImageUnavailable(sessionID int32) {
	c.egressEndedMu.Lock()
	c.egressEnded = append(c.egressEnded, sessionID)
	c.egressEndedN.Store(int32(len(c.egressEnded)))
	c.egressEndedMu.Unlock()
}

// freeEndedEgressSessions drops the reassembly state of sessions that have
// ended: a grown buffer, and possibly a half-built message that will never
// finish.
func (c *AeronCluster) freeEndedEgressSessions() {
	c.egressEndedMu.Lock()
	ended := c.egressEnded
	c.egressEnded = nil
	c.egressEndedN.Store(0)
	c.egressEndedMu.Unlock()
	for _, id := range ended {
		c.egressAssembler.FreeSessionBuffer(id)
	}
}

// dispatchEgress receives each reassembled egress message.
func (c *AeronCluster) dispatchEgress(buffer []byte, _ *Header) {
	if len(buffer) < HeaderSize {
		return
	}
	switch c.state {
	case StateAwaitConnectReply:
		c.onConnectReplyMessage(buffer)
	case StateConnected:
		c.onConnectedMessage(buffer)
	case StateClosing:
		c.onClosingMessage(buffer)
	}
}

// onConnectReplyMessage handles one complete egress message while in StateAwaitConnectReply.
func (c *AeronCluster) onConnectReplyMessage(buffer []byte) {
	if len(buffer) < HeaderSize {
		return
	}
	var hdr MessageHeader
	hdr.Decode(buffer, 0)

	if hdr.TemplateId == TemplateIdChallenge && c.egressFits(buffer, &hdr, challengeBlockLength, 1) {
		var ch Challenge
		ch.DecodeWithBlockLength(buffer, HeaderSize, int(hdr.BlockLength))
		if ch.CorrelationId == c.correlationId {
			c.answerChallenge(&ch)
		}
		c.egressWork++
		return
	}

	if hdr.TemplateId == TemplateIdSessionEvent && c.egressFits(buffer, &hdr, sessionEventMinBlockLength, 1) {
		var evt SessionEvent
		evt.DecodeWithBlockLength(buffer, HeaderSize, int(hdr.BlockLength))
		if evt.CorrelationId == c.correlationId {
			if evt.Code == EventCodeOK {
				c.clusterSessionId = evt.ClusterSessionId
				c.leaderMemberId = evt.LeaderMemberId
				c.leaderKnown = true
				c.leadershipTermId = evt.LeadershipTermId
				c.lastKeepAliveMs = time.Now().UnixMilli()
				c.state = StateConnected
				c.reconnectAttempts = 0
				c.reconnectBackoff = c.cfg.ReconnectBackoffMs
				c.redirectAttempts = 0
				c.cfg.Listener.OnSessionEvent(c, &evt)
			} else if evt.Code == EventCodeRedirect && c.redirectAttempts < maxRedirectAttempts {
				// The member we asked isn't the leader; it names the
				// actual leader in LeaderMemberId. Retry against that
				// member instead of treating this as a rejection —
				// leaderPublication() (used by sendConnectRequest) picks
				// it up via c.leaderMemberId on the next attempt.
				c.redirectAttempts++
				c.leaderMemberId = evt.LeaderMemberId
				c.leaderKnown = true
				c.applyIngressEndpoints(evt.Detail)
				c.cfg.Listener.OnSessionEvent(c, &evt)
				c.state = StateSendConnectRequest
			} else {
				// An authentication failure, an error or a redirect loop is the
				// cluster's answer, and asking again gets the same one: end the
				// attempt instead of reconnecting for ever. Java throws here.
				c.cfg.Listener.OnSessionEvent(c, &evt)
				c.fail(rejectionError(&evt))
			}
		}
	}
	c.egressWork++
}

// onConnectedMessage handles one complete egress message while in StateConnected.
func (c *AeronCluster) onConnectedMessage(buffer []byte) {
	if len(buffer) < HeaderSize {
		return
	}
	var hdr MessageHeader
	hdr.Decode(buffer, 0)
	bodyOffset := HeaderSize

	switch hdr.TemplateId {
	case TemplateIdSessionMessageHeader:
		if !c.egressFits(buffer, &hdr, sessionMessageHeaderBlockLength, 0) {
			break
		}
		var smh SessionMessageHeader
		consumed := smh.DecodeWithBlockLength(buffer, bodyOffset, int(hdr.BlockLength))
		if smh.ClusterSessionId != c.clusterSessionId {
			break // egress of another session sharing this channel
		}
		payloadOffset := bodyOffset + consumed
		payloadLen := len(buffer) - payloadOffset
		c.cfg.Listener.OnMessage(c, smh.Timestamp, buffer, payloadOffset, payloadLen)

	case TemplateIdSessionEvent:
		if !c.egressFits(buffer, &hdr, sessionEventMinBlockLength, 1) {
			break
		}
		var evt SessionEvent
		evt.DecodeWithBlockLength(buffer, bodyOffset, int(hdr.BlockLength))
		if evt.ClusterSessionId != c.clusterSessionId {
			break // another session's event: not ours to act on
		}
		c.cfg.Listener.OnSessionEvent(c, &evt)
		if evt.Code == EventCodeClosed {
			c.handleDisconnect("session closed by cluster")
		}

	case TemplateIdNewLeaderEvent:
		if !c.egressFits(buffer, &hdr, newLeaderEventBlockLength, 1) {
			break
		}
		var evt NewLeaderEvent
		evt.DecodeWithBlockLength(buffer, bodyOffset, int(hdr.BlockLength))
		if evt.ClusterSessionId != c.clusterSessionId {
			break
		}
		c.leaderMemberId = evt.LeaderMemberId
		c.leaderKnown = true
		c.leadershipTermId = evt.LeadershipTermId
		c.applyIngressEndpoints(evt.IngressEndpoints)
		c.cfg.Listener.OnNewLeader(c, &evt)

	default:
		// Anything else (a late Challenge, templates this client does not
		// know) is not for the application, as in Java's AeronCluster.
	}
	c.egressWork++
}

// onClosingMessage handles one complete egress message while in StateClosing.
func (c *AeronCluster) onClosingMessage(buffer []byte) {
	if len(buffer) < HeaderSize {
		return
	}
	var hdr MessageHeader
	hdr.Decode(buffer, 0)
	if hdr.TemplateId == TemplateIdSessionEvent && c.egressFits(buffer, &hdr, sessionEventMinBlockLength, 1) {
		var evt SessionEvent
		evt.DecodeWithBlockLength(buffer, HeaderSize, int(hdr.BlockLength))
		if evt.Code == EventCodeClosed {
			c.cfg.Listener.OnSessionEvent(c, &evt)
		}
	}
	c.egressWork++
}

// egressFits reports whether an egress message holds what its decoder reads:
// the block its header names, at least minBlockLength (the fixed fields the
// decoder reads from it), and varFields length-prefixed fields after it. The
// message comes off the network, so a malformed one is dropped rather than
// decoded past its end. It is reported only if the message before it was
// good, so a run of them is reported once.
func (c *AeronCluster) egressFits(buffer []byte, hdr *MessageHeader, minBlockLength, varFields int) bool {
	end := HeaderSize + int(hdr.BlockLength)
	fits := int(hdr.BlockLength) >= minBlockLength && end <= len(buffer)
	for i := 0; fits && i < varFields; i++ {
		fits = end+4 <= len(buffer)
		if fits {
			end += 4 + int(getUint32(buffer, end))
			fits = end <= len(buffer)
		}
	}
	if !fits && !c.egressMalformed {
		c.cfg.Listener.OnError(c, fmt.Errorf("%w: egress template %d with block length %d in %d bytes",
			ErrCorruptFrame, hdr.TemplateId, hdr.BlockLength, len(buffer)))
	}
	c.egressMalformed = !fits
	return fits
}

// answerChallenge replies to the cluster's challenge during connect. As in
// Java's AsyncConnect, the reply carries a new correlation id and the cluster's
// next SessionEvent answers that id, so c.correlationId moves to it. The
// listener's nil answer means empty credentials, which is what Java's default
// credentials supplier gives.
func (c *AeronCluster) answerChallenge(ch *Challenge) {
	creds := c.cfg.Listener.OnChallenge(c, ch)
	next := time.Now().UnixNano()
	if next <= c.correlationId {
		next = c.correlationId + 1
	}
	c.correlationId = next
	resp := ChallengeResponse{
		CorrelationId:    c.correlationId,
		ClusterSessionId: ch.ClusterSessionId,
		ChallengeData:    creds,
	}
	n := resp.Encode(c.sendBuf, 0)
	c.challengeResponse = append(c.challengeResponse[:0], c.sendBuf[:n]...)
	c.sendPendingChallengeResponse()
}

// sendPendingChallengeResponse offers the waiting challenge response. It stays
// pending while the offer is back pressured, until the connect times out.
func (c *AeronCluster) sendPendingChallengeResponse() int {
	if len(c.challengeResponse) == 0 {
		return 0
	}
	pub := c.leaderPublication()
	if pub == nil {
		return 0
	}
	result, err := pub.Offer(c.challengeResponse)
	if err != nil {
		c.cfg.Listener.OnError(c, fmt.Errorf("send challenge response: %w", err))
		c.challengeResponse = nil
		return 0
	}
	if result > 0 {
		c.challengeResponse = nil
		return 1
	}
	return 0
}

func (c *AeronCluster) sendKeepAlive() {
	ka := SessionKeepAlive{
		LeadershipTermId: c.leadershipTermId,
		ClusterSessionId: c.clusterSessionId,
	}
	n := ka.Encode(c.sendBuf, 0)
	if pub := c.leaderPublication(); pub != nil {
		_, _ = pub.Offer(c.sendBuf[:n]) // best effort: the next interval retries
	}
}

// rejectionError is the error for a connect reply that is not OK or a
// redirect: ErrAuthenticationRejected for a rejected login, ErrConnectRejected
// for anything else (an ERROR event, or too many redirects).
func rejectionError(evt *SessionEvent) error {
	if evt.Code == EventCodeAuthenticationRejected {
		return fmt.Errorf("%w: %s", ErrAuthenticationRejected, evt.Detail)
	}
	return fmt.Errorf("%w: code %d: %s", ErrConnectRejected, evt.Code, evt.Detail)
}

// fail ends the client for a reason that retrying will not change: it reports
// err, lets go of the egress and ingress, and closes, without reconnecting.
func (c *AeronCluster) fail(err error) {
	c.cfg.Listener.OnError(c, err)
	if c.egressSub != nil {
		c.egressSub.Close()
		c.egressSub = nil
	}
	for _, pub := range c.ingressPubs {
		pub.Close()
	}
	c.ingressPubs = nil
	c.ingressMembers = c.ingressMembers[:0]
	c.leaderKnown = false
	c.challengeResponse = nil
	c.state = StateClosed
}

func (c *AeronCluster) handleDisconnect(reason string) {
	c.cfg.Listener.OnError(c, fmt.Errorf("disconnected: %s", reason))
	if c.egressSub != nil {
		c.egressSub.Close()
		c.egressSub = nil
	}
	for _, pub := range c.ingressPubs {
		pub.Close()
	}
	c.ingressPubs = nil
	c.ingressMembers = c.ingressMembers[:0]
	c.leaderKnown = false
	c.challengeResponse = nil

	if c.cfg.AutoReconnect {
		if c.cfg.MaxReconnectAttempts > 0 && c.reconnectAttempts >= c.cfg.MaxReconnectAttempts {
			c.cfg.Listener.OnError(c, fmt.Errorf("max reconnect attempts (%d) reached, giving up", c.cfg.MaxReconnectAttempts))
			c.state = StateClosed
			return
		}
		c.state = StateDisconnected
		c.lastReconnectMs = time.Now().UnixMilli()
	} else {
		c.state = StateClosed
	}
}

func (c *AeronCluster) tryReconnect() int {
	if !c.cfg.AutoReconnect {
		return 0
	}
	nowMs := time.Now().UnixMilli()
	if nowMs-c.lastReconnectMs < c.reconnectBackoff {
		return 0
	}
	c.reconnectAttempts++
	c.reconnectBackoff = c.reconnectBackoff * 2
	if c.reconnectBackoff > c.cfg.MaxReconnectBackoffMs {
		c.reconnectBackoff = c.cfg.MaxReconnectBackoffMs
	}
	c.connectStartMs = time.Now().UnixMilli()
	c.state = StateCreateEgressSubscription
	return 1
}

func (c *AeronCluster) isConnectTimedOut() bool {
	return time.Now().UnixMilli()-c.connectStartMs > c.cfg.ConnectTimeoutMs
}

// leaderPublication is the ingress publication for the leader once the cluster
// has named it (connect reply, redirect or new leader event), found by member
// id. Before that it is the first connected one, as in Java: any member will
// answer a connect request, with a redirect if it is not the leader.
func (c *AeronCluster) leaderPublication() *Publication {
	if c.leaderKnown {
		for i, id := range c.ingressMembers {
			if id == c.leaderMemberId {
				return c.ingressPubs[i]
			}
		}
		// Named a member this client has no publication to (the endpoint list
		// in the redirect is not read yet): fall back to any connected one.
	}
	for _, pub := range c.ingressPubs {
		if pub.IsConnected() {
			return pub
		}
	}
	return nil
}
