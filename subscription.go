package aergo

import (
	"fmt"
	"strings"
	"sync/atomic"
)

// Header contains parsed information from a received message frame.
type Header struct {
	FrameLength   int32
	Flags         uint8
	SessionID     int32
	StreamID      int32
	TermID        int32
	TermOffset    int32
	ReservedValue int64
	Position      int64
}

// FragmentHandler is called for each received message fragment.
//
// As in the Java client, buffer is a view into the log buffer, not a copy: it
// is valid only until the handler returns, and the handler must not modify or
// retain it. Copy what you need to keep. header is likewise only valid for the
// call.
type FragmentHandler func(buffer []byte, header *Header)

// Subscription receives messages from one or more publications via images.
//
// Poll is not safe to call concurrently for the same Subscription. This
// matches Aeron itself, where a subscription is drained by the one
// thread that owns it, and it is what lets Poll reuse scratch state
// between calls instead of allocating on every pass. Close may be
// called from any goroutine.
type Subscription struct {
	conductor      *Conductor
	state          *subscriptionState
	channel        string
	streamID       int32
	registrationID int64
	closed         atomic.Bool

	// Scratch reused across fragments, owned by the polling goroutine.
	// Both are handed to the handler, which is why the contract above
	// says they are only valid for the duration of the call.
	headerScratch Header

	// roundRobin is the image Poll starts at next. Like headerScratch it is
	// owned by the polling goroutine (a Subscription is polled by one).
	roundRobin int
}

func newSubscription(conductor *Conductor, corrID int64, state *subscriptionState) *Subscription {
	return &Subscription{
		conductor:      conductor,
		state:          state,
		channel:        state.channel,
		streamID:       state.streamID,
		registrationID: corrID,
	}
}

// Poll reads available messages from the subscription's images.
// Returns the number of fragments received.
func (s *Subscription) Poll(handler FragmentHandler, fragmentLimit int) int {
	if s.closed.Load() {
		return 0
	}

	// Lock-free: the conductor publishes a fresh immutable slice whenever an
	// image comes or goes, so polling never contends with other pollers or
	// with the conductor.
	snap := s.state.snapshot.Load()
	if snap == nil {
		return 0
	}

	// Start at a different image on each call, as Java does, so that an image
	// that always has a full fragmentLimit of messages cannot starve the rest.
	images := *snap
	n := len(images)
	start := s.roundRobin
	s.roundRobin++
	if start >= n {
		s.roundRobin, start = 1, 0
	}

	totalFragments := 0
	for i := 0; i < n; i++ {
		img := images[(start+i)%n]
		if img.LogBuffers == nil {
			continue
		}
		remaining := fragmentLimit - totalFragments
		if remaining <= 0 {
			break
		}
		totalFragments += s.pollImage(img, handler, remaining)
	}

	return totalFragments
}

// pollImage reads up to limit fragments from one image. It is the same walk of
// the term as ReadTerm, written out so the hot path is one loop with no
// closure and no intermediate header: a handler call per fragment, straight
// from the log. Java's Image.poll / TermReader.read do the same.
func (s *Subscription) pollImage(img *Image, handler FragmentHandler, limit int) int {
	lb := img.LogBuffers
	termLen := lb.TermLength()
	shift := numberOfTrailingZeros(uint32(termLen))
	initialTermID := lb.InitialTermID()

	position := img.subscriberPosition
	termID := initialTermID + int32(position>>shift)
	termOffset := int32(position) & (termLen - 1)
	term := lb.Term(int((termID - initialTermID) % PartitionCount))
	capacity := term.Capacity()
	termStart := position - int64(termOffset) // stream position of this term's first byte

	offset := termOffset
	fragments := 0

	// Advance and publish the position even if the handler panics, as Java's
	// Image.poll does in a finally: the fragments the handler has finished
	// with, and the one it panicked on, are consumed. Without this a panic
	// that is recovered further up leaves the position behind, and the next
	// Poll delivers all of them again (and the publisher is not told they were
	// read). Unlike Java, which catches the exception and goes on, the panic
	// is not swallowed: it continues up to the caller. This also advances the
	// position when the walk ends normally, crossing a term boundary on
	// padding alone (fragments == 0 but the offset moved) and publishing every
	// advance to the driver's subscriber position counter so flow control does
	// not stall the publication.
	defer func() {
		if offset > termOffset {
			img.updatePosition(position + int64(offset-termOffset))
		}
	}()

	for fragments < limit && offset < capacity {
		frameLen := term.GetInt32Volatile(offset + FrameLengthOffset)
		if frameLen <= 0 {
			break // no more committed frames
		}
		if frameLen < DataFrameHeaderLen || int64(offset)+int64(frameLen) > int64(capacity) {
			// A committed length no frame can have. Skipping it would lose
			// whatever it covers without a trace and probably misread what
			// follows, so stop here (the publisher is back pressured, as
			// for any reader that stops) and say so, once per frame.
			if at := termStart + int64(offset); img.corruptReported != at+1 {
				img.corruptReported = at + 1
				s.conductor.reportError(fmt.Errorf("%w: length %d at position %d (session %d, stream %d)",
					ErrCorruptFrame, frameLen, at, img.SessionID, s.streamID))
			}
			break
		}
		aligned := align(frameLen, DataFrameHeaderLen)
		frameOffset := offset
		offset += aligned // before the handler: a frame that panics is consumed

		if term.GetInt16(frameOffset+FrameTypeOffset) != FrameTypePadding {
			// The handler gets a view straight into the log, as Java's
			// FragmentHandler does, so the payload is not copied unless the
			// handler copies it. The header is reused across fragments. Both
			// are valid only for the duration of the call.
			s.headerScratch = Header{
				FrameLength:   frameLen,
				Flags:         term.GetUint8(frameOffset + FrameFlagsOffset),
				SessionID:     term.GetInt32(frameOffset + FrameSessionIDOff),
				StreamID:      term.GetInt32(frameOffset + FrameStreamIDOff),
				TermID:        term.GetInt32(frameOffset + FrameTermIDOff),
				TermOffset:    term.GetInt32(frameOffset + FrameTermOffsetOff),
				ReservedValue: term.GetInt64(frameOffset + FrameReservedValueOff),
				Position:      termStart + int64(offset),
			}
			fragments++
			handler(term.Slice(frameOffset+DataFrameHeaderLen, frameLen-DataFrameHeaderLen), &s.headerScratch)
		}
	}

	return fragments
}

// SetUnavailableImageHandler registers fn to be called with the session ID of
// each image of this subscription that goes away, because its publication
// closed (Java's UnavailableImageHandler). It is called on the goroutine that
// runs the client's DoWork, not the one that polls, so it must hand the session
// over rather than touch state the poller owns.
func (s *Subscription) SetUnavailableImageHandler(fn func(sessionID int32)) {
	s.conductor.mu.Lock()
	s.state.onUnavailable = fn
	s.conductor.mu.Unlock()
}

// StreamID returns the stream identifier.
func (s *Subscription) StreamID() int32 { return s.streamID }

// TryResolveChannelEndpointPort returns the channel with its endpoint's
// wildcard port (endpoint=host:0) replaced by the port the driver bound, as
// Java's Subscription.tryResolveChannelEndpointPort does. It returns ok=false
// while the endpoint is not yet open; a channel with no wildcard port is
// returned unchanged once the endpoint is open.
func (s *Subscription) TryResolveChannelEndpointPort() (channel string, ok bool) {
	c := s.conductor
	if c == nil || c.cnc == nil {
		return "", false
	}
	c.mu.Lock()
	statusID := s.state.channelStatusID
	ready := s.state.ready
	c.mu.Unlock()
	if !ready {
		return "", false
	}
	if ChannelStatus(c.cnc.CounterValues, statusID) != ChannelEndpointStatusActive {
		return "", false
	}
	base, query, hasQuery := strings.Cut(s.channel, "?")
	if !hasQuery {
		return s.channel, true
	}
	parts := strings.Split(query, "|")
	for i, p := range parts {
		if endpoint, found := strings.CutPrefix(p, "endpoint="); found && strings.HasSuffix(endpoint, ":0") {
			addrs := FindLocalSocketAddresses(c.cnc.CounterMetadata, c.cnc.CounterValues, statusID)
			if len(addrs) == 1 {
				parts[i] = "endpoint=" + addrs[0]
			}
			return base + "?" + strings.Join(parts, "|"), true
		}
	}
	return s.channel, true
}

// Close releases the subscription.
func (s *Subscription) Close() {
	if s.closed.CompareAndSwap(false, true) {
		if s.conductor != nil {
			// A loopback subscription has no driver to tell. A closed
			// conductor has told the driver this client is gone, and its CnC
			// file is unmapped.
			if s.conductor.proxy != nil && !s.conductor.closed.Load() {
				s.conductor.removeSubscription(s.registrationID)
			}
			s.conductor.releaseSubscription(s.registrationID)
		}
	}
}

// livePosition is the end position of the last frame polled from the stream's
// only image, which is the position it was joined at until a frame is polled.
// ok is false with no image or several. It is read by the goroutine that polls.
func (s *Subscription) livePosition() (int64, bool) {
	snap := s.state.snapshot.Load()
	if snap == nil || len(*snap) != 1 {
		return 0, false
	}
	return (*snap)[0].subscriberPosition, true
}
