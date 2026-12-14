package aergo

import (
	"fmt"
	"testing"
)

const opTermLen = 64 * 1024

// javaUnblock is io.aeron.logbuffer.TermUnblocker.unblock (Aeron 1.44.0): what
// the driver does to a claim whose publisher has stalled or died. It returns
// the length of the padding it wrote over the claim, or 0 if it did nothing.
func javaUnblock(term *AtomicBuffer, blockedOffset, tailOffset int32) int32 {
	frameLen := term.GetInt32Volatile(blockedOffset + FrameLengthOffset)
	reset := func(length int32) int32 {
		term.PutInt16(blockedOffset+FrameTypeOffset, FrameTypePadding)
		term.PutInt32Ordered(blockedOffset+FrameLengthOffset, length)
		return length
	}
	switch {
	case frameLen < 0:
		return reset(-frameLen)
	case frameLen == 0:
		cur := blockedOffset + FrameAlignment
		for cur < tailOffset {
			if term.GetInt32Volatile(cur+FrameLengthOffset) != 0 {
				return reset(cur - blockedOffset) // (it also checks the bytes between are zero)
			}
			cur += FrameAlignment
		}
		if cur == term.Capacity() {
			return reset(cur - blockedOffset)
		}
	}
	return 0
}

// P1: a claim is marked with the negative of its length, so the driver can
// unblock it whatever follows. With length 0 it can unblock only when a later
// frame exists, or the claim runs to the end of the term; the last claim in a
// term that is not full is left for ever, and the subscriber stalls behind it.
func TestAbandonedClaimIsUnblockedByTheDriver(t *testing.T) {
	lb := newInMemLogBuffers(opTermLen)
	pub := newInMemPublication(lb, 7, 1001)
	term := lb.Term(0)

	if _, _, err := pub.TryClaim(100); err != nil { // never committed: the publisher died
		t.Fatal(err)
	}
	frame := align(DataFrameHeaderLen+100, FrameAlignment)
	tail := rawTailTermOffset(lb.Meta().GetInt64Volatile(MetaTermTailCounterOff), opTermLen)
	if tail != frame {
		t.Fatalf("tail %d, want %d", tail, frame)
	}

	if got := javaUnblock(term, 0, tail); got != DataFrameHeaderLen+100 {
		t.Fatalf("the driver unblocked %d bytes, want the claim's %d", got, DataFrameHeaderLen+100)
	}
	// ... and a subscriber now steps over it.
	sub := newInMemSubscription(lb, 1001)
	n := sub.Poll(func([]byte, *Header) { t.Error("padding delivered") }, 10)
	img := sub.conductor.subscriptions[sub.registrationID].images[0]
	if n != 0 || img.subscriberPosition != int64(frame) {
		t.Errorf("subscriber at %d after %d fragments, want %d", img.subscriberPosition, n, frame)
	}
}

// Every kind of frame is claimed with its negative length, not just TryClaim's:
// check the header word the way a driver reads it, in the middle of an offer.
func TestFrameHeaderCarriesNegativeLength(t *testing.T) {
	lb := newInMemLogBuffers(opTermLen)
	pub := newInMemPublication(lb, 7, 1001)
	term := lb.Term(0)
	pub.putFrameHeader(term, 0, 0, FlagUnfrag, 132)
	if got := term.GetInt32Volatile(FrameLengthOffset); got != -132 {
		t.Errorf("length %d, want -132", got)
	}
	if got := term.GetInt16(FrameTypeOffset); got != int16(FrameTypeData) {
		t.Errorf("type %d", got)
	}
	if got := term.GetUint8(FrameFlagsOffset); got != FlagUnfrag {
		t.Errorf("flags %#x", got)
	}
}

// P2: Java reports NotConnected only for an offer that reaches the position
// limit. The driver lowers the limit to the position when the last subscriber
// goes, so an unconnected publication is not accepted for long.
func TestOfferNotConnectedOnlyAtTheLimit(t *testing.T) {
	lb := newInMemLogBuffers(opTermLen)
	lb.Meta().PutInt32Ordered(MetaIsConnectedOff, 0)
	pub := newInMemPublication(lb, 7, 1001)
	msg := make([]byte, 100)

	if res, err := pub.Offer(msg); err != nil || res <= 0 {
		t.Fatalf("not connected, room under the limit: %d, %v; want a position", res, err)
	}

	setInMemPosLimit(pub, 0)
	pub.setLimits()
	if res, _ := pub.Offer(msg); res != NotConnected {
		t.Errorf("not connected at the limit: %d, want NotConnected", res)
	}
	lb.Meta().PutInt32Ordered(MetaIsConnectedOff, 1)
	if res, _ := pub.Offer(msg); res != BackPressured {
		t.Errorf("connected at the limit: %d, want BackPressured", res)
	}
}

// pollAll collects the headers of every fragment a subscription has.
func pollAll(sub *Subscription) (reserved []int64, payloads []string) {
	sub.Poll(func(b []byte, h *Header) {
		reserved = append(reserved, h.ReservedValue)
		payloads = append(payloads, string(b))
	}, 100)
	return
}

// P3: a reserved value on every frame, as Java's ReservedValueSupplier.
func TestOfferReserved(t *testing.T) {
	lb := newInMemLogBuffers(opTermLen)
	pub := newInMemPublication(lb, 7, 1001)
	pub.maxPayloadLength, pub.maxMessageLength = 64, 1024
	sub := newInMemSubscription(lb, 1001)

	seen := 0
	supplier := func(frame []byte) int64 {
		seen++
		return int64(len(frame))*1000 + int64(frame[DataFrameHeaderLen]) // from the frame itself
	}

	if res, err := pub.OfferReserved([]byte("abc"), supplier); err != nil || res <= 0 {
		t.Fatal(res, err)
	}
	if res, err := pub.OfferPartsReserved([]byte("de"), []byte("f"), supplier); err != nil || res <= 0 {
		t.Fatal(res, err)
	}
	long := make([]byte, 150) // three fragments of at most 64 bytes
	for i := range long {
		long[i] = byte('a' + i%26)
	}
	if res, err := pub.OfferReserved(long, supplier); err != nil || res <= 0 {
		t.Fatal(res, err)
	}
	claim, _, err := pub.TryClaim(4)
	if err != nil {
		t.Fatal(err)
	}
	copy(claim.Buffer(), "ghij")
	claim.SetReservedValue(-42)
	claim.Commit()
	if res, _ := pub.Offer([]byte("plain")); res <= 0 { // no supplier: reserved value 0
		t.Fatal(res)
	}

	got, payloads := pollAll(sub)
	want := []int64{
		35*1000 + 'a', 35*1000 + 'd',
		(32+64)*1000 + 'a', (32+64)*1000 + 'm', (32+22)*1000 + 'y',
		-42, 0,
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("reserved values %v\nwant %v (payloads %q)", got, want, payloads)
	}
	if seen != 5 {
		t.Errorf("supplier called %d times, want once per frame (5)", seen)
	}
}

// multiImageSubscription is a subscription with one image per log, in order.
func multiImageSubscription(lbs ...*LogBuffers) *Subscription {
	sub := newInMemSubscription(lbs[0], 1001)
	state := sub.conductor.subscriptions[sub.registrationID]
	state.images = nil
	for i, lb := range lbs {
		state.images = append(state.images, &Image{SessionID: int32(i + 1), LogBuffers: lb})
	}
	state.publishImages()
	return sub
}

// S1: with a fragment limit smaller than what an image has, the images are
// served in turn, not image 0 first every time.
func TestPollRoundRobinsOverImages(t *testing.T) {
	var lbs []*LogBuffers
	for s := int32(1); s <= 3; s++ {
		lb := newInMemLogBuffers(opTermLen)
		app := NewTermAppender(lb, 0)
		for i := 0; i < 10; i++ {
			app.Append(0, s, 1001, []byte("x"))
		}
		lbs = append(lbs, lb)
	}
	sub := multiImageSubscription(lbs...)

	var sessions []int32
	for i := 0; i < 6; i++ {
		sub.Poll(func(_ []byte, h *Header) { sessions = append(sessions, h.SessionID) }, 1)
	}
	count := map[int32]int{}
	for _, s := range sessions {
		count[s]++
	}
	if count[1] != 2 || count[2] != 2 || count[3] != 2 {
		t.Errorf("6 polls of 1 fragment served sessions %v, want 2 from each", sessions)
	}
}

// S3: a handler that panics has consumed its fragment, and the position of
// everything done with is published, as Java's finally does. A panic recovered
// by the caller must not leave the next Poll delivering them again.
func TestPollHandlerPanicAdvancesPosition(t *testing.T) {
	lb := newInMemLogBuffers(opTermLen)
	app := NewTermAppender(lb, 0)
	for _, m := range []string{"one", "two", "three"} {
		app.Append(0, 1, 1001, []byte(m))
	}
	sub := newInMemSubscription(lb, 1001)
	counter := setInMemSubscriberPosCounter(sub, 3)
	img := sub.conductor.subscriptions[sub.registrationID].images[0]
	frame := int64(align(DataFrameHeaderLen+3, FrameAlignment))

	func() {
		defer func() {
			if recover() == nil {
				t.Error("the panic was swallowed")
			}
		}()
		sub.Poll(func(b []byte, _ *Header) {
			if string(b) == "two" {
				panic("handler bug")
			}
		}, 10)
	}()

	if img.subscriberPosition != 2*frame {
		t.Errorf("position %d, want %d (one and two consumed)", img.subscriberPosition, 2*frame)
	}
	if got := counter.GetInt64Volatile(3 * CounterValueLength); got != 2*frame {
		t.Errorf("driver counter %d, want %d", got, 2*frame)
	}
	var next []string
	sub.Poll(func(b []byte, _ *Header) { next = append(next, string(b)) }, 10)
	if fmt.Sprint(next) != "[three]" {
		t.Errorf("next poll delivered %v, want only [three]", next)
	}
}
