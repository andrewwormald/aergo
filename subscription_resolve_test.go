package aergo

import (
	"testing"
)

// counterRig builds the counters metadata and values buffers a driver has.
type counterRig struct {
	meta, values *AtomicBuffer
	next         int32
}

func newCounterRig() *counterRig {
	return &counterRig{
		meta:   NewAtomicBuffer(make([]byte, 16*CounterMetadataLength)),
		values: NewAtomicBuffer(make([]byte, 16*CounterValueLength)),
	}
}

func (r *counterRig) alloc(typeID int32, status int64) int32 {
	id := r.next
	r.next++
	off := id * CounterMetadataLength
	r.meta.PutInt32(off+CounterTypeIdOffset, typeID)
	r.meta.PutInt32Ordered(off+CounterStateOffset, CounterRecordAllocated)
	r.values.PutInt64Ordered(id*CounterValueLength, status)
	return id
}

// addr allocates a local socket address counter for a channel status counter.
func (r *counterRig) addr(channelStatusID int32, address string, status int64) {
	id := r.alloc(LocalSocketAddressStatusTypeID, status)
	key := id*CounterMetadataLength + CounterKeyOffset
	r.meta.PutInt32(key, channelStatusID)
	r.meta.PutInt32(key+4, int32(len(address)))
	r.meta.PutBytes(key+8, []byte(address))
}

func subscriptionOver(r *counterRig, channel string, statusID int32) *Subscription {
	c := &Conductor{cnc: &MappedCnc{CounterMetadata: r.meta, CounterValues: r.values}}
	return &Subscription{
		conductor: c,
		channel:   channel,
		state:     &subscriptionState{channelStatusID: statusID, ready: true},
	}
}

func TestTryResolveChannelEndpointPort(t *testing.T) {
	t.Run("wildcard port is replaced by the bound one", func(t *testing.T) {
		r := newCounterRig()
		status := r.alloc(0, ChannelEndpointStatusActive)
		r.addr(status, "127.0.0.1:41234", ChannelEndpointStatusActive)
		got, ok := subscriptionOver(r, "aeron:udp?endpoint=localhost:0|mtu=1408", status).TryResolveChannelEndpointPort()
		if !ok || got != "aeron:udp?endpoint=127.0.0.1:41234|mtu=1408" {
			t.Fatalf("got %q, %v", got, ok)
		}
	})
	t.Run("not resolved until the endpoint is active", func(t *testing.T) {
		r := newCounterRig()
		status := r.alloc(0, 0) // INITIALIZING
		if got, ok := subscriptionOver(r, "aeron:udp?endpoint=localhost:0", status).TryResolveChannelEndpointPort(); ok {
			t.Fatalf("resolved to %q before the endpoint was active", got)
		}
	})
	t.Run("a fixed port is left alone", func(t *testing.T) {
		r := newCounterRig()
		status := r.alloc(0, ChannelEndpointStatusActive)
		r.addr(status, "127.0.0.1:19876", ChannelEndpointStatusActive)
		got, ok := subscriptionOver(r, "aeron:udp?endpoint=localhost:19876", status).TryResolveChannelEndpointPort()
		if !ok || got != "aeron:udp?endpoint=localhost:19876" {
			t.Fatalf("got %q, %v", got, ok)
		}
	})
	t.Run("another channel's address is not used", func(t *testing.T) {
		r := newCounterRig()
		status := r.alloc(0, ChannelEndpointStatusActive)
		other := r.alloc(0, ChannelEndpointStatusActive)
		r.addr(other, "127.0.0.1:55555", ChannelEndpointStatusActive)
		r.addr(status, "127.0.0.1:41234", ChannelEndpointStatusActive)
		got, _ := subscriptionOver(r, "aeron:udp?endpoint=localhost:0", status).TryResolveChannelEndpointPort()
		if got != "aeron:udp?endpoint=127.0.0.1:41234" {
			t.Fatalf("got %q", got)
		}
	})
	t.Run("an inactive address counter is not used", func(t *testing.T) {
		r := newCounterRig()
		status := r.alloc(0, ChannelEndpointStatusActive)
		r.addr(status, "127.0.0.1:41234", 0)
		got, _ := subscriptionOver(r, "aeron:udp?endpoint=localhost:0", status).TryResolveChannelEndpointPort()
		if got != "aeron:udp?endpoint=localhost:0" {
			t.Fatalf("got %q: more or fewer than one address leaves the channel as it was", got)
		}
	})
	t.Run("no driver", func(t *testing.T) {
		if _, ok := (&Subscription{conductor: &Conductor{}}).TryResolveChannelEndpointPort(); ok {
			t.Fatal("resolved with no counters")
		}
	})
}
