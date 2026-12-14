//go:build !race

package aergo

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A writer laps a small broadcast buffer as fast as it can, each record filled
// with one byte value. A reader must never be handed a record that is a mix of
// two writes: when the validate after the copy passes, the copy must be whole.
// That needs the load fence in validate on a weakly ordered CPU (arm64): without
// it the loads of the record may happen after the tail-intent check. Like the
// other litmus test, this reads data while it is overwritten on purpose, so it
// does not run under -race. The writer is correct (Java's transmitter: claim
// with the tail-intent counter, fence, write, then publish).
func TestBroadcastCopyIsNeverTorn(t *testing.T) {
	const capacity = 256
	const payload = 56 // 64 byte records: four fit
	buf := NewAtomicBuffer(make([]byte, capacity+int(bcTrailerLength)))
	var writerFence atomic.Int32

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		msg := make([]byte, payload)
		var tail int64
		for i := byte(1); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			for j := range msg {
				msg[j] = i
			}
			off := int32(tail) & (capacity - 1)
			buf.PutInt64Ordered(capacity+bcTailIntentCounterOff, tail+64)
			writerFence.Add(0) // intent store before the record stores
			buf.PutInt32(off, 64)
			buf.PutInt32(off+4, 1)
			buf.PutBytes(off+RecordHeaderLength, msg)
			buf.PutInt64Ordered(capacity+bcLatestCounterOff, tail)
			buf.PutInt64Ordered(capacity+bcTailCounterOff, tail+64)
			tail += 64
		}
	}()

	cr := NewCopyBroadcastReceiver(NewBroadcastReceiver(buf))
	var torn, delivered int
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cr.Receive(func(_ int32, b []byte, off, length int32) {
			delivered++
			first := b[off]
			for _, v := range b[off : off+length] {
				if v != first {
					torn++
					return
				}
			}
		}, 10)
	}
	close(stop)
	wg.Wait()
	if delivered == 0 {
		t.Fatal("nothing delivered")
	}
	if torn != 0 {
		t.Errorf("%d of %d delivered records were torn (validate passed on overwritten data)", torn, delivered)
	}
}
