package aergo

import (
	"errors"
	"testing"
)

func TestRingBufferWriteRejectsWhatJavaRejects(t *testing.T) {
	rb := newTestRingBuffer(1024)
	for name, tc := range map[string]struct {
		typeID int32
		n      int
	}{
		"type id 0 (looks unwritten)":  {0, 4},
		"type id -1 (padding)":         {PaddingMsgTypeID, 4},
		"longer than capacity / 8":     {1, int(rb.MaxMsgLength()) + 1},
		"larger than the whole buffer": {1, 4096},
	} {
		if rb.Write(tc.typeID, make([]byte, tc.n)) {
			t.Errorf("%s: Write succeeded", name)
		}
	}
	if rb.TailPosition() != 0 {
		t.Errorf("rejected writes moved the tail to %d", rb.TailPosition())
	}
	if !rb.Write(1, make([]byte, rb.MaxMsgLength())) {
		t.Error("a message of exactly MaxMsgLength must be accepted")
	}
}

func TestBroadcastReceiverRejectsBadCapacity(t *testing.T) {
	for _, n := range []int32{0, 1000, 1024 + 1} {
		if CheckBroadcastBufferLength(n+bcTrailerLength) == nil && n != 1024 {
			t.Errorf("capacity %d accepted", n)
		}
	}
	if err := CheckBroadcastBufferLength(1024 + bcTrailerLength); err != nil {
		t.Errorf("1024: %v", err)
	}
	defer func() {
		if recover() == nil {
			t.Error("NewBroadcastReceiver accepted a capacity that is not a power of two")
		}
	}()
	NewBroadcastReceiver(NewAtomicBuffer(make([]byte, 1000+int(bcTrailerLength))))
}

// A receiver that falls a whole buffer behind loses messages. That must be
// counted, and the conductor must report it.
func TestLappedReceiverIsCountedAndReported(t *testing.T) {
	c, bcast := newInMemConductor(42)
	flush, errs := collectErrors(c)
	c.lappedReported = 0

	bcast.transmit(RespOnOperationSuccess, make([]byte, 8))
	c.doWork() // reads the first record; the receiver is now at its end
	flush()
	if len(*errs) != 0 {
		t.Fatalf("error without a lap: %v", *errs)
	}

	for i := 0; i < 200; i++ { // 200 * 16 bytes in a 1024 byte buffer
		bcast.transmit(RespOnOperationSuccess, make([]byte, 8))
	}
	c.doWork()
	flush()
	if c.broadcastRecv.LappedCount() == 0 {
		t.Fatal("lap not counted")
	}
	if len(*errs) != 1 || !errors.Is((*errs)[0], ErrBroadcastLapped) {
		t.Fatalf("got %v, want ErrBroadcastLapped once", *errs)
	}

	c.doWork()
	flush()
	if len(*errs) != 1 {
		t.Errorf("the same lap was reported again: %v", *errs)
	}
}

// A record overwritten while it is being copied is dropped, not delivered, and
// counts as a lap.
func TestOverwriteDuringCopyIsDroppedAndCounted(t *testing.T) {
	bcast := newInMemBroadcast(1024)
	cr := NewCopyBroadcastReceiver(NewBroadcastReceiver(bcast.buf))
	bcast.transmit(1, make([]byte, 8))
	cr.afterCopy = func() { // the sender claims the space again mid-copy
		bcast.buf.PutInt64Ordered(1024+bcTailIntentCounterOff, 1<<20)
	}
	got := cr.Receive(func(int32, []byte, int32, int32) {}, 10)
	if got != 0 {
		t.Errorf("delivered %d torn message(s)", got)
	}
	if cr.LappedCount() == 0 {
		t.Error("overwrite during copy not counted")
	}
}
