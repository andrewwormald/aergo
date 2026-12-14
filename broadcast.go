package aergo

import (
	"fmt"
	"runtime"
	"sync/atomic"
)

// Broadcast buffer trailer layout (single-producer to multiple-consumers).
// Matches agrona BroadcastBufferDescriptor: counters are packed at 8-byte
// intervals, trailer is CACHE_LINE_LENGTH * 2 bytes.
const (
	bcTailIntentCounterOff = int32(0)
	bcTailCounterOff       = int32(8)
	bcLatestCounterOff     = int32(16)
	bcTrailerLength        = int32(CacheLineLength * 2)
)

// BroadcastReceiver reads messages from the media driver's to-clients broadcast buffer.
type BroadcastReceiver struct {
	buffer       *AtomicBuffer
	capacity     int32
	mask         int32
	cursor       int64
	nextRecord   int64
	recordOffset int32
	lappedCount  int64

	// fenceWord is only written, to order loads (see loadFence).
	fenceWord atomic.Int32
}

// NewBroadcastReceiver wraps a buffer as a broadcast receiver.
//
// It panics if the buffer is not a trailer plus a power-of-two capacity, as
// Java's BroadcastReceiver throws: every index would be wrong. Use
// CheckBroadcastBufferLength first for a buffer that comes from a file.
func NewBroadcastReceiver(buf *AtomicBuffer) *BroadcastReceiver {
	if err := CheckBroadcastBufferLength(buf.Capacity()); err != nil {
		panic(err)
	}
	capacity := buf.Capacity() - bcTrailerLength
	r := &BroadcastReceiver{
		buffer:   buf,
		capacity: capacity,
		mask:     capacity - 1,
	}
	r.cursor = buf.GetInt64Volatile(capacity + bcLatestCounterOff)
	r.nextRecord = r.cursor
	return r
}

// CheckBroadcastBufferLength returns an error unless length is a broadcast
// buffer trailer plus a positive power-of-two capacity.
func CheckBroadcastBufferLength(length int32) error {
	capacity := length - bcTrailerLength
	if capacity <= 0 || !isPowerOfTwo(int(capacity)) {
		return fmt.Errorf("broadcast buffer capacity must be a positive power of two: length %d, trailer %d",
			length, bcTrailerLength)
	}
	return nil
}

// loadFence orders the loads before it ahead of the loads after it, as the
// loadFence in Java's BroadcastReceiver.validate does. An acquire load, which
// is all GetInt64Volatile is, only stops later loads from moving before it:
// on arm64 the loads of the record could still happen after the tail-intent
// check and be accepted torn. A sync/atomic read-modify-write is sequentially
// consistent, which is enough (arm64 has no cheaper fence in plain Go). x86
// never reorders loads with each other.
func (r *BroadcastReceiver) loadFence() {
	if runtime.GOARCH != "amd64" {
		r.fenceWord.Add(0)
	}
}

// LappedCount returns the number of times the receiver was lapped.
func (r *BroadcastReceiver) LappedCount() int64 { return r.lappedCount }

// ReceiveNext advances to the next available message.
func (r *BroadcastReceiver) ReceiveNext() bool {
	for {
		tail := r.buffer.GetInt64Volatile(r.capacity + bcTailCounterOff)
		if tail <= r.nextRecord {
			return false
		}

		r.recordOffset = int32(r.nextRecord) & r.mask

		if !r.validate(r.nextRecord) {
			r.lappedCount++
			r.nextRecord = r.buffer.GetInt64Volatile(r.capacity + bcLatestCounterOff)
			continue
		}

		length := r.buffer.GetInt32(r.recordOffset)
		if length <= 0 {
			return false
		}

		alignedLen := align(length, RecordAlignment)
		msgTypeID := r.buffer.GetInt32(r.recordOffset + 4)

		r.cursor = r.nextRecord
		r.nextRecord += int64(alignedLen)

		if msgTypeID == PaddingMsgTypeID {
			continue
		}

		return true
	}
}

// MsgTypeID returns the type ID of the current message.
func (r *BroadcastReceiver) MsgTypeID() int32 {
	return r.buffer.GetInt32(r.recordOffset + 4)
}

// Offset returns the payload offset of the current message.
func (r *BroadcastReceiver) Offset() int32 {
	return r.recordOffset + RecordHeaderLength
}

// Length returns the payload length of the current message.
func (r *BroadcastReceiver) Length() int32 {
	return r.buffer.GetInt32(r.recordOffset) - RecordHeaderLength
}

// Buffer returns the underlying atomic buffer.
func (r *BroadcastReceiver) Buffer() *AtomicBuffer { return r.buffer }

// Validate checks if the current record hasn't been overwritten since reading.
func (r *BroadcastReceiver) Validate() bool {
	return r.validate(r.cursor)
}

func (r *BroadcastReceiver) validate(cursor int64) bool {
	r.loadFence()
	tailIntent := r.buffer.GetInt64Volatile(r.capacity + bcTailIntentCounterOff)
	return (cursor + int64(r.capacity)) > tailIntent
}

// CopyBroadcastReceiver copies each message to a scratch buffer before delivery.
type CopyBroadcastReceiver struct {
	receiver *BroadcastReceiver
	scratch  []byte

	afterCopy func() // test hook: runs between the copy and its validation
}

// LappedCount returns how many times the sender overwrote a record before the
// receiver had read it. Each one is a lost driver message. Java throws
// IllegalStateException("unable to keep up with broadcast"); a caller of this
// library polls the count, as Receive has no error to return.
func (cr *CopyBroadcastReceiver) LappedCount() int64 { return cr.receiver.lappedCount }

// NewCopyBroadcastReceiver creates a copying broadcast receiver.
func NewCopyBroadcastReceiver(receiver *BroadcastReceiver) *CopyBroadcastReceiver {
	return &CopyBroadcastReceiver{
		receiver: receiver,
		scratch:  make([]byte, 4096),
	}
}

// MessageHandler is called for each broadcast message received.
type MessageHandler func(msgTypeID int32, buffer []byte, offset, length int32)

// Receive polls for messages, copying each to a scratch buffer.
func (cr *CopyBroadcastReceiver) Receive(handler MessageHandler, limit int) int {
	count := 0
	r := cr.receiver

	for count < limit && r.ReceiveNext() {
		length := r.Length()
		if length < 0 {
			r.Validate()
			continue
		}

		recordLen := RecordHeaderLength + length
		if int(recordLen) > len(cr.scratch) {
			cr.scratch = make([]byte, recordLen)
		}

		recordOffset := r.recordOffset
		if recordOffset < 0 || int64(recordOffset)+int64(recordLen) > int64(r.buffer.Capacity()) {
			r.Validate()
			continue
		}
		r.buffer.GetBytes(recordOffset, cr.scratch[:recordLen])
		if cr.afterCopy != nil {
			cr.afterCopy()
		}

		if !r.Validate() {
			// Overwritten while it was copied: the message is lost.
			r.lappedCount++
			continue
		}
		{
			msgTypeID := int32(cr.scratch[4]) | int32(cr.scratch[5])<<8 |
				int32(cr.scratch[6])<<16 | int32(cr.scratch[7])<<24
			handler(msgTypeID, cr.scratch, RecordHeaderLength, length)
			count++
		}
	}
	return count
}
