package aergo

import (
	"encoding/binary"
	"errors"
	"testing"
)

// driverCommand is one record read back from the to-driver ring buffer.
type driverCommand struct {
	typeID  int32
	payload []byte
}

// drainCommands reads every command written to a test ring buffer so far.
func drainCommands(rb *ManyToOneRingBuffer) []driverCommand {
	var out []driverCommand
	index := int32(0)
	for {
		length := rb.buffer.GetInt32(index)
		if length <= 0 {
			return out
		}
		typeID := rb.buffer.GetInt32(index + 4)
		payload := make([]byte, length-RecordHeaderLength)
		rb.buffer.GetBytes(index+RecordHeaderLength, payload)
		out = append(out, driverCommand{typeID, payload})
		index += align(length, RecordAlignment)
	}
}

func commandsOfType(cmds []driverCommand, typeID int32) []driverCommand {
	var out []driverCommand
	for _, c := range cmds {
		if c.typeID == typeID {
			out = append(out, c)
		}
	}
	return out
}

// collectErrors makes the conductor's error handler append to the result, and
// returns a func that runs what DoWork would run after releasing workMu.
func collectErrors(c *Conductor) (flush func(), errs *[]error) {
	errs = new([]error)
	c.errorHandler = func(err error) { *errs = append(*errs, err) }
	return func() {
		for _, f := range c.afterWork {
			f()
		}
		c.afterWork = nil
	}, errs
}

// Two shared publications on one channel and stream have the same
// registrationID (the first add's). The driver links each client add by its own
// correlation id, so closing the second must remove the second's id, not the
// shared registrationID, which the first close would already have removed.
func TestClosingSharedPublicationsRemovesEachOwnLink(t *testing.T) {
	c, _ := newInMemConductor(42)
	first := &publicationState{correlationID: 10, registrationID: 10, ready: true}
	second := &publicationState{correlationID: 11, registrationID: 10, ready: true}
	c.publications[10], c.publications[11] = first, second

	newPublication(c, first).Close()
	newPublication(c, second).Close()

	removes := commandsOfType(drainCommands(c.proxy.rb), CmdRemovePublication)
	if len(removes) != 2 {
		t.Fatalf("got %d remove commands, want 2", len(removes))
	}
	for i, want := range []int64{10, 11} {
		got := int64(binary.LittleEndian.Uint64(removes[i].payload[16:]))
		if got != want {
			t.Errorf("remove %d: registration id %d, want %d", i, got, want)
		}
	}
	if len(c.publications) != 0 {
		t.Errorf("%d publications left after close", len(c.publications))
	}
}

// A terminated client (driver timed it out) must stop keepalives and must not
// write the heartbeat counter: the driver may have given the slot to another
// counter.
func TestTerminatedConductorStaysSilent(t *testing.T) {
	for _, terminated := range []bool{false, true} {
		c, _ := newInMemConductor(42)
		c.heartbeatCounterId = 0
		c.terminated.Store(terminated)

		c.doWork()

		keepalives := commandsOfType(drainCommands(c.proxy.rb), CmdClientKeepalive)
		beat := c.cnc.CounterValues.GetInt64(0)
		if terminated && (len(keepalives) != 0 || beat != 0) {
			t.Errorf("terminated: %d keepalives, heartbeat %d; want none", len(keepalives), beat)
		}
		if !terminated && (len(keepalives) != 1 || beat == 0) {
			t.Errorf("live: %d keepalives, heartbeat %d; want 1 and a time", len(keepalives), beat)
		}
	}
}

// The driver sends every client's errors to every client. Only this client's
// commands count.
func TestOnErrorIgnoresOtherClientsCommands(t *testing.T) {
	c := newBareConductor()
	flush, errs := collectErrors(c)
	c.publications[5] = &publicationState{correlationID: 5}

	c.onError(encodeErrorResponse(999, 1, "someone else's add"))
	flush()
	if len(*errs) != 0 {
		t.Fatalf("foreign error reported: %v", *errs)
	}
	if c.publications[5].err != nil {
		t.Fatal("foreign error failed our pending add")
	}

	c.onError(encodeErrorResponse(5, 1, "ours"))
	flush()
	if len(*errs) != 1 || c.publications[5].err == nil {
		t.Fatalf("own error not reported: %v", *errs)
	}
}

// A remove has no reply of its own except an error: it must be reported, and
// OPERATION_SUCCESS must stop tracking it so a later foreign error with a
// reused id is not.
func TestRemoveErrorsAreReported(t *testing.T) {
	c, _ := newInMemConductor(42)
	flush, errs := collectErrors(c)

	c.removePublication(77)
	c.removeSubscription(88)
	cmds := drainCommands(c.proxy.rb)
	failedID := int64(binary.LittleEndian.Uint64(cmds[0].payload[8:]))
	okID := int64(binary.LittleEndian.Uint64(cmds[1].payload[8:]))

	c.onError(encodeErrorResponse(failedID, 5, "UNKNOWN_PUBLICATION"))
	flush()
	var regErr *RegistrationError
	if len(*errs) != 1 || !errors.As((*errs)[0], &regErr) || regErr.CorrelationID != failedID {
		t.Fatalf("remove error not reported: %v", *errs)
	}

	ok := make([]byte, 8)
	binary.LittleEndian.PutUint64(ok, uint64(okID))
	c.onDriverMessage(RespOnOperationSuccess, ok, 0, 8)
	c.onError(encodeErrorResponse(okID, 5, "late"))
	flush()
	if len(*errs) != 1 {
		t.Fatalf("error for a finished remove reported: %v", *errs)
	}
	if len(c.asyncCommands) != 0 {
		t.Errorf("tracked ids left: %v", c.asyncCommands)
	}
}

// CHANNEL_ENDPOINT_ERROR carries a status indicator counter id. It concerns this
// client only if a publication or subscription of it uses that channel status.
func TestChannelEndpointError(t *testing.T) {
	c := newBareConductor()
	flush, errs := collectErrors(c)
	c.publications[1] = &publicationState{correlationID: 1, ready: true, channelStatusID: 33}
	c.subscriptions[2] = &subscriptionState{correlationID: 2, ready: true, channelStatusID: 44}

	c.onError(encodeErrorResponse(55, errCodeChannelEndpointError, "unrelated"))
	flush()
	if len(*errs) != 0 {
		t.Fatalf("unrelated endpoint error reported: %v", *errs)
	}

	for _, id := range []int64{33, 44} {
		*errs = nil
		c.onError(encodeErrorResponse(id, errCodeChannelEndpointError, "bind lost"))
		flush()
		var ee *ChannelEndpointError
		if len(*errs) != 1 || !errors.As((*errs)[0], &ee) || int64(ee.StatusIndicatorID) != id {
			t.Fatalf("status %d: got %v", id, *errs)
		}
	}
	if c.publications[1].err != nil || c.subscriptions[2].err != nil {
		t.Error("endpoint error must not fail a ready add")
	}
}

// tryFindHeartbeatCounter is called from Add* on caller goroutines while DoWork
// runs on another; it must hold workMu. Run with -race.
func TestTryFindHeartbeatCounterRaceWithDoWork(t *testing.T) {
	c, _ := newInMemConductor(42)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 2000; i++ {
			c.DoWork()
		}
	}()
	for i := 0; i < 2000; i++ {
		c.tryFindHeartbeatCounter()
	}
	<-done
}
