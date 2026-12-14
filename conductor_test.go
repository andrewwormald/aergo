package aergo

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestOnNewPublication(t *testing.T) {
	c := &Conductor{
		publications:  make(map[int64]*publicationState),
		subscriptions: make(map[int64]*subscriptionState),
	}

	corrID := int64(42)
	c.publications[corrID] = &publicationState{correlationID: corrID, channel: "test", streamID: 1}

	// Simulate driver response
	msg := make([]byte, 64)
	binary.LittleEndian.PutUint64(msg[0:], uint64(corrID)) // correlationID
	binary.LittleEndian.PutUint64(msg[8:], uint64(100))    // registrationID
	binary.LittleEndian.PutUint32(msg[16:], uint32(7))     // sessionID
	binary.LittleEndian.PutUint32(msg[20:], uint32(1))     // streamID
	binary.LittleEndian.PutUint32(msg[24:], uint32(5))     // posLimitCounterID
	binary.LittleEndian.PutUint32(msg[28:], uint32(3))     // channelStatusID
	binary.LittleEndian.PutUint32(msg[32:], uint32(0))     // logFileLength = 0 (no file)

	c.onNewPublication(msg)

	pub := c.FindPublication(corrID)
	if pub == nil {
		t.Fatal("publication not ready")
	}
	if pub.registrationID != 100 {
		t.Errorf("registrationID: got %d", pub.registrationID)
	}
	if pub.sessionID != 7 {
		t.Errorf("sessionID: got %d", pub.sessionID)
	}
}

func TestOnSubscriptionReady(t *testing.T) {
	c := &Conductor{
		publications:  make(map[int64]*publicationState),
		subscriptions: make(map[int64]*subscriptionState),
	}

	corrID := int64(99)
	c.subscriptions[corrID] = &subscriptionState{correlationID: corrID}

	msg := make([]byte, 16)
	binary.LittleEndian.PutUint64(msg[0:], uint64(corrID))
	binary.LittleEndian.PutUint32(msg[8:], uint32(4)) // channelStatusID

	c.onSubscriptionReady(msg)

	sub := c.FindSubscription(corrID)
	if sub == nil {
		t.Fatal("subscription not ready")
	}
	if sub.channelStatusID != 4 {
		t.Errorf("channelStatusID: got %d", sub.channelStatusID)
	}
}

func TestOnError(t *testing.T) {
	c := &Conductor{
		publications:  make(map[int64]*publicationState),
		subscriptions: make(map[int64]*subscriptionState),
	}

	c.publications[1] = &publicationState{correlationID: 1} // a pending add of ours

	errMsg := "test error"
	msg := make([]byte, 16+len(errMsg))
	binary.LittleEndian.PutUint64(msg[0:], uint64(1))            // correlationID
	binary.LittleEndian.PutUint32(msg[8:], uint32(42))           // errorCode
	binary.LittleEndian.PutUint32(msg[12:], uint32(len(errMsg))) // msgLength
	copy(msg[16:], errMsg)

	c.onError(msg)

	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.errors) != 1 {
		t.Fatalf("expected 1 error, got %d", len(c.errors))
	}
}

func TestOnDriverMessageDispatch(t *testing.T) {
	c := &Conductor{
		publications:  make(map[int64]*publicationState),
		subscriptions: make(map[int64]*subscriptionState),
	}

	corrID := int64(10)
	c.subscriptions[corrID] = &subscriptionState{correlationID: corrID}

	msg := make([]byte, 16)
	binary.LittleEndian.PutUint64(msg[0:], uint64(corrID))
	binary.LittleEndian.PutUint32(msg[8:], uint32(1))

	// Test dispatch to onSubscriptionReady
	c.onDriverMessage(RespOnSubscription, msg, 0, int32(len(msg)))

	sub := c.FindSubscription(corrID)
	if sub == nil {
		t.Fatal("subscription should be ready after dispatch")
	}

	// Test dispatch to onError
	errMsg := make([]byte, 16)
	binary.LittleEndian.PutUint64(errMsg[0:], uint64(corrID)) // the subscription's own command
	binary.LittleEndian.PutUint32(errMsg[8:], uint32(1))

	c.onDriverMessage(RespOnError, errMsg, 0, int32(len(errMsg)))
	c.mu.Lock()
	errCount := len(c.errors)
	c.mu.Unlock()
	if errCount != 1 {
		t.Errorf("expected 1 error from dispatch")
	}

	// Test dispatch to operation success (no-op, shouldn't panic)
	c.onDriverMessage(RespOnOperationSuccess, msg, 0, int32(len(msg)))
}

func TestFindPublicationNotReady(t *testing.T) {
	c := &Conductor{
		publications:  make(map[int64]*publicationState),
		subscriptions: make(map[int64]*subscriptionState),
	}

	c.publications[1] = &publicationState{correlationID: 1, ready: false}
	if c.FindPublication(1) != nil {
		t.Error("should return nil when not ready")
	}
	if c.FindPublication(999) != nil {
		t.Error("should return nil for unknown corrID")
	}
}

func TestFindSubscriptionNotReady(t *testing.T) {
	c := &Conductor{
		publications:  make(map[int64]*publicationState),
		subscriptions: make(map[int64]*subscriptionState),
	}

	c.subscriptions[1] = &subscriptionState{correlationID: 1, ready: false}
	if c.FindSubscription(1) != nil {
		t.Error("should return nil when not ready")
	}
}

func TestOnUnavailableImage(t *testing.T) {
	c := &Conductor{
		publications:  make(map[int64]*publicationState),
		subscriptions: make(map[int64]*subscriptionState),
	}

	subRegID := int64(5)
	c.subscriptions[subRegID] = &subscriptionState{
		correlationID: subRegID,
		ready:         true,
		images: []*Image{
			{CorrelationID: 10, SessionID: 1},
			{CorrelationID: 20, SessionID: 2},
		},
	}

	c.onUnavailableImage(unavailableImageReply(10, subRegID))

	c.mu.Lock()
	defer c.mu.Unlock()
	sub := c.subscriptions[subRegID]
	if len(sub.images) != 1 {
		t.Errorf("expected 1 image remaining, got %d", len(sub.images))
	}
	if sub.images[0].CorrelationID != 20 {
		t.Errorf("wrong image remaining: corrID=%d", sub.images[0].CorrelationID)
	}
}

// TestConductorAddPublication verifies the shared path adds an entry to
// publications, returns a positive correlation ID, and routes through
// CmdAddPublication (sanity-check before the exclusive variant test).
func TestConductorAddPublication(t *testing.T) {
	rb := newTestRingBuffer(4096)
	c := &Conductor{
		proxy:         NewDriverProxy(rb, 42),
		publications:  make(map[int64]*publicationState),
		subscriptions: make(map[int64]*subscriptionState),
	}

	corrID := c.AddPublication("aeron:ipc", 101)
	if corrID < 0 {
		t.Fatalf("AddPublication returned %d", corrID)
	}

	c.mu.Lock()
	state, ok := c.publications[corrID]
	c.mu.Unlock()
	if !ok {
		t.Fatalf("publications map missing entry for corrID=%d", corrID)
	}
	if state.channel != "aeron:ipc" || state.streamID != 101 {
		t.Errorf("publication state wrong: channel=%q streamID=%d", state.channel, state.streamID)
	}

	// Verify the command that was written to the ring buffer was
	// CmdAddPublication, not CmdAddExclusivePublication.
	if cmd := peekFirstCommandType(t, rb); cmd != CmdAddPublication {
		t.Errorf("expected CmdAddPublication (0x%x), got 0x%x", CmdAddPublication, cmd)
	}
}

// TestConductorAddExclusivePublication verifies the exclusive variant
// adds an entry to the same publications map (so the response handler in
// the RespOnPublication / RespOnExclusivePublication branch can find it)
// and that the underlying driver command is CmdAddExclusivePublication
// rather than CmdAddPublication.
func TestConductorAddExclusivePublication(t *testing.T) {
	rb := newTestRingBuffer(4096)
	c := &Conductor{
		proxy:         NewDriverProxy(rb, 42),
		publications:  make(map[int64]*publicationState),
		subscriptions: make(map[int64]*subscriptionState),
	}

	corrID := c.AddExclusivePublication("aeron:ipc?term-length=128k", 102)
	if corrID < 0 {
		t.Fatalf("AddExclusivePublication returned %d", corrID)
	}

	c.mu.Lock()
	state, ok := c.publications[corrID]
	c.mu.Unlock()
	if !ok {
		t.Fatalf("publications map missing entry for corrID=%d", corrID)
	}
	if state.channel != "aeron:ipc?term-length=128k" || state.streamID != 102 {
		t.Errorf("publication state wrong: channel=%q streamID=%d", state.channel, state.streamID)
	}

	if cmd := peekFirstCommandType(t, rb); cmd != CmdAddExclusivePublication {
		t.Errorf("expected CmdAddExclusivePublication (0x%x), got 0x%x",
			CmdAddExclusivePublication, cmd)
	}
}

// Aeron.AddExclusivePublication wraps Conductor.AddExclusivePublication
// + Conductor.DoWork polling. DoWork dereferences the broadcast
// receiver, so any meaningful unit test needs a live media driver to
// stand it up. The wrapper is consequently covered by integration
// (loadtester end-to-end) the same way Aeron.AddPublication is — see
// TestConductorAddExclusivePublication for the deepest unit coverage of
// the new code path.

// peekFirstCommandType reads the msgTypeID field of the first record in
// the ring buffer. Used to assert the right driver command was sent.
// The ring-buffer record layout is [int32 recordLength][int32 msgTypeID][bytes],
// so msgTypeID lives at offset 4 of the buffer's data area (index 0).
func peekFirstCommandType(t *testing.T, rb *ManyToOneRingBuffer) int32 {
	t.Helper()
	if rb.buffer.GetInt32(0) <= 0 {
		t.Fatal("ring buffer was empty — no command written")
	}
	return rb.buffer.GetInt32(4)
}

// encodeErrorResponse builds a RespOnError message per
// io.aeron.command.ErrorResponseFlyweight.
func encodeErrorResponse(corrID int64, errCode int32, errMsg string) []byte {
	msg := make([]byte, 16+len(errMsg))
	binary.LittleEndian.PutUint64(msg[0:], uint64(corrID))
	binary.LittleEndian.PutUint32(msg[8:], uint32(errCode))
	binary.LittleEndian.PutUint32(msg[12:], uint32(len(errMsg)))
	copy(msg[16:], errMsg)
	return msg
}

func TestOnErrorFailsPendingAdd(t *testing.T) {
	tests := []struct {
		name string
		add  func(c *Conductor) int64
	}{
		{"publication", func(c *Conductor) int64 { return c.AddPublication("aeron:ipc", 101) }},
		{"exclusive publication", func(c *Conductor) int64 { return c.AddExclusivePublication("aeron:ipc", 101) }},
		{"subscription", func(c *Conductor) int64 { return c.AddSubscription("aeron:ipc", 101) }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &Conductor{
				proxy:         NewDriverProxy(newTestRingBuffer(4096), 42),
				publications:  make(map[int64]*publicationState),
				subscriptions: make(map[int64]*subscriptionState),
			}

			corrID := tc.add(c)
			if corrID < 0 {
				t.Fatalf("add returned %d", corrID)
			}
			if err := c.pendingError(corrID); err != nil {
				t.Fatalf("pendingError before rejection: got %v, want nil", err)
			}

			driverMsg := "invalid channel: no such network interface"
			msg := encodeErrorResponse(corrID, 1 /* INVALID_CHANNEL */, driverMsg)
			c.onDriverMessage(RespOnError, msg, 0, int32(len(msg)))

			err := c.pendingError(corrID)
			if err == nil {
				t.Fatal("pendingError after rejection: got nil, want error")
			}
			var regErr *RegistrationError
			if !errors.As(err, &regErr) {
				t.Fatalf("error type: got %T, want *RegistrationError", err)
			}
			if regErr.CorrelationID != corrID || regErr.Code != 1 || regErr.Message != driverMsg {
				t.Errorf("RegistrationError fields: got %+v", regErr)
			}
			if !strings.Contains(err.Error(), "INVALID_CHANNEL") || !strings.Contains(err.Error(), driverMsg) {
				t.Errorf("error text missing code name or driver message: %q", err.Error())
			}

			// An unrelated correlation ID must be unaffected.
			if err := c.pendingError(corrID + 1000); err != nil {
				t.Errorf("pendingError for unrelated corrID: got %v, want nil", err)
			}
		})
	}
}

func TestOnClientTimeout(t *testing.T) {
	newConductor := func() *Conductor {
		return &Conductor{
			clientID:      42,
			publications:  make(map[int64]*publicationState),
			subscriptions: make(map[int64]*subscriptionState),
		}
	}
	encodeClientTimeout := func(clientID int64) []byte {
		msg := make([]byte, 8)
		binary.LittleEndian.PutUint64(msg[0:], uint64(clientID))
		return msg
	}

	t.Run("other client's timeout is ignored", func(t *testing.T) {
		c := newConductor()
		msg := encodeClientTimeout(7)
		c.onDriverMessage(RespOnClientTimeout, msg, 0, int32(len(msg)))

		if c.isTerminated() {
			t.Error("conductor terminated by another client's timeout")
		}
		if err := c.FatalError(); err != nil {
			t.Errorf("FatalError: got %v, want nil", err)
		}
	})

	t.Run("own timeout terminates the client", func(t *testing.T) {
		c := newConductor()
		msg := encodeClientTimeout(42)
		c.onDriverMessage(RespOnClientTimeout, msg, 0, int32(len(msg)))

		if !c.isTerminated() {
			t.Fatal("conductor not terminated by own client timeout")
		}
		var timeoutErr *ClientTimeoutError
		if err := c.FatalError(); !errors.As(err, &timeoutErr) {
			t.Fatalf("FatalError: got %v, want *ClientTimeoutError", err)
		}

		// Offers on the terminated client's publications must return Closed.
		lb := newInMemLogBuffers(offerTestTermLen)
		pub := newInMemPublication(lb, 7, 1001)
		pub.conductor = c
		if got, _ := pub.Offer(make([]byte, 8)); got != Closed {
			t.Errorf("Offer after client timeout: got %d, want Closed", got)
		}
	})
}

func TestCheckDriverLiveness(t *testing.T) {
	const timeoutMs = int64(10_000)
	nowMs := int64(1_000_000)

	tests := []struct {
		name        string
		cnc         *MappedCnc
		heartbeatMs int64
		wantErr     bool
	}{
		{name: "nil cnc passes", cnc: nil},
		{name: "fresh heartbeat passes", cnc: newInMemCnc(1), heartbeatMs: nowMs - 500},
		{name: "heartbeat at timeout boundary passes", cnc: newInMemCnc(1), heartbeatMs: nowMs - timeoutMs},
		{name: "stale heartbeat fails", cnc: newInMemCnc(1), heartbeatMs: nowMs - timeoutMs - 1, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &Conductor{cnc: tc.cnc, driverTimeoutNs: timeoutMs * 1_000_000}
			if tc.cnc != nil {
				setInMemDriverHeartbeat(tc.cnc, tc.heartbeatMs)
			}

			err := c.checkDriverLiveness(nowMs)
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("checkDriverLiveness: got %v, want nil", err)
				}
				return
			}
			var timeoutErr *DriverTimeoutError
			if !errors.As(err, &timeoutErr) {
				t.Fatalf("error type: got %T (%v), want *DriverTimeoutError", err, err)
			}
			if timeoutErr.HeartbeatAgeMs != nowMs-tc.heartbeatMs || timeoutErr.TimeoutMs != timeoutMs {
				t.Errorf("DriverTimeoutError fields: got %+v", timeoutErr)
			}
		})
	}
}

func TestDoWorkTerminatesOnStaleDriverHeartbeat(t *testing.T) {
	c, _ := newInMemConductor(42)
	setInMemDriverHeartbeat(c.cnc, time.Now().UnixMilli()-c.driverTimeoutNs/1_000_000-1)

	c.DoWork()

	if !c.isTerminated() {
		t.Fatal("conductor not terminated by stale driver heartbeat")
	}
	var timeoutErr *DriverTimeoutError
	if err := c.FatalError(); !errors.As(err, &timeoutErr) {
		t.Fatalf("FatalError: got %v, want *DriverTimeoutError", err)
	}

	lb := newInMemLogBuffers(offerTestTermLen)
	pub := newInMemPublication(lb, 7, 1001)
	pub.conductor = c
	if got, _ := pub.Offer(make([]byte, 8)); got != Closed {
		t.Errorf("Offer after driver timeout: got %d, want Closed", got)
	}
}

func TestOnAvailableImageParsesSourceIdentity(t *testing.T) {
	// onAvailableImage maps the log file, so back the message with a real
	// (temp) file shaped like a driver log buffer.
	const termLen = int32(4 * 1024)
	logFile := filepath.Join(t.TempDir(), "image.logbuffer")
	if err := os.WriteFile(logFile, make([]byte, int(PartitionCount*termLen)+LogMetaDataLength), 0o644); err != nil {
		t.Fatal(err)
	}

	c := &Conductor{
		publications:  make(map[int64]*publicationState),
		subscriptions: make(map[int64]*subscriptionState),
	}
	subRegID := int64(5)
	c.subscriptions[subRegID] = &subscriptionState{correlationID: subRegID, ready: true}

	// Craft an ImageBuffersReady message (io.aeron.command.
	// ImageBuffersReadyFlyweight): the source identity is a length-prefixed
	// ASCII string whose length prefix sits int-aligned after the log file
	// name.
	sourceIdentity := "aeron:udp?endpoint=192.168.0.7:40456"
	srcOff := 32 + int(align(int32(len(logFile)), 4))
	msg := make([]byte, srcOff+4+len(sourceIdentity))
	binary.LittleEndian.PutUint64(msg[0:], uint64(77))            // correlationID
	binary.LittleEndian.PutUint32(msg[8:], uint32(9))             // sessionID
	binary.LittleEndian.PutUint32(msg[12:], uint32(1001))         // streamID
	binary.LittleEndian.PutUint64(msg[16:], uint64(subRegID))     // subscriptionRegistrationID
	binary.LittleEndian.PutUint32(msg[24:], ^uint32(0))           // subscriberPositionID = -1
	binary.LittleEndian.PutUint32(msg[28:], uint32(len(logFile))) // logFileName length
	copy(msg[32:], logFile)                                       // logFileName
	binary.LittleEndian.PutUint32(msg[srcOff:], uint32(len(sourceIdentity)))
	copy(msg[srcOff+4:], sourceIdentity)

	c.onDriverMessage(RespOnAvailableImage, msg, 0, int32(len(msg)))

	c.mu.Lock()
	defer c.mu.Unlock()
	sub := c.subscriptions[subRegID]
	if len(sub.images) != 1 {
		t.Fatalf("images: got %d, want 1", len(sub.images))
	}
	img := sub.images[0]
	t.Cleanup(func() {
		if err := img.LogBuffers.Close(); err != nil {
			t.Errorf("close image log buffers: %v", err)
		}
	})
	if img.SourceIdentity != sourceIdentity {
		t.Errorf("SourceIdentity: got %q, want %q", img.SourceIdentity, sourceIdentity)
	}
	if img.CorrelationID != 77 || img.SessionID != 9 {
		t.Errorf("image identity fields: got corrID=%d sessionID=%d", img.CorrelationID, img.SessionID)
	}
}

func TestOnNewPublicationShortMessage(t *testing.T) {
	c := &Conductor{
		publications:  make(map[int64]*publicationState),
		subscriptions: make(map[int64]*subscriptionState),
	}
	// Should not panic on short messages
	c.onNewPublication(make([]byte, 10))
	c.onSubscriptionReady(make([]byte, 5))
	c.onError(make([]byte, 5))
	c.onAvailableImage(make([]byte, 10))
	c.onUnavailableImage(make([]byte, 10))
}

// DoWork may be called from several goroutines (a poll loop and an Add* call
// that waits on the driver, say). Run with -race.
func TestConductorDoWorkIsSafeFromSeveralGoroutines(t *testing.T) {
	c, _ := newInMemConductor(42)
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20000; i++ {
				c.DoWork()
			}
		}()
	}
	wg.Wait()
}

// Close waits for a DoWork in progress, and DoWork does nothing once closed.
func TestConductorCloseRacesWithDoWorkSafely(t *testing.T) {
	c, _ := newInMemConductor(42)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 20000; i++ {
			c.DoWork()
		}
	}()
	go func() {
		defer wg.Done()
		_ = c.Close()
	}()
	wg.Wait()

	if got := c.DoWork(); got != 0 {
		t.Fatalf("DoWork after Close returned %d", got)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// A publication must not be visible as ready before its log buffers are
// mapped. FindPublication is polled from another goroutine while the driver's
// reply is handled, as when DoWork runs in the background during AddPublication.
func TestOnNewPublicationReadyImpliesLogBuffers(t *testing.T) {
	const termLen = 64 * 1024
	logFile := filepath.Join(t.TempDir(), "pub.logbuffer")
	if err := os.WriteFile(logFile, make([]byte, 3*termLen+LogMetaDataLength), 0o600); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 200; i++ {
		c := &Conductor{
			publications:  make(map[int64]*publicationState),
			subscriptions: make(map[int64]*subscriptionState),
		}
		const corrID = int64(42)
		c.publications[corrID] = &publicationState{correlationID: corrID}

		msg := make([]byte, 36+len(logFile))
		binary.LittleEndian.PutUint64(msg[0:], uint64(corrID))
		binary.LittleEndian.PutUint32(msg[32:], uint32(len(logFile)))
		copy(msg[36:], logFile)

		// Look at the log buffers the instant the state is first seen ready,
		// not afterwards, when the handler has long finished.
		unmapped := make(chan bool, 1)
		go func() {
			for {
				if st := c.FindPublication(corrID); st != nil {
					c.mu.Lock()
					unmapped <- st.logBuffers == nil
					c.mu.Unlock()
					return
				}
			}
		}()
		c.onNewPublication(msg)

		if <-unmapped {
			t.Fatalf("iteration %d: publication was ready before its log buffers were mapped", i)
		}
		c.publications[corrID].logBuffers.Close()
	}
}

func TestOnNewPublicationMapFailureIsNotReady(t *testing.T) {
	c := &Conductor{
		publications:  make(map[int64]*publicationState),
		subscriptions: make(map[int64]*subscriptionState),
	}
	const corrID = int64(7)
	c.publications[corrID] = &publicationState{correlationID: corrID}

	missing := filepath.Join(t.TempDir(), "absent.logbuffer")
	msg := make([]byte, 36+len(missing))
	binary.LittleEndian.PutUint64(msg[0:], uint64(corrID))
	binary.LittleEndian.PutUint32(msg[32:], uint32(len(missing)))
	copy(msg[36:], missing)
	c.onNewPublication(msg)

	if c.FindPublication(corrID) != nil {
		t.Error("publication whose log could not be mapped is reported ready")
	}
	if c.pendingError(corrID) == nil {
		t.Error("map failure not recorded against the pending add")
	}
}

// A publication and the image of a subscription on the same stream use the
// same log file; the client maps it once and unmaps it when both are done.
func TestLogBuffersAreSharedAndReferenceCounted(t *testing.T) {
	logFile := filepath.Join(t.TempDir(), "shared.logbuffer")
	if err := os.WriteFile(logFile, make([]byte, 3*64*1024+LogMetaDataLength), 0o600); err != nil {
		t.Fatal(err)
	}
	c := &Conductor{}

	a, err := c.acquireLog(logFile)
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.acquireLog(logFile)
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatal("the same log file was mapped twice")
	}

	c.releaseLog(a)
	if a.data == nil {
		t.Fatal("log unmapped while a reference was still held")
	}
	c.releaseLog(b)
	if a.data != nil {
		t.Error("log still mapped after the last reference was released")
	}
	if len(c.logs) != 0 {
		t.Errorf("cache still holds %d entries", len(c.logs))
	}

	// After the last release a new acquire maps afresh.
	d, err := c.acquireLog(logFile)
	if err != nil {
		t.Fatal(err)
	}
	if d == a {
		t.Error("a released mapping was handed out again")
	}
	c.releaseLog(d)
}

// A log whose reference is given up stays mapped for the linger period, so a
// goroutine still using it does not fault, and is unmapped after.
func TestLingeringLogIsUnmappedOnlyAfterTheLinger(t *testing.T) {
	logFile := filepath.Join(t.TempDir(), "linger.logbuffer")
	if err := os.WriteFile(logFile, make([]byte, 3*64*1024+LogMetaDataLength), 0o600); err != nil {
		t.Fatal(err)
	}
	c := &Conductor{}
	lb, err := c.acquireLog(logFile)
	if err != nil {
		t.Fatal(err)
	}

	c.lingerLog(lb)
	c.reapLingering(time.Now().UnixNano())
	if lb.data == nil {
		t.Fatal("log unmapped before its linger ran out")
	}
	// Still usable.
	_ = lb.Term(0).GetInt32(0)

	c.reapLingering(time.Now().UnixNano() + resourceLingerNs + 1)
	if lb.data != nil {
		t.Error("log still mapped after its linger ran out")
	}
	if len(c.lingering) != 0 {
		t.Errorf("%d entries still lingering", len(c.lingering))
	}
}

// Closing a publication gives up its reference once; closing the conductor
// afterwards must not release it again.
func TestPublicationCloseReleasesItsLogOnce(t *testing.T) {
	logFile := filepath.Join(t.TempDir(), "pub.logbuffer")
	if err := os.WriteFile(logFile, make([]byte, 3*64*1024+LogMetaDataLength), 0o600); err != nil {
		t.Fatal(err)
	}
	c := &Conductor{}
	lb, err := c.acquireLog(logFile)
	if err != nil {
		t.Fatal(err)
	}
	other, _ := c.acquireLog(logFile) // e.g. the image of a subscription on the same stream
	st := &publicationState{logBuffers: lb}

	c.lingerPublicationLog(st)
	c.lingerPublicationLog(st) // a second Close or Conductor.Close must be a no-op
	c.reapLingering(time.Now().UnixNano() + resourceLingerNs + 1)

	if lb.data == nil {
		t.Fatal("log unmapped while the image still held it: the publication released twice")
	}
	c.releaseLog(other)
	if lb.data != nil {
		t.Error("log still mapped after both references were released")
	}
}

// newClosablePublication builds a connected publication on a conductor whose
// Close unmaps its log, as Aeron.Close does.
func newClosablePublication(t *testing.T) (*Conductor, *Publication, *ManyToOneRingBuffer) {
	t.Helper()
	c, _ := newInMemConductor(42)
	toDriver := newTestRingBuffer(4096)
	c.proxy = NewDriverProxy(toDriver, 42)
	lb, err := c.acquireLog(writeLogFile(t, 64*1024))
	if err != nil {
		t.Fatal(err)
	}
	lb.Meta().PutInt32Ordered(MetaIsConnectedOff, 1)
	st := &publicationState{correlationID: 9, registrationID: 9, logBuffers: lb, posLimitCounterID: -1, ready: true}
	c.publications[9] = st
	p := newPublication(c, st)
	if r, err := p.Offer([]byte("before close")); err != nil || r <= 0 {
		t.Fatalf("setup offer: %d, %v", r, err)
	}
	return c, p, toDriver
}

// Close unmaps the logs of publications the caller has not closed. Offering on
// one afterwards must report Closed, not write to the unmapped log.
func TestOfferAfterConductorCloseReturnsClosed(t *testing.T) {
	c, p, toDriver := newClosablePublication(t)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	if p.IsConnected() {
		t.Error("publication reports connected after Close")
	}
	if r, err := p.Offer([]byte("after close")); r != Closed || err != nil {
		t.Errorf("Offer after Close = %d, %v; want Closed, nil", r, err)
	}
	if r, err := p.OfferParts([]byte("after"), []byte("close")); r != Closed || err != nil {
		t.Errorf("OfferParts after Close = %d, %v; want Closed, nil", r, err)
	}
	if _, r, err := p.TryClaim(8); r != Closed || err != nil {
		t.Errorf("TryClaim after Close = %d, %v; want Closed, nil", r, err)
	}

	// Closing the publication must not write to the driver through the CnC
	// file the conductor has closed.
	tail := toDriver.TailPosition()
	p.Close()
	if toDriver.TailPosition() != tail {
		t.Error("Publication.Close after Conductor.Close wrote to the driver")
	}
}

// An offering goroutine sees Closed once another closes the conductor. Run
// with -race.
func TestOfferRacingConductorCloseStopsWithClosed(t *testing.T) {
	c, p, _ := newClosablePublication(t)
	msg := make([]byte, 64)
	started := make(chan struct{})
	done := make(chan int64)
	go func() {
		close(started)
		for {
			r, err := p.Offer(msg)
			if err != nil {
				t.Errorf("Offer: %v", err)
			}
			if r == Closed {
				done <- r
				return
			}
		}
	}()
	<-started
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if r := <-done; r != Closed {
		t.Errorf("offering goroutine stopped with %d, want Closed", r)
	}
}

// newClosableSubscription builds a subscription with one image on a
// conductor whose Close unmaps the image's log, as Aeron.Close does.
func newClosableSubscription(t *testing.T) (*Conductor, *Subscription, *ManyToOneRingBuffer) {
	t.Helper()
	c, _ := newInMemConductor(42)
	toDriver := newTestRingBuffer(4096)
	c.proxy = NewDriverProxy(toDriver, 42)
	lb, err := c.acquireLog(writeLogFile(t, 64*1024))
	if err != nil {
		t.Fatal(err)
	}
	st := &subscriptionState{correlationID: 5, streamID: 1, ready: true,
		images: []*Image{{SessionID: 1, LogBuffers: lb, SubscriberPos: -1}}}
	st.publishImages()
	c.subscriptions[5] = st
	return c, newSubscription(c, 5, st), toDriver
}

// Close releases the image logs of subscriptions the caller has not closed.
// Polling or closing one afterwards must not touch the unmapped log or CnC
// file, nor release the logs a second time.
func TestSubscriptionAfterConductorClose(t *testing.T) {
	c, sub, toDriver := newClosableSubscription(t)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	if n := sub.Poll(func([]byte, *Header) {}, 10); n != 0 {
		t.Errorf("Poll after Close read %d fragments", n)
	}
	tail := toDriver.TailPosition()
	sub.Close()
	if toDriver.TailPosition() != tail {
		t.Error("Subscription.Close after Conductor.Close wrote to the driver")
	}
	if len(c.lingering) != 0 {
		t.Errorf("Subscription.Close after Conductor.Close released %d logs again", len(c.lingering))
	}
}

// A handler may close the client while a poll is under way (a cluster
// listener closing the cluster, say). The poll goes on reading the image
// after the handler returns, so the log must still be mapped.
func TestConductorCloseFromInsidePollHandler(t *testing.T) {
	c, sub, _ := newClosableSubscription(t)
	img := (*sub.state.snapshot.Load())[0]
	pub := newInMemPublication(img.LogBuffers, 1, 1)
	pub.logBuffers.Meta().PutInt32Ordered(MetaIsConnectedOff, 1)
	for i := 0; i < 3; i++ {
		if r, err := pub.Offer([]byte("message")); err != nil || r <= 0 {
			t.Fatalf("setup offer %d: %d, %v", i, r, err)
		}
	}

	n := sub.Poll(func([]byte, *Header) {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	}, 10)
	if n != 3 {
		t.Errorf("Poll read %d fragments, want 3", n)
	}
}

// Close keeps the logs mapped through the linger, then unmaps them.
func TestConductorCloseUnmapsLogsAfterLinger(t *testing.T) {
	defer func(d time.Duration) { closeLinger = d }(closeLinger)
	closeLinger = 20 * time.Millisecond

	c, _, _ := newClosablePublication(t)
	mapped := func() int {
		c.logsMu.Lock()
		defer c.logsMu.Unlock()
		return len(c.logs)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if mapped() != 1 {
		t.Fatal("log unmapped at once by Close")
	}
	deadline := time.Now().Add(5 * time.Second)
	for mapped() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("log still mapped long after the linger")
		}
		time.Sleep(time.Millisecond)
	}
}

// The error handler may close the client, as a cluster listener closing the
// cluster from OnError does. Errors found inside DoWork used to reach it
// while DoWork held the lock Close waits for.
func TestErrorHandlerMayCloseTheClient(t *testing.T) {
	c, bcast := newInMemConductor(42)
	var got []error
	c.errorHandler = func(err error) {
		got = append(got, err)
		_ = c.Close()
	}
	bcast.transmit(RespOnClientTimeout, binary.LittleEndian.AppendUint64(nil, 42))

	done := make(chan struct{})
	go func() {
		c.DoWork()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("DoWork deadlocked: the error handler could not close the client")
	}
	if len(got) != 1 || !errors.As(got[0], new(*ClientTimeoutError)) {
		t.Errorf("handler got %v, want one ClientTimeoutError", got)
	}
	if !c.closed.Load() {
		t.Error("client not closed")
	}
}

// Adding to a closed client fails at once, without touching the CnC file,
// which is unmapped once the close linger is over.
func TestAddAfterCloseFails(t *testing.T) {
	c, _ := newInMemConductor(42)
	toDriver := newTestRingBuffer(4096)
	c.proxy = NewDriverProxy(toDriver, 42)
	a := &Aeron{conductor: c}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	tail := toDriver.TailPosition()

	start := time.Now()
	if _, err := a.AddSubscription("aeron:ipc", 1); err == nil {
		t.Error("AddSubscription on a closed client succeeded")
	}
	if time.Since(start) > time.Second {
		t.Errorf("AddSubscription on a closed client took %v", time.Since(start))
	}
	if toDriver.TailPosition() != tail {
		t.Error("AddSubscription on a closed client wrote to the driver")
	}
}

// An add that fails (timed out, or rejected by the driver) leaves no pending
// state behind, and a reply that arrives after it gave up maps nothing.
func TestFailedAddLeavesNoState(t *testing.T) {
	defer PublicationWaitTimeoutForTesting(PublicationWaitTimeoutForTesting(50 * time.Millisecond))
	c, bcast := newInMemConductor(42)
	toDriver := newTestRingBuffer(4096)
	c.proxy = NewDriverProxy(toDriver, 42)
	a := &Aeron{conductor: c}

	corrID := toDriver.NextCorrelationID() + 1
	if _, err := a.AddPublication("aeron:ipc", 1); err == nil {
		t.Fatal("AddPublication with no driver reply succeeded")
	}
	if len(c.publications) != 0 {
		t.Errorf("%d publication states left by a timed-out add", len(c.publications))
	}
	c.onNewPublication(publicationReply(corrID, writeLogFile(t, 64*1024)))
	if len(c.logs) != 0 || len(c.publications) != 0 {
		t.Errorf("late reply kept %d logs and %d publication states", len(c.logs), len(c.publications))
	}

	corrID = toDriver.NextCorrelationID() + 1
	reject := binary.LittleEndian.AppendUint64(nil, uint64(corrID))
	reject = binary.LittleEndian.AppendUint32(reject, 1)
	reject = binary.LittleEndian.AppendUint32(reject, 0)
	bcast.transmit(RespOnError, reject)
	if _, err := a.AddSubscription("aeron:ipc", 1); err == nil {
		t.Fatal("rejected AddSubscription succeeded")
	}
	if len(c.subscriptions) != 0 {
		t.Errorf("%d subscription states left by a rejected add", len(c.subscriptions))
	}
}

// A caller that spins on DoWork must not pay for a clock read on every call,
// but a slow caller must not wait clockEveryNCalls calls for its keepalive.
func TestDoWorkReadsClockOnlyEveryNCallsWhenCallsAreFast(t *testing.T) {
	c, _ := newInMemConductor(43)
	c.keepaliveInterNs = int64(time.Hour) // any call is fast against this
	c.DoWork()                            // first call reads the clock
	c.DoWork()                            // second sees the gap was short
	if c.clockEvery != clockEveryNCalls {
		t.Fatalf("clockEvery = %d after fast calls, want %d", c.clockEvery, clockEveryNCalls)
	}

	last := c.lastClockNs
	for i := 1; i < clockEveryNCalls; i++ {
		c.DoWork()
	}
	if c.lastClockNs != last {
		t.Fatalf("clock read before %d calls had passed", clockEveryNCalls)
	}
	c.DoWork()
	if c.lastClockNs == last {
		t.Fatal("clock not read after clockEveryNCalls calls")
	}
}

func TestDoWorkReadsClockEveryCallWhenCallsAreSlow(t *testing.T) {
	c, _ := newInMemConductor(44)
	c.keepaliveInterNs = 1 // any call is slow against this
	c.DoWork()
	c.DoWork()
	if c.clockEvery != 1 {
		t.Fatalf("clockEvery = %d after slow calls, want 1", c.clockEvery)
	}
	last := c.lastClockNs
	time.Sleep(time.Millisecond)
	c.DoWork()
	if c.lastClockNs == last {
		t.Fatal("a slow caller's call did not read the clock")
	}
}
