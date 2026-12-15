package aergo

import (
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Conductor manages the lifecycle of publications and subscriptions
// by communicating with the Aeron media driver via shared memory.
type Conductor struct {
	cnc              *MappedCnc
	proxy            *DriverProxy
	broadcastRecv    *CopyBroadcastReceiver
	lappedReported   int64 // laps of broadcastRecv already reported
	clientID         int64
	driverTimeoutNs  int64
	keepaliveInterNs int64
	lastKeepaliveNs  int64
	// The clock is read on one doWork call in clockEvery, not on every call.
	// sinceClock counts the calls since the last read and lastClockNs is when
	// that was. A zero clockEvery reads the clock on every call. All guarded
	// by workMu.
	clockEvery  uint32
	sinceClock  uint32
	lastClockNs int64

	heartbeatCounterId int32

	// terminated flips once when the client becomes closed-equivalent (the
	// driver timed out this client, or the driver itself went unresponsive).
	// Offers on this conductor's publications then return Closed and Add*
	// calls fail fast with fatalErr.
	terminated atomic.Bool

	// asyncCommands holds the correlation ids of commands that have no reply of
	// their own (removes) until the driver says they succeeded; an error for one
	// of them is this client's. Guarded by mu.
	asyncCommands map[int64]struct{}

	// workMu serialises DoWork and Close, which share the driver broadcast
	// receiver, the keepalive state and the mapped CnC file. It plays the part
	// of the client lock in the Java client. DoWork only try-locks it, so a
	// poll loop never waits on another goroutine; Close waits for it.
	workMu sync.Mutex

	// closed is set (under workMu) by Close before it unmaps anything. It is
	// atomic because publications read it, without workMu, before they touch
	// their log or the CnC file.
	closed atomic.Bool

	// afterWork holds the user callbacks (the error handler, an unavailable
	// image handler) that DoWork found reason to call. DoWork runs them once
	// it has let go of workMu, so a callback may close the client. Only the
	// goroutine holding workMu touches it.
	afterWork []func()

	// logs caches the mapped log files by path, with a reference count per
	// mapping, as Java's LogBuffers factory does. A publication and the image
	// of a subscription on the same stream (every IPC stream, and any stream
	// both sent and received by this client) share one mapping instead of
	// each faulting in its own copy of the pages.
	logsMu sync.Mutex
	logs   map[string]*LogBuffers

	// lingering holds references that are no longer wanted but are kept for
	// resourceLingerNs first: a goroutine may still be offering to a closed
	// publication or polling an image that has just gone, and unmapping the log
	// under it would fault (Java lingers its resources the same way).
	lingering []lingeringLog

	mu            sync.Mutex
	publications  map[int64]*publicationState
	subscriptions map[int64]*subscriptionState
	errors        []error // the most recent maxRecordedErrors
	errorHandler  func(error)
	fatalErr      error
}

// maxRecordedErrors bounds the conductor's list of recent errors.
const maxRecordedErrors = 64

// resourceLingerNs is how long a released log stays mapped (Java's
// RESOURCE_LINGER_DURATION_DEFAULT_NS).
const resourceLingerNs = 3_000_000_000

// closeLinger is how long Close keeps the logs and the CnC file mapped. A
// variable only so tests need not wait for it.
var closeLinger = time.Duration(resourceLingerNs)

type lingeringLog struct {
	lb         *LogBuffers
	deadlineNs int64
}

type publicationState struct {
	correlationID     int64
	exclusive         bool // added with AddExclusivePublication: one writer, see Publication
	registrationID    int64
	channel           string
	streamID          int32
	logBuffersPath    string
	sessionID         int32
	posLimitCounterID int32
	channelStatusID   int32
	ready             bool
	logBuffers        *LogBuffers
	// err records the driver's rejection (RespOnError) of the add command so
	// the pending AddPublication/AddExclusivePublication call fails with it.
	err error

	// logReleased is set by whoever gives up this state's reference to its log
	// (Publication.Close, or Conductor.Close if it never was), so it is
	// released exactly once.
	logReleased atomic.Bool
}

type subscriptionState struct {
	correlationID   int64
	channel         string
	streamID        int32
	channelStatusID int32
	ready           bool
	images          []*Image // guarded by Conductor.mu
	// err records the driver's rejection (RespOnError) of the add command so
	// the pending AddSubscription call fails with it.
	err error

	// onUnavailable, if set, is told the session ID of each image that goes
	// away. Guarded by Conductor.mu.
	onUnavailable func(sessionID int32)

	// snapshot is an immutable copy of images that Subscription.Poll reads
	// without taking any lock, as Java's Subscription reads its volatile
	// image array. It is replaced, never modified, whenever images changes.
	snapshot atomic.Pointer[[]*Image]
}

// publishImages makes the current images visible to Poll. The caller holds
// Conductor.mu (or owns the state exclusively, as a fixture does).
func (s *subscriptionState) publishImages() {
	snap := make([]*Image, len(s.images))
	copy(snap, s.images)
	s.snapshot.Store(&snap)
}

// Image represents a subscription's connection to a publication.
type Image struct {
	SessionID          int32
	CorrelationID      int64
	LogBuffers         *LogBuffers
	SubscriberPos      int32 // driver-allocated subscriber position counter ID
	JoinPosition       int64
	SourceIdentity     string
	subscriberPosition int64 // current read position (internal)

	// corruptReported is the position (plus one) of the corrupt frame already
	// reported to the error handler, so a stalled subscriber reports it once.
	corruptReported int64

	// counterValues is the driver's counter values buffer. The subscriber
	// position counter at SubscriberPos must be updated on every position
	// advance so the driver's flow control sees this subscriber consuming;
	// otherwise the publication stalls at joinPosition + termLength/2.
	counterValues *AtomicBuffer
}

// updatePosition records a new subscriber position and publishes it to the
// driver's subscriber position counter with an ordered store. A nil counter
// values buffer or negative counter ID (in-memory tests) skips the counter
// write; the internal position still advances.
func (img *Image) updatePosition(position int64) {
	img.subscriberPosition = position
	if img.counterValues != nil && img.SubscriberPos >= 0 {
		img.counterValues.PutInt64Ordered(img.SubscriberPos*CounterValueLength, position)
	}
}

// Context holds configuration for the client conductor.
type Context struct {
	AeronDir         string
	DriverTimeoutMs  int64
	KeepaliveInterMs int64

	// ErrorHandler, if set, is called with errors the client finds but has no
	// caller to return to: a driver rejection, a log that cannot be mapped, a
	// corrupt frame, a driver or client timeout. See WithErrorHandler.
	ErrorHandler func(error)

	// UseConductorAgentInvoker, when true, starts no conductor goroutine: the
	// caller drives the client by calling Aeron.DoWork. It is Java's
	// Aeron.Context.useConductorAgentInvoker. The default is false: Connect
	// starts a goroutine that calls DoWork, as Java's AgentRunner does.
	UseConductorAgentInvoker bool

	// IdleStrategy paces the conductor goroutine between DoWork calls. Nil
	// means sleep ConductorIdleSleep after a call that found no work, as
	// Java's default (a 16 ms SleepingMillisIdleStrategy) does. Ignored with
	// UseConductorAgentInvoker.
	IdleStrategy IdleStrategy
}

// ConductorIdleSleep is how long the default conductor goroutine sleeps after
// a DoWork that found nothing to do. It is Java's aeron.client.idle.sleep.duration
// default. The conductor is not on the path of messages: Offer and Poll read and
// write the log buffers directly. This only bounds how soon the client sees a
// new image or a reply from the driver, and the keepalive is sent every 500 ms.
const ConductorIdleSleep = 16 * time.Millisecond

// DefaultContext returns sensible defaults.
func DefaultContext() Context {
	return Context{
		DriverTimeoutMs:  10000,
		KeepaliveInterMs: 500,
	}
}

// NewConductor creates a new conductor connected to the media driver.
func NewConductor(cfg Context) (*Conductor, error) {
	cnc, err := MapCnc(cfg.AeronDir)
	if err != nil {
		return nil, fmt.Errorf("map cnc: %w", err)
	}

	toDriverRB, err := NewManyToOneRingBuffer(cnc.ToDriverBuffer)
	if err != nil {
		cnc.Close()
		return nil, fmt.Errorf("to-driver ring buffer: %w", err)
	}
	if err := CheckBroadcastBufferLength(cnc.ToClientsBuffer.Capacity()); err != nil {
		cnc.Close()
		return nil, fmt.Errorf("to-clients broadcast buffer: %w", err)
	}

	clientID := toDriverRB.NextCorrelationID()

	broadcastReceiver := NewBroadcastReceiver(cnc.ToClientsBuffer)
	copyReceiver := NewCopyBroadcastReceiver(broadcastReceiver)

	proxy := NewDriverProxy(toDriverRB, clientID)

	c := &Conductor{
		cnc:                cnc,
		proxy:              proxy,
		broadcastRecv:      copyReceiver,
		clientID:           clientID,
		driverTimeoutNs:    cfg.DriverTimeoutMs * 1_000_000,
		keepaliveInterNs:   cfg.KeepaliveInterMs * 1_000_000,
		heartbeatCounterId: -1,
		errorHandler:       cfg.ErrorHandler,
		publications:       make(map[int64]*publicationState),
		subscriptions:      make(map[int64]*subscriptionState),
	}

	return c, nil
}

// ClientID returns the unique client identifier.
func (c *Conductor) ClientID() int64 { return c.clientID }

// Close shuts down the conductor. Publications report Closed and
// subscriptions find no images from then on. The logs and the CnC file are
// unmapped in the background after a linger, so Close does not report an
// unmap error; it returns nil.
func (c *Conductor) Close() error {
	// Wait for a DoWork in progress: it reads the CnC file and the state
	// released below.
	c.workMu.Lock()
	defer c.workMu.Unlock()
	if c.closed.Load() {
		return nil
	}
	c.closed.Store(true)

	c.proxy.ClientClose()

	c.mu.Lock()
	defer c.mu.Unlock()

	var logs []*LogBuffers
	for _, pub := range c.publications {
		if pub.logBuffers != nil && pub.logReleased.CompareAndSwap(false, true) {
			logs = append(logs, pub.logBuffers)
		}
	}
	for _, sub := range c.subscriptions {
		for _, img := range sub.images {
			if img.LogBuffers != nil {
				logs = append(logs, img.LogBuffers)
			}
		}
		// Polls from now on find no image, and a later Subscription.Close
		// finds none to release again.
		sub.images = nil
		sub.publishImages()
	}
	c.logsMu.Lock()
	for _, l := range c.lingering {
		logs = append(logs, l.lb)
	}
	c.lingering = nil
	c.logsMu.Unlock()

	// Nothing is unmapped yet. Another goroutine may be in an Offer or a Poll
	// that passed its closed check just before, and a handler may have closed
	// the client in the middle of a poll that goes on reading the image when
	// it returns. So the logs and the CnC file linger, as a released log does,
	// and are unmapped in the background.
	cnc := c.cnc
	time.AfterFunc(closeLinger, func() {
		for _, lb := range logs {
			c.releaseLog(lb)
		}
		_ = cnc.Close()
	})
	return nil
}

// AddPublication requests a new publication from the media driver.
// Returns a correlationID to track the request.
func (c *Conductor) AddPublication(channel string, streamID int32) int64 {
	corrID := c.proxy.AddPublication(channel, streamID)
	if corrID < 0 {
		return corrID
	}

	c.mu.Lock()
	c.publications[corrID] = &publicationState{
		correlationID: corrID,
		channel:       channel,
		streamID:      streamID,
	}
	c.mu.Unlock()

	return corrID
}

// AddExclusivePublication requests a new exclusive publication from the
// media driver. Exclusive publications give the caller their own private
// log buffer (not shared with other publishers on the same channel/stream),
// which unlocks higher single-publisher throughput because the term
// position is uncontended. The response path is the same as a shared
// publication (the driver responds with RespOnExclusivePublication, which
// the conductor handles identically).
func (c *Conductor) AddExclusivePublication(channel string, streamID int32) int64 {
	corrID := c.proxy.AddExclusivePublication(channel, streamID)
	if corrID < 0 {
		return corrID
	}

	c.mu.Lock()
	c.publications[corrID] = &publicationState{
		correlationID: corrID,
		exclusive:     true,
		channel:       channel,
		streamID:      streamID,
	}
	c.mu.Unlock()

	return corrID
}

// AddSubscription requests a new subscription from the media driver.
func (c *Conductor) AddSubscription(channel string, streamID int32) int64 {
	corrID := c.proxy.AddSubscription(channel, streamID)
	if corrID < 0 {
		return corrID
	}

	c.mu.Lock()
	c.subscriptions[corrID] = &subscriptionState{
		correlationID: corrID,
		channel:       channel,
		streamID:      streamID,
	}
	c.mu.Unlock()

	return corrID
}

// FindPublication returns the publication state for a correlationID.
// Returns nil if not ready yet.
func (c *Conductor) FindPublication(corrID int64) *publicationState {
	c.mu.Lock()
	defer c.mu.Unlock()
	pub := c.publications[corrID]
	if pub != nil && pub.ready {
		return pub
	}
	return nil
}

// FindSubscription returns the subscription state for a correlationID.
func (c *Conductor) FindSubscription(corrID int64) *subscriptionState {
	c.mu.Lock()
	defer c.mu.Unlock()
	sub := c.subscriptions[corrID]
	if sub != nil && sub.ready {
		return sub
	}
	return nil
}

// DoWork processes driver responses and sends keepalives.
// Returns the number of work items processed.
//
// It is safe to call from several goroutines: a call that finds another
// DoWork or Close in progress returns 0 at once and leaves the work to it.
func (c *Conductor) DoWork() int {
	if !c.workMu.TryLock() {
		return 0
	}
	workCount := c.doWork()
	callbacks := c.afterWork
	c.afterWork = nil
	c.workMu.Unlock()

	for _, fn := range callbacks {
		fn()
	}
	return workCount
}

// clockEveryNCalls is how many doWork calls pass between reads of the clock
// when the caller is calling fast.
//
// slowCallDivisor decides what fast is. A window of clockEveryNCalls calls
// should take well under the keepalive interval, or a keepalive could go out
// late. So when the calls average more than keepaliveInterval / (clockEveryNCalls
// * slowCallDivisor), the caller is slow and the clock is read on every call
// until it speeds up. A caller that slows down late is noticed after one window.
const (
	clockEveryNCalls = 64
	slowCallDivisor  = 8
)

// doWork is DoWork's work, done holding workMu.
func (c *Conductor) doWork() int {
	if c.closed.Load() {
		return 0
	}

	workCount := c.broadcastRecv.Receive(c.onDriverMessage, 10)
	if laps := c.broadcastRecv.LappedCount(); laps != c.lappedReported {
		// The driver overwrote messages this client had not read, so replies
		// to its commands may be lost: an add that never completes, say.
		c.lappedReported = laps
		c.reportErrorAfterWork(ErrBroadcastLapped)
	}

	// The keepalive interval is hundreds of milliseconds, but a caller that
	// spins calls doWork millions of times a second, and a clock read costs
	// more than the rest of the call on a host without a fast clock source.
	// So the clock is read on one call in clockEveryNCalls, and on every call
	// when the calls are slow.
	c.sinceClock++
	if c.sinceClock < c.clockEvery {
		return workCount
	}
	now := time.Now().UnixNano()
	if c.lastClockNs != 0 {
		slowCallNs := c.keepaliveInterNs / (clockEveryNCalls * slowCallDivisor)
		if (now-c.lastClockNs)/int64(c.sinceClock) < slowCallNs {
			c.clockEvery = clockEveryNCalls
		} else {
			c.clockEvery = 1
		}
	}
	c.sinceClock = 0
	c.lastClockNs = now
	if now-c.lastKeepaliveNs > c.keepaliveInterNs {
		// Piggyback the driver-liveness check on the keepalive interval
		// (mirrors Java ClientConductor.checkLiveness): a stale driver
		// heartbeat terminates the conductor so Offers return Closed and
		// Add* calls fail fast instead of hanging.
		if !c.terminated.Load() {
			if err := c.checkDriverLiveness(time.Now().UnixMilli()); err != nil {
				c.terminate(err)
			}
		}

		// A terminated client stops talking to the driver, as Java's does. After
		// a client timeout the driver has freed the heartbeat counter, and may
		// have given its slot to another counter, so writing to it would
		// overwrite that one.
		if !c.terminated.Load() {
			c.proxy.SendClientKeepalive()
			c.updateHeartbeat()
		}
		c.reapLingering(now)

		c.lastKeepaliveNs = now
	}

	return workCount
}

func (c *Conductor) onDriverMessage(msgTypeID int32, buffer []byte, offset, length int32) {
	switch msgTypeID {
	case RespOnPublication, RespOnExclusivePublication:
		c.onNewPublication(buffer[offset : offset+length])
	case RespOnSubscription:
		c.onSubscriptionReady(buffer[offset : offset+length])
	case RespOnError:
		c.onError(buffer[offset : offset+length])
	case RespOnAvailableImage:
		c.onAvailableImage(buffer[offset : offset+length])
	case RespOnUnavailableImage:
		c.onUnavailableImage(buffer[offset : offset+length])
	case RespOnCounter:
	case RespOnUnavailableCounter:
	case RespOnOperationSuccess:
		c.onOperationSuccess(buffer[offset : offset+length])
	case RespOnClientTimeout:
		c.onClientTimeout(buffer[offset : offset+length])
	default:
	}
}

// onClientTimeout handles RespOnClientTimeout: the driver stopped receiving
// this client's keepalives and released its resources. The conductor becomes
// closed-equivalent (mirrors Java ClientConductor.onClientTimeout).
//
// Message layout (io.aeron.command.ClientTimeoutFlyweight):
//
//	offset 0: clientID int64
func (c *Conductor) onClientTimeout(msg []byte) {
	if len(msg) < 8 {
		return
	}
	clientID := int64(binary.LittleEndian.Uint64(msg[0:]))
	// The event is broadcast to all clients; only act on our own timeout
	// (mirrors Java DriverEventsAdapter's clientId filter).
	if clientID != c.clientID {
		return
	}
	c.terminate(&ClientTimeoutError{})
}

// addErrorLocked records err, keeping only the most recent ones. The caller
// holds c.mu.
func (c *Conductor) addErrorLocked(err error) {
	if len(c.errors) >= maxRecordedErrors {
		copy(c.errors, c.errors[1:])
		c.errors = c.errors[:len(c.errors)-1]
	}
	c.errors = append(c.errors, err)
}

// reportError records err and passes it to the error handler, if there is one
// (WithErrorHandler; Java's Aeron.Context.errorHandler). The library never logs
// by itself. The handler runs on the goroutine that found the error, with no
// lock held, so it may be slow and may close the client. It must not call
// back into the client in a way that waits on another goroutine.
func (c *Conductor) reportError(err error) {
	if h := c.recordError(err); h != nil {
		h(err)
	}
}

// reportErrorAfterWork is reportError for an error DoWork finds: the handler
// runs when DoWork has let go of workMu.
func (c *Conductor) reportErrorAfterWork(err error) {
	if h := c.recordError(err); h != nil {
		c.afterWork = append(c.afterWork, func() { h(err) })
	}
}

// recordError adds err to the recent errors and returns the error handler.
func (c *Conductor) recordError(err error) func(error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.addErrorLocked(err)
	return c.errorHandler
}

// terminate marks the conductor closed-equivalent with the fatal error that
// caused it. The first terminal error wins; later calls are no-ops. It is
// called only by DoWork, which runs the error handler afterwards.
func (c *Conductor) terminate(err error) {
	if !c.terminated.CompareAndSwap(false, true) {
		return
	}
	c.mu.Lock()
	c.fatalErr = err
	c.mu.Unlock()
	c.reportErrorAfterWork(err)
}

// isTerminated reports whether the conductor is closed, or closed-equivalent.
func (c *Conductor) isTerminated() bool {
	return c.terminated.Load() || c.closed.Load()
}

// FatalError returns the terminal error that closed this conductor (driver
// timeout or client timeout), or nil while the conductor is healthy.
func (c *Conductor) FatalError() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fatalErr
}

// pendingError returns the driver rejection recorded against a pending
// AddPublication/AddExclusivePublication/AddSubscription correlation ID,
// or nil when the command has not been rejected.
func (c *Conductor) pendingError(corrID int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if pub := c.publications[corrID]; pub != nil && pub.err != nil {
		return pub.err
	}
	if sub := c.subscriptions[corrID]; sub != nil && sub.err != nil {
		return sub.err
	}
	return nil
}

// checkDriverLiveness returns a DriverTimeoutError when the media driver's
// heartbeat timestamp is older than the driver timeout (mirrors Java
// ClientConductor.checkLiveness). A nil cnc (in-memory tests) always passes.
func (c *Conductor) checkDriverLiveness(nowMs int64) error {
	if c.cnc == nil {
		return nil
	}
	timeoutMs := c.driverTimeoutNs / 1_000_000
	heartbeatMs := c.cnc.DriverHeartbeat()
	if nowMs > heartbeatMs+timeoutMs {
		return &DriverTimeoutError{HeartbeatAgeMs: nowMs - heartbeatMs, TimeoutMs: timeoutMs}
	}
	return nil
}

// acquireLog returns the mapping of a log file, mapping it on first use. Each
// call must be paired with a releaseLog.
func (c *Conductor) acquireLog(path string) (*LogBuffers, error) {
	c.logsMu.Lock()
	defer c.logsMu.Unlock()
	if lb := c.logs[path]; lb != nil {
		lb.refs++
		return lb, nil
	}
	lb, err := MapLogBuffers(path)
	if err != nil {
		return nil, err
	}
	lb.path, lb.refs = path, 1
	if c.logs == nil {
		c.logs = make(map[string]*LogBuffers)
	}
	c.logs[path] = lb
	return lb, nil
}

// releaseLog drops one reference to a mapping from acquireLog and unmaps it
// with the last. A mapping that did not come from acquireLog is closed.
func (c *Conductor) releaseLog(lb *LogBuffers) {
	if lb == nil {
		return
	}
	c.logsMu.Lock()
	defer c.logsMu.Unlock()
	c.releaseLogLocked(lb)
}

func (c *Conductor) releaseLogLocked(lb *LogBuffers) {
	if lb.path != "" && c.logs[lb.path] == lb {
		if lb.refs--; lb.refs > 0 {
			return
		}
		delete(c.logs, lb.path)
	}
	lb.Close()
}

// lingerLog gives up a reference, but only really releases it after
// resourceLingerNs.
func (c *Conductor) lingerLog(lb *LogBuffers) {
	if lb == nil {
		return
	}
	c.logsMu.Lock()
	c.lingering = append(c.lingering, lingeringLog{lb: lb, deadlineNs: time.Now().UnixNano() + resourceLingerNs})
	c.logsMu.Unlock()
}

// abandonAdd drops the state of an add that failed (timed out, or rejected),
// so a reply that arrives later is not adopted, and releases whatever a reply
// that raced the failure brought with it.
func (c *Conductor) abandonAdd(corrID int64) {
	c.mu.Lock()
	pub := c.publications[corrID]
	delete(c.publications, corrID)
	c.mu.Unlock()
	if pub != nil && pub.logBuffers != nil && pub.logReleased.CompareAndSwap(false, true) {
		c.releaseLog(pub.logBuffers)
	}
	c.releaseSubscription(corrID)
}

// forgetPublication drops the state of a closed publication. Without this the
// map grows by one entry for every publication ever added.
func (c *Conductor) forgetPublication(st *publicationState) {
	if st == nil {
		return
	}
	c.mu.Lock()
	if c.publications[st.correlationID] == st {
		delete(c.publications, st.correlationID)
	}
	c.mu.Unlock()
}

// lingerPublicationLog gives up a publication's reference to its log, once.
func (c *Conductor) lingerPublicationLog(st *publicationState) {
	if st != nil && st.logBuffers != nil && st.logReleased.CompareAndSwap(false, true) {
		c.lingerLog(st.logBuffers)
	}
}

// reapLingering releases the references whose linger has run out.
func (c *Conductor) reapLingering(nowNs int64) {
	c.logsMu.Lock()
	defer c.logsMu.Unlock()
	kept := c.lingering[:0]
	for _, l := range c.lingering {
		if nowNs >= l.deadlineNs {
			c.releaseLogLocked(l.lb)
		} else {
			kept = append(kept, l)
		}
	}
	for i := len(kept); i < len(c.lingering); i++ {
		c.lingering[i] = lingeringLog{}
	}
	c.lingering = kept
}

func (c *Conductor) onNewPublication(msg []byte) {
	if len(msg) < 36 {
		return
	}
	// Java PublicationBuffersReadyFlyweight layout:
	//   offset 0:  correlationID              int64
	//   offset 8:  registrationID             int64
	//   offset 16: sessionID                  int32
	//   offset 20: streamID                   int32
	//   offset 24: publicationLimitCounterID  int32
	//   offset 28: channelStatusIndicatorID   int32
	//   offset 32: logFileLength              int32 (putStringAscii prefix)
	//   offset 36: logFileName                ASCII bytes
	corrID := int64(binary.LittleEndian.Uint64(msg[0:]))
	regID := int64(binary.LittleEndian.Uint64(msg[8:]))
	sessionID := int32(binary.LittleEndian.Uint32(msg[16:]))
	posLimitID := int32(binary.LittleEndian.Uint32(msg[24:]))
	channelStatusID := int32(binary.LittleEndian.Uint32(msg[28:]))
	logFileLen := int32(binary.LittleEndian.Uint32(msg[32:]))

	logFile := ""
	if logFileLen > 0 && len(msg) >= 36+int(logFileLen) {
		logFile = string(msg[36 : 36+logFileLen])
	}

	// Map the log before publishing the state. FindPublication returns the
	// state as soon as it is ready, and a caller racing with this handler
	// (DoWork on another goroutine) would otherwise build a Publication whose
	// log buffers are still nil: it never connects and every offer says Closed.
	var lb *LogBuffers
	var mapErr error
	if logFile != "" {
		lb, mapErr = c.acquireLog(logFile)
	}

	c.mu.Lock()
	adopted := false
	// Only a pending add that has no log yet takes the mapping. A reply for an
	// add that is gone (it timed out) or a duplicate reply must not keep it.
	if pub := c.publications[corrID]; pub != nil && pub.logBuffers == nil {
		pub.registrationID = regID
		pub.sessionID = sessionID
		pub.posLimitCounterID = posLimitID
		pub.channelStatusID = channelStatusID
		pub.logBuffersPath = logFile
		if mapErr != nil {
			pub.err = fmt.Errorf("map log buffers %s: %w", logFile, mapErr)
		} else {
			pub.logBuffers = lb
			pub.ready = true
			adopted = true
		}
	}
	c.mu.Unlock()

	if lb != nil && !adopted {
		c.releaseLog(lb)
	}
}

func (c *Conductor) onSubscriptionReady(msg []byte) {
	if len(msg) < 12 {
		return
	}
	corrID := int64(binary.LittleEndian.Uint64(msg[0:]))
	channelStatusID := int32(binary.LittleEndian.Uint32(msg[8:]))

	c.mu.Lock()
	sub := c.subscriptions[corrID]
	if sub != nil {
		sub.channelStatusID = channelStatusID
		sub.ready = true
	}
	c.mu.Unlock()
}

func (c *Conductor) onAvailableImage(msg []byte) {
	if len(msg) < 32 {
		return
	}
	// Response layout (matches io.aeron.command.ImageBuffersReadyFlyweight):
	//   offset 0:  correlationID                int64
	//   offset 8:  sessionID                    int32
	//   offset 12: streamID                     int32
	//   offset 16: subscriptionRegistrationID   int64
	//   offset 24: subscriberPositionID         int32
	//   offset 28: logFileName length           int32
	//   offset 32: logFileName bytes            ASCII
	//   offset 32 + align(logFileNameLength, 4):
	//              sourceIdentity length        int32
	//              sourceIdentity bytes         ASCII
	corrID := int64(binary.LittleEndian.Uint64(msg[0:]))
	sessionID := int32(binary.LittleEndian.Uint32(msg[8:]))
	// streamID at offset 12 — not currently needed
	subRegID := int64(binary.LittleEndian.Uint64(msg[16:]))
	subPosID := int32(binary.LittleEndian.Uint32(msg[24:]))
	logFileLen := int32(binary.LittleEndian.Uint32(msg[28:]))
	logFile := ""
	if logFileLen > 0 && len(msg) >= 32+int(logFileLen) {
		logFile = string(msg[32 : 32+logFileLen])
	}

	// The source identity is a second length-prefixed ASCII string after the
	// log file name; its length prefix is int-aligned (mirrors Java
	// ImageBuffersReadyFlyweight.sourceIdentityOffset).
	sourceIdentity := ""
	srcOff := 32 + int(align(logFileLen, 4))
	if len(msg) >= srcOff+4 {
		srcLen := int32(binary.LittleEndian.Uint32(msg[srcOff:]))
		if srcLen > 0 && len(msg) >= srcOff+4+int(srcLen) {
			sourceIdentity = string(msg[srcOff+4 : srcOff+4+int(srcLen)])
		}
	}
	// The driver allocates a subscriber position counter per image and
	// initialises it to the stream join position. Adopt that as the initial
	// read position; Poll ordered-updates the counter as it consumes so the
	// driver's flow control tracks this subscriber (see Image.updatePosition).
	var counterValues *AtomicBuffer
	if c.cnc != nil {
		counterValues = c.cnc.CounterValues
	}
	joinPos := int64(0)
	if counterValues != nil && subPosID >= 0 {
		joinPos = counterValues.GetInt64Volatile(subPosID * CounterValueLength)
	}

	lb, err := c.acquireLog(logFile)
	if err != nil {
		// Without the log the image cannot be read, and the subscription would
		// silently never see this publication.
		c.reportErrorAfterWork(fmt.Errorf("map log buffers %s for subscription %d: %w", logFile, subRegID, err))
		return
	}

	img := &Image{
		SessionID:          sessionID,
		CorrelationID:      corrID,
		LogBuffers:         lb,
		SubscriberPos:      subPosID,
		JoinPosition:       joinPos,
		SourceIdentity:     sourceIdentity,
		subscriberPosition: joinPos,
		counterValues:      counterValues,
	}

	c.mu.Lock()
	sub := c.subscriptions[subRegID]
	if sub != nil {
		sub.images = append(sub.images, img)
		sub.publishImages()
	}
	c.mu.Unlock()

	// The subscription was closed (or never existed): nobody will use the image.
	if sub == nil {
		c.releaseLog(lb)
	}
}

// releaseSubscription is called when the client closes a subscription. The
// driver does not report the images of a closed subscription as unavailable,
// so their logs are released here (after the linger, in case a goroutine is
// still polling) and the state is dropped, so an image that arrives late is
// released too. Java's Subscription.close does the same.
func (c *Conductor) releaseSubscription(registrationID int64) {
	c.mu.Lock()
	sub := c.subscriptions[registrationID]
	delete(c.subscriptions, registrationID)
	var images []*Image
	if sub != nil {
		images = sub.images
		sub.images = nil
		sub.publishImages()
	}
	c.mu.Unlock()

	for _, img := range images {
		c.lingerLog(img.LogBuffers)
	}
}

// onUnavailableImage handles RespOnUnavailableImage: the driver has dropped an
// image (its publication went away). Message layout
// (io.aeron.command.ImageMessageFlyweight):
//
//	offset 0:  correlationID                int64  (the image)
//	offset 8:  subscriptionRegistrationID   int64
//	offset 16: streamID                     int32
//	offset 20: channel length + channel
func (c *Conductor) onUnavailableImage(msg []byte) {
	if len(msg) < 20 {
		return
	}
	corrID := int64(binary.LittleEndian.Uint64(msg[0:]))
	subRegID := int64(binary.LittleEndian.Uint64(msg[8:]))

	var handler func(sessionID int32)
	var sessionID int32
	c.mu.Lock()
	sub := c.subscriptions[subRegID]
	if sub != nil {
		for i, img := range sub.images {
			if img.CorrelationID == corrID {
				c.lingerLog(img.LogBuffers)
				sub.images = append(sub.images[:i], sub.images[i+1:]...)
				sub.publishImages()
				handler, sessionID = sub.onUnavailable, img.SessionID
				break
			}
		}
	}
	c.mu.Unlock()

	if handler != nil {
		c.afterWork = append(c.afterWork, func() { handler(sessionID) })
	}
}

// onError handles RespOnError: the driver rejected a command. The error is
// recorded against the offending correlation ID so a pending Add* call fails
// with it, and accumulated in the conductor's error list.
//
// Message layout (io.aeron.command.ErrorResponseFlyweight):
//
//	offset 0:  offendingCommandCorrelationID int64
//	offset 8:  errorCode                     int32
//	offset 12: errorMessageLength            int32
//	offset 16: errorMessage                  ASCII bytes
func (c *Conductor) onError(msg []byte) {
	if len(msg) < 12 {
		return
	}
	corrID := int64(binary.LittleEndian.Uint64(msg[0:]))
	errCode := int32(binary.LittleEndian.Uint32(msg[8:]))
	errMsg := ""
	if len(msg) >= 16 {
		errMsgLen := int32(binary.LittleEndian.Uint32(msg[12:]))
		if errMsgLen > 0 && len(msg) >= 16+int(errMsgLen) {
			errMsg = string(msg[16 : 16+errMsgLen])
		}
	}

	// The driver broadcasts every client's errors to every client, so only
	// act on what concerns this one, as Java's DriverEventsAdapter does: an
	// error for a command of this client, or (CHANNEL_ENDPOINT_ERROR, whose id
	// is a status indicator counter id, not a correlation id) for the endpoint
	// of a channel this client uses.
	endpointError := errCode == errCodeChannelEndpointError
	statusID := int32(corrID)
	err := &RegistrationError{CorrelationID: corrID, Code: errCode, Message: errMsg}
	ours, affected := false, false
	c.mu.Lock()
	// An endpoint error's id can only be this client's command while that
	// command is pending; a finished one is not touched by a counter id.
	if pub := c.publications[corrID]; pub != nil && (!endpointError || !pub.ready) {
		pub.err = err
		ours = true
	}
	if sub := c.subscriptions[corrID]; sub != nil && (!endpointError || !sub.ready) {
		sub.err = err
		ours = true
	}
	if _, ok := c.asyncCommands[corrID]; ok {
		delete(c.asyncCommands, corrID)
		ours = true
	}
	if endpointError {
		for _, pub := range c.publications {
			affected = affected || (pub.ready && pub.channelStatusID == statusID)
		}
		for _, sub := range c.subscriptions {
			affected = affected || (sub.ready && sub.channelStatusID == statusID)
		}
	}
	c.mu.Unlock()
	if ours {
		c.reportErrorAfterWork(err)
	}
	if affected {
		c.reportErrorAfterWork(&ChannelEndpointError{StatusIndicatorID: statusID, Message: errMsg})
	}
}

// errCodeChannelEndpointError is ErrorCode.CHANNEL_ENDPOINT_ERROR.
const errCodeChannelEndpointError = 4

// onOperationSuccess handles RespOnOperationSuccess: the driver carried out a
// command that has no reply of its own, such as a remove. Layout: the
// correlation id of the command, int64 at offset 0.
func (c *Conductor) onOperationSuccess(msg []byte) {
	if len(msg) < 8 {
		return
	}
	id := int64(binary.LittleEndian.Uint64(msg[0:]))
	c.mu.Lock()
	delete(c.asyncCommands, id)
	c.mu.Unlock()
}

// removePublication and removeSubscription send the remove and remember its
// correlation id: the driver's only answer to a remove that fails is an error
// with that id (UNKNOWN_PUBLICATION, say), which would otherwise look like some
// other client's and be dropped. Java tracks them the same way (asyncCommandIdSet).
func (c *Conductor) removePublication(registrationID int64) {
	c.trackAsync(c.proxy.RemovePublication(registrationID))
}

func (c *Conductor) removeSubscription(registrationID int64) {
	c.trackAsync(c.proxy.RemoveSubscription(registrationID))
}

func (c *Conductor) trackAsync(id int64) {
	if id < 0 {
		return
	}
	c.mu.Lock()
	if c.asyncCommands == nil {
		c.asyncCommands = make(map[int64]struct{})
	}
	c.asyncCommands[id] = struct{}{}
	c.mu.Unlock()
}

// updateHeartbeat finds this client's heartbeat counter if it has not yet, and
// writes the time to it. The caller holds workMu.
func (c *Conductor) updateHeartbeat() {
	if c.cnc == nil {
		return
	}
	if c.heartbeatCounterId < 0 {
		c.heartbeatCounterId = FindHeartbeatCounter(
			c.cnc.CounterMetadata, c.cnc.CounterValues, c.clientID)
	}
	if c.heartbeatCounterId >= 0 {
		UpdateHeartbeatCounter(c.cnc.CounterValues, c.heartbeatCounterId)
	}
}

// tryFindHeartbeatCounter is updateHeartbeat from an Add*: the driver registers
// the client on its first command, so the counter can be found at once. It
// takes workMu, which DoWork holds while it touches the same state.
func (c *Conductor) tryFindHeartbeatCounter() {
	c.workMu.Lock()
	defer c.workMu.Unlock()
	if c.closed.Load() || c.terminated.Load() || c.heartbeatCounterId >= 0 {
		return
	}
	c.updateHeartbeat()
}
