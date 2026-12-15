package aergo

import (
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

// Client is the main entry point for connecting to an Aeron media driver.
// This is the pure Go implementation -- no C library required.
type Aeron struct {
	conductor *Conductor
	closed    atomic.Bool

	// The conductor goroutine, unless WithConductorAgentInvoker is set.
	// conductorStop is closed to stop it and conductorDone when it has stopped. Both
	// are nil in invoker mode.
	conductorStop chan struct{}
	conductorDone chan struct{}
}

// publicationWaitTimeout is the deadline AddPublication and
// AddExclusivePublication wait for a driver response before giving up.
// Mutate only via PublicationWaitTimeoutForTesting.
var publicationWaitTimeout = 15 * time.Second

// PublicationWaitTimeoutForTesting overrides the wait deadline used by
// AddPublication and AddExclusivePublication when waiting for the
// driver's response. Returns the previous value so the caller can
// restore it (typically via t.Cleanup).
//
// Test-only — keep production code on the default 15 s.
func PublicationWaitTimeoutForTesting(d time.Duration) time.Duration {
	prev := publicationWaitTimeout
	publicationWaitTimeout = d
	return prev
}

// Option configures the Aeron client.
type ContextOption func(*Context)

// WithDir sets the Aeron media driver directory.
func WithDir(dir string) ContextOption {
	return func(ctx *Context) { ctx.AeronDir = dir }
}

// WithErrorHandler sets a function called with errors the client finds but has
// no caller to return to: a driver rejection, a log that cannot be mapped, a
// corrupt frame, a driver or client timeout. It mirrors Java's
// Aeron.Context.errorHandler. The library never logs by itself; without a
// handler these errors are only kept (the most recent few) and not visible.
func WithErrorHandler(fn func(error)) ContextOption {
	return func(ctx *Context) { ctx.ErrorHandler = fn }
}

// WithConductorAgentInvoker makes the caller drive the client: Connect starts
// no conductor goroutine and the caller must call Aeron.DoWork regularly, from
// its own loop. It is Java's Context.useConductorAgentInvoker(true). Without it
// the client runs its conductor on its own goroutine.
func WithConductorAgentInvoker() ContextOption {
	return func(ctx *Context) { ctx.UseConductorAgentInvoker = true }
}

// WithIdleStrategy sets how the conductor goroutine waits between DoWork calls
// (Java's Context.idleStrategy). The default sleeps ConductorIdleSleep when a
// call found no work. Ignored with WithConductorAgentInvoker.
func WithIdleStrategy(s IdleStrategy) ContextOption {
	return func(ctx *Context) { ctx.IdleStrategy = s }
}

// Connect connects to the media driver. Unless WithConductorAgentInvoker is
// given it also starts the conductor goroutine, which Close stops.
func Connect(opts ...ContextOption) (*Aeron, error) {
	cfg := DefaultContext()
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.AeronDir == "" {
		return nil, fmt.Errorf("aeron directory not set")
	}

	conductor, err := NewConductor(cfg)
	if err != nil {
		return nil, err
	}

	// Fail fast when the media driver is dead: a stale heartbeat means every
	// subsequent Add* would hang until its wait timeout.
	if err := conductor.checkDriverLiveness(time.Now().UnixMilli()); err != nil {
		if closeErr := conductor.Close(); closeErr != nil {
			return nil, errors.Join(err, fmt.Errorf("close after failed liveness check: %w", closeErr))
		}
		return nil, err
	}

	c := &Aeron{conductor: conductor}
	if !cfg.UseConductorAgentInvoker {
		c.startConductor(cfg.IdleStrategy)
	}
	return c, nil
}

func (c *Aeron) startConductor(idle IdleStrategy) {
	c.conductorStop = make(chan struct{})
	c.conductorDone = make(chan struct{})
	go c.runConductor(idle)
}

// conductorIdleSleep is ConductorIdleSleep; a test lengthens it.
var conductorIdleSleep = ConductorIdleSleep

// runConductor is the conductor goroutine: DoWork, then idle, until Close.
func (c *Aeron) runConductor(idle IdleStrategy) {
	defer close(c.conductorDone)
	var timer *time.Timer
	for {
		select {
		case <-c.conductorStop:
			return
		default:
		}
		work := c.conductorCycle()
		if c.conductor.closed.Load() {
			return
		}
		switch {
		case idle != nil:
			idle.Idle(work)
		case work == 0:
			// Sleep, but wake at once for Close.
			if timer == nil {
				timer = time.NewTimer(conductorIdleSleep)
				defer timer.Stop()
			} else {
				timer.Reset(conductorIdleSleep)
			}
			select {
			case <-c.conductorStop:
				return
			case <-timer.C:
			}
		}
	}
}

// conductorCycle is one DoWork. A panic in a handler the client calls from it
// is reported to the error handler, as Java's AgentRunner reports an exception,
// and does not end the goroutine: the client would stop answering the driver
// and be timed out.
func (c *Aeron) conductorCycle() (work int) {
	defer func() {
		if r := recover(); r != nil {
			c.conductor.reportError(fmt.Errorf("aergo: panic in the conductor: %v", r))
		}
	}()
	return c.conductor.DoWork()
}

// preAddCheck fails fast before waiting on a driver response: a terminated
// conductor (the driver timed out this client) or a stale driver heartbeat
// means the wait could never succeed.
func (c *Aeron) preAddCheck() error {
	if c.conductor.closed.Load() {
		return errClientClosed
	}
	if err := c.conductor.FatalError(); err != nil {
		return err
	}
	return c.conductor.checkDriverLiveness(time.Now().UnixMilli())
}

// errClientClosed fails an Add* on a client that is closed, or that is closed
// while the Add* waits (by an error handler, say).
var errClientClosed = errors.New("aeron client is closed")

// awaitError reports the first error that should abort a pending Add* wait:
// a driver rejection of the command (RespOnError), a terminal client error
// (driver/client timeout), or the client being closed.
func (c *Aeron) awaitError(corrID int64) error {
	if c.conductor.closed.Load() {
		return errClientClosed
	}
	if err := c.conductor.pendingError(corrID); err != nil {
		return err
	}
	return c.conductor.FatalError()
}

// AddPublication creates a publication for the given channel and stream.
// The returned publication is shared: any number of goroutines may offer to it
// at once. For one writer goroutine, AddExclusivePublication is faster.
func (c *Aeron) AddPublication(channel string, streamID int32) (*Publication, error) {
	if err := c.preAddCheck(); err != nil {
		return nil, err
	}

	corrID := c.conductor.AddPublication(channel, streamID)
	if corrID < 0 {
		return nil, fmt.Errorf("add publication failed")
	}

	deadline := time.Now().Add(publicationWaitTimeout)
	for time.Now().Before(deadline) {
		c.conductor.DoWork()
		if err := c.awaitError(corrID); err != nil {
			c.conductor.abandonAdd(corrID)
			return nil, err
		}
		if state := c.conductor.FindPublication(corrID); state != nil {
			c.tryFindHeartbeatCounter()
			return newPublication(c.conductor, state), nil
		}
		time.Sleep(time.Millisecond)
	}
	c.conductor.abandonAdd(corrID)
	return nil, fmt.Errorf("publication timeout")
}

// AddExclusivePublication creates an exclusive publication for the given
// channel and stream. The returned publication has a private log buffer,
// so its term position is not contended with other publishers on the same
// channel/stream — required to get the same throughput as the standard
// Aeron Cluster Java client which uses exclusive ingress publications.
//
// On the driver side this is a different command (CmdAddExclusivePublication)
// but the response and Publication type are identical to AddPublication.
//
// In exchange for the private log, only one goroutine may offer to the
// returned publication at a time. That is what lets it reserve space without
// an atomic read-modify-write (see Publication); use AddPublication when
// several goroutines send.
func (c *Aeron) AddExclusivePublication(channel string, streamID int32) (*Publication, error) {
	if err := c.preAddCheck(); err != nil {
		return nil, err
	}

	corrID := c.conductor.AddExclusivePublication(channel, streamID)
	if corrID < 0 {
		return nil, fmt.Errorf("add exclusive publication failed")
	}

	deadline := time.Now().Add(publicationWaitTimeout)
	for time.Now().Before(deadline) {
		c.conductor.DoWork()
		if err := c.awaitError(corrID); err != nil {
			c.conductor.abandonAdd(corrID)
			return nil, err
		}
		if state := c.conductor.FindPublication(corrID); state != nil {
			c.tryFindHeartbeatCounter()
			return newPublication(c.conductor, state), nil
		}
		time.Sleep(time.Millisecond)
	}
	c.conductor.abandonAdd(corrID)
	return nil, fmt.Errorf("exclusive publication timeout")
}

// AddSubscription creates a subscription for the given channel and stream.
func (c *Aeron) AddSubscription(channel string, streamID int32) (*Subscription, error) {
	if err := c.preAddCheck(); err != nil {
		return nil, err
	}

	corrID := c.conductor.AddSubscription(channel, streamID)
	if corrID < 0 {
		return nil, fmt.Errorf("add subscription failed")
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		c.conductor.DoWork()
		if err := c.awaitError(corrID); err != nil {
			c.conductor.abandonAdd(corrID)
			return nil, err
		}
		if state := c.conductor.FindSubscription(corrID); state != nil {
			c.tryFindHeartbeatCounter()
			return newSubscription(c.conductor, corrID, state), nil
		}
		time.Sleep(time.Millisecond)
	}
	c.conductor.abandonAdd(corrID)
	return nil, fmt.Errorf("subscription timeout")
}

// tryFindHeartbeatCounter searches for our heartbeat counter after the driver
// has registered our client (triggered by the first successful command).
func (c *Aeron) tryFindHeartbeatCounter() {
	c.conductor.tryFindHeartbeatCounter()
}

// NextCorrelationId returns an id that is unique across this client and the
// driver, for correlating a request with its response. It mirrors Java's
// Aeron.nextCorrelationId().
func (c *Aeron) NextCorrelationId() int64 {
	return c.conductor.proxy.NextCorrelationID()
}

// DoWork processes driver responses and sends the client's keepalive. With
// WithConductorAgentInvoker the caller must call it regularly (about every
// millisecond, and at least every few hundred milliseconds or the driver times
// the client out). Otherwise the conductor goroutine does, and a call here is
// harmless: it returns 0 at once while another DoWork is in progress.
func (c *Aeron) DoWork() int {
	return c.conductor.DoWork()
}

// Close shuts down the client and releases resources.
func (c *Aeron) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	// Stop the goroutine first. Close does not wait for it, as Close may be
	// called from a handler that runs on it; it stops within one idle period
	// at most, and finds the conductor closed if it is mid-cycle.
	if c.conductorStop != nil {
		close(c.conductorStop)
	}
	return c.conductor.Close()
}
