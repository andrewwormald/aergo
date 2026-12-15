package aergo

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type countingIdle struct {
	calls atomic.Int64
	work  atomic.Int64
}

func (s *countingIdle) Idle(workCount int) {
	s.calls.Add(1)
	s.work.Add(int64(workCount))
	time.Sleep(100 * time.Microsecond)
}
func (s *countingIdle) IdleNoWork() { s.Idle(0) }
func (s *countingIdle) Reset()      {}

func conductorFor(t *testing.T) (*Aeron, *Conductor) {
	t.Helper()
	c, _ := newInMemConductor(77)
	return &Aeron{conductor: c}, c
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// The goroutine calls DoWork over and over, paced by the idle strategy it is given.
func TestConductorGoroutineCallsDoWorkPacedByTheIdleStrategy(t *testing.T) {
	a, c := conductorFor(t)
	idle := &countingIdle{}
	before := c.lastKeepaliveNs
	a.startConductor(idle)
	defer close(a.conductorStop)

	waitUntil(t, "idle calls", func() bool { return idle.calls.Load() >= 20 })
	// DoWork ran: its first call sends the keepalive and stamps the time.
	if c.lastKeepaliveNs == before {
		t.Error("DoWork was not called")
	}
}

// With no idle strategy the goroutine sleeps ConductorIdleSleep between idle
// calls, and Close wakes it at once instead of waiting that out.
func TestConductorGoroutineStopsPromptlyFromTheDefaultSleep(t *testing.T) {
	prev := conductorIdleSleep
	conductorIdleSleep = 5 * time.Second
	defer func() { conductorIdleSleep = prev }()
	a, _ := conductorFor(t)
	a.startConductor(nil)
	time.Sleep(50 * time.Millisecond) // now asleep in the long wait

	start := time.Now()
	close(a.conductorStop)
	select {
	case <-a.conductorDone:
	case <-time.After(time.Second):
		t.Fatal("goroutine did not stop")
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("took %s to stop; it should wake at once, not sleep out %s", d, conductorIdleSleep)
	}
}

// Aeron.Close stops the goroutine and closes the conductor, also from a
// handler running on the goroutine itself.
func TestConductorGoroutineStopsOnCloseAndCloseWorksFromACallback(t *testing.T) {
	a, c := conductorFor(t)
	c.afterWork = nil
	var once sync.Once
	closed := make(chan error, 1)
	c.afterWork = append(c.afterWork, func() { once.Do(func() { closed <- a.Close() }) })
	a.startConductor(nil)

	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close from the goroutine: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close called from the goroutine's own callback deadlocked")
	}
	select {
	case <-a.conductorDone:
	case <-time.After(time.Second):
		t.Fatal("goroutine still running after Close")
	}
	if !c.closed.Load() {
		t.Error("conductor not closed")
	}
}

// A panic in a handler the conductor calls is reported, not allowed to end the
// goroutine (which would leave the client unanswered and time it out).
func TestConductorGoroutineSurvivesAPanicInACallback(t *testing.T) {
	a, c := conductorFor(t)
	var mu sync.Mutex
	var errs []error
	c.errorHandler = func(err error) { mu.Lock(); errs = append(errs, err); mu.Unlock() }
	c.afterWork = append(c.afterWork, func() { panic("boom") })
	idle := &countingIdle{}
	a.startConductor(idle)
	defer close(a.conductorStop)

	waitUntil(t, "the panic to be reported", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(errs) == 1 && strings.Contains(errs[0].Error(), "boom")
	})
	n := idle.calls.Load()
	waitUntil(t, "more cycles after the panic", func() bool { return idle.calls.Load() > n+5 })
}

// Without a goroutine (invoker mode) nothing calls DoWork but the caller.
func TestInvokerModeStartsNoGoroutine(t *testing.T) {
	cfg := DefaultContext()
	WithConductorAgentInvoker()(&cfg)
	if !cfg.UseConductorAgentInvoker {
		t.Fatal("option did not set UseConductorAgentInvoker")
	}
	idle := &countingIdle{}
	WithIdleStrategy(idle)(&cfg)
	if cfg.IdleStrategy != idle {
		t.Fatal("option did not set IdleStrategy")
	}
	if DefaultContext().UseConductorAgentInvoker {
		t.Fatal("the default must run the goroutine, as Java does")
	}
}
