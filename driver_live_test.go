package aergo

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func liveDriver(t *testing.T) (*Aeron, func() []error) {
	t.Helper()
	dir := os.Getenv("AERGO_DRIVER_DIR")
	if dir == "" {
		t.Skip("set AERGO_DRIVER_DIR (see testdata/live/run-driver.sh) to run against a real media driver")
	}
	var mu sync.Mutex
	var errs []error
	a, err := Connect(WithDir(dir), WithErrorHandler(func(err error) {
		mu.Lock()
		errs = append(errs, err)
		mu.Unlock()
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	return a, func() []error {
		mu.Lock()
		defer mu.Unlock()
		return append([]error(nil), errs...)
	}
}

func pump(a *Aeron, d time.Duration) {
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		a.conductor.DoWork()
		time.Sleep(time.Millisecond)
	}
}

func logFiles(t *testing.T, dir string) []string {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(dir, "publications", "*.logbuffer"))
	return files
}

// Two shared publications on one channel and stream, closed one after the
// other. The driver keys each link by the add's own correlation id, so each
// close must name its own add: the driver then frees the log (a publication
// with a link left over is never freed) and answers no error.
func TestLiveDriverSharedPublicationsClose(t *testing.T) {
	a, errs := liveDriver(t)
	dir := os.Getenv("AERGO_DRIVER_DIR")
	before := len(logFiles(t, dir))

	p1, err := a.AddPublication("aeron:ipc", 7001)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := a.AddPublication("aeron:ipc", 7001)
	if err != nil {
		t.Fatal(err)
	}
	if p1.registrationID != p2.registrationID {
		t.Fatalf("test needs a shared publication: registration ids %d and %d", p1.registrationID, p2.registrationID)
	}
	if got := len(logFiles(t, dir)); got != before+1 {
		t.Fatalf("log files: %d, want %d", got, before+1)
	}

	p1.Close()
	p2.Close()

	// The driver closes an unreferenced publication after its linger time.
	deadline := time.Now().Add(30 * time.Second)
	for len(logFiles(t, dir)) > before && time.Now().Before(deadline) {
		pump(a, 100*time.Millisecond)
	}
	if got := len(logFiles(t, dir)); got != before {
		t.Errorf("publication log not freed by the driver: %d files, want %d", got, before)
	}
	if e := errs(); len(e) != 0 {
		t.Errorf("driver errors: %v", e)
	}
}

// A remove of something the driver does not know gets an error answer. The
// client must report it, as the answer carries only the command's id.
func TestLiveDriverRemoveErrorReported(t *testing.T) {
	a, errs := liveDriver(t)
	a.conductor.removePublication(123456789)
	deadline := time.Now().Add(5 * time.Second)
	for len(errs()) == 0 && time.Now().Before(deadline) {
		pump(a, 50*time.Millisecond)
	}
	if len(errs()) == 0 {
		t.Fatal("error for a failed remove was not reported")
	}
}

// Two clients share a driver. An error for one client's command must not
// surface in the other.
func TestLiveDriverOtherClientsErrorsNotReported(t *testing.T) {
	a, errsA := liveDriver(t)
	b, errsB := liveDriver(t)
	b.conductor.removePublication(123456789)
	pump(b, time.Second)
	pump(a, time.Second)
	if len(errsB()) == 0 {
		t.Fatal("client b did not get its own error")
	}
	if e := errsA(); len(e) != 0 {
		t.Errorf("client a reported client b's error: %v", e)
	}
}

// A real driver writes the version the client expects, and its sections fit
// the file.
func TestLiveDriverCncHeader(t *testing.T) {
	dir := os.Getenv("AERGO_DRIVER_DIR")
	if dir == "" {
		t.Skip("set AERGO_DRIVER_DIR (see testdata/live/run-driver.sh) to run against a real media driver")
	}
	cnc, err := MapCnc(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cnc.Close()
	if cnc.Metadata().Version != CncVersion {
		t.Errorf("driver wrote version %#x, client expects %#x", cnc.Metadata().Version, CncVersion)
	}
	if cnc.DriverHeartbeat() == 0 {
		t.Error("no driver heartbeat")
	}
}

// pubSubRoundTrip sends one message over a publication and polls it back.
func pubSubRoundTrip(t *testing.T, a *Aeron, channel string, stream int32) (*Publication, *Subscription) {
	t.Helper()
	sub, err := a.AddSubscription(channel, stream)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := a.AddPublication(channel, stream)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !pub.IsConnected() && time.Now().Before(deadline) {
		pump(a, time.Millisecond)
	}
	if _, err := pub.Offer([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	var got string
	for got == "" && time.Now().Before(deadline) {
		pump(a, time.Millisecond)
		sub.Poll(func(b []byte, _ *Header) { got = string(b) }, 1)
	}
	if got != "hello" {
		t.Fatalf("got %q, want hello", got)
	}
	return pub, sub
}

// The driver may round the log file up to a page size larger than 4 KiB (the
// script sets 2 MiB). The term length must come from the log's metadata.
func TestLiveDriverSmallTermsInLargePages(t *testing.T) {
	a, errs := liveDriver(t)
	pub, sub := pubSubRoundTrip(t, a, "aeron:ipc?term-length=65536", 7101)
	defer pub.Close()
	defer sub.Close()
	if got := pub.logBuffers.TermLength(); got != 65536 {
		t.Errorf("term length %d, want 65536", got)
	}
	if e := errs(); len(e) != 0 {
		t.Errorf("driver errors: %v", e)
	}
}

// The largest term, 1 GiB: the log is over 3 GiB (a sparse file here).
func TestLiveDriverOneGiBTerms(t *testing.T) {
	a, errs := liveDriver(t)
	pub, sub := pubSubRoundTrip(t, a, "aeron:ipc?term-length=1g", 7102)
	defer pub.Close()
	defer sub.Close()
	if got := pub.logBuffers.TermLength(); got != 1<<30 {
		t.Errorf("term length %d, want %d", got, 1<<30)
	}
	if e := errs(); len(e) != 0 {
		t.Errorf("driver errors: %v", e)
	}
}

func liveImages(a *Aeron, sub *Subscription) []*Image {
	a.conductor.mu.Lock()
	defer a.conductor.mu.Unlock()
	return append([]*Image(nil), a.conductor.subscriptions[sub.registrationID].images...)
}

// A claim that is never committed, the last one in the term (the publisher
// died, or forgot). The driver unblocks it after its timeout, but only if it
// can tell how long the claim is: the frame length must be the negative of it.
// With a zero length the subscriber stays behind the claim for ever.
func TestLiveDriverUnblocksAbandonedClaim(t *testing.T) {
	a, _ := liveDriver(t)
	sub, err := a.AddSubscription("aeron:ipc", 7201)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	pub, err := a.AddPublication("aeron:ipc", 7201)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	deadline := time.Now().Add(5 * time.Second)
	for !pub.IsConnected() && time.Now().Before(deadline) {
		pump(a, time.Millisecond)
	}
	if _, status, err := pub.TryClaim(100); err != nil || status <= 0 {
		t.Fatalf("claim: %d, %v", status, err)
	}
	// not committed

	deadline = time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		pump(a, 50*time.Millisecond)
		sub.Poll(func([]byte, *Header) { t.Error("a message was delivered") }, 10)
		if imgs := liveImages(a, sub); len(imgs) == 1 && imgs[0].subscriberPosition >= 128 {
			return // stepped over the unblocked claim
		}
	}
	t.Fatal("the driver did not unblock the abandoned claim")
}

// The reserved value of every frame, fragments included, reaches the
// subscriber over a real driver.
func TestLiveDriverReservedValue(t *testing.T) {
	a, _ := liveDriver(t)
	sub, err := a.AddSubscription("aeron:ipc", 7202)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	pub, err := a.AddPublication("aeron:ipc", 7202)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	deadline := time.Now().Add(5 * time.Second)
	for !pub.IsConnected() && time.Now().Before(deadline) {
		pump(a, time.Millisecond)
	}
	n := int64(0)
	supplier := func([]byte) int64 { n++; return 1000 + n }
	msg := make([]byte, 5000) // more than one frame (ipc MTU 1408 by default)
	var res int64
	for res <= 0 && time.Now().Before(deadline) {
		pump(a, time.Millisecond)
		res, err = pub.OfferReserved(msg, supplier)
		if err != nil {
			t.Fatal(err)
		}
		if res <= 0 {
			n = 0
		}
	}
	if n < 4 {
		t.Fatalf("supplier called %d times for a 5000 byte message", n)
	}
	var got []int64
	for len(got) < int(n) && time.Now().Before(deadline) {
		pump(a, time.Millisecond)
		sub.Poll(func(_ []byte, h *Header) { got = append(got, h.ReservedValue) }, 10)
	}
	for i, v := range got {
		if v != int64(1001+i) {
			t.Errorf("fragment %d reserved value %d, want %d", i, v, 1001+i)
		}
	}
	if len(got) != int(n) {
		t.Errorf("got %d fragments, want %d", len(got), n)
	}
}

// Two publishers on one stream give a subscription two images. Polling one
// fragment at a time takes from both, not from the first only.
func TestLiveDriverPollRoundRobin(t *testing.T) {
	a, _ := liveDriver(t)
	sub, err := a.AddSubscription("aeron:ipc", 7203)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	var pubs []*Publication
	for i := 0; i < 2; i++ {
		p, err := a.AddExclusivePublication("aeron:ipc", 7203)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		pubs = append(pubs, p)
	}
	deadline := time.Now().Add(5 * time.Second)
	for (!pubs[0].IsConnected() || !pubs[1].IsConnected() || len(liveImages(a, sub)) < 2) && time.Now().Before(deadline) {
		pump(a, time.Millisecond)
	}
	for _, p := range pubs {
		for i := 0; i < 5; i++ {
			if res, err := p.Offer([]byte("x")); err != nil || res <= 0 {
				t.Fatalf("offer: %d, %v", res, err)
			}
		}
	}
	bySession := map[int32]int{}
	for i := 0; i < 4; i++ {
		for sub.Poll(func(_ []byte, h *Header) { bySession[h.SessionID]++ }, 1) == 0 && time.Now().Before(deadline) {
			pump(a, time.Millisecond)
		}
	}
	if len(bySession) != 2 || bySession[pubs[0].SessionID()] != 2 || bySession[pubs[1].SessionID()] != 2 {
		t.Errorf("4 polls of 1 fragment, by session: %v, want 2 from each of the 2", bySession)
	}
}

// A publication nobody subscribes to reports NotConnected.
func TestLiveDriverOfferNotConnected(t *testing.T) {
	a, _ := liveDriver(t)
	pub, err := a.AddPublication("aeron:ipc", 7204)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	if res, err := pub.Offer([]byte("x")); err != nil || res != NotConnected {
		t.Errorf("offer with no subscriber: %d, %v; want NotConnected", res, err)
	}
}

// The default client runs its own conductor goroutine, so a program that only
// calls Poll still sees new images and is kept alive. The driver here times a
// client out after 4 s without a keepalive (run-driver.sh), so this runs 6 s
// without one DoWork call from the test.
func TestLiveDriverConductorGoroutineKeepsTheClientAlive(t *testing.T) {
	dir := os.Getenv("AERGO_DRIVER_DIR")
	if dir == "" {
		t.Skip("set AERGO_DRIVER_DIR (see testdata/live/run-driver.sh) to run against a real media driver")
	}
	a, err := Connect(WithDir(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	sub, err := a.AddSubscription("aeron:ipc", 7101)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := a.AddExclusivePublication("aeron:ipc", 7101)
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(6 * time.Second) // longer than the driver's client timeout; no DoWork from here
	if err := a.conductor.FatalError(); err != nil {
		t.Fatalf("client terminated although the goroutine runs: %v", err)
	}
	// The image attached (by the goroutine) and messages flow.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := pub.Offer([]byte("hello")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("could not offer")
		}
		time.Sleep(time.Millisecond)
	}
	got := 0
	for end := time.Now().Add(5 * time.Second); got == 0 && time.Now().Before(end); {
		got += sub.Poll(func([]byte, *Header) {}, 10)
		time.Sleep(time.Millisecond)
	}
	if got == 0 {
		t.Fatal("subscription received nothing without a DoWork call")
	}
}

// With WithConductorAgentInvoker nothing calls DoWork for the caller: left
// alone, the driver times the client out, which the first DoWork then finds.
func TestLiveDriverInvokerModeNeedsDoWork(t *testing.T) {
	dir := os.Getenv("AERGO_DRIVER_DIR")
	if dir == "" {
		t.Skip("set AERGO_DRIVER_DIR (see testdata/live/run-driver.sh) to run against a real media driver")
	}
	a, err := Connect(WithDir(dir), WithConductorAgentInvoker())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if a.conductorStop != nil {
		t.Fatal("a goroutine was started in invoker mode")
	}
	// The driver knows a client only after its first command.
	if _, err := a.AddSubscription("aeron:ipc", 7102); err != nil {
		t.Fatal(err)
	}
	time.Sleep(6 * time.Second)
	pump(a, 200*time.Millisecond)
	if err := a.conductor.FatalError(); err == nil {
		t.Fatal("the driver did not time out a client that sent no keepalive")
	}
}
