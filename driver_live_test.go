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
