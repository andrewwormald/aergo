package aergo

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// writeCncFile writes a CnC file with small sections. version is stored last,
// as a driver does; pass 0 for a driver that has not signalled ready.
func writeCncFile(t *testing.T, dir string, version int32, size int) string {
	t.Helper()
	const toDriver, toClients, meta, values, errLog = 1024 + 768, 1024 + 128, 1024, 256, 1024
	buf := make([]byte, size)
	if size >= CncMetadataLength {
		binary.LittleEndian.PutUint32(buf[CncToDriverLenOff:], toDriver)
		binary.LittleEndian.PutUint32(buf[CncToClientsLenOff:], toClients)
		binary.LittleEndian.PutUint32(buf[CncCounterMetaOff:], meta)
		binary.LittleEndian.PutUint32(buf[CncCounterValuesOff:], values)
		binary.LittleEndian.PutUint32(buf[CncErrorLogLenOff:], errLog)
		binary.LittleEndian.PutUint32(buf[CncVersionOffset:], uint32(version))
	}
	path := filepath.Join(dir, CncFilename)
	if err := os.WriteFile(path, buf, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

const goodCncSize = CncMetadataLength + 1024 + 768 + 1024 + 128 + 1024 + 256 + 1024

// 0.2.0, which is what a Java and a C driver write (CncFileDescriptor.CNC_VERSION).
func TestCncVersionIsJavaCncVersion(t *testing.T) {
	if CncVersion != 0x200 {
		t.Fatalf("CncVersion = %#x, want 0x200", CncVersion)
	}
}

func TestMapCncMapsReadyFile(t *testing.T) {
	dir := t.TempDir()
	writeCncFile(t, dir, CncVersion, goodCncSize)
	cnc, err := MapCncTimeout(dir, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cnc.Close()
	if cnc.Metadata().Version != CncVersion || cnc.CounterValues.Capacity() != 256 {
		t.Errorf("bad metadata: %+v", cnc.Metadata())
	}
}

// The driver creates the file, fills the header, and writes the version last.
// A client that starts in between must wait, not read a header of zeros.
func TestMapCncWaitsForDriverToSignalReady(t *testing.T) {
	dir := t.TempDir()
	path := writeCncFile(t, dir, 0, goodCncSize)
	go func() {
		time.Sleep(100 * time.Millisecond)
		f, _ := os.OpenFile(path, os.O_RDWR, 0)
		defer f.Close()
		v := make([]byte, 4)
		binary.LittleEndian.PutUint32(v, CncVersion)
		f.WriteAt(v, CncVersionOffset)
	}()
	start := time.Now()
	cnc, err := MapCncTimeout(dir, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cnc.Close()
	if time.Since(start) < 90*time.Millisecond {
		t.Error("returned before the driver signalled ready")
	}
}

func TestMapCncWaitsForFileToExist(t *testing.T) {
	dir := t.TempDir()
	go func() {
		time.Sleep(100 * time.Millisecond)
		writeCncFile(t, dir, CncVersion, goodCncSize)
	}()
	cnc, err := MapCncTimeout(dir, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	cnc.Close()
}

func TestMapCncTimesOutOnUnreadyFile(t *testing.T) {
	for name, tc := range map[string]struct {
		version int32
		size    int
	}{
		"version never written": {0, goodCncSize},
		"shorter than a header": {CncVersion, 100},
		"empty file":            {0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeCncFile(t, dir, tc.version, tc.size)
			_, err := MapCncTimeout(dir, 50*time.Millisecond) // must not panic
			if err == nil || !strings.Contains(err.Error(), "not initialised") {
				t.Fatalf("got %v, want a not-initialised error", err)
			}
		})
	}
}

func TestMapCncRejectsBadFiles(t *testing.T) {
	for name, tc := range map[string]struct {
		version int32
		size    int
		want    string
	}{
		"other major version":         {1 << 16, goodCncSize, "not compatible"},
		"header longer than the file": {CncVersion, goodCncSize - 1, "needs"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeCncFile(t, dir, tc.version, tc.size)
			_, err := MapCncTimeout(dir, time.Second)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want error containing %q", err, tc.want)
			}
		})
	}
}

// A newer minor or patch version of the same major is compatible (Java checks
// the major only).
func TestMapCncAcceptsNewerMinorVersion(t *testing.T) {
	dir := t.TempDir()
	writeCncFile(t, dir, 0<<16|3<<8|1, goodCncSize)
	cnc, err := MapCncTimeout(dir, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	cnc.Close()
}
