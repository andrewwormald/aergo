package aergo

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
	"unsafe"
)

// CnC (Command and Control) file layout.
const (
	CncVersion           = 0x200 // CNC_VERSION: semantic version 0.2.0, major<<16 | minor<<8 | patch
	CncFilename          = "cnc.dat"
	CncMetadataLength    = 2 * CacheLineLength // 128 bytes, padded to 2 cache lines
	CncVersionOffset     = 0
	CncToDriverLenOff    = 4
	CncToClientsLenOff   = 8
	CncCounterMetaOff    = 12
	CncCounterValuesOff  = 16
	CncErrorLogLenOff    = 20
	CncClientTimeoutOff  = 24
	CncStartTimestampOff = 32
	CncPidOffset         = 40
)

// CncMetadata holds the parsed CnC file header.
type CncMetadata struct {
	Version              int32
	ToDriverBufLen       int32
	ToClientsBufLen      int32
	CounterMetadataLen   int32
	CounterValuesLen     int32
	ErrorLogLen          int32
	ClientLivenessTimeNs int64
	StartTimestamp       int64
	Pid                  int64
}

// MappedCnc represents a memory-mapped CnC file with all buffers accessible.
type MappedCnc struct {
	data     []byte
	metadata CncMetadata

	ToDriverBuffer  *AtomicBuffer
	ToClientsBuffer *AtomicBuffer
	CounterMetadata *AtomicBuffer
	CounterValues   *AtomicBuffer
	ErrorLogBuffer  *AtomicBuffer
}

// MapCnc opens and memory-maps the CnC file from an Aeron media driver directory.
// It waits up to DefaultContext().DriverTimeoutMs for a starting driver to
// signal that the file is ready.
func MapCnc(aeronDir string) (*MappedCnc, error) {
	return MapCncTimeout(aeronDir, time.Duration(DefaultContext().DriverTimeoutMs)*time.Millisecond)
}

// MapCncTimeout is MapCnc with the time to wait for the driver. A driver
// creates the file, fills the header, and only then writes the version, so a
// zero version means the file is not ready (Java CommonContext.isDriverActive
// waits for it the same way). A file whose major version is not ours, or that
// is shorter than its header says, is an error.
func MapCncTimeout(aeronDir string, timeout time.Duration) (*MappedCnc, error) {
	path := filepath.Join(aeronDir, CncFilename)
	deadline := time.Now().Add(timeout)
	for {
		cnc, ready, err := tryMapCnc(path)
		if err != nil {
			return nil, err
		}
		if ready {
			return cnc, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("cnc file %s missing or not initialised by the driver after %v", path, timeout)
		}
		time.Sleep(time.Millisecond)
	}
}

// tryMapCnc maps the file once. ready is false, with no error, while the file
// is missing, too short for its header, or not yet signalled ready.
func tryMapCnc(path string) (cnc *MappedCnc, ready bool, err error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("open cnc: %w", err)
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return nil, false, fmt.Errorf("stat cnc: %w", err)
	}
	if fi.Size() < CncMetadataLength {
		return nil, false, nil
	}

	data, err := syscall.Mmap(int(f.Fd()), 0, int(fi.Size()),
		syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return nil, false, fmt.Errorf("mmap cnc: %w", err)
	}
	cnc, err = parseCnc(data)
	if err != nil || cnc == nil {
		syscall.Munmap(data)
		return nil, false, err
	}
	return cnc, true, nil
}

// parseCnc slices a mapped CnC file into its buffers. It returns nil, with no
// error, if the driver has not signalled the file ready.
func parseCnc(data []byte) (*MappedCnc, error) {
	// The driver writes the version last, with a volatile store.
	version := NewAtomicBuffer(data[:CncMetadataLength]).GetInt32Volatile(CncVersionOffset)
	if version == 0 {
		return nil, nil
	}
	if version>>16 != CncVersion>>16 {
		return nil, fmt.Errorf("cnc version not compatible: app=%s file=%s",
			semanticVersion(CncVersion), semanticVersion(version))
	}

	cnc := &MappedCnc{data: data}
	cnc.metadata = CncMetadata{
		Version:              version,
		ToDriverBufLen:       int32(binary.LittleEndian.Uint32(data[CncToDriverLenOff:])),
		ToClientsBufLen:      int32(binary.LittleEndian.Uint32(data[CncToClientsLenOff:])),
		CounterMetadataLen:   int32(binary.LittleEndian.Uint32(data[CncCounterMetaOff:])),
		CounterValuesLen:     int32(binary.LittleEndian.Uint32(data[CncCounterValuesOff:])),
		ErrorLogLen:          int32(binary.LittleEndian.Uint32(data[CncErrorLogLenOff:])),
		ClientLivenessTimeNs: int64(binary.LittleEndian.Uint64(data[CncClientTimeoutOff:])),
		StartTimestamp:       int64(binary.LittleEndian.Uint64(data[CncStartTimestampOff:])),
		Pid:                  int64(binary.LittleEndian.Uint64(data[CncPidOffset:])),
	}

	// Each section must fit in the file (Java isCncFileLengthSufficient).
	lens := []int32{cnc.metadata.ToDriverBufLen, cnc.metadata.ToClientsBufLen,
		cnc.metadata.CounterMetadataLen, cnc.metadata.CounterValuesLen, cnc.metadata.ErrorLogLen}
	total := int64(CncMetadataLength)
	for _, l := range lens {
		if l <= 0 {
			return nil, fmt.Errorf("cnc header has a section of length %d", l)
		}
		total += int64(l)
	}
	if total > int64(len(data)) {
		return nil, fmt.Errorf("cnc file is %d bytes, its header needs %d", len(data), total)
	}

	offset := int32(CncMetadataLength)
	next := func(n int32) *AtomicBuffer {
		b := WrapPtr(unsafe.Pointer(&data[offset]), n)
		offset += n
		return b
	}
	cnc.ToDriverBuffer = next(lens[0])
	cnc.ToClientsBuffer = next(lens[1])
	cnc.CounterMetadata = next(lens[2])
	cnc.CounterValues = next(lens[3])
	cnc.ErrorLogBuffer = next(lens[4])
	return cnc, nil
}

// semanticVersion formats a version composed as major<<16 | minor<<8 | patch.
func semanticVersion(v int32) string {
	return fmt.Sprintf("%d.%d.%d", v>>16&0xFF, v>>8&0xFF, v&0xFF)
}

// Metadata returns the parsed CnC header.
func (c *MappedCnc) Metadata() CncMetadata { return c.metadata }

// Close unmaps the CnC file.
func (c *MappedCnc) Close() error {
	if c.data != nil {
		err := syscall.Munmap(c.data)
		c.data = nil
		return err
	}
	return nil
}

// DriverHeartbeat returns the driver's last keepalive timestamp in epoch ms.
// The driver conductor refreshes the consumer-heartbeat field in the
// to-driver ring buffer trailer every duty cycle; there is no driver-own
// heartbeat counter (AeronCounters.DRIVER_HEARTBEAT_TYPE_ID counters are
// per-client). Mirrors Java CommonContext.isDriverActive and
// DriverProxy.timeOfLastDriverKeepaliveMs.
func (c *MappedCnc) DriverHeartbeat() int64 {
	buf := c.ToDriverBuffer
	return buf.GetInt64Volatile(buf.Capacity() - rbTrailerLength + rbConsumerHeartbeatOff)
}

// ReadErrorLog reads error entries from the driver's error log buffer.
// Each entry: [length 4B][observationCount 4B][lastObservation 8B][firstObservation 8B][message varlen]
func (c *MappedCnc) ReadErrorLog() []string {
	buf := c.ErrorLogBuffer
	capacity := buf.Capacity()
	var errors []string
	offset := int32(0)

	for offset < capacity {
		length := buf.GetInt32Volatile(offset)
		if length == 0 {
			break
		}
		if length < 24 || offset+length > capacity {
			break
		}
		// Message starts at offset+24
		msgLen := length - 24
		if msgLen > 0 {
			msg := make([]byte, msgLen)
			buf.GetBytes(offset+24, msg)
			// Trim trailing zeros
			end := len(msg)
			for end > 0 && msg[end-1] == 0 {
				end--
			}
			if end > 0 {
				errors = append(errors, string(msg[:end]))
			}
		}
		offset += align(length, 8)
	}
	return errors
}
