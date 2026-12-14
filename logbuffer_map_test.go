package aergo

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The driver rounds the file up to the page size. With a page larger than
// 4 KiB the length no longer gives the term length: the metadata does.
func TestMapLogBuffersTermLengthFromMetadata(t *testing.T) {
	const term, page = 64 * 1024, 2 * 1024 * 1024
	fileLen := (3*term + LogMetaDataLength + page - 1) / page * page // 2 MiB
	lb, err := MapLogBuffers(writeLogFileSized(t, term, page, fileLen))
	if err != nil {
		t.Fatal(err)
	}
	defer lb.Close()
	if lb.TermLength() != term {
		t.Fatalf("term length %d, want %d (the file is %d bytes)", lb.TermLength(), term, fileLen)
	}
	for i := 0; i < PartitionCount; i++ {
		if lb.Term(i).Capacity() != term {
			t.Errorf("term %d capacity %d", i, lb.Term(i).Capacity())
		}
	}
	// The metadata is the end of the file, not 3 terms in.
	lb.Meta().PutInt32(MetaMtuLenOff, 1408)
	if got := int32(lb.data[fileLen-LogMetaDataLength+MetaMtuLenOff]) | int32(lb.data[fileLen-LogMetaDataLength+MetaMtuLenOff+1])<<8; got != 1408 {
		t.Errorf("metadata is not at the end of the file: %d", got)
	}
}

func TestMapLogBuffersRejectsBadFiles(t *testing.T) {
	for name, tc := range map[string]struct {
		term, page, size int
		want             string
	}{
		"shorter than the metadata":  {64 * 1024, 4096, 100, "less than the minimum"},
		"term length zero":           {0, 4096, 3*64*1024 + 4096, "term length"},
		"term length not power of 2": {96 * 1024, 4096, 3*96*1024 + 4096, "term length"},
		"term length over the max":   {1 << 31, 4096, 3*64*1024 + 4096, "term length"},
		"page size zero":             {64 * 1024, 0, 3*64*1024 + 4096, "page size"},
		"file shorter than 3 terms":  {1 << 20, 4096, 2<<20 + 4096, "too short"},
	} {
		t.Run(name, func(t *testing.T) {
			var path string
			if tc.size < LogMetaDataLength {
				path = filepath.Join(t.TempDir(), "short.logbuffer")
				if err := os.WriteFile(path, make([]byte, tc.size), 0o600); err != nil {
					t.Fatal(err)
				}
			} else {
				path = writeLogFileSized(t, tc.term, tc.page, tc.size)
			}
			_, err := MapLogBuffers(path) // must not panic
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error containing %q", err, tc.want)
			}
		})
	}
}

// A 1 GiB term is allowed, and the third starts at 2 GiB: int32 arithmetic
// on the offsets overflows. The file is sparse, so this costs no memory.
func TestMapLogBuffersOneGiBTerms(t *testing.T) {
	if got := partitionOffset(2, 1<<30); got != 2<<30 {
		t.Fatalf("partitionOffset(2, 1 GiB) = %d", got)
	}
	if got := partitionOffset(PartitionCount, TermMaxLength); got != 3<<30 {
		t.Fatalf("partitionOffset(3, 1 GiB) = %d", got)
	}
	const term = 1 << 30
	lb, err := MapLogBuffers(writeLogFileSized(t, term, 4096, 3*term+LogMetaDataLength))
	if err != nil {
		t.Fatal(err)
	}
	defer lb.Close()
	if lb.TermLength() != term {
		t.Fatalf("term length %d", lb.TermLength())
	}
	// The last byte of each term is its own memory, and the terms do not overlap.
	for i := 0; i < PartitionCount; i++ {
		lb.Term(i).PutUint8(term-1, byte(i+1))
	}
	for i := 0; i < PartitionCount; i++ {
		if got := lb.Term(i).GetUint8(term - 1); got != byte(i+1) {
			t.Errorf("term %d last byte %d, want %d", i, got, i+1)
		}
		if got := lb.data[partitionOffset(i, term)+term-1]; got != byte(i+1) {
			t.Errorf("term %d is not at offset %d of the file", i, partitionOffset(i, term))
		}
	}
	if lb.Meta().GetInt32(MetaTermLenOff) != term {
		t.Error("metadata is not at the end of the file")
	}
}
