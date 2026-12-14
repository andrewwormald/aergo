package aergo

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A3c: the archive's RelevantId is an error code only for the ERROR response.
// For RECORDING_UNKNOWN it is the id of the recording.
func TestArchiveErrorCodeOnlyForErrorResponses(t *testing.T) {
	unknown := archiveErrorFor(ArchiveControlResponse{Code: ArchiveControlResponseRecordingUnknown, RelevantId: 987654, ErrorMessage: "unknown recording"})
	if unknown.ErrorCode != 0 || unknown.RelevantId != 987654 {
		t.Errorf("RECORDING_UNKNOWN: ErrorCode %d, RelevantId %d; want 0 and 987654", unknown.ErrorCode, unknown.RelevantId)
	}
	failed := archiveErrorFor(ArchiveControlResponse{Code: ArchiveControlResponseError, RelevantId: 4, ErrorMessage: "unknown subscription"})
	if failed.ErrorCode != 4 || failed.RelevantId != 4 {
		t.Errorf("ERROR: ErrorCode %d, RelevantId %d; want 4 and 4", failed.ErrorCode, failed.RelevantId)
	}
	if got := unknown.Error(); got == failed.Error() || len(got) == 0 {
		t.Errorf("messages not told apart: %q", got)
	}
}

// pushDescriptors answers a list request with count descriptors, one every gap.
func pushDescriptors(f *fakeArchiveAeron, count int, gap time.Duration) {
	f.pub.onRequest = func(buf []byte) {
		if templateOf(buf) != TemplateIdArchiveListRecordingsForUriRequest {
			return
		}
		corr := getInt64(buf, HeaderSize+8)
		go func() {
			for i := 0; i < count; i++ {
				time.Sleep(gap)
				f.sub.push(descriptor(corr, int64(i+1)))
			}
		}()
	}
}

// A4c: the message timeout is how long the archive may be silent, not how long
// the whole list may take: Java's deadline restarts at each descriptor.
func TestListRecordingsTimeoutRestartsAtEachDescriptor(t *testing.T) {
	a, f := newConnectedArchive(t)
	a.cfg.MessageTimeout = 150 * time.Millisecond
	pushDescriptors(f, 6, 50*time.Millisecond) // 300 ms in all

	got, err := a.ListRecordingsForUri(context.Background(), 0, 6, "x", 183)
	if err != nil || len(got) != 6 {
		t.Fatalf("got %d descriptors, err %v; want 6", len(got), err)
	}
}

func TestListRecordingsTimesOutWhenTheArchiveGoesSilent(t *testing.T) {
	a, f := newConnectedArchive(t)
	a.cfg.MessageTimeout = 100 * time.Millisecond
	pushDescriptors(f, 2, 20*time.Millisecond) // then nothing: 5 were asked for

	start := time.Now()
	_, err := a.ListRecordingsForUri(context.Background(), 0, 5, "x", 183)
	if !errors.Is(err, ErrArchiveTimeout) {
		t.Fatalf("err = %v, want ErrArchiveTimeout", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("took %s", d)
	}
}

// A4c: a caller's cancel is a cancel, not a timeout.
func TestCallerCancelIsNotReportedAsTimeout(t *testing.T) {
	for name, call := range map[string]func(a *Archive, ctx context.Context) error{
		"list": func(a *Archive, ctx context.Context) error {
			_, err := a.ListRecordingsForUri(ctx, 0, 5, "x", 183)
			return err
		},
		"max recorded position": func(a *Archive, ctx context.Context) error {
			_, err := a.MaxRecordedPosition(ctx, 1)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			a, _ := newConnectedArchive(t) // the archive never answers
			a.cfg.MessageTimeout = 5 * time.Second
			ctx, cancel := context.WithCancel(context.Background())
			go func() { time.Sleep(30 * time.Millisecond); cancel() }()

			start := time.Now()
			err := call(a, ctx)
			if !errors.Is(err, context.Canceled) || errors.Is(err, ErrArchiveTimeout) {
				t.Fatalf("err = %v, want context.Canceled and not ErrArchiveTimeout", err)
			}
			if time.Since(start) > time.Second {
				t.Errorf("took %s to notice the cancel", time.Since(start))
			}
		})
	}
}

// The timeout the archive's own message timeout gives is still ErrArchiveTimeout.
func TestMessageTimeoutIsStillErrArchiveTimeout(t *testing.T) {
	a, _ := newConnectedArchive(t)
	a.cfg.MessageTimeout = 50 * time.Millisecond
	if _, err := a.MaxRecordedPosition(context.Background(), 1); !errors.Is(err, ErrArchiveTimeout) {
		t.Fatalf("err = %v, want ErrArchiveTimeout", err)
	}
}

// Responses the archive sends that no call waits for, such as ending the
// session, are found by PollForErrorResponse.
func TestPollForErrorResponse(t *testing.T) {
	a, f := newConnectedArchive(t)
	if err := a.PollForErrorResponse(); err != nil {
		t.Fatalf("nothing sent, got %v", err)
	}

	// Another session's error, and a response that is not an error: ignored.
	f.sub.push(encodeArchiveControlResponse(ArchiveControlResponse{ControlSessionId: testControlSessionId + 1, CorrelationId: -1, Code: ArchiveControlResponseError, RelevantId: 1, ErrorMessage: "not ours"}))
	f.sub.push(encodeArchiveControlResponse(ArchiveControlResponse{ControlSessionId: testControlSessionId, CorrelationId: 5, Code: ArchiveControlResponseOK}))
	if err := a.PollForErrorResponse(); err != nil {
		t.Fatalf("got %v for responses that are not errors for this session", err)
	}

	f.sub.push(encodeArchiveControlResponse(ArchiveControlResponse{ControlSessionId: testControlSessionId, CorrelationId: -1, Code: ArchiveControlResponseError, RelevantId: 9, ErrorMessage: "session timed out"}))
	var ae *ArchiveError
	err := a.PollForErrorResponse()
	if !errors.As(err, &ae) || ae.ErrorCode != 9 || ae.Message != "session timed out" {
		t.Fatalf("err = %v, want the archive's error", err)
	}
	if err := a.PollForErrorResponse(); err != nil {
		t.Errorf("the same error again: %v", err)
	}

	a.Close()
	if err := a.PollForErrorResponse(); !errors.Is(err, ErrArchiveClosed) {
		t.Errorf("after Close: %v", err)
	}
}

// ClientName reaches the archive as the connect request's client info.
func TestConnectSendsClientInfo(t *testing.T) {
	f := newFakeArchiveAeron()
	f.pub.onRequest = func(buf []byte) {
		f.sub.push(encodeArchiveControlResponse(ArchiveControlResponse{ControlSessionId: 1, CorrelationId: correlationOf(buf), Code: ArchiveControlResponseOK}))
	}
	cfg := archiveTestConfig()
	cfg.ClientName = "hydra-client"
	a, err := connectArchive(context.Background(), f, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	req := f.pub.requests()[0]
	off := HeaderSize + archiveConnectRequestBlockLength
	_, n1, _ := archiveVarString(req, off)
	_, n2, _ := archiveVarBytes(req, off+n1)
	if info, _, _ := archiveVarString(req, off+n1+n2); info != "hydra-client" {
		t.Errorf("client info = %q", info)
	}
}
