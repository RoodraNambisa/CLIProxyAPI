package logging

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRequestLogPublishesCompleteFilesOnly(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "v1-responses-2026-12-14T121000-1234abcd.log")
	failure := errors.New("injected write failure")
	err := publishRequestLog(name, func(out io.Writer) error {
		if _, err := out.Write(bytes.Repeat([]byte("x"), 8192)); err != nil {
			t.Fatal(err)
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 1 || !strings.HasSuffix(entries[0].Name(), ".tmp") {
			t.Fatalf("unfinished output became visible: %v %v", entries, err)
		}
		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatalf("missing write error: %v", err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("failed write left artifacts: %v %v", entries, err)
	}

	const count = 12
	var group sync.WaitGroup
	for i := range count {
		group.Go(func() {
			err := publishRequestLog(name, func(out io.Writer) error {
				_, errWrite := fmt.Fprintf(out, "published record %d", i)
				return errWrite
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != count {
		t.Fatalf("colliding publications lost files: %d %v", len(entries), err)
	}
	found := make(map[string]bool)
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), "-1234abcd.log") {
			t.Errorf("lost ID suffix: %q", entry.Name())
		}
		body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil || found[string(body)] {
			t.Fatalf("duplicate or unreadable file: %v", err)
		}
		found[string(body)] = true
	}
	for i := range count {
		if !found[fmt.Sprintf("published record %d", i)] {
			t.Fatalf("missing record %d", i)
		}
	}
}

func TestRequestLogPolicyAndErrorRetention(t *testing.T) {
	dir := t.TempDir()
	l := NewFileRequestLogger(false, dir, "", 0)
	write := func(view *FileRequestLogger, id string) {
		t.Helper()
		if err := view.LogRequestWithOptions("/v1/responses", "POST", nil, []byte("input"), 502, nil, []byte("output"), nil, nil, nil, nil, nil, true, id, time.Time{}, time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
	legacy := l.ForRequest()
	l.SetErrorLogging(false)
	if l.ForRequest() != nil {
		t.Fatal("disabled logger returned an active snapshot")
	}
	write(l, "disabled")
	write(legacy, "11111111")
	l.SetEnabled(true)
	full := l.ForRequest()
	l.SetEnabled(false)
	write(full, "22222222")
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 2 {
		t.Fatalf("unexpected files: %v %v", entries, err)
	}
	for _, entry := range entries {
		isFallback := strings.HasSuffix(entry.Name(), "-11111111.log")
		if isFallback != strings.HasPrefix(entry.Name(), "error-") || (!isFallback && !strings.HasSuffix(entry.Name(), "-22222222.log")) {
			t.Fatalf("wrong frozen policy: %s", entry.Name())
		}
	}
	l.SetErrorLogging(true)
	pending := l.ForRequest()
	l.SetErrorLogsMaxFiles(1)
	write(pending, "33333333")
	deadline := time.Now().Add(5 * time.Second)
	for l.retention.scheduled.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if entries, err = os.ReadDir(dir); err != nil || len(entries) != 2 {
		t.Fatalf("retention did not preserve the full log and one error: %v %v", entries, err)
	}
}

func TestRequestLogConcurrentPolicyUpdates(t *testing.T) {
	logger := NewFileRequestLogger(false, t.TempDir(), "", 0)
	var group sync.WaitGroup
	for worker := range 6 {
		group.Go(func() {
			for i := range 1000 {
				switch worker {
				case 0:
					logger.SetEnabled(i%2 == 0)
				case 1:
					logger.SetErrorLogging(i%3 == 0)
				case 2:
					logger.SetErrorLogsMaxFiles(i % 4)
				default:
					view := logger.ForRequest()
					if view != nil {
						full := view.IsEnabled()
						_ = logger.IsEnabled()
						if view.IsEnabled() != full {
							t.Error("snapshot changed")
							return
						}
					}
				}
			}
		})
	}
	group.Wait()
}

type stalledLogSpool struct {
	started chan struct{}
	resume  chan struct{}
	once    sync.Once
	target  io.Writer
}

func (s *stalledLogSpool) Write(p []byte) (int, error) {
	s.once.Do(func() {
		close(s.started)
		<-s.resume
	})
	return s.target.Write(p)
}

func TestRequestLogAsyncQueueOverflowAndClose(t *testing.T) {
	dir := t.TempDir()
	l := NewFileRequestLogger(true, dir, "", 0)
	stream, err := l.LogStreamingRequest("/v1/responses", "POST", nil, []byte("input"), "1234abcd")
	if err != nil {
		t.Fatal(err)
	}
	w := stream.(*FileStreamingLogWriter)
	stall := &stalledLogSpool{started: make(chan struct{}), resume: make(chan struct{}), target: w.responseBodyFile}
	w.spool.Reset(stall)
	if err = w.WriteStatus(200, http.Header{"Content-Type": {"text/event-stream"}}); err != nil {
		t.Fatal(err)
	}
	large := bytes.Repeat([]byte("x"), 8192)
	w.WriteChunkAsync(large)
	clear(large)
	<-stall.started
	for range cap(w.chunkChan) + 2 {
		w.WriteChunkAsync([]byte("abc"))
	}
	close(stall.resume)
	var group sync.WaitGroup
	for range 4 {
		group.Go(func() {
			if err := w.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
	w.WriteChunkAsync([]byte("late"))
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("unexpected artifacts: %v %v", entries, err)
	}
	out, err := os.ReadFile(filepath.Join(dir, entries[0].Name()))
	if err != nil || !bytes.Contains(out, []byte("input")) || !bytes.Contains(out, bytes.Repeat([]byte("x"), 8192)) || !bytes.Contains(out, []byte("REQUEST LOG GAP: dropped 2 chunks (6 bytes)")) || bytes.Contains(out, []byte("late")) {
		t.Fatalf("lost SDK snapshot or missing gap marker: %v", err)
	}
}

func TestRequestLogPolicyAtomicReload(t *testing.T) {
	logger := NewFileRequestLogger(true, t.TempDir(), "", 0)
	var group sync.WaitGroup
	group.Go(func() {
		for i := range 2000 {
			full := i%2 == 0
			logger.SetLoggingPolicy(full, full)
		}
	})
	for range 3 {
		group.Go(func() {
			for range 1000 {
				if view := logger.ForRequest(); view != nil && !view.IsEnabled() {
					t.Error("observed an intermediate error-only policy")
					return
				}
			}
		})
	}
	group.Wait()
}

func TestRequestLogFailedSpoolNotPublished(t *testing.T) {
	dir := t.TempDir()
	l := NewFileRequestLogger(true, dir, "", 0)
	stream, err := l.LogStreamingRequest("/v1/responses", "POST", nil, []byte("body"), "1234abcd")
	if err != nil {
		t.Fatal(err)
	}
	writer := stream.(*FileStreamingLogWriter)
	if err = writer.WriteChunk([]byte("pending")); err != nil {
		t.Fatal(err)
	}
	if err = writer.responseBodyFile.Close(); err != nil {
		t.Fatal(err)
	}
	if err = writer.Close(); err == nil {
		t.Fatal("missing spool failure")
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) > 0 {
		t.Fatalf("failed spool published a partial file or leaked a temp file: %v %v", entries, err)
	}
}
