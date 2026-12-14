package logging

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func writeIndexFixture(t testing.TB, dir string, n int, content string) string {
	t.Helper()
	path := filepath.Join(dir, fmt.Sprintf("v1-responses-2026-12-14T120000-%08x.log", n))
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func waitForLogIndex(t testing.TB, idx *LogIndex, want int) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for {
		_, count, active := idx.RequestPage(time.Time{}, "", 1, nil)
		if !active && count == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("count=%d indexing=%t, want %d", count, active, want)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestLogDirectoryIndexBatchAndExternalRemoval(t *testing.T) {
	dir := t.TempDir()
	const n = 2*logDirectoryBatch + 7
	for i := range n {
		writeIndexFixture(t, dir, i, "opaque")
	}
	idx := DirectoryIndex(dir)
	waitForLogIndex(t, idx, n)
	page, total, _ := idx.RequestPage(time.Time{}, "", 50, nil)
	if total != n || len(page) != 50 || page[0].Indexed {
		t.Fatalf("invalid initial page count=%d", total)
	}
	if err := os.Remove(filepath.Join(dir, page[49].Name)); err != nil {
		t.Fatal(err)
	}
	if got := len(idx.ValidateRequests(page)); got != 49 {
		t.Fatalf("page size=%d after external deletion", got)
	}
	older, total, _ := idx.RequestPage(page[49].Timestamp, page[49].ID, 50, nil)
	if total != n-1 || len(older) != 50 || older[0].ID >= page[49].ID {
		t.Fatal("unstable keyset")
	}
	idx = DirectoryIndex(dir)
	waitForLogIndex(t, idx, n-1)
	if got := idx.Status().Groups[LogRequest].Bytes; got != int64((n-1)*len("opaque")) {
		t.Fatal(got)
	}
}

func TestLogDirectoryIndexLegacyLookupBeyondWindow(t *testing.T) {
	dir := t.TempDir()
	const uuid = "fd93eb7f-1301-4127-8d13-507b2c7d62ab"
	for _, name := range []string{
		"error-custom-path-2026-12-10T120000-" + uuid + ".log",
		"v1-responses-2026-12-11T120000-1234abcd.log",
		"error-2-v1-responses-2026-12-12T120000-1234abcd.log",
		"v1-responses-2026-12-13T120000-42.log",
	} {
		writeRequestFixture(t, filepath.Join(dir, name), 40, time.Now())
	}
	if err := os.Symlink(filepath.Join(dir, "v1-responses-2026-12-13T120000-42.log"),
		filepath.Join(dir, "error-v1-responses-2026-12-14T120000-42.log")); err != nil {
		t.Fatal(err)
	}
	idx := DirectoryIndex(dir)
	// Leave just the two most recent entries in a completed partial index.
	idx.mu.Lock()
	idx.evictOldest()
	idx.evictOldest()
	idx.partial = true
	idx.mu.Unlock()
	find := func(ctx context.Context, id string) ([]LogFile, error) {
		return idx.FindRequestMatches(ctx, "-"+id+".log", func(f LogFile) bool { return f.RequestID == id })
	}
	for _, tc := range []struct {
		id   string
		want int
	}{
		{uuid, 1}, {"1234abcd", 2}, {"42", 1}, {"404", 0},
	} {
		matches, err := find(t.Context(), tc.id)
		if err != nil || len(matches) != tc.want {
			t.Fatalf("lookup %q returned %d rows, want %d: %v", tc.id, len(matches), tc.want, err)
		}
	}
	if page, n, _ := idx.RequestPage(time.Time{}, "", 3, nil); n != 2 || page[0].RequestID != "42" || page[1].RequestID != "1234abcd" {
		t.Fatal("legacy lookup displaced the browsing window")
	}
	if err := acquireLogSlot(t.Context(), logIndexes.lookups); err != nil {
		t.Fatal(err)
	}
	defer func() { <-logIndexes.lookups }()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if matches, err := find(ctx, "42"); !errors.Is(err, context.Canceled) || len(matches) != 0 {
		t.Fatal("canceled lookup returned an unverified index hit", err)
	}
}

func TestLogDirectoryIndexNotificationAndConcurrentQueries(t *testing.T) {
	dir := t.TempDir()
	idx := DirectoryIndex(dir)
	const content = "=== REQUEST INFO ===\nURL: /v1/responses?token=hidden\n\n=== REQUEST BODY ===\n{\"model\":\"demo\"}\n\n=== RESPONSE ===\nStatus: 200\n"
	var readers sync.WaitGroup
	for range 3 {
		readers.Go(func() {
			for range 40 {
				DirectoryIndex(dir).StartMetadataIndex()
				page, _, _ := idx.RequestPage(time.Time{}, "", 8, nil)
				idx.ValidateRequests(page)
				_ = idx.Status()
			}
		})
	}
	for i := range 24 {
		path := writeIndexFixture(t, dir, i, content)
		NotifyRequestLog(path)
		NotifyRequestLog(path)
	}
	readers.Wait()
	deadline := time.Now().Add(3 * time.Second)
	for {
		page, n, _ := idx.RequestPage(time.Time{}, "", 25, nil)
		ready := n == 24
		for _, f := range page {
			if strings.Contains(f.Path, "hidden") {
				t.Fatal("query retained")
			}
			ready = ready && f.Indexed && f.Model == "demo" && f.Status == 200
		}
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("notification metadata was lost", n)
		}
		time.Sleep(time.Millisecond)
	}
	if idx.Status().Groups[LogRequest].Count != 24 {
		t.Fatal("duplicate notification counted twice")
	}
}

func TestLogDirectoryIndexFileBoundaryAndProtection(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(t.TempDir(), "outside")
	writeLogFile(t, target, 42, time.Now())
	for _, name := range []string{"main.log", "main.log.2", "error-v1-responses-2026-12-14T120000-abcdef12.log"} {
		if err := os.Symlink(target, filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	if runtime.GOOS != "windows" {
		if err := os.Link(target, filepath.Join(dir, "main.log.3")); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"main-2026-12-14T12-00-01.123.log.gz", "main.log.1"} {
		writeLogFile(t, filepath.Join(dir, name), 2, time.Now())
	}
	for _, name := range []string{"v1-responses-2026-12-14T120000-42.log", "error-v1-responses-2026-12-14T120000-abcdef11.log"} {
		writeRequestFixture(t, filepath.Join(dir, name), 40, time.Now())
	}
	ignored := []string{"error-not-cpa.log", "main-2026-12-14T12-00-00.123x.log", "v1-responses-2026-02-30T000000-abcdef12.log", "request-body-1.tmp", ".request-log-23.tmp", "app.log.gz", "usage.snapshot"}
	for _, name := range ignored {
		writeLogFile(t, filepath.Join(dir, name), 2, time.Now())
	}
	status := DirectoryIndex(dir).Status()
	if status.Groups[LogMain].Count != 2 || status.Groups[LogError].Count != 1 || status.Groups[LogTemporary].Count != 2 || status.Groups[LogOther].Count != 5 {
		t.Fatal(status.Groups)
	}
	removed, err := ClearMainLogs(t.Context(), dir)
	if err != nil || removed != 2 {
		t.Fatalf("removed=%d, error=%v", removed, err)
	}
	result, err := CleanupLogDirectory(dir, 0, 1, "", time.Now())
	if err != nil || result.RemovedFiles != 2 {
		t.Fatalf("result=%+v error=%v", result, err)
	}
	for _, name := range ignored {
		if _, err = os.Lstat(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	if info, err := os.Stat(target); err != nil || info.Size() != 42 {
		t.Fatal("link target changed")
	}
	alias := filepath.Join(t.TempDir(), "logs")
	if err = os.Symlink(dir, alias); err != nil {
		t.Fatal(err)
	}
	if DirectoryIndex(alias).Status().Available {
		t.Fatal("accepted symlink root")
	}
	if _, err = CleanupLogDirectory(alias, 0, 1, "", time.Now()); err == nil {
		t.Fatal("cleaned symlink root")
	}
}

func TestLogDirectoryIndexRequestRetentionBeforeGlobal(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	active := filepath.Join(dir, "main.log")
	oldMain := filepath.Join(dir, "main.log.1")
	oldRequest := filepath.Join(dir, "v1-responses-2026-12-11T120000-abcdef12.log")
	recentRequest := filepath.Join(dir, "error-v1-responses-2026-12-14T120000-abcdef13.log")
	writeLogFile(t, active, 60, now.Add(-96*time.Hour))
	writeLogFile(t, oldMain, 60, now.Add(-72*time.Hour))
	writeRequestFixture(t, oldRequest, 60, now.Add(-48*time.Hour))
	writeRequestFixture(t, recentRequest, 60, now.Add(-24*time.Hour))
	result, err := pruneLogs(t.Context(), dir, active, []LogPrunePolicy{{Kind: "requests", MaxBytes: 60}, {Kind: "all", MaxBytes: 180}}, now, false, "")
	if err != nil || result.RemovedFiles != 1 || result.RemovedBytes != 60 || result.after.TotalBytes != 180 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if _, err = os.Stat(oldRequest); !os.IsNotExist(err) {
		t.Fatal("request-specific limit was not applied first")
	}
	for _, kept := range []string{active, oldMain, recentRequest} {
		if _, err = os.Stat(kept); err != nil {
			t.Fatal(err)
		}
	}
	result, err = pruneLogs(t.Context(), dir, active, []LogPrunePolicy{{Kind: "all", OlderThanDays: 2, MaxBytes: 100}}, now, false, "")
	if err != nil || result.RemovedFiles != 2 || result.ProtectedFiles != 1 || result.after.TotalBytes != 60 {
		t.Fatal(result, err)
	}
}

func TestLogDirectoryIndexPreviewDetectsReplacement(t *testing.T) {
	dir := t.TempDir()
	const header = "=== REQUEST INFO ===\nURL: /v1/responses\n\n"
	path := writeIndexFixture(t, dir, 1, header+"first")
	p := LogPrunePolicy{Kind: LogRequest, All: true}
	prev, err := PruneLogFiles(t.Context(), dir, "", p, true, "")
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(path, path+".tmp"); err != nil {
		t.Fatal(err)
	}
	writeIndexFixture(t, dir, 1, header+"other")
	if err = os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	if _, err = PruneLogFiles(t.Context(), dir, "", p, false, prev.Version); !errors.Is(err, ErrLogPreviewChanged) {
		t.Fatalf("expected conflict, got %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = PruneLogFiles(ctx, dir, "", p, true, ""); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err = os.Stat(path); err != nil {
		t.Fatal("replacement removed")
	}
}

func BenchmarkLogDirectoryIndexPage(b *testing.B) {
	for _, n := range []int{10000, 100000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			dir := b.TempDir()
			for i := range n {
				writeIndexFixture(b, dir, i, "")
			}
			start := time.Now()
			idx := DirectoryIndex(dir)
			first := time.Since(start)
			waitForLogIndex(b, idx, n)
			elapsed := time.Since(start)
			b.ResetTimer()
			for range b.N {
				page, total, _ := idx.RequestPage(time.Time{}, "", 50, nil)
				if total != n || len(idx.ValidateRequests(page)) != 50 {
					b.Fatal("incomplete index")
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(first.Microseconds()), "first-us")
			b.ReportMetric(float64(elapsed.Milliseconds()), "index-ms")
		})
	}
}

func TestLogDirectoryIndexAutomaticRequestOnlyRetention(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	old := now.Add(-72 * time.Hour)
	mainPath := filepath.Join(dir, "main.log.1")
	stale := filepath.Join(dir, "error-v1-responses-2026-12-10T120000-aaaabbbb.log")
	recent := filepath.Join(dir, "v1-responses-2026-12-14T120000-deadbeef.log")
	writeLogFile(t, mainPath, 40, old)
	writeRequestFixture(t, stale, 40, old)
	writeRequestFixture(t, recent, 40, now)
	saved := requestLogLimits.Load()
	defer requestLogLimits.Store(saved)
	writerMu.Lock()
	ConfigureRequestLogRetention(0, 2)
	writerMu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); runLogDirCleaner(ctx, dir, 0, 0, "") }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, err := os.Stat(stale); os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("request-only retention did not run")
		}
		time.Sleep(time.Millisecond)
	}
	for _, path := range []string{mainPath, recent} {
		if _, err := os.Stat(path); err != nil {
			t.Fatal("unexpected removal", err)
		}
	}
}
