package logging

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLogCleanerHistoryBeyondIndexWindow(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	old := now.Add(-7 * 24 * time.Hour)
	active := filepath.Join(dir, MainLogName)
	writeLogFile(t, active, 8, now)
	writeLogFile(t, filepath.Join(dir, "error-v1-responses-2026-12-07T120000-12345678.log"), 7, old)
	for i := range logDirectoryBatch {
		writeLogFile(t, filepath.Join(dir, fmt.Sprintf("v1-responses-2026-12-14T120000-%08x.log", i)), 3, now)
	}
	for _, name := range []string{"main.log.01", "error-service-2026-12-14T120000-11111111.log", "request-body-10.tmp"} {
		writeLogFile(t, filepath.Join(dir, name), 33, old.Add(-time.Hour))
	}

	check := func(bytes int64, newest time.Time) {
		t.Helper()
		got, err := InspectLogDirectory(dir, active)
		if err != nil || !got.Available || got.FileCount != logDirectoryBatch+2 || got.TotalBytes != bytes ||
			got.OldestAt == nil || !got.OldestAt.Equal(old) || got.NewestAt == nil || !got.NewestAt.Equal(newest) {
			t.Fatalf("history = %+v, err = %v", got, err)
		}
		*got.OldestAt = time.Time{}
	}
	const total = 3*logDirectoryBatch + 15
	check(total, now)
	idx := DirectoryIndex(dir)
	waitForLogIndex(t, idx, logDirectoryBatch+1)
	// Simulate eviction without writing 131,073 files in the unit suite.
	idx.mu.Lock()
	idx.evictOldest()
	idx.partial = true
	idx.mu.Unlock()
	check(total, now)
	writeLogFile(t, active, 21, now.Add(time.Minute))
	check(total+13, now.Add(time.Minute))
	status := idx.Status()
	var logs LogGroup
	for _, kind := range []string{LogMain, LogRequest, LogError} {
		logs.Count += status.Groups[kind].Count
		logs.Bytes += status.Groups[kind].Bytes
	}
	if !status.Partial || logs.Count != logDirectoryBatch+2 || logs.Bytes != total+13 {
		t.Fatalf("status = %+v", status)
	}
}

func TestLogCleanerRetentionAcrossWindows(t *testing.T) {
	for _, size := range []int{1, 3, 32} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			dir := t.TempDir()
			now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
			old := now.Add(-5 * 24 * time.Hour)
			put := func(name string, size int, modified time.Time) {
				writeLogFile(t, filepath.Join(dir, name), size, modified)
			}
			put(MainLogName, 11, old)
			put("main.log.2", 9, old)
			put("main.log.1", 7, old)
			writeRequestFixture(t, filepath.Join(dir, "v1-responses-2026-12-14T120000-abcdef12.log"), 80, now)
			put("unrelated.log", 200, old)
			put("error-db-2026-12-14T120000-0.log", 200, old)
			put(".request-log-5.tmp", 200, old)
			// Neither an older impostor nor a newer one may consume a quota.
			const foreignError = "error-v1-responses-2026-12-14T120000-123.log"
			const foreignRequest = "v1-responses-2026-12-14T120000-456.log"
			put(foreignError, 200, now)
			writeLogContents(t, filepath.Join(dir, foreignRequest), []byte("=== REQUEST INFO ===\rother application"), old)
			errorName := func(i int) string {
				return fmt.Sprintf("error-v1-responses-2026-12-14T120000-%08x.log", i)
			}
			for _, i := range []int{5, 2, 9, 0, 7, 3, 8, 1, 6, 4} {
				writeRequestFixture(t, filepath.Join(dir, errorName(i)), 40, now.Add(-time.Hour))
			}
			root, err := openLogRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = root.Close() }()
			apply := func(policies ...LogPrunePolicy) LogPruneResult {
				t.Helper()
				r, err := enforceLogRetention(t.Context(), root, MainLogName, policies, now, size)
				if err != nil || r.FailedFiles != 0 || r.MatchedFiles != r.RemovedFiles || r.MatchedBytes != r.RemovedBytes {
					t.Fatalf("retention = %+v, err = %v", r, err)
				}
				return r
			}
			if r := apply(LogPrunePolicy{Kind: LogError}); r.RemovedFiles != 0 {
				t.Fatal("zero count limit removed files")
			}
			r := apply(LogPrunePolicy{Kind: LogError, maxFiles: 6})
			if r.before.FileCount != 10 || r.after.FileCount != 6 || r.RemovedFiles != 4 || r.RemovedBytes != 160 {
				t.Fatal(r)
			}
			// Keep two errors and one request first. Only main.log.1 is
			// then needed to reach the global budget (equal mtimes).
			r = apply(LogPrunePolicy{Kind: "requests", MaxBytes: 160}, LogPrunePolicy{Kind: "all", MaxBytes: 180})
			if r.before.TotalBytes != 347 || r.after.TotalBytes != 180 || r.after.FileCount != 5 || r.ProtectedFiles != 1 ||
				r.RemovedFiles != 5 || r.RemovedBytes != 167 || !r.after.OldestAt.Equal(old) || !r.after.NewestAt.Equal(now) {
				t.Fatal(r)
			}
			for i := range 10 {
				_, err = os.Stat(filepath.Join(dir, errorName(i)))
				if i < 8 && !os.IsNotExist(err) || i >= 8 && err != nil {
					t.Fatalf("unexpected error log %d state: %v", i, err)
				}
			}
			for _, name := range []string{MainLogName, "main.log.2", "unrelated.log", "error-db-2026-12-14T120000-0.log", ".request-log-5.tmp"} {
				if _, err = os.Stat(filepath.Join(dir, name)); err != nil {
					t.Fatal(err)
				}
			}
			r = apply(LogPrunePolicy{Kind: "all", OlderThanDays: 2, MaxBytes: 1})
			if r.after.FileCount != 1 || r.after.TotalBytes != 11 || r.RemovedFiles != 4 || r.ProtectedFiles != 1 {
				t.Fatal(r)
			}
			for _, name := range []string{foreignError, foreignRequest} {
				if _, err = os.Stat(filepath.Join(dir, name)); err != nil {
					t.Fatalf("removed foreign log %s: %v", name, err)
				}
			}
		})
	}
}

func TestLogCleanerPreviewQuotaConflict(t *testing.T) {
	dir := t.TempDir()
	active := filepath.Join(dir, MainLogName)
	now := time.Now().UTC()
	writeLogFile(t, active, 4, now)
	for _, name := range []string{"main.log.1", "main.log.2"} {
		writeLogFile(t, filepath.Join(dir, name), 5, now)
	}
	policy := LogPrunePolicy{Kind: "all", MaxBytes: 10}
	preview := func() LogPruneResult {
		t.Helper()
		r, err := PruneLogFiles(t.Context(), dir, active, policy, true, "")
		if err != nil || r.Version == "" || r.ProtectedFiles != 1 || r.MatchedFiles != 1 {
			t.Fatal(r, err)
		}
		return r
	}
	first := preview()
	writeLogFile(t, active, 5, now.Add(time.Second))
	if preview().Version != first.Version {
		t.Fatal("a harmless main log append changed the preview")
	}
	writeLogFile(t, active, 6, now.Add(2*time.Second))
	for _, version := range []string{"", first.Version} {
		r, err := PruneLogFiles(t.Context(), dir, active, policy, false, version)
		if !errors.Is(err, ErrLogPreviewChanged) || r.RemovedFiles != 0 || r.Version != "" {
			t.Fatalf("accepted or reissued a stale version: %+v, err = %v", r, err)
		}
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 3 {
		t.Fatal("quota change expanded the deletion set")
	}
}

func TestLogCleanerCancellation(t *testing.T) {
	dir := t.TempDir()
	for i := range logDirectoryBatch + 1 {
		writeIndexFixture(t, dir, i, "")
	}
	root, err := openLogRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	seen := 0
	err = walkLogDirectory(ctx, root, func(LogFile) error {
		seen++
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) || seen > logDirectoryBatch {
		t.Fatalf("scan continued after cancellation: %d, err = %v", seen, err)
	}
	if _, err = InspectLogDirectoryContext(ctx, dir, ""); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err = acquireLogSlot(t.Context(), logCleanupSlot); err != nil {
		t.Fatal(err)
	}
	defer func() { <-logCleanupSlot }()
	_, err = pruneLogs(ctx, dir, "", []LogPrunePolicy{{Kind: "all", MaxBytes: 1}}, time.Now(), false, "")
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestLogCleanerRevalidatesPlannedFiles(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	active := filepath.Join(dir, MainLogName)
	rotation := filepath.Join(dir, "main.log.3")
	custom := filepath.Join(dir, "local-service-2026-12-14T120000-1.log")
	known := filepath.Join(dir, "error-v1-responses-2026-12-14T120000-2.log")
	const marker = "=== REQUEST INFO ===\n"
	writeLogFile(t, active, 3, now)
	writeLogFile(t, rotation, 7, now)
	writeLogContents(t, custom, []byte(marker), now)
	writeLogContents(t, known, []byte(marker), now)
	root, err := openLogRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	files, err := collectPruneFiles(t.Context(), root, LogPrunePolicy{Kind: "all"})
	if err != nil || len(files) != 4 {
		t.Fatal(len(files), err)
	}
	// Change ownership evidence without changing the inode, size or mtime.
	writeLogFile(t, custom, len(marker), now)
	writeLogFile(t, known, len(marker), now)
	if err = os.Rename(rotation, rotation+".tmp"); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(active, rotation); err != nil {
		t.Fatal(err)
	}
	var r LogPruneResult
	writerMu.Lock()
	err = r.remove(t.Context(), root, files)
	writerMu.Unlock()
	if err != nil || r.RemovedFiles != 0 || r.FailedFiles != 4 {
		t.Fatal(r, err)
	}
	for _, path := range []string{active, rotation, rotation + ".tmp", custom, known} {
		if _, err = os.Lstat(path); err != nil {
			t.Fatal(err)
		}
	}
}
