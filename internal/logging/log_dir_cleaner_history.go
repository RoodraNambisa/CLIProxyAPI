package logging

import (
	"context"
	"os"
	"time"
)

// InspectLogDirectory preserves the storage history API.
func InspectLogDirectory(logDir, protectedPath string) (LogDirectorySnapshot, error) {
	return InspectLogDirectoryContext(context.Background(), logDir, protectedPath)
}

// Keep only a single pair of time bounds, never the inventory or filenames.
// An index swap invalidates them. Between swaps, new publications are in the
// retained window and removals mark the index dirty.
var historyBounds struct {
	dir            string
	scannedAt      time.Time
	oldest, newest time.Time
}

var logHistorySlot = make(chan struct{}, 1)

// InspectLogDirectoryContext counts the same main, request and error groups
// as Status, including entries outside the browsing window.
func InspectLogDirectoryContext(ctx context.Context, logDir, _ string) (LogDirectorySnapshot, error) {
	if err := acquireLogSlot(ctx, logHistorySlot); err != nil {
		return LogDirectorySnapshot{}, err
	}
	defer func() { <-logHistorySlot }()
	idx := DirectoryIndex(logDir)
	idx.refreshMain()
	idx.mu.RLock()
	stable := !idx.scanning && !idx.dirty && idx.missed == logIndexes.missed.Load()
	stamp := idx.scannedAt
	snapshot := LogDirectorySnapshot{Available: idx.available}
	for _, kind := range []string{LogMain, LogRequest, LogError} {
		g := idx.groups[kind]
		snapshot.FileCount += g.Count
		snapshot.TotalBytes += g.Bytes
	}
	omitted := snapshot.FileCount > len(idx.mains)+len(idx.requests)
	if stable && (!omitted || historyBounds.dir == idx.dir && historyBounds.scannedAt == stamp) {
		if omitted {
			snapshot.includeTime(historyBounds.oldest)
			snapshot.includeTime(historyBounds.newest)
		}
		for _, f := range idx.mains {
			snapshot.includeTime(f.Modified)
		}
		for _, f := range idx.requests {
			snapshot.includeTime(f.Modified)
		}
		idx.mu.RUnlock()
		return snapshot, ctx.Err()
	}
	idx.mu.RUnlock()

	// A cold index may still contain only its first batch. A completed but
	// truncated one needs the mtimes of the omitted files once per scan.
	root, err := openLogRoot(idx.dir)
	if os.IsNotExist(err) {
		return LogDirectorySnapshot{}, nil
	}
	if err != nil {
		return LogDirectorySnapshot{}, err
	}
	defer func() { _ = root.Close() }()
	var main LogFile
	full := LogDirectorySnapshot{Available: true}
	err = walkLogDirectory(ctx, root, func(f LogFile) error {
		if f.Name == MainLogName {
			main = f
		} else if f.Kind == LogMain || f.request() {
			full.add(f)
		}
		return nil
	})
	if err != nil {
		return LogDirectorySnapshot{}, err
	}
	// Exclude the active file from the cache: appends do not change the
	// directory mtime, and refreshMain supplies its current bounds.
	if stable && full.OldestAt != nil {
		historyBounds.dir, historyBounds.scannedAt = idx.dir, stamp
		historyBounds.oldest, historyBounds.newest = *full.OldestAt, *full.NewestAt
	}
	if main.Name != "" {
		full.add(main)
	}
	if stable {
		// A publication can race the walk. Keep the counts from the same
		// index generation that Status reports on subsequent reads.
		snapshot.OldestAt, snapshot.NewestAt = full.OldestAt, full.NewestAt
		return snapshot, nil
	}
	return full, nil
}
