package logging

import (
	"cmp"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxLogDirectories   = 2
	logIndexRefresh     = time.Minute
	logIndexChangeDelay = 10 * time.Second
)

type LogGroup struct {
	Count int   `json:"count"`
	Bytes int64 `json:"bytes"`
}

type LogDirectoryStatus struct {
	Available  bool                `json:"available"`
	Indexing   bool                `json:"indexing"`
	Partial    bool                `json:"partial,omitempty"`
	ScannedAt  time.Time           `json:"scanned_at"`
	TotalBytes int64               `json:"total_bytes"`
	Groups     map[string]LogGroup `json:"groups"`
}

type temporaryLog struct {
	name string
	size int64
}

type logInventory struct {
	groups                 map[string]LogGroup
	available, partial     bool
	scannedAt, dirModified time.Time
	byName, byID           map[string]*LogFile
	requests               []*LogFile // Oldest first, so most notifications append.
	mains                  []LogFile
	temporary              []temporaryLog
	pending                int
	missed                 uint64
}

func newInventory() *logInventory {
	return &logInventory{
		missed: logIndexes.missed.Load(),
		groups: map[string]LogGroup{LogMain: {}, LogRequest: {}, LogError: {}, LogTemporary: {}, LogOther: {}},
		byName: make(map[string]*LogFile), byID: make(map[string]*LogFile),
	}
}

func (v *logInventory) count(f LogFile, delta int) {
	if f.Kind == LogTemporary && delta > 0 && len(v.temporary) < logDirectoryBatch {
		v.temporary = append(v.temporary, temporaryLog{f.Name, f.Size})
	}
	g := v.groups[f.Kind]
	g.Count += delta
	g.Bytes += int64(delta) * f.Size
	v.groups[f.Kind] = g
}

func requestOrder(a, b *LogFile) int {
	if n := a.Timestamp.Compare(b.Timestamp); n != 0 {
		return n
	}
	return cmp.Compare(a.ID, b.ID)
}

func (v *logInventory) add(f LogFile) {
	v.count(f, 1)
	if f.Kind == LogMain {
		v.mains = append(v.mains, f)
	} else if f.request() {
		p := &f
		v.byName[f.Name], v.byID[f.ID] = p, p
		if !f.inspected {
			v.pending++
		}
		pos, _ := slices.BinarySearchFunc(v.requests, p, requestOrder)
		v.requests = slices.Insert(v.requests, pos, p)
	}
}

func (v *logInventory) remove(f *LogFile) {
	pos, found := slices.BinarySearchFunc(v.requests, f, requestOrder)
	if !found {
		return
	}
	v.requests = slices.Delete(v.requests, pos, pos+1)
	v.untrack(f)
	v.count(*f, -1)
}

func (v *logInventory) untrack(f *LogFile) {
	delete(v.byName, f.Name)
	delete(v.byID, f.ID)
	if !f.inspected {
		v.pending--
	}
}

// Keep the disk totals. Advancing the slice avoids moving the entire window
// on each append to a full index. Clear the old pointer before releasing it.
func (v *logInventory) evictOldest() {
	v.untrack(v.requests[0])
	v.requests[0] = nil
	v.requests = v.requests[1:]
}

// LogIndex is an in-memory index for one configured directory. Readers never
// wait for a full walk. An initial page contains names and stat data only.
type LogIndex struct {
	dir    string
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.RWMutex
	*logInventory
	scanning, backfilling, dirty bool
	discardScan, needMetadata    bool
	removals                     uint64
	arrivals                     map[string]struct{}
	used                         time.Time // Protected by logIndexes.
}

type logNotification struct {
	path string
	done chan struct{}
}

var logIndexes = struct {
	sync.Mutex
	entries   map[string]*LogIndex
	worker    sync.Once
	missed    atomic.Uint64
	pending   atomic.Int64
	incoming  chan logNotification
	scans     chan struct{}
	lookups   chan struct{}
	backfills chan struct{}
}{
	entries:   make(map[string]*LogIndex),
	incoming:  make(chan logNotification, 256),
	scans:     make(chan struct{}, maxLogDirectories),
	lookups:   make(chan struct{}, 1),
	backfills: make(chan struct{}, maxLogDirectories),
}

// NotifyRequestLog is called after the final rename. Queue overflow is repaired
// by reconciliation. No directory I/O, locks or per-request goroutines here.
func NotifyRequestLog(path string) {
	if len(path) == 0 || len(path) > 4096 {
		return
	}
	logIndexes.pending.Add(1)
	select {
	case logIndexes.incoming <- logNotification{path: path}:
	default:
		logIndexes.missed.Add(1)
		logIndexes.pending.Add(-1)
	}
}

// SyncRequests lets a management reader observe already queued publications.
// A marker waits only for the preceding batch, never for a quiet directory.
// Writers do not wait for the reader, metadata extraction or a directory walk.
func (idx *LogIndex) SyncRequests(ctx context.Context) bool {
	if logIndexes.pending.Load() == 0 {
		return ctx.Err() == nil && idx.ctx.Err() == nil
	}
	done := make(chan struct{})
	select {
	case logIndexes.incoming <- logNotification{done: done}:
	case <-ctx.Done():
		return false
	case <-idx.ctx.Done():
		return false
	}
	select {
	case <-done:
		return true
	case <-ctx.Done():
	case <-idx.ctx.Done():
	}
	return false
}

func logDirectoryKey(dir string) string {
	if strings.TrimSpace(dir) == "" {
		return ""
	}
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return ""
	}
	return filepath.Clean(absolute)
}

func lookupLogIndex(dir string, create bool) *LogIndex {
	key := logDirectoryKey(dir)
	logIndexes.Lock()
	defer logIndexes.Unlock()
	if idx := logIndexes.entries[key]; idx != nil {
		idx.used = time.Now()
		return idx
	}
	if !create {
		return nil
	}
	if len(logIndexes.entries) >= maxLogDirectories {
		var oldest *LogIndex
		for _, idx := range logIndexes.entries {
			if oldest == nil || idx.used.Before(oldest.used) {
				oldest = idx
			}
		}
		oldest.cancel()
		delete(logIndexes.entries, oldest.dir)
	}
	ctx, cancel := context.WithCancel(context.Background())
	idx := &LogIndex{dir: key, ctx: ctx, cancel: cancel, logInventory: newInventory(), used: time.Now()}
	logIndexes.entries[key] = idx
	logIndexes.worker.Do(func() {
		go func() {
			for event := range logIndexes.incoming {
				if event.done != nil {
					close(event.done)
					continue
				}
				if active := lookupLogIndex(filepath.Dir(event.path), false); active != nil {
					active.publish(strings.Clone(filepath.Base(event.path)))
				}
				logIndexes.pending.Add(-1)
			}
		}()
	})
	return idx
}

// DirectoryIndex performs at most one small batch inline for a cold directory.
// Large and changing directories are reconciled off the polling path.
func DirectoryIndex(dir string) *LogIndex {
	idx := lookupLogIndex(dir, true)
	idx.refresh()
	return idx
}

func (idx *LogIndex) refresh() {
	info, err := os.Lstat(idx.dir)
	idx.mu.Lock()
	if idx.scanning || idx.ctx.Err() != nil {
		idx.mu.Unlock()
		return
	}
	if err != nil || !info.IsDir() {
		idx.logInventory = newInventory()
		idx.dirty = false
		idx.removals++
		idx.scannedAt = time.Now().UTC()
		idx.partial = err == nil || !os.IsNotExist(err)
		idx.mu.Unlock()
		return
	}
	age := time.Since(idx.scannedAt)
	changed := !info.ModTime().Equal(idx.dirModified)
	missed := idx.missed != logIndexes.missed.Load()
	small := len(idx.byID)+len(idx.mains)+idx.groups[LogOther].Count+idx.groups[LogTemporary].Count < logDirectoryBatch
	if idx.available && !idx.dirty && !missed && age < logIndexRefresh && (!changed || !small && age < logIndexChangeDelay) {
		idx.mu.Unlock()
		return
	}
	select {
	case logIndexes.scans <- struct{}{}:
	default:
		idx.dirty = true
		idx.mu.Unlock()
		return
	}
	idx.scanning = true
	idx.discardScan = false
	idx.dirty = false
	idx.arrivals = make(map[string]struct{})
	idx.mu.Unlock()

	if !small {
		go idx.scan(info.ModTime(), nil)
		return
	}
	first := make(chan struct{})
	go idx.scan(info.ModTime(), first)
	<-first
}

func (idx *LogIndex) scan(modified time.Time, first chan struct{}) {
	next := newInventory()
	next.dirModified = modified
	var files logCandidates
	defer func() {
		next.finish(files)
		idx.mu.Lock()
		if idx.discardScan || idx.ctx.Err() != nil {
			idx.dirty = true
		} else if next.available || !idx.available {
			for _, f := range next.requests {
				if old := idx.byID[f.ID]; old != nil && old.inspected {
					*f = *old
					next.pending--
				}
			}
			for name := range idx.arrivals {
				f := idx.byName[name]
				if f == nil || !next.mergeRequest(*f, maxLogIndexFiles) {
					idx.dirty = true
				}
			}
			next.scannedAt = time.Now().UTC()
			idx.logInventory = next
		} else {
			idx.partial = true
		}
		idx.arrivals = nil
		idx.scanning = false
		metadata := idx.needMetadata
		idx.needMetadata = false
		idx.mu.Unlock()
		<-logIndexes.scans
		if metadata {
			idx.StartMetadataIndex()
		}
		if first != nil {
			close(first)
		}
	}()
	root, err := openLogRoot(idx.dir)
	if err != nil {
		next.partial = true
		return
	}
	defer func() { _ = root.Close() }()
	d, err := root.Open(".")
	if err != nil {
		next.partial = true
		return
	}
	defer func() { _ = d.Close() }()
	next.available = true
	for idx.ctx.Err() == nil {
		batch, readErr := readDirectoryBatch(root, d, "")
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			next.partial = true
			next.available = false
			return
		}
		for _, f := range batch {
			next.collect(&files, f, maxLogIndexFiles)
		}
		if errors.Is(readErr, io.EOF) {
			return
		}
		if first != nil {
			idx.mu.Lock()
			if !idx.available && !idx.discardScan {
				idx.available = true
				idx.scannedAt = time.Now().UTC()
				for _, f := range batch {
					if f.request() {
						idx.mergeRequest(f, maxLogIndexFiles)
					} else if f.Name != MainLogName || !slices.ContainsFunc(idx.mains, func(m LogFile) bool { return m.Name == MainLogName }) {
						idx.add(f)
					}
				}
				slices.SortFunc(idx.mains, func(a, b LogFile) int { return candidateOrder(&a, &b) })
			}
			idx.mu.Unlock()
			close(first)
			first = nil
		}
		// Yield between batches, even on very fast local filesystems.
		time.Sleep(time.Millisecond)
	}
}

func (idx *LogIndex) publish(name string) {
	idx.mu.RLock()
	removals := idx.removals
	idx.mu.RUnlock()
	root, err := openLogRoot(idx.dir)
	if err != nil {
		return
	}
	defer func() { _ = root.Close() }()
	info, err := root.Lstat(name)
	if err != nil {
		return
	}
	f, ok := describeLogEntry(root, idx.dir, name, info)
	if !ok || !f.request() {
		return
	}
	inspectRequestMetadata(root, &f)
	idx.mu.Lock()
	if removals != idx.removals || !f.inspected {
		// A prune may have completed during metadata I/O. Recheck outside
		// the lock so removal of another file cannot hide this publication.
		removals = idx.removals
		idx.mu.Unlock()
		current, errStat := root.Lstat(name)
		if errStat != nil || !f.same(current) {
			return
		}
		idx.mu.Lock()
	}
	defer idx.mu.Unlock()
	if idx.ctx.Err() != nil {
		return
	}
	if removals != idx.removals {
		idx.dirty = true
		return
	}
	if !idx.mergeRequest(f, maxLogIndexFiles) {
		idx.dirty = true
	}
	if idx.scanning {
		// A walk can span many queue drains. Retain only names, bounded
		// by the inventory, and replay the latest version of each at swap.
		if len(idx.arrivals) < maxLogIndexFiles {
			idx.arrivals[name] = struct{}{}
		} else {
			idx.dirty = true
		}
	}
}

// Directory returns the configured root pinned to this index. Do not re-read
// the handler's current path in the middle of an operation during reload.
func (idx *LogIndex) Directory() string { return idx.dir }

func (idx *LogIndex) progressLocked() (indexing, partial bool) {
	return idx.scanning || idx.backfilling || idx.dirty, idx.partial || idx.missed != logIndexes.missed.Load()
}

// Progress does not stat the active log or temporary files on page requests.
func (idx *LogIndex) Progress() (indexing, partial bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.progressLocked()
}

func (idx *LogIndex) Status() LogDirectoryStatus {
	idx.refreshMain()
	idx.mu.RLock()
	indexing, partial := idx.progressLocked()
	status := LogDirectoryStatus{
		Available: idx.available, Indexing: indexing, Partial: partial,
		ScannedAt: idx.scannedAt, Groups: make(map[string]LogGroup, 5),
	}
	for kind, g := range idx.groups {
		status.Groups[kind] = g
		status.TotalBytes += g.Bytes
	}
	temporary := slices.Clone(idx.temporary)
	idx.mu.RUnlock()
	if len(temporary) > 0 {
		status.refreshTemporary(idx.dir, temporary)
	}
	return status
}

// Appends to a spool do not update the directory mtime. A published file
// may also still be counted under its previous temporary name. Recheck at
// most one batch on the status endpoint, outside the inventory lock.
func (s *LogDirectoryStatus) refreshTemporary(dir string, files []temporaryLog) {
	root, err := openLogRoot(dir)
	if err != nil {
		s.Partial = true
		return
	}
	defer func() { _ = root.Close() }()
	g := s.Groups[LogTemporary]
	if g.Count > len(files) {
		s.Partial = true
	}
	for _, f := range files {
		info, errStat := root.Lstat(f.name)
		if errStat != nil && !os.IsNotExist(errStat) {
			s.Partial = true
			continue
		}
		current, ok := describeLogFile(dir, f.name, info)
		if !ok {
			g.Count--
		}
		g.Bytes += current.Size - f.size
	}
	s.TotalBytes += g.Bytes - s.Groups[LogTemporary].Bytes
	s.Groups[LogTemporary] = g
}

// VisitRequests visits copies newest first. The callback must not perform I/O.
// The result reports whether the filename index can establish uniqueness.
func (idx *LogIndex) VisitRequests(visit func(LogFile) bool) bool {
	return idx.visitRequests(false, visit)
}

func (idx *LogIndex) visitRequests(requireComplete bool, visit func(LogFile) bool) bool {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	complete := !idx.scanning && !idx.dirty && !idx.partial
	if requireComplete && !complete {
		return false
	}
	for i := len(idx.requests) - 1; i >= 0; i-- {
		if !visit(*idx.requests[i]) {
			break
		}
	}
	return complete && idx.missed == logIndexes.missed.Load()
}

// FindRequestMatches returns at most two rows to distinguish a unique legacy
// download from an ambiguous one. The suffix is only a disk I/O filter. The
// caller must still compare the complete parsed ID or download name.
func (idx *LogIndex) FindRequestMatches(ctx context.Context, suffix string, match func(LogFile) bool) ([]LogFile, error) {
	var matches []LogFile
	add := func(f LogFile) bool {
		if match(f) {
			matches = append(matches, f)
		}
		return len(matches) < 2
	}
	if idx.visitRequests(true, add) || len(matches) == 2 {
		return matches, nil
	}

	// The retained window cannot prove uniqueness. Start from scratch,
	// outside the index lock, without displacing any rows in that window.
	if err := acquireLogSlot(ctx, logIndexes.lookups); err != nil {
		return nil, err
	}
	defer func() { <-logIndexes.lookups }()
	root, err := openLogRoot(idx.dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	matches = matches[:0]
	err = walkLogMatches(ctx, root, suffix, func(f LogFile) error {
		if f.request() && !add(f) {
			return fs.SkipAll
		}
		return nil
	})
	if err != nil && !errors.Is(err, fs.SkipAll) {
		return nil, err
	}
	return matches, nil
}

// RequestPage seeks directly to a stable boundary even if that row has been
// deleted. The common unfiltered case only copies the requested page.
func (idx *LogIndex) RequestPage(before time.Time, id string, limit int, match func(LogFile) bool) ([]LogFile, int, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	n := len(idx.requests)
	boundary := n
	if id != "" {
		boundary, _ = slices.BinarySearchFunc(idx.requests, &LogFile{Timestamp: before, ID: id}, requestOrder)
	}
	page := make([]LogFile, 0, min(limit, n))
	indexing := idx.scanning || idx.dirty || idx.backfilling
	if match == nil {
		for i := boundary - 1; i >= 0 && len(page) < limit; i-- {
			page = append(page, *idx.requests[i])
		}
		return page, n, indexing
	}
	total := 0
	for i := n - 1; i >= 0; i-- {
		f := idx.requests[i]
		if !match(*f) {
			continue
		}
		total++
		if i < boundary && len(page) < limit {
			page = append(page, *f)
		}
	}
	return page, total, indexing
}

func (idx *LogIndex) Request(id string) (LogFile, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if f := idx.byID[id]; f != nil {
		return *f, true
	}
	return LogFile{}, false
}

// ValidateRequests rechecks only a bounded result page and forgets stale IDs.
func (idx *LogIndex) ValidateRequests(page []LogFile) []LogFile {
	if len(page) == 0 {
		return page
	}
	root, err := openLogRoot(idx.dir)
	if err != nil {
		return page[:0]
	}
	defer func() { _ = root.Close() }()
	valid := page[:0]
	for _, f := range page {
		if info, errStat := root.Lstat(f.Name); errStat == nil && f.same(info) {
			valid = append(valid, f)
			continue
		}
		idx.mu.Lock()
		if old := idx.byID[f.ID]; old != nil {
			idx.remove(old)
			idx.removals++
			idx.discardScan = idx.scanning
		}
		idx.dirty = true
		idx.mu.Unlock()
	}
	return valid
}

// Forget only confirmed deletions. Keep metadata for surviving rows and
// discard an overlapping scan that could otherwise publish deleted names.
func forgetPrunedLogs(dir string, removed []LogFile) {
	idx := lookupLogIndex(dir, false)
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.dirty = true
	idx.removals++
	idx.discardScan = idx.scanning
	mains := make(map[string]logIdentity)
	for _, f := range removed {
		if f.Kind == LogMain {
			mains[f.Name] = f.identity
			continue
		}
		if old := idx.byID[f.ID]; old != nil {
			idx.count(*old, -1)
			idx.untrack(old)
		}
	}
	if len(removed) > len(mains) {
		idx.requests = slices.DeleteFunc(idx.requests, func(f *LogFile) bool { return idx.byID[f.ID] == nil })
	}
	if len(mains) > 0 {
		idx.mains = slices.DeleteFunc(idx.mains, func(f LogFile) bool {
			if id, ok := mains[f.Name]; ok && f.identity == id {
				idx.count(f, -1)
				return true
			}
			return false
		})
	}
}

// refreshMain accounts for appends that do not change the directory mtime.
// If the active inode has moved, queue a walk to locate its rotated name.
func (idx *LogIndex) refreshMain() {
	root, err := openLogRoot(idx.dir)
	if err != nil {
		return
	}
	defer func() { _ = root.Close() }()
	info, err := root.Lstat(MainLogName)
	if err != nil && !os.IsNotExist(err) {
		return
	}
	current, exists := describeLogFile(idx.dir, MainLogName, info)
	idx.mu.Lock()
	rotated := false
	if n := len(idx.mains); n > 0 && idx.mains[n-1].Name == MainLogName {
		f := idx.mains[n-1]
		if !exists || current.identity != f.identity {
			rotated = true
			idx.dirty = true
		}
		idx.count(f, -1)
		idx.mains = idx.mains[:n-1]
	}
	if exists {
		if len(idx.mains)+len(idx.requests) >= maxLogIndexFiles {
			idx.partial = true
			if len(idx.requests) > 0 {
				idx.evictOldest()
			} else {
				idx.mains = slices.Delete(idx.mains, 0, 1)
			}
		}
		idx.add(current)
	}
	idx.mu.Unlock()
	if rotated {
		idx.refresh()
	}
}

// MainFiles returns active and rotated files in stream order. A current
// generation avoids copying the rotation history on a normal polling read.
func (idx *LogIndex) MainFiles(generation string) ([]LogFile, bool, bool) {
	idx.refreshMain()
	idx.mu.RLock()
	indexing := idx.scanning || idx.dirty
	// Omitted request rows alone do not imply a main-log gap.
	partial := idx.groups[LogMain].Count > len(idx.mains) || idx.partial && !idx.available
	if n := len(idx.mains); n > 0 && generation != "" {
		active := idx.mains[n-1]
		if active.Name == MainLogName && active.Generation() == generation {
			idx.mu.RUnlock()
			return []LogFile{active}, indexing, partial
		}
	}
	out := slices.Clone(idx.mains)
	idx.mu.RUnlock()
	return out, indexing, partial
}
