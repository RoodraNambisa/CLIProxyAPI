package logging

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	log "github.com/sirupsen/logrus"
)

const logDirCleanerInterval = time.Minute

var (
	logDirCleanerCancel  context.CancelFunc
	requestLogLimits     atomic.Pointer[requestRetention]
	logCleanupSlot       = make(chan struct{}, 1)
	ErrLogPreviewChanged = errors.New("log cleanup preview changed")
	// ErrLogPruneScopeTooLarge lets callers distinguish oversized plans
	// from stale versions without exposing a directory or a filename.
	ErrLogPruneScopeTooLarge = fmt.Errorf("%w: more than %d logs in scope, preview a narrower kind", errLogIndexFull, maxLogIndexFiles)
	logPlanKey               = func() []byte {
		key := make([]byte, 32)
		_, _ = rand.Read(key)
		return key
	}()
)

type requestRetention struct {
	bytes int64
	days  int
}

// ConfigureRequestLogRetention publishes the request policy without acquiring
// writerMu. ConfigureLogOutput already holds it during initialization/reload.
func ConfigureRequestLogRetention(maxMB, days int) {
	requestLogLimits.Store(&requestRetention{bytes: megabytesToBytesSaturated(maxMB), days: max(0, days)})
}

// LogDirectorySnapshot is a safe aggregate view of retained log files.
type LogDirectorySnapshot struct {
	Available  bool       `json:"available"`
	FileCount  int        `json:"file_count"`
	TotalBytes int64      `json:"total_bytes"`
	OldestAt   *time.Time `json:"oldest_at,omitempty"`
	NewestAt   *time.Time `json:"newest_at,omitempty"`
}

func (s *LogDirectorySnapshot) add(f LogFile) {
	s.FileCount++
	s.TotalBytes += f.Size
	s.includeTime(f.Modified)
}

func (s *LogDirectorySnapshot) includeTime(modified time.Time) {
	if s.OldestAt == nil {
		oldest, newest := modified, modified
		s.OldestAt, s.NewestAt = &oldest, &newest
		return
	}
	if modified.Before(*s.OldestAt) {
		*s.OldestAt = modified
	}
	if modified.After(*s.NewestAt) {
		*s.NewestAt = modified
	}
}

// LogCleanupResult preserves the original system storage API.
type LogCleanupResult struct {
	Before       LogDirectorySnapshot `json:"before"`
	After        LogDirectorySnapshot `json:"after"`
	RemovedFiles int                  `json:"removed_files"`
	RemovedBytes int64                `json:"removed_bytes"`
	FailedFiles  int                  `json:"failed_files"`
}

type LogPrunePolicy struct {
	Kind          string
	OlderThanDays int
	MaxBytes      int64
	maxFiles      int
	All           bool
}

type LogPruneResult struct {
	MatchedFiles   int    `json:"matched_files"`
	MatchedBytes   int64  `json:"matched_bytes"`
	ProtectedFiles int    `json:"protected_files"`
	Version        string `json:"version"`
	RemovedFiles   int    `json:"removed_files"`
	RemovedBytes   int64  `json:"removed_bytes"`
	FailedFiles    int    `json:"failed_files"`
	before, after  LogDirectorySnapshot
}

func configureLogDirCleanerLocked(logDir string, maxTotalSizeMB, retentionDays int, protectedPath string) {
	stopLogDirCleanerLocked()
	dir := logDirectoryKey(logDir)
	if dir == "" {
		return
	}
	// Register before an initial retention pass so early notifications have
	// a destination. No directory traversal runs under writerMu.
	lookupLogIndex(dir, true)
	ctx, cancel := context.WithCancel(context.Background())
	logDirCleanerCancel = cancel
	go runLogDirCleaner(ctx, dir, megabytesToBytesSaturated(maxTotalSizeMB), max(retentionDays, 0), protectedPath)
}

func megabytesToBytesSaturated(megabytes int) int64 {
	if megabytes <= 0 {
		return 0
	}
	if int64(megabytes) > math.MaxInt64/(1024*1024) {
		return math.MaxInt64
	}
	return int64(megabytes) * 1024 * 1024
}

func stopLogDirCleanerLocked() {
	if logDirCleanerCancel != nil {
		logDirCleanerCancel()
		logDirCleanerCancel = nil
	}
}

// ServerLogCleaner owns only an embedded server's retention worker. The CLI
// already owns a process-wide cleaner and manages its writer separately.
type ServerLogCleaner struct {
	dir    string
	mu     sync.Mutex
	stop   func()
	closed bool
}

// NewServiceLogCleaner binds a private directory even when the host owns
// another output. The listener starts it only after a successful bind.
func NewServiceLogCleaner(dir string) *ServerLogCleaner {
	if dir == "" {
		return nil
	}
	return &ServerLogCleaner{dir: dir}
}

func NewServerLogCleaner(dir string) *ServerLogCleaner {
	writerMu.Lock()
	defer writerMu.Unlock()
	if startupLogDir != "" || dir == "" {
		return nil
	}
	return &ServerLogCleaner{dir: dir}
}

// Apply replaces the previous worker only after the configuration commits.
// Each server has its own limits and never reconfigures the host logger.
func (c *ServerLogCleaner) Apply(cfg *config.Config) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if c.stop != nil {
		c.stop()
		c.stop = nil
	}
	requests := requestRetention{megabytesToBytesSaturated(cfg.RequestLogRetention.MaxTotalSizeMB), cfg.RequestLogRetention.Days}
	maxBytes, days := megabytesToBytesSaturated(cfg.LogsMaxTotalSizeMB), cfg.LogsRetentionDays
	if requests.bytes == 0 && requests.days <= 0 && maxBytes == 0 && days <= 0 {
		return
	}
	protected := ""
	if cfg.LoggingToFile {
		protected = filepath.Join(c.dir, MainLogName)
	}
	lookupLogIndex(c.dir, true)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	c.stop = func() {
		cancel()
		<-done
	}
	go func() {
		defer close(done)
		runLogRetention(ctx, c.dir, maxBytes, days, protected, func() *requestRetention { return &requests })
	}()
}

func (c *ServerLogCleaner) Stop() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	if c.stop != nil {
		c.stop()
		c.stop = nil
	}
}

func runLogDirCleaner(ctx context.Context, dir string, maxBytes int64, days int, protectedPath string) {
	runLogRetention(ctx, dir, maxBytes, days, protectedPath, requestLogLimits.Load)
}

func runLogRetention(ctx context.Context, dir string, maxBytes int64, days int, protectedPath string, requests func() *requestRetention) {
	ticker := time.NewTicker(logDirCleanerInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		var policies []LogPrunePolicy
		if p := requests(); p != nil && (p.days > 0 || p.bytes > 0) {
			policies = append(policies, LogPrunePolicy{Kind: "requests", OlderThanDays: p.days, MaxBytes: p.bytes})
		}
		if days > 0 || maxBytes > 0 {
			policies = append(policies, LogPrunePolicy{Kind: "all", OlderThanDays: days, MaxBytes: maxBytes})
		}
		if len(policies) > 0 {
			result, err := pruneLogs(ctx, dir, protectedPath, policies, time.Now().UTC(), false, "")
			if err != nil && ctx.Err() == nil {
				log.Warn("logging: failed to clean log history")
			}
			if result.RemovedFiles > 0 || result.FailedFiles > 0 {
				log.WithFields(log.Fields{"removed_files": result.RemovedFiles, "removed_bytes": result.RemovedBytes, "failed_files": result.FailedFiles}).Debug("logging: cleaned old log history")
			}
		}
		if ctx.Err() != nil {
			return
		}
		DirectoryIndex(dir)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// CleanupLogDirectory retains the legacy, unversioned system cleanup shape.
// Its eligible files are subject to the same ownership and link checks.
func CleanupLogDirectory(logDir string, retentionDays int, maxBytes int64, protectedPath string, now time.Time) (LogCleanupResult, error) {
	policy := LogPrunePolicy{Kind: "all", OlderThanDays: retentionDays, MaxBytes: maxBytes}
	r, err := pruneLogPlan(context.Background(), logDir, protectedPath, []LogPrunePolicy{policy}, now, logPrunePlan{})
	return LogCleanupResult{Before: r.before, After: r.after, RemovedFiles: r.RemovedFiles, RemovedBytes: r.RemovedBytes, FailedFiles: r.FailedFiles}, err
}

func enforceLogDirSizeLimit(logDir string, maxBytes int64, protectedPath string) (int, error) {
	policy := LogPrunePolicy{Kind: "all", MaxBytes: maxBytes}
	result, err := pruneLogs(context.Background(), logDir, protectedPath, []LogPrunePolicy{policy}, time.Now().UTC(), false, "")
	return result.RemovedFiles, err
}

// PruneLogFiles always rebuilds the proposed set from disk, never from the
// eventually consistent browsing index. Only the preview can mint a version.
func PruneLogFiles(ctx context.Context, dir, protectedPath string, policy LogPrunePolicy, preview bool, version string) (LogPruneResult, error) {
	if !preview && version == "" {
		return LogPruneResult{}, ErrLogPreviewChanged
	}
	if preview {
		version = ""
	}
	return pruneLogs(ctx, dir, protectedPath, []LogPrunePolicy{policy}, time.Now().UTC(), preview, version)
}

func (p LogPrunePolicy) includes(f LogFile) bool {
	if !f.request() && f.Kind != LogMain {
		return false
	}
	return p.Kind == f.Kind || p.Kind == "all" || p.Kind == "requests" && f.request()
}

// Check ownership before computing quotas. Otherwise a foreign file can
// displace a real log even if the final unlink is refused. Custom routes
// have already passed the same check in describeLogEntry.
func (p LogPrunePolicy) owns(root *os.Root, f LogFile) bool {
	return p.includes(f) && (!f.request() || f.Path == "" || hasRequestMarker(root, f))
}

func walkLogDirectory(ctx context.Context, root *os.Root, visit func(LogFile) error) error {
	return walkLogMatches(ctx, root, "", visit)
}

func walkLogMatches(ctx context.Context, root *os.Root, suffix string, visit func(LogFile) error) error {
	d, err := root.Open(".")
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		batch, readErr := readDirectoryBatch(root, d, suffix)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return readErr
		}
		for _, f := range batch {
			if err = visit(f); err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
			return ctx.Err()
		}
	}
}

func pruneOrder(a, b LogFile) int {
	if n := a.Modified.Compare(b.Modified); n != 0 {
		return n
	}
	return cmp.Compare(a.Name, b.Name)
}

func collectPruneFiles(ctx context.Context, root *os.Root, scope LogPrunePolicy) ([]LogFile, error) {
	var files []LogFile
	err := walkLogDirectory(ctx, root, func(f LogFile) error {
		if scope.owns(root, f) {
			if len(files) >= maxLogIndexFiles {
				return ErrLogPruneScopeTooLarge
			}
			files = append(files, f)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(files, pruneOrder)
	return files, ctx.Err()
}

func (p LogPrunePolicy) cutoff(now time.Time) time.Time {
	return now.UTC().AddDate(0, 0, -min(max(p.OlderThanDays, 0), 3650000))
}

func (p LogPrunePolicy) matches(f LogFile, cutoff time.Time, count int, total int64) bool {
	return p.All || p.maxFiles > 0 && count > p.maxFiles || p.OlderThanDays > 0 && f.Modified.Before(cutoff) || p.MaxBytes > 0 && total > p.MaxBytes
}

// Files are oldest first. A request-specific pass (ordinary and error files)
// runs before the directory-wide pass, without double-counting its removals.
func (p LogPrunePolicy) selectFiles(files []LogFile, marked []bool, protected string, now time.Time) {
	var total int64
	var count int
	for i, f := range files {
		if !marked[i] && p.includes(f) {
			total += f.Size
			count++
		}
	}
	cutoff := p.cutoff(now)
	for i, f := range files {
		if marked[i] || f.Name == protected || !p.includes(f) {
			continue
		}
		if p.matches(f, cutoff, count, total) {
			marked[i] = true
			total -= f.Size
			count--
		}
	}
}

func pruneLogs(ctx context.Context, dir, protectedPath string, policies []LogPrunePolicy, now time.Time, preview bool, version string) (LogPruneResult, error) {
	plan := logPrunePlan{preview: preview, version: version, automatic: !preview && version == ""}
	return pruneLogPlan(ctx, dir, protectedPath, policies, now, plan)
}

// Only configured retention may advance beyond a single validated plan.
// The legacy unversioned endpoint retains its original scope limit.
type logPrunePlan struct {
	preview, automatic bool
	version            string
}

func acquireLogSlot(ctx context.Context, slot chan struct{}) error {
	select {
	case slot <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-slot
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func pruneLogPlan(ctx context.Context, dir, protectedPath string, policies []LogPrunePolicy, now time.Time, plan logPrunePlan) (LogPruneResult, error) {
	var result LogPruneResult
	if err := acquireLogSlot(ctx, logCleanupSlot); err != nil {
		return result, err
	}
	defer func() { <-logCleanupSlot }()
	dir = logDirectoryKey(dir)
	protected := ""
	if strings.TrimSpace(protectedPath) != "" && logDirectoryKey(filepath.Dir(protectedPath)) == dir {
		protected = filepath.Base(protectedPath)
	}
	root, err := openLogRoot(dir)
	var files []LogFile
	if err == nil {
		defer func() { _ = root.Close() }()
		if plan.automatic {
			return enforceLogRetention(ctx, root, protected, policies, now, logRetentionBatch)
		}
		result.before.Available = true
		files, err = collectPruneFiles(ctx, root, policies[len(policies)-1])
		if errors.Is(err, ErrLogPruneScopeTooLarge) {
			return result, fmt.Errorf("%w: %w", ErrLogPreviewChanged, err)
		}
		if err != nil {
			return result, err
		}
	} else if !os.IsNotExist(err) {
		return result, err
	}
	marked := make([]bool, len(files))
	for _, policy := range policies {
		policy.selectFiles(files, marked, protected, now)
	}
	digest := hmac.New(sha256.New, logPlanKey)
	_, _ = fmt.Fprintf(digest, "%s\x00%s\x00%v/%t\n", dir, protected, policies, result.before.Available)
	var protectedGeneration string
	for i, f := range files {
		if i%logDirectoryBatch == 0 && ctx.Err() != nil {
			return result, ctx.Err()
		}
		result.before.add(f)
		if f.Name == protected {
			// Appending to an active log is expected, including access logs
			// from the preview itself. Bind its identity and the actual targets.
			protectedGeneration = f.Generation()
			result.ProtectedFiles++
			continue
		}
		_, _ = fmt.Fprintf(digest, "%q/%s/%d/%d/%t\n", f.Name, f.Generation(), f.Modified.UnixNano(), f.Size, marked[i])
		if marked[i] {
			result.MatchedFiles++
			result.MatchedBytes += f.Size
		}
	}
	_, _ = fmt.Fprintf(digest, "protected=%s/%d", protectedGeneration, result.ProtectedFiles)
	if err = ctx.Err(); err != nil {
		return result, err
	}
	result.Version = base64.RawURLEncoding.EncodeToString(digest.Sum(nil))
	if plan.preview {
		return result, nil
	}
	if plan.version != "" && !hmac.Equal([]byte(plan.version), []byte(result.Version)) {
		result.Version = ""
		return result, ErrLogPreviewChanged
	}
	result.after.Available = result.before.Available
	targets := files[:0]
	for i, f := range files {
		if marked[i] {
			targets = append(targets, f)
		} else {
			result.after.add(f)
		}
	}
	err = result.remove(ctx, root, targets)
	return result, err
}

// Both paths recheck the exact object from the scan. On cancellation, only
// forget files that were successfully unlinked, including a partial batch.
func (r *LogPruneResult) remove(ctx context.Context, root *os.Root, targets []LogFile) error {
	removed := targets[:0]
	defer func() {
		if len(removed) > 0 {
			forgetPrunedLogs(root.Name(), removed)
		}
	}()
	for _, f := range targets {
		if err := ctx.Err(); err != nil {
			return err
		}
		if removePruneTarget(root, f) {
			removed = append(removed, f)
			r.RemovedFiles++
			r.RemovedBytes += f.Size
		} else {
			r.FailedFiles++
			r.after.add(f)
		}
	}
	return nil
}

func removePruneTarget(root *os.Root, f LogFile) bool {
	if f.Name == MainLogName {
		// A reload can enable the writer after the plan was collected.
		// Skip a busy switch and serialize only this one unlink with it.
		if !writerMu.TryLock() {
			return false
		}
		defer writerMu.Unlock()
		if logWriter != nil && logDirectoryKey(logWriter.Filename) == filepath.Join(root.Name(), MainLogName) {
			return false
		}
	}
	if f.request() && !hasRequestMarker(root, f) {
		return false
	}
	info, err := root.Lstat(f.Name)
	return err == nil && f.same(info) && root.Remove(f.Name) == nil
}

// ClearMainLogs preserves the original DELETE /logs behavior while checking
// file ownership and truncating only a validated open handle.
func ClearMainLogs(ctx context.Context, dir string) (int, error) {
	if err := acquireLogSlot(ctx, logCleanupSlot); err != nil {
		return 0, err
	}
	defer func() { <-logCleanupSlot }()
	root, err := openLogRoot(logDirectoryKey(dir))
	if err != nil {
		return 0, err
	}
	defer func() { _ = root.Close() }()
	files, err := collectPruneFiles(ctx, root, LogPrunePolicy{Kind: LogMain})
	if err != nil {
		return 0, err
	}
	cleared := files[:0]
	defer func() { forgetPrunedLogs(dir, cleared) }()
	removed := 0
	for _, f := range files {
		if err = ctx.Err(); err != nil {
			return removed, err
		}
		if f.Name == MainLogName {
			file, errOpen := f.openChecked(root, os.O_WRONLY)
			if errOpen != nil {
				return removed, errOpen
			}
			errTruncate := file.Truncate(0)
			errClose := file.Close()
			if err = errors.Join(errTruncate, errClose); err != nil {
				return removed, err
			}
		} else if info, e := root.Lstat(f.Name); e == nil && f.same(info) {
			if err = root.Remove(f.Name); err != nil {
				return removed, err
			}
			cleared = append(cleared, f)
			removed++
		}
	}
	return removed, nil
}
