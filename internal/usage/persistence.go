package usage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
)

const (
	StatisticsFileVersion    = 3
	previousStreamVersion    = 2
	legacyStatisticsVersion  = 1
	StatisticsFileName       = "usage-statistics.snapshot"
	legacyStatisticsFileName = "usage-statistics.json"
	pendingStatisticsSuffix  = ".pending"
)

var statisticsPersistenceMu sync.Mutex

var ErrUsageHistoryChanged = errors.New("usage history changed before cleanup could be saved")

// StatisticsFilePayload is the legacy version 1 representation retained for
// compatibility imports and one-time migration.
type StatisticsFilePayload struct {
	Version    int                `json:"version"`
	ExportedAt time.Time          `json:"exported_at"`
	Usage      StatisticsSnapshot `json:"usage"`
}

const statisticsStreamBatchSize = 512

type statisticsStreamEnvelope struct {
	PendingSource   string         `json:"pending_source,omitempty"`
	PendingMore     bool           `json:"pending_more,omitempty"`
	ConsumedPending string         `json:"consumed_pending,omitempty"`
	Kind            string         `json:"kind"`
	Version         int            `json:"version,omitempty"`
	ExportedAt      time.Time      `json:"exported_at,omitempty"`
	TotalRequests   int64          `json:"total_requests,omitempty"`
	SuccessCount    int64          `json:"success_count,omitempty"`
	FailureCount    int64          `json:"failure_count,omitempty"`
	TotalTokens     int64          `json:"total_tokens,omitempty"`
	API             string         `json:"api,omitempty"`
	Model           string         `json:"model,omitempty"`
	Detail          *RequestDetail `json:"detail,omitempty"`
	Records         int64          `json:"records,omitempty"`
	Rollup          *archiveRow    `json:"rollup,omitempty"`
	Rollups         int64          `json:"rollups,omitempty"`
	Overflow        bool           `json:"archive_overflow,omitempty"`
}

type persistedUsageRecord struct {
	API    string
	Model  string
	Detail RequestDetail
}

// PreparedStatisticsRestore contains an isolated restored store and migration
// metadata. Migration paths are internal filesystem details and must never be
// exposed through management responses.
type PreparedStatisticsRestore struct {
	Statistics      *RequestStatistics
	NeedsMigration  bool
	MigrationSource string
}

// PersistencePolicy controls destructive retention applied immediately before
// an automatic snapshot write.
type PersistencePolicy struct {
	MemoryMaxDetails    int
	MemoryRetentionDays int
	DetailRetentionDays int
	MaxBytes            int64
	// Guard writes against files that have not been inspected or restored.
	ExpectedStorage *StatisticsStorageSnapshot
}

// PersistenceResult describes one automatic snapshot write.
type PersistenceResult struct {
	Saved        bool   `json:"saved"`
	Pruned       int    `json:"pruned"`
	SizeBytes    int64  `json:"size_bytes"`
	DetailCount  int    `json:"detail_count"`
	SnapshotPath string `json:"-"`
}

// StatisticsStorageFileSnapshot describes one known Usage snapshot file.
type StatisticsStorageFileSnapshot struct {
	Exists     bool       `json:"exists"`
	SizeBytes  int64      `json:"size_bytes"`
	ModifiedAt *time.Time `json:"modified_at,omitempty"`
	info       os.FileInfo
}

// StatisticsStorageSnapshot is a safe aggregate view of Usage history files.
type StatisticsStorageSnapshot struct {
	Available  bool                          `json:"available"`
	TotalBytes int64                         `json:"total_bytes"`
	Main       StatisticsStorageFileSnapshot `json:"main"`
	Pending    StatisticsStorageFileSnapshot `json:"pending"`
	Legacy     StatisticsStorageFileSnapshot `json:"legacy"`
}

func (s StatisticsStorageSnapshot) HasHistory() bool {
	return s.Main.Exists || s.Pending.Exists || s.Legacy.Exists
}

// StatisticsFilePath returns the default on-disk path used for automatic usage
// statistics persistence.
func StatisticsFilePath(cfg *config.Config) string {
	logDir := strings.TrimSpace(logging.ResolveLogDirectory(cfg))
	if logDir == "" {
		return StatisticsFileName
	}
	return filepath.Join(filepath.Clean(logDir), StatisticsFileName)
}

// PendingStatisticsFilePath returns the sidecar used when shutdown happens
// before the main background restore can be applied safely.
func PendingStatisticsFilePath(path string) string {
	target := strings.TrimSpace(path)
	if target == "" {
		return ""
	}
	return filepath.Clean(target) + pendingStatisticsSuffix
}

// LegacyStatisticsFilePath returns the legacy snapshot path, when applicable.
func LegacyStatisticsFilePath(path string) string {
	return legacyStatisticsFilePath(path)
}

func legacyStatisticsFilePath(path string) string {
	target := strings.TrimSpace(path)
	if target == "" {
		return ""
	}
	target = filepath.Clean(target)
	if !strings.EqualFold(filepath.Base(target), StatisticsFileName) {
		return ""
	}
	return filepath.Join(filepath.Dir(target), legacyStatisticsFileName)
}

// InspectStatisticsStorage returns file counts and sizes without exposing paths.
func InspectStatisticsStorage(path string) (StatisticsStorageSnapshot, error) {
	var snapshot StatisticsStorageSnapshot
	paths := []struct {
		path   string
		target *StatisticsStorageFileSnapshot
	}{
		{path: path, target: &snapshot.Main},
		{path: PendingStatisticsFilePath(path), target: &snapshot.Pending},
		{path: legacyStatisticsFilePath(path), target: &snapshot.Legacy},
	}
	for _, item := range paths {
		if strings.TrimSpace(item.path) == "" {
			continue
		}
		info, errStat := os.Stat(item.path)
		if errStat != nil {
			if os.IsNotExist(errStat) {
				continue
			}
			return StatisticsStorageSnapshot{}, errStat
		}
		snapshot.Available = true
		if !info.Mode().IsRegular() {
			continue
		}
		modifiedAt := info.ModTime().UTC()
		item.target.Exists = true
		item.target.info = info
		item.target.SizeBytes = info.Size()
		item.target.ModifiedAt = &modifiedAt
		snapshot.TotalBytes += info.Size()
	}
	return snapshot, nil
}

// SaveSnapshotFile writes a complete statistics snapshot to disk atomically.
func SaveSnapshotFile(path string, snapshot StatisticsSnapshot) error {
	if snapshot.Archive == nil && snapshotDetailCount(snapshot) == 0 && (snapshot.TotalRequests != 0 || snapshot.SuccessCount != 0 || snapshot.FailureCount != 0 || snapshot.TotalTokens != 0) {
		header, errHeader := marshalStatisticsStreamLine(statisticsStreamEnvelope{
			Kind:          "header",
			Version:       StatisticsFileVersion,
			ExportedAt:    time.Now().UTC(),
			TotalRequests: snapshot.TotalRequests,
			SuccessCount:  snapshot.SuccessCount,
			FailureCount:  snapshot.FailureCount,
			TotalTokens:   snapshot.TotalTokens,
		})
		if errHeader != nil {
			return errHeader
		}
		footer, errFooter := marshalStatisticsStreamLine(statisticsStreamEnvelope{Kind: "footer"})
		if errFooter != nil {
			return errFooter
		}
		return writeFileAtomic(path, append(header, footer...))
	}
	stats := NewRequestStatistics()
	if _, errMerge := stats.mergeSnapshotContext(context.Background(), snapshot, false, false); errMerge != nil {
		return errMerge
	}
	_, errWrite := rewriteRequestStatisticsWithPolicyLocked(path, stats, PersistencePolicy{})
	return errWrite
}

// PersistRequestStatistics writes the current statistics snapshot to disk when
// there are unpersisted changes.
func PersistRequestStatistics(path string, stats *RequestStatistics) (bool, error) {
	result, errPersist := PersistRequestStatisticsWithPolicy(path, stats, PersistencePolicy{})
	return result.Saved, errPersist
}

// PersistRequestStatisticsWithPolicy applies retention and writes the current
// snapshot atomically when there are unpersisted changes.
func PersistRequestStatisticsWithPolicy(path string, stats *RequestStatistics, policy PersistencePolicy) (PersistenceResult, error) {
	if stats == nil {
		return PersistenceResult{SnapshotPath: path}, nil
	}
	statisticsPersistenceMu.Lock()
	defer statisticsPersistenceMu.Unlock()
	return persistRequestStatisticsWithPolicyLocked(path, stats, policy, false)
}

// PruneAndPersistRequestStatistics applies retention even when the current
// snapshot was previously persisted, then durably writes any changed result.
func PruneAndPersistRequestStatistics(path string, stats *RequestStatistics, policy PersistencePolicy) (PersistenceResult, error) {
	if stats == nil {
		return PersistenceResult{SnapshotPath: path}, nil
	}
	statisticsPersistenceMu.Lock()
	defer statisticsPersistenceMu.Unlock()
	return persistRequestStatisticsWithPolicyLocked(path, stats, policy, true)
}

// RewriteRequestStatisticsWithPolicy forces a stream rewrite. It is used
// after a generation-fenced legacy restore has been applied successfully.
func RewriteRequestStatisticsWithPolicy(path string, stats *RequestStatistics, policy PersistencePolicy) (PersistenceResult, error) {
	if stats == nil {
		return PersistenceResult{SnapshotPath: path}, nil
	}
	statisticsPersistenceMu.Lock()
	defer statisticsPersistenceMu.Unlock()
	return rewriteRequestStatisticsWithPolicyLocked(path, stats, policy)
}

func persistRequestStatisticsWithPolicyLocked(path string, stats *RequestStatistics, policy PersistencePolicy, inspectPersisted bool) (PersistenceResult, error) {
	return writeRequestStatisticsWithPolicyLocked(path, stats, policy, inspectPersisted, false)
}

func rewriteRequestStatisticsWithPolicyLocked(path string, stats *RequestStatistics, policy PersistencePolicy) (PersistenceResult, error) {
	return writeRequestStatisticsWithPolicyLocked(path, stats, policy, true, true)
}

func writeRequestStatisticsWithPolicyLocked(path string, stats *RequestStatistics, policy PersistencePolicy, inspectPersisted, force bool) (PersistenceResult, error) {
	result := PersistenceResult{SnapshotPath: path}

	manual := inspectPersisted && !force
	var cutoff time.Time
	if policy.DetailRetentionDays > 0 {
		cutoff = time.Now().UTC().AddDate(0, 0, -policy.DetailRetentionDays)
	}
	stats.flushPending()
	if !inspectPersisted {
		stats.mu.RLock()
		disk, version, persisted := stats.history.disk, stats.history.version, stats.history.saved
		stats.mu.RUnlock()
		if version == persisted {
			if disk.path != "" && disk.version == version {
				if disk.matches(path, policy) && !disk.expired(cutoff) {
					return result, nil
				}
				// A changed policy can restore live rows previously left off disk.
				force = true
			} else if cutoff.IsZero() && policy.MaxBytes <= 0 {
				return result, nil
			}
		}
	}
	spool, err := spoolRequestStatisticsWindow(path, stats, nil, cutoff)
	if err != nil {
		return result, err
	}
	defer spool.closeAndRemove()
	trim, err := calculateStatisticsStreamTrim(spool, policy.MaxBytes)
	if err != nil {
		return result, err
	}
	result.Pruned = spool.pruned + trim.removeRecords
	result.SizeBytes = trim.finalBytes
	result.DetailCount = trim.keepRecords
	disk, err := spool.diskWindow(path, policy, trim)
	if err != nil {
		return result, err
	}
	if spool.version == spool.persistedVersion && !force && result.Pruned == 0 {
		stats.rememberDiskWindow(disk)
		return result, nil
	}
	var pending os.FileInfo
	check := func() error {
		if policy.ExpectedStorage == nil {
			return nil
		}
		current, errInspect := InspectStatisticsStorage(path)
		if errInspect != nil {
			return errInspect
		}
		pending = current.Pending.info
		if manual {
			// A later restore waits in InspectRestoreSource for this checkpoint.
			stats.mu.RLock()
			restoring := stats.history.restoreRemovals != nil
			stats.mu.RUnlock()
			if restoring || !current.SameHistory(*policy.ExpectedStorage) {
				return ErrUsageHistoryChanged
			}
		} else if current.HasHistory() && !stats.MatchesSnapshot(current, *policy.ExpectedStorage) {
			return ErrUsageHistoryChanged
		}
		return nil
	}
	err = installStatisticsFileChecked(path, func(dst *os.File) error {
		if errWrite := spool.writeStream(dst, trim); errWrite != nil {
			return errWrite
		}
		// Capture our own file identity even if another writer replaces it
		// immediately after the rename.
		var errStat error
		disk.checkpoint, errStat = dst.Stat()
		return errStat
	}, check)
	if err != nil {
		return PersistenceResult{SnapshotPath: path}, err
	}
	result.Saved = true
	if policy.ExpectedStorage == nil || pending != nil {
		if err = removePendingSnapshot(path, pending, os.Remove, SaveSnapshotFile); err != nil {
			return result, err
		}
	}
	if manual && result.Pruned > 0 {
		stats.PruneOldest(result.Pruned)
	}
	stats.MarkPersisted(spool.version)
	stats.rememberDiskWindow(disk)
	return result, nil
}

func persistRequestStatisticsWithSave(path string, stats *RequestStatistics, save func(string, StatisticsSnapshot) error) (bool, error) {
	if stats == nil {
		return false, nil
	}
	statisticsPersistenceMu.Lock()
	defer statisticsPersistenceMu.Unlock()

	snapshot, version, persistedVersion := stats.SnapshotWithState()
	if version == persistedVersion {
		return false, nil
	}
	if err := save(path, snapshot); err != nil {
		return false, err
	}
	stats.MarkPersisted(version)
	return true, nil
}

// ClearAndPersistRequestStatistics clears stats and synchronously writes the
// empty snapshot without allowing an older background snapshot to overwrite it.
func ClearAndPersistRequestStatistics(path string, stats *RequestStatistics) (StatisticsSnapshot, error) {
	return clearAndPersistRequestStatisticsWithSave(path, stats, SaveSnapshotFile)
}

// ClearAndPersistRequestStatisticsMeta clears Usage history without copying
// all request details solely to build the management response.
func ClearAndPersistRequestStatisticsMeta(path string, stats *RequestStatistics) (MetaSnapshot, error) {
	if stats == nil {
		return MetaSnapshot{}, nil
	}
	statisticsPersistenceMu.Lock()
	defer statisticsPersistenceMu.Unlock()

	previous, version := stats.clearMetaWithState()
	if errSave := SaveSnapshotFile(path, StatisticsSnapshot{}); errSave != nil {
		return previous, errSave
	}
	if errPending := removeOrClearPendingStatisticsFile(path); errPending != nil {
		return previous, errPending
	}
	stats.MarkPersisted(version)
	stats.rememberClearedSnapshot(path)
	return previous, nil
}

func clearAndPersistRequestStatisticsWithSave(path string, stats *RequestStatistics, save func(string, StatisticsSnapshot) error) (StatisticsSnapshot, error) {
	return clearAndPersistRequestStatisticsWithHooks(path, stats, save, nil, nil)
}

func clearAndPersistRequestStatisticsWithHooks(
	path string,
	stats *RequestStatistics,
	save func(string, StatisticsSnapshot) error,
	beforeLock func(),
	afterLock func(),
) (StatisticsSnapshot, error) {
	if stats == nil {
		return StatisticsSnapshot{}, nil
	}
	if beforeLock != nil {
		beforeLock()
	}
	statisticsPersistenceMu.Lock()
	defer statisticsPersistenceMu.Unlock()
	if afterLock != nil {
		afterLock()
	}

	previous, empty, version := stats.clearWithState()
	if err := save(path, empty); err != nil {
		return previous, err
	}
	if errPending := removeOrClearPendingStatisticsFile(path); errPending != nil {
		return previous, errPending
	}
	stats.MarkPersisted(version)
	return previous, nil
}

func removeOrClearPendingStatisticsFile(path string) error {
	return removeOrClearPendingStatisticsFileWith(path, os.Remove, SaveSnapshotFile)
}

func removeOrClearPendingStatisticsFileWith(path string, remove func(string) error, clearFile func(string, StatisticsSnapshot) error) error {
	return removePendingSnapshot(path, nil, remove, clearFile)
}

func removePendingSnapshot(path string, expected os.FileInfo, remove func(string) error, clearFile func(string, StatisticsSnapshot) error) error {
	pendingPath := PendingStatisticsFilePath(path)
	if pendingPath == "" {
		return nil
	}
	before, err := os.Stat(pendingPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if expected != nil && !sameSnapshotFile(before, expected) {
		return ErrUsageHistoryChanged
	}
	errRemove := remove(pendingPath)
	if errRemove == nil || os.IsNotExist(errRemove) {
		return nil
	}
	// An unlink failure does not authorize clearing a replacement sidecar.
	current, err := os.Stat(pendingPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !sameSnapshotFile(before, current) {
		return ErrUsageHistoryChanged
	}
	// Once the main snapshot is durable, an old sidecar must not be eligible
	// for a later merge. An empty atomic replacement is a safe fallback on
	// filesystems where unlinking the existing file is temporarily unavailable.
	if errClear := clearFile(pendingPath, StatisticsSnapshot{}); errClear != nil {
		return fmt.Errorf("usage: remove pending snapshot: %v; clear fallback: %w", errRemove, errClear)
	}
	return nil
}

// PersistPendingRequestStatistics merges the current live window into a
// shutdown sidecar without replacing a main snapshot that has not finished
// restoring.
func PersistPendingRequestStatistics(path string, stats *RequestStatistics) error {
	if stats == nil {
		return nil
	}
	pendingPath := PendingStatisticsFilePath(path)
	if pendingPath == "" {
		return nil
	}
	return savePendingStatistics(path, pendingPath, stats, nil)
}

func writeFileAtomic(path string, data []byte) error {
	target := strings.TrimSpace(path)
	if target == "" {
		return fmt.Errorf("usage: empty snapshot path")
	}
	target = filepath.Clean(target)

	dir := filepath.Dir(target)
	if errMkdir := os.MkdirAll(dir, 0o755); errMkdir != nil {
		return fmt.Errorf("usage: create snapshot directory: %w", errMkdir)
	}

	tmpFile, errCreate := os.CreateTemp(dir, "usage-statistics-*.tmp")
	if errCreate != nil {
		return fmt.Errorf("usage: create temp snapshot file: %w", errCreate)
	}

	tmpName := tmpFile.Name()
	defer func() {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
	}()

	if _, errWrite := tmpFile.Write(data); errWrite != nil {
		return fmt.Errorf("usage: write temp snapshot file: %w", errWrite)
	}
	if errSync := tmpFile.Sync(); errSync != nil {
		return fmt.Errorf("usage: sync temp snapshot file: %w", errSync)
	}
	if errClose := tmpFile.Close(); errClose != nil {
		return fmt.Errorf("usage: close temp snapshot file: %w", errClose)
	}
	if errRename := os.Rename(tmpName, target); errRename != nil {
		return fmt.Errorf("usage: rename snapshot file: %w", errRename)
	}

	if dirHandle, errOpenDir := os.Open(dir); errOpenDir == nil {
		_ = dirHandle.Sync()
		_ = dirHandle.Close()
	}

	return nil
}
