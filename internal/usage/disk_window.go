package usage

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// diskWindowState tracks a capture and the last successful checkpoint. The live
// window can still contain older details excluded by either disk limit.
type diskWindowState struct {
	capturing  bool
	checkpoint os.FileInfo
	path       string
	version    uint64
	days       int
	maxBytes   int64
	first      time.Time
}

func (d diskWindowState) matches(path string, policy PersistencePolicy) bool {
	return d.path == filepath.Clean(strings.TrimSpace(path)) && d.days == policy.DetailRetentionDays && d.maxBytes == policy.MaxBytes
}

func (d diskWindowState) expired(cutoff time.Time) bool {
	return !cutoff.IsZero() && !d.first.IsZero() && d.first.Before(cutoff)
}

// A byte trim may have moved the first retained record past the date cutoff.
// Read at most one record and never retain its request metadata.
func (spool *statisticsRecordSpool) diskWindow(path string, policy PersistencePolicy, trim statisticsStreamTrim) (diskWindowState, error) {
	d := diskWindowState{
		path:     filepath.Clean(strings.TrimSpace(path)),
		version:  spool.version,
		days:     policy.DetailRetentionDays,
		maxBytes: policy.MaxBytes,
	}
	if d.days > 0 && trim.keepRecords > 0 {
		var first struct {
			Detail struct {
				Timestamp time.Time `json:"timestamp"`
			} `json:"detail"`
		}
		r := io.NewSectionReader(spool.file, trim.offset, trim.remaining)
		if err := json.NewDecoder(r).Decode(&first); err != nil {
			return diskWindowState{}, fmt.Errorf("usage: read disk window start: %w", err)
		}
		d.first = first.Detail.Timestamp.UTC()
	}
	return d, nil
}

func (s *RequestStatistics) rememberDiskWindow(d diskWindowState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// A write can finish with newer in-memory records already pending.
	// Its file still belongs to this store, but its cached window is stale.
	if d.checkpoint != nil {
		s.history.disk.checkpoint = d.checkpoint
	} else {
		d.checkpoint = s.history.disk.checkpoint
	}
	if s.history.version == d.version && s.history.saved == d.version {
		s.history.disk = d
	}
}

func (s *RequestStatistics) rememberClearedSnapshot(path string) {
	info, _ := os.Stat(path)
	s.mu.Lock()
	s.history.disk.checkpoint = info
	s.mu.Unlock()
}

// HasSnapshotCheckpoint includes manual saves made before the first restore.
func (s *RequestStatistics) HasSnapshotCheckpoint() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.history.disk.checkpoint != nil
}

// MatchesSnapshot compares against the latest checkpoint or, before the
// first save, the files actually restored. A new pending file needs a merge.
func (s *RequestStatistics) MatchesSnapshot(storage, restored StatisticsStorageSnapshot) bool {
	s.mu.RLock()
	checkpoint := s.history.disk.checkpoint
	s.mu.RUnlock()
	if checkpoint != nil {
		return !storage.Pending.Exists && sameSnapshotFile(checkpoint, storage.Main.info)
	}
	return storage.SameHistory(restored)
}

func (s *RequestStatistics) OwnsSnapshot(storage StatisticsStorageSnapshot) bool {
	return storage.Main.Exists && s.MatchesSnapshot(storage, StatisticsStorageSnapshot{})
}

func sameSnapshotFile(a, b os.FileInfo) bool {
	return a != nil && b != nil && os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

// SameHistory includes sidecars and legacy snapshots that might have appeared
// while persistence was paused, even if the main file is unchanged.
func (s StatisticsStorageSnapshot) SameHistory(previous StatisticsStorageSnapshot) bool {
	same := func(a, b StatisticsStorageFileSnapshot) bool {
		return !a.Exists && !b.Exists || sameSnapshotFile(a.info, b.info)
	}
	return same(s.Main, previous.Main) && same(s.Pending, previous.Pending) && same(s.Legacy, previous.Legacy)
}

// InspectRestoreSource waits for an already authorized manual checkpoint.
// Its own live rows must not be merged back when persistence is enabled.
func (s *RequestStatistics) InspectRestoreSource(path string) (StatisticsStorageSnapshot, bool, error) {
	statisticsPersistenceMu.Lock()
	defer statisticsPersistenceMu.Unlock()
	storage, err := InspectStatisticsStorage(path)
	owned := s.OwnsSnapshot(storage)
	if err == nil && storage.HasHistory() && !owned && s.HasSnapshotCheckpoint() {
		// Replaying a manual checkpoint together with a new sidecar would
		// count the live window twice.
		err = ErrUsageHistoryChanged
	}
	return storage, owned, err
}
