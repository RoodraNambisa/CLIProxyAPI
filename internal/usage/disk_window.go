package usage

import (
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"
)

// diskWindowState tracks a capture and the last successful checkpoint. The live
// window can still contain older details excluded by either disk limit.
type diskWindowState struct {
	capturing bool
	path      string
	version   uint64
	days      int
	maxBytes  int64
	first     time.Time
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
	if s.changeCount == d.version && s.persistedCount == d.version {
		s.disk = d
	}
}
