package usage

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func fallbackArchiveFixture(t *testing.T) *RequestStatistics {
	t.Helper()
	s := NewRequestStatistics()
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	// The same API dimension contains a request and an auxiliary charge
	// from each of a provider fallback and an explicit caller.
	for i, key := range []string{"", "", "fixture", "fixture", ""} {
		s.Record(t.Context(), coreusage.Record{
			APIKey: key, Provider: "fixture", Model: "model", Auxiliary: i%2 == 1,
			RequestedAt: base.Add(time.Duration(i) * time.Minute),
			Latency:     time.Second, Detail: coreusage.Detail{InputTokens: 2},
		})
	}
	s.SetMemoryRetention(1, 0)
	archive := s.Snapshot().Archive
	if archive == nil || len(archive.Rows) != 1 || archive.Rows[0].APIFallbackRows != 2 || archive.Rows[0].APIFallbackRequests != 1 {
		t.Fatal("expected one mixed archive cell with two fallback rows and one fallback request")
	}
	return s
}

func TestArchiveImportLegacyFallbackCounters(t *testing.T) {
	s := fallbackArchiveFixture(t)
	current, old := s.Snapshot(), s.Snapshot()
	// A server predating caller provenance omits all three fields on re-export.
	old.Archive.Rows[0].APIFallbackRows = 0
	old.Archive.Rows[0].APIFallbackRequests = 0
	old.APIs["fixture"].Models["model"].Details[0].APIFallback = false
	data, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	var legacy StatisticsSnapshot
	if err := json.Unmarshal(data, &legacy); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name            string
		local, incoming StatisticsSnapshot
	}{
		{"legacy re-export", current, legacy},
		{"legacy local archive", legacy, current},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := NewRequestStatistics()
			if got, err := dst.ImportSnapshot(tc.local); err != nil || got.Added != 5 {
				t.Fatalf("initial import: %+v, %v", got, err)
			}
			before := dst.Snapshot()
			for _, snap := range []StatisticsSnapshot{tc.local, tc.incoming, tc.incoming} {
				if got, err := dst.ImportSnapshot(snap); err != nil || got != (MergeResult{Skipped: 5}) {
					t.Fatalf("duplicate import: %+v, %v", got, err)
				}
				if !reflect.DeepEqual(dst.Snapshot(), before) {
					t.Fatal("duplicate import changed local totals or evidence")
				}
			}
		})
	}
}

func TestArchiveImportFallbackConflicts(t *testing.T) {
	s := fallbackArchiveFixture(t)
	before := s.Snapshot()
	for _, tc := range []struct {
		name           string
		rows, requests int64
		change         func(*archiveRow)
	}{
		{"different row count", 1, 1, nil},
		{"different request count", 2, 2, nil},
		{"auxiliary only", 2, 0, nil},
		{"legacy changed timing", 0, 0, func(r *archiveRow) { r.Timing.TotalLatencyMs++ }},
		{"legacy partial overlap", 0, 0, func(r *archiveRow) { r.First = r.First.Add(time.Second) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			incoming := s.Snapshot()
			row := &incoming.Archive.Rows[0]
			row.APIFallbackRows, row.APIFallbackRequests = tc.rows, tc.requests
			if tc.change != nil {
				tc.change(row)
			}
			if _, err := s.ImportSnapshot(incoming); err != ErrUsageArchiveOverlap {
				t.Fatalf("expected archive overlap, got %v", err)
			}
			if !reflect.DeepEqual(s.Snapshot(), before) {
				t.Fatal("rejected import changed local history")
			}
		})
	}
}
