package usage

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"
)

// UsageArchiveSnapshot is a bounded set of disjoint rollups, never a second
// copy of the active detail rows. Historical prices are intentionally absent.
type UsageArchiveSnapshot struct {
	Rows     []archiveRow `json:"rows"`
	Overflow bool         `json:"overflow,omitempty"`
}

type archiveRow struct {
	archiveSeries
	archiveValue
	Historical bool `json:"historical,omitempty"`
}

// Snapshots are encoded after releasing the statistics lock.
func (v archiveValue) snapshotValue() archiveValue {
	v.Billing = slices.Clone(v.Billing)
	v.Media = v.Media.clone()
	return v
}

func (a *usageArchive) snapshot() *UsageArchiveSnapshot {
	if a == nil || a.total.empty() {
		return nil
	}
	out := &UsageArchiveSnapshot{Rows: make([]archiveRow, 0, len(a.older)+a.cells), Overflow: a.overflow}
	for k, v := range a.older {
		out.Rows = append(out.Rows, archiveRow{k, v.snapshotValue(), true})
	}
	for _, m := range a.hours {
		for k, v := range m {
			out.Rows = append(out.Rows, archiveRow{k.archiveSeries, v.snapshotValue(), false})
		}
	}
	return out
}

func (snap *UsageArchiveSnapshot) sort() {
	if snap == nil {
		return
	}
	slices.SortFunc(snap.Rows, func(a, b archiveRow) int {
		return cmp.Or(a.First.Compare(b.First), cmp.Compare(a.API, b.API), cmp.Compare(a.Model, b.Model), cmp.Compare(a.Auth, b.Auth))
	})
}

func (row *archiveRow) valid() bool {
	if row == nil || (row.First.IsZero() && !(row.Historical && row.Model == "(legacy)" && row.LastUsedAt.IsZero())) || row.LastUsedAt.Before(row.First) || !row.Historical && archiveCell(row.archiveSeries, row.First) != archiveCell(row.archiveSeries, row.LastUsedAt) {
		return false
	}
	for _, s := range [...]string{row.API, row.Model, row.Auth} {
		if len(s) > archiveDimensionBytes || strings.TrimSpace(s) != s {
			return false
		}
	}
	if row.API == "" || row.Model == "" || row.DetailCount <= 0 || row.TotalRequests < 0 || row.DetailCount < row.TotalRequests || row.TotalTokens < 0 || row.TotalTokens != row.Tokens.TotalTokens || row.SuccessCount < 0 || row.FailureCount < 0 || row.SuccessCount != row.TotalRequests-row.FailureCount || row.CalculableRequests < 0 || row.CalculableRequests > row.TotalRequests || row.CalculableTokens < 0 || row.CalculableTokens > row.TotalTokens || row.NonCachedInput < 0 || row.NonCachedInput > row.Tokens.InputTokens {
		return false
	}
	if !row.Media.valid(row.DetailCount, row.TotalRequests, row.TotalTokens) {
		return false
	}
	for _, t := range [...]TokenStats{row.Tokens, row.SuccessTokens, row.FailureTokens} {
		if t.ModalityTokens != nil || t.InputTokens < 0 || t.OutputTokens < 0 || t.TotalTokens < 0 || t.CachedTokens < 0 || t.CacheCreationTokens < 0 || t.ReasoningTokens < 0 {
			return false
		}
	}
	return row.Timing.valid(row.TotalRequests, row.SuccessCount, row.SuccessTokens.OutputTokens) && row.validBilling()
}

// Separate UTC billing hours and local calendar hours. Their boundaries
// can differ in zones with a half-hour offset and during clock changes.
type archiveCellID struct {
	archiveSeries
	hour       int64
	localHour  int64
	historical bool
}

func archiveCell(k archiveSeries, t time.Time) archiveCellID {
	zone := 0
	if t.Location() != time.UTC {
		_, zone = t.Zone()
	}
	return archiveCellID{archiveSeries: k, hour: archiveHour(t), localHour: time.Unix(t.Unix()+int64(zone), 0).UTC().Truncate(time.Hour).Unix()}
}

func (r *archiveRow) identity() archiveCellID {
	if r.Historical {
		return archiveCellID{archiveSeries: r.archiveSeries, historical: true}
	}
	return archiveCell(r.archiveSeries, r.First)
}

func (snap *UsageArchiveSnapshot) validate() error {
	if snap == nil {
		return nil
	}
	if len(snap.Rows) > archiveSeriesLimit+archiveModelOverflowLimit+1+archiveHourCells {
		return fmt.Errorf("usage: archive too large")
	}
	seen := make(map[archiveCellID]struct{}, len(snap.Rows))
	for i := range snap.Rows {
		row := &snap.Rows[i]
		key := row.identity()
		if _, exists := seen[key]; exists {
			return fmt.Errorf("usage: repeated archive row %d", i)
		}
		seen[key] = struct{}{}
		if !row.valid() {
			return fmt.Errorf("usage: invalid archive row %d", i)
		}
	}
	return nil
}

func (a *usageArchive) addRow(r *archiveRow, now time.Time) {
	v := r.currentValue()
	a.addValue(r.archiveSeries, &v, archiveHour(r.First), !r.Historical, now)
}

func (a *usageArchive) mergeSnapshot(snap *UsageArchiveSnapshot, now time.Time) {
	if snap == nil {
		return
	}
	a.overflow = a.overflow || snap.Overflow
	for i := range snap.Rows {
		r := &snap.Rows[i]
		a.addRow(r, now)
	}
}

func (s *RequestStatistics) mergeArchiveLocked(snap *UsageArchiveSnapshot, now time.Time) {
	if snap == nil || len(snap.Rows) == 0 {
		return
	}
	if s.archive == nil {
		s.archive = newUsageArchive()
	}
	s.archive.mergeSnapshot(snap, now)
	s.restoreArchiveBoundsLocked()
	s.markChangedLocked()
}

// Saving is incremental. Collect only the aggregate contribution of rows
// evicted before the spooler has copied them. No detail is pinned in memory.
type archiveCapture struct {
	high    uint64
	cursor  statisticsPersistenceCursor
	retired *usageArchive
}

func (c *archiveCapture) retire(loc usageDetailLocation, d RequestDetail, now time.Time) {
	if d.internalID > c.high {
		return
	}
	if p := c.cursor; p.valid && (d.Timestamp.Before(p.timestamp) || d.Timestamp.Equal(p.timestamp) && d.internalID <= p.id) {
		return
	}
	if c.retired == nil {
		c.retired = newUsageArchive()
	}
	c.retired.add(loc.API, loc.Model, d, now)
}

// Some old exports carry only global counters. Preserve that information
// without inventing a timestamp, model price or per-request evidence.
func (snap *StatisticsSnapshot) restoreLegacyTotals() {
	if snap.Archive != nil || (snap.TotalRequests <= 0 && snap.TotalTokens <= 0) || snapshotDetailCount(*snap) != 0 {
		return
	}
	requests := max(0, snap.TotalRequests, saturatingAddInt64(snap.SuccessCount, snap.FailureCount))
	failed := min(requests, max(0, snap.FailureCount))
	tokens := max(0, snap.TotalTokens)
	v := archiveValue{aggregateStats: aggregateStats{DetailCount: max(1, requests), TotalRequests: requests, SuccessCount: requests - failed, FailureCount: failed, TotalTokens: tokens, Tokens: TokenStats{TotalTokens: tokens}}}
	snap.Archive = &UsageArchiveSnapshot{Rows: []archiveRow{{archiveSeries: archiveSeries{API: "(legacy)", Model: "(legacy)"}, archiveValue: v, Historical: true}}}
}
