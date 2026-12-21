package usage

import (
	"errors"
	"slices"
	"strings"
	"time"
)

// Once old IDs have been discarded there is no reliable per-event test for
// partially overlapping summary blocks. Exact repeats are safe to skip.
var ErrUsageArchiveOverlap = errors.New("usage: snapshot overlaps previously aggregated history")

func archiveOverlaps(a, b *archiveValue) bool {
	return a != nil && b != nil && !a.First.After(b.LastUsedAt) && !b.First.After(a.LastUsedAt)
}

func sameArchiveValue(a, b *archiveValue) bool {
	if a == nil || b == nil {
		return false
	}
	left, right := *a, *b
	if (left.Media == nil) != (right.Media == nil) || left.Media != nil && *left.Media != *right.Media {
		return false
	}
	left.Media, right.Media = nil, nil
	if !slices.Equal(left.Billing, right.Billing) {
		return false
	}
	// Before performance counters were added, otherwise identical rows had
	// no timings. Skip those duplicates without replacing the local evidence.
	if left.Timing == (performanceTotals{}) || right.Timing == (performanceTotals{}) {
		left.Timing = right.Timing
	}
	// Legacy archives omitted both fallback counters. A zero request count
	// alone is meaningful when only auxiliary rows used the fallback.
	if (left.APIFallbackRows == 0 && left.APIFallbackRequests == 0) ||
		(right.APIFallbackRows == 0 && right.APIFallbackRequests == 0) {
		left.APIFallbackRows = right.APIFallbackRows
		left.APIFallbackRequests = right.APIFallbackRequests
	}
	left.First = left.First.UTC()
	left.LastUsedAt = left.LastUsedAt.UTC()
	right.First = right.First.UTC()
	right.LastUsedAt = right.LastUsedAt.UTC()
	return left.First == right.First && left.aggregateStats == right.aggregateStats
}

// Reject ambiguous combinations before changing the store. This check is
// used only by explicit imports, never on the request path.
func (s *RequestStatistics) planArchiveImportLocked(snapshot StatisticsSnapshot, now time.Time) (*UsageArchiveSnapshot, MergeResult, error) {
	incoming := snapshot.Archive
	var result MergeResult
	var retained *UsageArchiveSnapshot
	if incoming != nil && len(incoming.Rows) > 0 {
		retained = &UsageArchiveSnapshot{Overflow: incoming.Overflow}
		for i := range incoming.Rows {
			r := &incoming.Rows[i]
			if cur := s.archive; cur != nil {
				value := r.currentValue()
				k := cur.normalizeKey(r.archiveSeries)
				cell := cur.hours[archiveHour(r.First)][archiveCell(k, r.First)]
				if sameArchiveValue(cur.all[k], &value) || sameArchiveValue(cur.older[k], &value) || sameArchiveValue(cell, &value) {
					result.Skipped = saturatingAddInt64(result.Skipped, r.DetailCount)
					continue
				}
				if archiveOverlaps(cur.older[k], &r.archiveValue) || archiveOverlaps(cell, &r.archiveValue) || r.Historical && archiveOverlaps(cur.all[k], &r.archiveValue) {
					return nil, MergeResult{}, ErrUsageArchiveOverlap
				}
			}
			result.Added = saturatingAddInt64(result.Added, r.DetailCount)
			retained.Rows = append(retained.Rows, *r)
		}
		if len(retained.Rows) > 0 && len(s.window.index.locations) > 0 {
			pending := newUsageArchive()
			pending.mergeSnapshot(retained, now)
			for api, a := range s.window.apis {
				for model, m := range a.Models {
					for i := range m.Details {
						d := &m.Details[i]
						if pending.contains(api, model, d) {
							return nil, MergeResult{}, ErrUsageArchiveOverlap
						}
					}
				}
			}
		}
	}
	return retained, result, nil
}

// A timestamp tie can put one outbound tier in the archive and another in
// the live window. Exact live repeats will be skipped by the detail import.
func (a *usageArchive) overlapsNewDetails(snapshot StatisticsSnapshot, seen map[[32]byte]struct{}) bool {
	if a == nil {
		return false
	}
	for api, stats := range snapshot.APIs {
		api = strings.TrimSpace(api)
		for model, m := range stats.Models {
			model = normalizeUsageDimension(model)
			for i := range m.Details {
				d := &m.Details[i]
				if a.contains(api, model, d) {
					if _, duplicate := seen[dedupKey(api, model, *d)]; !duplicate {
						return true
					}
				}
			}
		}
	}
	return false
}

func (a *usageArchive) contains(api, model string, d *RequestDetail) bool {
	key := a.normalizeKey(archiveSeries{api, model, strings.TrimSpace(d.AuthIndex)})
	for _, v := range [...]*archiveValue{a.older[key], a.hours[archiveHour(d.Timestamp)][archiveCell(key, d.Timestamp)]} {
		if v != nil && !d.Timestamp.Before(v.First) && !d.Timestamp.After(v.LastUsedAt) {
			return true
		}
	}
	return false
}

// ImportSnapshot reports validation and overlap failures to management clients.
func (s *RequestStatistics) ImportSnapshot(snapshot StatisticsSnapshot) (MergeResult, error) {
	return s.mergeSnapshot(snapshot, false, true)
}
