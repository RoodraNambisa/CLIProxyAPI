package usage

import (
	"context"
	"time"
)

// Ordinary client requests are already counted in TotalRequests. Track
// only the two exceptions needed for caller selection and redaction.
func (a *apiStats) adjustCaller(detail *RequestDetail, delta int64) {
	if detail.countsAsRequest() {
		if detail.APIFallback {
			a.fallbackRequests += delta
		}
	} else if !detail.APIFallback {
		a.uncountedCallers += delta
	}
}

// CallerCountsContext takes a single read snapshot of callers with retained
// requests and the extra keys needed to redact notes. The latter must never
// create caller options or search matches. Both maps are private to the caller.
func (s *RequestStatistics) CallerCountsContext(ctx context.Context, r TimeRange, maxNoteBytes int) (counts map[string]int64, redactOnly map[string]struct{}, err error) {
	return s.queryCallers(ctx, r, maxNoteBytes, false)
}

// RetainedCallerKeysContext includes zero-count API dimensions for the detail
// view. An auxiliary charge or image attempt can be the only remaining row
// carrying a caller's key. Archive-only keys still belong to redaction alone.
func (s *RequestStatistics) RetainedCallerKeysContext(ctx context.Context, maxNoteBytes int) (keys map[string]int64, redactOnly map[string]struct{}, err error) {
	return s.queryCallers(ctx, TimeRange{}, maxNoteBytes, true)
}

func (s *RequestStatistics) queryCallers(ctx context.Context, r TimeRange, maxNoteBytes int, includeUncounted bool) (counts map[string]int64, redactOnly map[string]struct{}, err error) {
	ctx = usageQueryContext(ctx)
	if err := ctx.Err(); err != nil || s == nil {
		return nil, nil, err
	}
	// Per-bucket detail IDs also cover unsorted completions. No global sort
	// or write lock is needed to count callers.
	if err := s.queryReadLock(ctx, false); err != nil {
		return nil, nil, err
	}
	defer s.mu.RUnlock()

	counts = make(map[string]int64)
	all := s.window.timeline.coversHistoryLocked(r)
	if !all {
		if err := s.window.countRangeCallersLocked(ctx, r, counts); err != nil {
			return nil, nil, err
		}
	}
	remember := func(api string) {
		if _, known := counts[api]; known || api == "" || len(api) > maxNoteBytes {
			return
		}
		if redactOnly == nil {
			redactOnly = make(map[string]struct{})
		}
		redactOnly[api] = struct{}{}
	}
	if all || maxNoteBytes > 0 {
		for api, stats := range s.window.apis {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			if stats == nil {
				continue
			}
			requests := stats.TotalRequests - stats.fallbackRequests
			if requests == 0 && stats.uncountedCallers == 0 {
				continue
			}
			if all && (requests > 0 || includeUncounted) {
				counts[api] = requests
			} else {
				remember(api)
			}
		}
	}
	// The archive retains API dimensions even after the last detail has
	// left the window. Do not copy models, rollups or duplicate API names.
	if maxNoteBytes > 0 && s.archive != nil {
		for series, stats := range s.archive.all {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			// A mixed or legacy series can still contain a retired key,
			// including one seen only on an auxiliary charge or image attempt.
			if stats == nil || stats.APIFallbackRows != stats.DetailCount || stats.APIFallbackRequests != stats.TotalRequests {
				remember(series.API)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return counts, redactOnly, nil
}

// Whole buckets already have per-API request totals. Only the partial
// boundaries need to inspect rows to enforce the half-open time range.
func (s *retainedWindow) countRangeCallersLocked(ctx context.Context, r TimeRange, counts map[string]int64) error {
	buckets, step := s.timeline.bucketsForRangeLocked(r, time.Now().UTC())
	r = clampUsageRangeToBucketBounds(r, s.timeline.oldestAt, s.timeline.newestAt, step)
	if r.IsZero() {
		return nil
	}
	addBucket := func(start time.Time, bucket *usageAggregateBucket) error {
		if err := ctx.Err(); err != nil || bucket == nil {
			return err
		}
		end := start.Add(step)
		if start.Before(r.From) || end.After(r.To) {
			if start.Before(r.From) {
				start = r.From
			}
			if end.After(r.To) {
				end = r.To
			}
			return s.countCallerEdgeLocked(ctx, TimeRange{From: start, To: end}, bucket.detailIDs, counts)
		}
		for api, stats := range bucket.APIs {
			if err := ctx.Err(); err != nil {
				return err
			}
			if stats != nil && stats.TotalRequests > stats.APIFallbackRequests {
				counts[api] = saturatingAddInt64(counts[api], stats.TotalRequests-stats.APIFallbackRequests)
			}
		}
		return nil
	}

	// Walk small windows directly. For sparse, long histories only visit
	// existing buckets, including in the presence of large timestamp gaps.
	first := truncateAggregateTime(r.From, step)
	if int64(r.To.Sub(first)/step) <= int64(len(buckets))+32 {
		for start := first; start.Before(r.To); start = start.Add(step) {
			if err := addBucket(start, buckets[start.Unix()]); err != nil {
				return err
			}
		}
		return nil
	}
	for key, bucket := range buckets {
		if err := ctx.Err(); err != nil {
			return err
		}
		start := time.Unix(key, 0).UTC()
		if start.Before(first) || !start.Before(r.To) {
			continue
		}
		if err := addBucket(start, bucket); err != nil {
			return err
		}
	}
	return nil
}

// A short interval in a busy bucket may cover just one request. Search the
// ordered prefix and check late arrivals separately. Fall back to the bucket
// when the unsorted tail or tombstones make the index more expensive.
func (s *retainedWindow) countCallerEdgeLocked(ctx context.Context, edge TimeRange, ids []uint64, counts map[string]int64) error {
	n := len(s.index.byTime)
	if s.index.dirty {
		n = s.index.sorted
	}
	first, last := indexBounds(s.index.byTime[:n], edge)
	tail := s.index.byTime[n:]
	if last-first+len(tail) > len(ids) {
		for i, id := range ids {
			if i%usageQueryBatchSize == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			detail, loc := s.lookupDetailLocked(id)
			if detail != nil && !detail.APIFallback && detail.countsAsRequest() && edge.contains(detail.Timestamp) {
				counts[loc.API] = saturatingAddInt64(counts[loc.API], 1)
			}
		}
		return nil
	}
	for _, refs := range [...][]usageDetailRef{s.index.byTime[first:last], tail} {
		for i, ref := range refs {
			if i%usageQueryBatchSize == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			if !edge.contains(ref.Timestamp) {
				continue
			}
			detail, loc := s.lookupDetailLocked(ref.ID)
			if detail != nil && !detail.APIFallback && detail.countsAsRequest() {
				counts[loc.API] = saturatingAddInt64(counts[loc.API], 1)
			}
		}
	}
	return nil
}
