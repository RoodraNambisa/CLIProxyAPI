package usage

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

const usageQueryBatchSize = 1024

func usageQueryContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// Waiting for a statistics lock must not outlive a disconnected management
// request. No waiter goroutine is created, and no lock is acquired after exit.
func lockUsageQuery(ctx context.Context, try func() bool) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if try() {
			return nil
		}
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *RequestStatistics) queryReadLock(ctx context.Context, needTimeIndex bool) error {
	if err := s.batch.flushContext(ctx); err != nil {
		return err
	}
	for {
		if err := lockUsageQuery(ctx, s.mu.TryRLock); err != nil {
			return err
		}
		if !needTimeIndex || !s.detailIndexDirty {
			return nil
		}
		s.mu.RUnlock()
		if err := lockUsageQuery(ctx, s.mu.TryLock); err != nil {
			return err
		}
		err := s.sortDetailIndexContextLocked(ctx)
		s.mu.Unlock()
		if err != nil {
			return err
		}
	}
}

func detailRefCompare(a, b usageDetailRef) int {
	if n := a.Timestamp.Compare(b.Timestamp); n != 0 {
		return n
	}
	if a.ID < b.ID {
		return -1
	}
	if a.ID > b.ID {
		return 1
	}
	return 0
}

// Each merge is prepared separately before publishing. Cancellation therefore
// leaves every ID present exactly once, even if some runs are still unsorted.
func sortUsageQuerySlice[T any](ctx context.Context, values []T, compare func(T, T) int) error {
	for start := 0; start < len(values); start += usageQueryBatchSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		slices.SortFunc(values[start:min(len(values), start+usageQueryBatchSize)], compare)
	}
	var scratch []T
	for width := usageQueryBatchSize; width < len(values); {
		for start := 0; start < len(values)-width; start += 2 * width {
			if err := ctx.Err(); err != nil {
				return err
			}
			middle, end := start+width, min(len(values), start+2*width)
			if compare(values[middle-1], values[middle]) <= 0 {
				continue
			}
			if cap(scratch) < end-start {
				scratch = make([]T, end-start)
			} else {
				scratch = scratch[:end-start]
			}
			left, right := start, middle
			for i := range scratch {
				if i%usageQueryBatchSize == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if right >= end || left < middle && compare(values[left], values[right]) <= 0 {
					scratch[i] = values[left]
					left++
				} else {
					scratch[i] = values[right]
					right++
				}
			}
			copy(values[start:end], scratch)
		}
		if width > len(values)/2 {
			break
		}
		width *= 2
	}
	return ctx.Err()
}

func (s *RequestStatistics) sortDetailIndexContextLocked(ctx context.Context) error {
	if !s.detailIndexDirty {
		return ctx.Err()
	}
	if err := sortDetailRefs(ctx, s.detailIndex, s.detailIndexSorted); err != nil {
		return err
	}
	s.detailIndexSorted = len(s.detailIndex)
	if err := sortDetailRefs(ctx, s.imageAttempts, s.imageAttemptsSorted); err != nil {
		// Prefix eviction may not consume a sorted primary run until its
		// sparse attempt index has also completed the same merge.
		s.detailIndexSorted = 0
		s.imageAttemptsSorted = 0
		return err
	}
	s.imageAttemptsSorted = len(s.imageAttempts)
	s.detailIndexDirty = false
	s.memory.tailMin = usageDetailRef{}
	return ctx.Err()
}

func sortDetailRefs(ctx context.Context, refs []usageDetailRef, sorted int) error {
	if sorted == len(refs) {
		return ctx.Err()
	}
	prefix := min(max(sorted, 0), len(refs))
	if err := sortUsageQuerySlice(ctx, refs[prefix:], detailRefCompare); err != nil {
		return err
	}
	if prefix > 0 && prefix < len(refs) {
		first := refs[prefix]
		start := sort.Search(prefix, func(i int) bool { return detailRefCompare(refs[i], first) > 0 })
		// Only overlapping history needs merging; recent out-of-order completions
		// normally touch a short suffix instead of the complete retained history.
		if start < prefix {
			merged := make([]usageDetailRef, len(refs)-start)
			left, right := start, prefix
			for i := range merged {
				if i%usageQueryBatchSize == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if right == len(refs) || left < prefix && detailRefCompare(refs[left], refs[right]) <= 0 {
					merged[i] = refs[left]
					left++
				} else {
					merged[i] = refs[right]
					right++
				}
			}
			copy(refs[start:], merged)
		}
	}
	return ctx.Err()
}

type usageQueryCandidate struct {
	id               uint64
	at               time.Time
	api, model, auth string
	tokens           int64
}

func compareUsageCandidates(a, b usageQueryCandidate, by, order string) int {
	n := 0
	switch by {
	case SortByAPI:
		n = strings.Compare(a.api, b.api)
	case SortByModel:
		n = strings.Compare(a.model, b.model)
	case SortByAuthIndex:
		n = strings.Compare(strings.TrimSpace(a.auth), strings.TrimSpace(b.auth))
	case SortByTokens:
		n = compareInt64(a.tokens, b.tokens)
	default:
		n = a.at.Compare(b.at)
	}
	if n == 0 {
		n = a.at.Compare(b.at)
	}
	if n == 0 {
		// Top-K heaps for different offsets must agree on the order of tied rows.
		// Compare fields in place to avoid building composite strings on every tie.
		n = cmp.Or(strings.Compare(a.api, b.api), strings.Compare(a.model, b.model),
			strings.Compare(a.auth, b.auth), cmp.Compare(a.id, b.id))
	}
	if order == SortOrderDesc {
		return -n
	}
	return n
}

// retainQueryCandidate keeps the best K lightweight references in a max heap.
func retainQueryCandidate(values []usageQueryCandidate, candidate usageQueryCandidate, k int, compare func(usageQueryCandidate, usageQueryCandidate) int) []usageQueryCandidate {
	if k <= 0 {
		return values
	}
	if len(values) < k {
		values = append(values, candidate)
		for i := len(values) - 1; i > 0; {
			parent := (i - 1) / 2
			if compare(values[parent], values[i]) >= 0 {
				break
			}
			values[parent], values[i] = values[i], values[parent]
			i = parent
		}
		return values
	}
	if compare(candidate, values[0]) >= 0 {
		return values
	}
	values[0] = candidate
	for i := 0; ; {
		child := 2*i + 1
		if child >= len(values) {
			break
		}
		if child+1 < len(values) && compare(values[child+1], values[child]) > 0 {
			child++
		}
		if compare(values[i], values[child]) >= 0 {
			break
		}
		values[i], values[child] = values[child], values[i]
		i = child
	}
	return values
}

// A detail snapshot is a stateless insertion boundary, not a copy of history.
// Older requests may finish after page one despite matching its time window.
var (
	ErrDetailSnapshotInvalid = errors.New("invalid usage detail snapshot")
	ErrDetailSnapshotExpired = errors.New("usage detail snapshot expired")
)

// Removing strictly older rows preserves offsets in the default newest-first
// view. The other sort orders must refresh after the window moves.
func (s *RequestStatistics) detailBoundaryLocked(snapshot string, epoch uint64) (uint64, error) {
	if snapshot == "" || snapshot == "new" {
		return s.nextDetailID, nil
	}
	if len(snapshot) > 62 {
		return 0, ErrDetailSnapshotInvalid
	}
	gen, rest, _ := strings.Cut(snapshot, ".")
	hist, last, _ := strings.Cut(rest, ".")
	generation, e1 := strconv.ParseUint(gen, 10, 64)
	history, e2 := strconv.ParseUint(hist, 10, 64)
	high, e3 := strconv.ParseUint(last, 10, 64)
	if e1 != nil || e2 != nil || e3 != nil {
		return 0, ErrDetailSnapshotInvalid
	}
	if generation != epoch || history != s.historyGeneration || high > s.nextDetailID {
		return 0, ErrDetailSnapshotExpired
	}
	return high, nil
}

// DetailsContext returns an exact page without copying every matching detail.
func (s *RequestStatistics) DetailsContext(ctx context.Context, query DetailQuery) (DetailPage, error) {
	ctx = usageQueryContext(ctx)
	query = normalizeDetailQuery(query)
	empty := newDetailPage(nil, 0, query.Offset, query.Limit)
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	if s == nil {
		return empty, nil
	}
	if err := s.queryReadLock(ctx, query.RequestID == ""); err != nil {
		return empty, err
	}
	defer s.mu.RUnlock()
	epoch := s.queryGeneration
	if query.SortBy != SortByCreatedAt || query.SortOrder != SortOrderDesc {
		epoch ^= s.memory.offsetVersion << 1
	}
	high, err := s.detailBoundaryLocked(query.Snapshot, epoch)
	if err != nil {
		return empty, err
	}
	// An exact lookup need not sort the global history. If already sorted,
	// the time window may be narrower than either list of candidate IDs.
	start, end := 0, len(s.detailIndex)
	if !s.detailIndexDirty {
		start, end = s.queryIndexBoundsLocked(query.TimeRange)
	}
	var ids []uint64
	if query.RequestID != "" {
		ids = s.requestDetailIDs[requestIDBucket(query.RequestID)]
	}
	if query.AuthIndex != "" {
		authIDs := s.authDetailIDs[query.AuthIndex]
		if query.RequestID == "" || len(authIDs) < len(ids) {
			ids = authIDs
		}
	}
	useIDs := (query.RequestID != "" || query.AuthIndex != "") && (s.detailIndexDirty || len(ids) < end-start)
	delivery := query.ImageAggregationRole == "delivery"
	unfiltered := (delivery || query.ImageAggregationRole == "" || query.ImageAggregationRole == "all") &&
		query.ImageAggregationBatch == "" && query.ImageAggregationIndex == nil &&
		query.API == "" && query.Model == "" && query.AuthIndex == "" && query.Source == "" &&
		query.ClientIP == "" && query.RequestPath == "" && query.Failed == nil &&
		query.ExecutionFilter == "" && query.SessionID == "" && query.RequestID == ""
	// A few late completions should not force a scan of the entire history.
	// Compare the sparse exceptions with the size of the time window.
	knownCount := unfiltered && (delivery || s.detailIndexTombstones == 0) &&
		len(s.removedDeliveries) <= end-start && s.nextDetailID-high <= uint64(end-start-len(s.removedDeliveries))
	total, offset := 0, query.Offset
	if knownCount {
		start, end, offset, total, err = s.deliveryPageWindow(ctx, query, start, end, high)
		if err != nil {
			return empty, err
		}
		if query.Offset >= total {
			return newDetailPage(nil, total, query.Offset, query.Limit), ctx.Err()
		}
	}
	maxInt := int(^uint(0) >> 1)
	k := min(offset, maxInt-query.Limit) + query.Limit
	k = min(k, len(s.detailLocations), end-start)
	if useIDs {
		k = min(k, len(ids))
	}
	// Most exact lookups have zero or one match. Avoid a page-sized heap
	// allocation and count only if the offset already exceeds all candidates.
	var first [1]usageQueryCandidate
	selected := first[:0]
	if query.RequestID == "" {
		selected = make([]usageQueryCandidate, 0, min(k, query.Limit))
	} else if offset >= k {
		k = 0
	}
	compare := func(a, b usageQueryCandidate) int { return compareUsageCandidates(a, b, query.SortBy, query.SortOrder) }
	consider := func(detail *RequestDetail, api, model string) bool {
		if unfiltered {
			if delivery && detail.ImageAggregation.Role == "attempt" {
				return false
			}
		} else if !detailMatchesQuery(detail, &query) {
			return false
		}
		if !knownCount {
			total++
		}
		if query.SortBy == SortByCreatedAt && len(selected) == k && k > 0 {
			cmp := detail.Timestamp.Compare(selected[0].at)
			if query.SortOrder == SortOrderDesc && cmp < 0 || query.SortOrder == SortOrderAsc && cmp > 0 {
				return knownCount
			}
		}
		selected = retainQueryCandidate(selected, usageQueryCandidate{id: detail.internalID, at: detail.Timestamp, api: api, model: model, auth: detail.AuthIndex, tokens: detail.Tokens.TotalTokens}, k, compare)
		return false
	}
	visitID := func(id uint64) bool {
		if id > high {
			return false
		}
		detail, location := s.lookupDetailLocked(id)
		if detail == nil || query.API != "" && query.API != location.API || query.Model != "" && query.Model != location.Model {
			return false
		}
		return consider(detail, location.API, location.Model)
	}
	// Large filtered windows need an exact count. Visit contiguous rows
	// rather than following three maps for every timestamp. No index grows
	// with the number of distinct sessions. Small windows keep the time index.
	if !useIDs && !unfiltered && end-start > len(s.detailLocations)/2 {
		if err := s.visitFilteredDetailsLocked(ctx, &query, high, consider); err != nil {
			return empty, err
		}
	} else if useIDs {
		for i := range ids {
			if i%usageQueryBatchSize == 0 {
				if err := ctx.Err(); err != nil {
					return empty, err
				}
			}
			index := i
			if query.SortBy == SortByCreatedAt && query.SortOrder == SortOrderDesc {
				index = len(ids) - 1 - i
			}
			visitID(ids[index])
		}
	} else {
		for i := 0; i < end-start; i++ {
			if i%usageQueryBatchSize == 0 {
				if err := ctx.Err(); err != nil {
					return empty, err
				}
			}
			index := start + i
			if query.SortOrder == SortOrderDesc {
				index = end - 1 - i
			}
			if visitID(s.detailIndex[index].ID) {
				break
			}
		}
	}
	if err := sortUsageQuerySlice(ctx, selected, compare); err != nil {
		return empty, err
	}
	rows := make([]DetailEntry, 0, min(query.Limit, len(selected)))
	// One backing array per page, no per-row allocation or retained rate.
	var rates []float64
	for i := min(offset, len(selected)); i < len(selected); i++ {
		detail, location, ok := s.detailForIDLocked(selected[i].id)
		if ok {
			row := DetailEntry{API: location.API, Model: location.Model, RequestDetail: publicRequestDetail(detail)}
			if tps := detail.performance().summary().TPS; tps > 0 {
				if rates == nil {
					rates = make([]float64, cap(rows))
				}
				rates[len(rows)] = tps
				row.TPS = &rates[len(rows)]
			}
			rows = append(rows, row)
		}
	}
	page := newDetailPage(rows, total, query.Offset, query.Limit)
	if page.HasMore && query.Snapshot != "" {
		page.Snapshot = strconv.FormatUint(epoch, 10) + "." + strconv.FormatUint(s.historyGeneration, 10) + "." + strconv.FormatUint(high, 10)
	}
	return page, ctx.Err()
}

// Model slices can contain out-of-order completions. Visit newest insertions
// first for descending pages, but never stop early on a timestamp boundary.
func (s *RequestStatistics) visitFilteredDetailsLocked(ctx context.Context, q *DetailQuery, high uint64, consider func(*RequestDetail, string, string) bool) error {
	desc := q.SortBy == SortByCreatedAt && q.SortOrder == SortOrderDesc
	for api, stats := range s.apis {
		if err := ctx.Err(); err != nil {
			return err
		}
		if stats == nil || q.API != "" && api != q.API {
			continue
		}
		for model, series := range stats.Models {
			if series == nil || q.Model != "" && model != q.Model {
				continue
			}
			rows := series.Details
			for i := range rows {
				if i%usageQueryBatchSize == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				j := i
				if desc {
					j = len(rows) - i - 1
				}
				d := &rows[j]
				if d.internalID > 0 && d.internalID <= high {
					consider(d, api, model)
				}
			}
		}
	}
	return ctx.Err()
}

// deliveryPageWindow runs under the query read lock without per-row filters.
// For delivery, imageAttempts and removedDeliveries cover tombstones.
// Skip a whole prefix of the time index before building
// the heap, retaining timestamp ties for the normal API/model/auth ordering.
// Snapshot arrivals and image attempts in the skipped prefix are not visible
// rows, so add them back to the remaining offset.
func (s *RequestStatistics) deliveryPageWindow(ctx context.Context, q DetailQuery, start, end int, high uint64) (int, int, int, int, error) {
	total, offset := end-start, q.Offset
	var skipped TimeRange
	if q.SortBy == SortByCreatedAt && offset > 0 && offset < total {
		if q.SortOrder == SortOrderDesc {
			// Use the first real skipped timestamp. Adding one nanosecond
			// to the pivot can collide with TimeRange's unbounded sentinel.
			pivot := s.detailIndex[end-1-offset].Timestamp
			first := start + sort.Search(end-start, func(i int) bool {
				return s.detailIndex[start+i].Timestamp.After(pivot)
			})
			if first < end {
				skipped = TimeRange{From: s.detailIndex[first].Timestamp, To: q.TimeRange.To}
				offset -= end - first
				end = first
			}
		} else {
			skipped = TimeRange{From: q.TimeRange.From, To: s.detailIndex[start+offset].Timestamp}
			_, last := s.queryIndexBoundsLocked(skipped)
			offset -= last - start
			start = last
		}
	}
	delivery := q.ImageAggregationRole == "delivery"
	if delivery && len(s.imageAttempts) > 0 {
		first, last := indexBounds(s.imageAttempts, q.TimeRange)
		total -= last - first
		if !skipped.IsZero() {
			first, last = indexBounds(s.imageAttempts, skipped)
			offset += last - first
		}
	}
	if delivery {
		for i, at := range s.removedDeliveries {
			if i%usageQueryBatchSize == 0 && ctx.Err() != nil {
				return 0, 0, 0, 0, ctx.Err()
			}
			if q.TimeRange.contains(at) {
				total--
				if !skipped.IsZero() && skipped.contains(at) {
					offset++
				}
			}
		}
	}
	for id := s.nextDetailID; id > high; id-- {
		if id%usageQueryBatchSize == 0 && ctx.Err() != nil {
			return 0, 0, 0, 0, ctx.Err()
		}
		detail, _ := s.lookupDetailLocked(id)
		if detail == nil || delivery && detail.ImageAggregation.Role == "attempt" || !q.TimeRange.contains(detail.Timestamp) {
			continue
		}
		total--
		if !skipped.IsZero() && skipped.contains(detail.Timestamp) {
			offset++
		}
	}
	// A dense run of attempts or late arrivals can leave a large residual
	// offset. Skip visible rows without putting the entire prefix in the heap.
	// Retain any partial timestamp group for the regular tie-breaking order.
	if q.SortBy == SortByCreatedAt && offset > 0 && q.Offset < total {
		step, index := 1, start
		if q.SortOrder == SortOrderDesc {
			step, index = -1, end-1
		}
		if offset < end-start && !s.detailIndex[index].Timestamp.Equal(s.detailIndex[index+offset*step].Timestamp) {
			group := 0
			for i := 0; group < offset && index+step >= start && index+step < end; i++ {
				if i%usageQueryBatchSize == 0 {
					if err := ctx.Err(); err != nil {
						return 0, 0, 0, 0, err
					}
				}
				ref := s.detailIndex[index]
				if ref.ID <= high {
					if row, _ := s.lookupDetailLocked(ref.ID); row != nil && (!delivery || row.ImageAggregation.Role != "attempt") {
						group++
					}
				}
				index += step
				if !s.detailIndex[index].Timestamp.Equal(ref.Timestamp) {
					offset -= group
					group = 0
					if step < 0 {
						end = index + 1
					} else {
						start = index
					}
				}
			}
		}
	}
	return start, end, offset, total, ctx.Err()
}

func (s *RequestStatistics) queryIndexBoundsLocked(r TimeRange) (int, int) {
	return indexBounds(s.detailIndex, r)
}

func indexBounds(refs []usageDetailRef, r TimeRange) (int, int) {
	start, end := 0, len(refs)
	if !r.From.IsZero() {
		start = sort.Search(end, func(i int) bool { return !refs[i].Timestamp.Before(r.From) })
	}
	if !r.To.IsZero() {
		end = sort.Search(end, func(i int) bool { return !refs[i].Timestamp.Before(r.To) })
	}
	return start, max(start, end)
}
