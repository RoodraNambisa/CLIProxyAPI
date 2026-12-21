package usage

import (
	"container/heap"
	"math"
	"strings"
	"time"
)

// Only billing dimensions survive detail eviction. Never retain request IDs,
// addresses, source strings, retry data or errors in the cumulative ledger.
const (
	archiveSeriesLimit        = 131072
	archiveModelOverflowLimit = 8192
	archiveHourCells          = 65536
	archiveDimensionBytes     = 512
)

type archiveSeries struct {
	API   string `json:"api"`
	Model string `json:"model"`
	Auth  string `json:"auth,omitempty"`
}

type archiveValue struct {
	First   time.Time    `json:"first"`
	Billing billingParts `json:"billing"`
	aggregateStats
}

func (v *archiveValue) merge(other *archiveValue, parts billingParts) {
	// A present empty array proves a new row was entirely short Standard.
	// An absent array in a legacy row carries no service-tier evidence.
	if v.Billing == nil {
		v.Billing = billingParts{}
	}
	v.Billing.merge(parts)
	if v.First.IsZero() || !other.First.IsZero() && other.First.Before(v.First) {
		v.First = other.First
	}
	v.aggregateStats.merge(other.aggregateStats)
}

type archiveMap map[archiveSeries]*archiveValue
type archiveCells map[archiveCellID]*archiveValue

func (m archiveMap) add(key archiveSeries, v *archiveValue, tier billingParts) *archiveValue {
	row := m[key]
	if row == nil {
		row = &archiveValue{}
		m[key] = row
	}
	row.merge(v, tier)
	return row
}

type archiveHours []int64

func (h archiveHours) Len() int           { return len(h) }
func (h archiveHours) Less(i, j int) bool { return h[i] < h[j] }
func (h archiveHours) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *archiveHours) Push(v any)        { *h = append(*h, v.(int64)) }
func (h *archiveHours) Pop() any          { a := *h; v := a[len(a)-1]; *h = a[:len(a)-1]; return v }

// all is the search index over older plus hours. Only the latter two are
// persisted. Expiring an hourly cell never subtracts it from lifetime totals.
type usageArchive struct {
	total        archiveValue
	all          archiveMap
	byAuth       map[string]archiveMap
	older        archiveMap
	hours        map[int64]archiveCells
	oldest       archiveHours
	cells        int
	overflow     bool
	olderLast    time.Time
	overflowKeys int
}

func newUsageArchive() *usageArchive {
	return &usageArchive{all: make(archiveMap), byAuth: make(map[string]archiveMap), older: make(archiveMap), hours: make(map[int64]archiveCells)}
}

func archiveHour(at time.Time) int64 { return at.UTC().Truncate(time.Hour).Unix() }

func (a *usageArchive) add(api, model string, d RequestDetail, now time.Time) {
	v := archiveValue{First: d.Timestamp}
	v.addDetail(d)
	key := archiveSeries{api, model, strings.TrimSpace(d.AuthIndex)}
	part := requestBilling(model, &d)
	a.addRollup(key, &v, []billingPart{part}, archiveHour(d.Timestamp), true, now)
}

func (k archiveSeries) overflowSeries() bool {
	return k.API == "(other)" && k.Auth == ""
}

// Keep the two budgets separate. Restore order must not let an overflow
// aggregate displace an exact credential that was admitted before the save.
func (a *usageArchive) normalizeKey(k archiveSeries) archiveSeries {
	if len(k.API) > archiveDimensionBytes {
		k.API = "(other)"
	}
	if len(k.Auth) > archiveDimensionBytes {
		k.Auth = ""
	}
	if len(k.Model) > archiveDimensionBytes {
		k.Model = "(other)"
	}
	if a.all[k] != nil {
		return k
	}
	if len(a.all)-a.overflowKeys >= archiveSeriesLimit {
		k.API, k.Auth = "(other)", ""
	}
	if k.overflowSeries() && a.all[k] == nil {
		models := a.overflowKeys
		if a.all[archiveSeries{API: "(other)", Model: "(other)"}] != nil {
			models--
		}
		if models >= archiveModelOverflowLimit {
			k.Model = "(other)"
		}
	}
	return k
}

func (a *usageArchive) addValue(k archiveSeries, v *archiveValue, hour int64, timed bool, now time.Time) {
	a.addRollup(k, v, v.Billing, hour, timed, now)
}

// Merge each disjoint tier into independently owned indexes. A one-element
// temporary slice stays on the stack when evicting into an existing cell.
func (a *usageArchive) addRollup(k archiveSeries, v *archiveValue, tier billingParts, hour int64, timed bool, now time.Time) {
	original := k
	k = a.normalizeKey(k)
	a.overflow = a.overflow || original != k
	if original.Model != k.Model {
		tier = nil
	}
	timed = timed && hour >= archiveHour(now.Add(-usageHourRetention)) && !v.LastUsedAt.After(now.Add(usageFutureTolerance))
	cell := archiveCell(k, v.First)
	bucket := a.hours[hour]
	fresh := a.all[k] == nil
	if fresh || timed && bucket[cell] == nil || !timed && a.older[k] == nil {
		// TrimSpace and provider decoders may return views of a much larger string.
		// Clone once per new cell, never on hits.
		k = archiveSeries{strings.Clone(k.API), strings.Clone(k.Model), strings.Clone(k.Auth)}
		cell.archiveSeries = k
	}
	a.total.merge(v, nil)
	all := a.all.add(k, v, tier)
	if fresh && k.overflowSeries() {
		a.overflowKeys++
	}
	if fresh && k.Auth != "" {
		if a.byAuth[k.Auth] == nil {
			a.byAuth[k.Auth] = make(archiveMap)
		}
		a.byAuth[k.Auth][k] = all
	}
	if !timed {
		a.older.add(k, v, tier)
		touchTime(&a.olderLast, v.LastUsedAt)
		return
	}
	if bucket == nil {
		bucket = make(archiveCells)
		a.hours[hour] = bucket
		heap.Push(&a.oldest, hour)
	}
	row := bucket[cell]
	if row == nil {
		row = &archiveValue{}
		bucket[cell] = row
		a.cells++
	}
	row.merge(v, tier)
	if a.cells > archiveHourCells {
		a.compactHour()
	}
}

func (a *usageArchive) compactHour() {
	h := heap.Pop(&a.oldest).(int64)
	bucket := a.hours[h]
	for key, v := range bucket {
		a.older.add(key.archiveSeries, v, v.Billing)
		touchTime(&a.olderLast, v.LastUsedAt)
	}
	a.cells -= len(bucket)
	delete(a.hours, h)
}

func (a *usageArchive) expireHours(now time.Time) {
	cutoff := archiveHour(now.Add(-usageHourRetention))
	for len(a.oldest) > 0 && a.oldest[0] < cutoff {
		a.compactHour()
	}
}

// A range can include complete aggregates only. Partial hours with no detail
// evidence are not prorated. Return a flag if the requested edge was partial.
func (a *usageArchive) visit(r TimeRange, visit func(archiveSeries, *archiveValue)) bool {
	return a.visitAuth(r, "", nil, visit)
}

func (a *usageArchive) visitAuth(r TimeRange, selected string, onPartial func(archiveSeries), visit func(archiveSeries, *archiveValue)) bool {
	if a == nil || a.total.empty() {
		return false
	}
	if r.contains(a.total.First) && r.contains(a.total.LastUsedAt) {
		all := a.all
		if selected != "" {
			all = a.byAuth[selected]
		}
		for k, v := range all {
			if v.First.IsZero() && !r.From.IsZero() {
				continue
			}
			visit(k, v)
		}
		return false
	}
	if (!r.From.IsZero() && r.From.After(a.total.LastUsedAt)) || (!r.To.IsZero() && !r.To.After(a.total.First)) {
		return false
	}
	return a.visitAuthCells(r, true, selected, onPartial, visit)
}

func (a *usageArchive) visitHours(r TimeRange, visit func(archiveSeries, *archiveValue)) {
	a.visitCells(r, false, visit)
}

func (a *usageArchive) visitCells(r TimeRange, older bool, visit func(archiveSeries, *archiveValue)) bool {
	return a.visitAuthCells(r, older, "", nil, visit)
}

func (a *usageArchive) visitAuthCells(r TimeRange, older bool, selected string, onPartial func(archiveSeries), visit func(archiveSeries, *archiveValue)) bool {
	partial := false
	add := func(k archiveSeries, v *archiveValue) {
		if selected != "" && selected != k.Auth {
			return
		}
		if r.contains(v.First) && r.contains(v.LastUsedAt) {
			visit(k, v)
		} else if (r.To.IsZero() || r.To.After(v.First)) && (r.From.IsZero() || !r.From.After(v.LastUsedAt)) {
			partial = true
			if onPartial != nil {
				onPartial(k)
			}
		}
	}
	if older && len(a.older) > 0 && (r.From.IsZero() || !r.From.After(a.olderLast)) {
		for k, v := range a.older {
			add(k, v)
		}
	}
	include := func(values archiveCells) {
		for cell, v := range values {
			add(cell.archiveSeries, v)
		}
	}
	if len(a.hours) == 0 {
		return partial
	}
	from := a.oldest[0]
	if !r.From.IsZero() {
		from = max(from, archiveHour(r.From))
	}
	to := archiveHour(a.total.LastUsedAt)
	if !r.To.IsZero() {
		to = min(to, archiveHour(r.To.Add(-time.Nanosecond)))
	}
	if to < from {
		return partial
	}
	if (to-from)/3600 <= int64(len(a.hours))+4 {
		for h := from; h <= to; h += 3600 {
			if m := a.hours[h]; m != nil {
				include(m)
			}
		}
	} else {
		for h, m := range a.hours {
			if h >= from && h <= to {
				include(m)
			}
		}
	}
	return partial
}

func (s *RequestStatistics) restoreArchiveBoundsLocked() {
	if a := s.archive; a != nil && !a.total.empty() {
		if s.window.timeline.oldestAt.IsZero() || !a.total.First.IsZero() && a.total.First.Before(s.window.timeline.oldestAt) {
			s.window.timeline.oldestAt = a.total.First
		}
		touchTime(&s.window.timeline.newestAt, a.total.LastUsedAt)
	}
}

// Removing a credential is an explicit deletion, not age or size eviction.
func (s *RequestStatistics) removeArchivedAuthsLocked(indexes map[string]struct{}) int {
	a := s.archive
	if a == nil || len(indexes) == 0 {
		return 0
	}
	var removed int64
	for id := range indexes {
		for k, v := range a.byAuth[id] {
			removed = saturatingAddInt64(removed, v.DetailCount)
			delete(a.all, k)
			delete(a.older, k)
		}
		delete(a.byAuth, id)
	}
	if removed == 0 {
		return 0
	}
	if len(a.all) == 0 {
		s.archive = nil
		return int(min(removed, int64(math.MaxInt)))
	}
	a.total = archiveValue{}
	for _, v := range a.all {
		a.total.merge(v, nil)
	}
	a.oldest = a.oldest[:0]
	a.cells = 0
	for h, bucket := range a.hours {
		for k := range bucket {
			if _, ok := indexes[k.Auth]; ok {
				delete(bucket, k)
			}
		}
		if len(bucket) == 0 {
			delete(a.hours, h)
			continue
		}
		a.cells += len(bucket)
		a.oldest = append(a.oldest, h)
	}
	heap.Init(&a.oldest)
	return int(min(removed, int64(math.MaxInt)))
}
