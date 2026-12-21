package usage

import "time"

// retainedWindow owns all rows still available for detail queries and their
// projections. Its maps move together under RequestStatistics.mu. Cumulative
// archive, retention policy, persistence state and page cursors stay outside.
type retainedWindow struct {
	totalRequests int64
	successCount  int64
	failureCount  int64
	totalTokens   int64
	tokens        TokenStats
	apis          map[string]*apiStats
	auths         map[string]*authStats
	models        map[string]*aggregateStats
	sources       map[string]*aggregateStats
	index         detailLookup
	timeline      usageTimeline
}

// Every index slot refers to a row in this window only. A sparse companion to
// the time index keeps image attempts out of the default delivery view.
type detailLookup struct {
	byTime            []usageDetailRef
	dirty             bool
	sorted            int
	attempts          []usageDetailRef
	attemptsSorted    int
	tailMin           usageDetailRef
	locations         map[uint64]usageDetailLocation
	tombstones        int
	nextID            uint64
	byAuth            map[string][]uint64
	byRequest         map[uint16][]uint64
	strings           map[string]internEntry
	removedDeliveries []time.Time
}

// Calendar summaries and time buckets are updated and expired together.
// Bucket positions point into the same window's detail index.
type usageTimeline struct {
	oldestAt            time.Time
	newestAt            time.Time
	dayOnlyFutureOldest time.Time
	dayOnlyFutureNewest time.Time
	requestsByDay       map[string]int64
	requestsByHour      map[int]int64
	tokensByDay         map[string]int64
	tokensByHour        map[int]int64
	tokenRowsByDay      map[string]int64
	tokenRowsByHour     map[int]int64
	minutes             map[int64]*usageAggregateBucket
	hours               map[int64]*usageAggregateBucket
	days                map[int64]*usageAggregateBucket
	lastPrunedMinute    int64
	legacyHours         map[legacyHourKey]*legacyHourStats
}

// Rebuild keeps the existing series and recomputes all derived state.
func newRetainedWindow(series map[string]*apiStats) retainedWindow {
	if series == nil {
		series = make(map[string]*apiStats)
	}
	return retainedWindow{
		apis:     series,
		auths:    make(map[string]*authStats),
		models:   make(map[string]*aggregateStats),
		sources:  make(map[string]*aggregateStats),
		index:    newDetailLookup(),
		timeline: newUsageTimeline(),
	}
}

func newDetailLookup() detailLookup {
	return detailLookup{
		byAuth:    make(map[string][]uint64),
		locations: make(map[uint64]usageDetailLocation),
		strings:   make(map[string]internEntry),
	}
}

func newUsageTimeline() usageTimeline {
	return usageTimeline{
		requestsByDay:   make(map[string]int64),
		requestsByHour:  make(map[int]int64),
		tokensByDay:     make(map[string]int64),
		tokensByHour:    make(map[int]int64),
		tokenRowsByDay:  make(map[string]int64),
		tokenRowsByHour: make(map[int]int64),
		minutes:         make(map[int64]*usageAggregateBucket),
		hours:           make(map[int64]*usageAggregateBucket),
		days:            make(map[int64]*usageAggregateBucket),
		legacyHours:     make(map[legacyHourKey]*legacyHourStats),
	}
}
