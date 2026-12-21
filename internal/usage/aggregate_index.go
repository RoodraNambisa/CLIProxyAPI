package usage

import (
	"context"
	"sort"
	"time"
)

type usageDetailRef struct {
	Timestamp time.Time
	ID        uint64
}

type usageDetailLocation struct {
	API   string
	Model string
	// The live window is limited to MaxInt32 rows plus a pending batch.
	// Keep all slice positions 32-bit and the lifetime row ID 64-bit.
	Offset    uint32
	positions [detailSlotCount]uint32
}

func (s *detailLookup) appendRefLocked(ref usageDetailRef, imageAttempt bool) {
	if !s.dirty {
		s.sorted = len(s.byTime)
		if len(s.byTime) > 0 && detailRefCompare(ref, s.byTime[len(s.byTime)-1]) < 0 {
			s.dirty = true
		} else {
			s.sorted++
		}
	}
	if s.dirty && (s.tailMin.ID == 0 || detailRefCompare(ref, s.tailMin) < 0) {
		s.tailMin = ref
	}
	s.byTime = append(s.byTime, ref)
	if imageAttempt {
		s.attempts = append(s.attempts, ref)
		if !s.dirty {
			s.attemptsSorted = len(s.attempts)
		}
	}
}

func (s *retainedWindow) rebuildDetailIndexLocked() {
	// Rebuild row positions, preserving the ID sequence and string references.
	fresh := newDetailLookup()
	fresh.nextID = s.index.nextID
	fresh.strings = s.index.strings
	s.index = fresh
	clearAggregateBucketDetailRefs(s.timeline.minutes)
	clearAggregateBucketDetailRefs(s.timeline.hours)
	clearAggregateBucketDetailRefs(s.timeline.days)
	seen := make(map[uint64]struct{})
	for apiName, stats := range s.apis {
		if stats == nil {
			continue
		}
		for modelName, modelStatsValue := range stats.Models {
			if modelStatsValue == nil {
				continue
			}
			for offset, detail := range modelStatsValue.Details {
				if detail.internalID == 0 {
					detail.internalID = s.index.allocateIDLocked()
				} else if _, duplicate := seen[detail.internalID]; duplicate {
					detail.internalID = s.index.allocateIDLocked()
				} else if detail.internalID > s.index.nextID {
					s.index.nextID = detail.internalID
				}
				seen[detail.internalID] = struct{}{}
				modelStatsValue.Details[offset] = detail
				ref := usageDetailRef{
					Timestamp: detail.Timestamp,
					ID:        detail.internalID,
				}
				s.index.byTime = append(s.index.byTime, ref)
				if detail.ImageAggregation.Role == "attempt" {
					s.index.attempts = append(s.index.attempts, ref)
				}
				appendAggregateBucketDetailID(s.timeline.minutes, time.Minute, ref.Timestamp, ref.ID)
				appendAggregateBucketDetailID(s.timeline.hours, time.Hour, ref.Timestamp, ref.ID)
				appendAggregateBucketDetailID(s.timeline.days, 24*time.Hour, ref.Timestamp, ref.ID)
				s.indexLocationLocked(apiName, modelName, offset, ref.ID)
			}
		}
	}
	s.index.dirty = true
	s.index.sortLocked()
}

func clearAggregateBucketDetailRefs(buckets map[int64]*usageAggregateBucket) {
	for _, bucket := range buckets {
		if bucket != nil {
			bucket.detailIDs = nil
		}
	}
}

func appendAggregateBucketDetailID(buckets map[int64]*usageAggregateBucket, step time.Duration, timestamp time.Time, detailID uint64) {
	bucket := buckets[truncateAggregateTime(timestamp, step).Unix()]
	if bucket != nil {
		bucket.detailIDs = append(bucket.detailIDs, detailID)
	}
}

const usageDetailCompactionThreshold = 4096

func (s *detailLookup) compactLocked() {
	if s.tombstones == 0 {
		return
	}
	if s.tombstones < usageDetailCompactionThreshold && s.tombstones*2 < len(s.byTime) {
		return
	}
	s.byTime = s.compactRefsLocked(s.byTime)
	s.attempts = s.compactRefsLocked(s.attempts)
	s.attemptsSorted = 0
	s.tombstones = 0
	s.removedDeliveries = nil
	s.sorted = 0
	s.dirty = true
}

func (s *detailLookup) compactRefsLocked(index []usageDetailRef) []usageDetailRef {
	kept := index[:0]
	for _, ref := range index {
		if _, ok := s.locations[ref.ID]; ok {
			kept = append(kept, ref)
		}
	}
	clear(index[len(kept):])
	return kept
}

func (s *detailLookup) sortLocked() {
	_ = s.sortContextLocked(context.Background())
}

func (s *retainedWindow) forEachIndexedDetailLocked(timeRange TimeRange, visit func(string, string, RequestDetail)) {
	if visit == nil {
		return
	}
	start := 0
	if !timeRange.From.IsZero() {
		start = sort.Search(len(s.index.byTime), func(i int) bool {
			return !s.index.byTime[i].Timestamp.Before(timeRange.From)
		})
	}
	for index := start; index < len(s.index.byTime); index++ {
		ref := s.index.byTime[index]
		if !timeRange.To.IsZero() && !ref.Timestamp.Before(timeRange.To) {
			break
		}
		detail, location, ok := s.detailForIDLocked(ref.ID)
		if !ok {
			continue
		}
		visit(location.API, location.Model, detail)
	}
}

func (s *retainedWindow) detailForIDLocked(detailID uint64) (RequestDetail, usageDetailLocation, bool) {
	detail, location := s.lookupDetailLocked(detailID)
	if detail == nil {
		return RequestDetail{}, usageDetailLocation{}, false
	}
	return *detail, location, true
}

// lookupDetailLocked borrows a row for filtering without copying the complete
// detail for every candidate. The pointer must not outlive the statistics lock.
func (s *retainedWindow) lookupDetailLocked(detailID uint64) (*RequestDetail, usageDetailLocation) {
	location, ok := s.index.locations[detailID]
	if !ok {
		return nil, usageDetailLocation{}
	}
	stats := s.apis[location.API]
	if stats == nil {
		return nil, usageDetailLocation{}
	}
	modelStatsValue := stats.Models[location.Model]
	if modelStatsValue == nil || location.Offset >= uint32(len(modelStatsValue.Details)) {
		return nil, usageDetailLocation{}
	}
	detail := &modelStatsValue.Details[location.Offset]
	if detail.internalID != detailID {
		return nil, usageDetailLocation{}
	}
	return detail, location
}
