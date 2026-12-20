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

func (s *RequestStatistics) insertDetailRefLocked(ref usageDetailRef, imageAttempt bool) {
	if s.memory.age > 0 && !s.memory.nextExpiry.IsZero() && ref.Timestamp.Add(s.memory.age).Before(s.memory.nextExpiry) {
		s.memory.nextExpiry = ref.Timestamp.Add(s.memory.age)
	}
	if !s.detailIndexDirty {
		s.detailIndexSorted = len(s.detailIndex)
		if len(s.detailIndex) > 0 && detailRefCompare(ref, s.detailIndex[len(s.detailIndex)-1]) < 0 {
			s.detailIndexDirty = true
		} else {
			s.detailIndexSorted++
		}
	}
	if s.detailIndexDirty && (s.memory.tailMin.ID == 0 || detailRefCompare(ref, s.memory.tailMin) < 0) {
		s.memory.tailMin = ref
	}
	s.detailIndex = append(s.detailIndex, ref)
	if imageAttempt {
		s.imageAttempts = append(s.imageAttempts, ref)
		if !s.detailIndexDirty {
			s.imageAttemptsSorted = len(s.imageAttempts)
		}
	}
}

func (s *RequestStatistics) rebuildDetailIndexLocked() {
	s.detailIndexSorted = 0
	s.detailIndex = make([]usageDetailRef, 0)
	s.imageAttempts = nil
	s.imageAttemptsSorted = 0
	s.detailLocations = make(map[uint64]usageDetailLocation)
	s.detailIndexTombstones = 0
	s.removedDeliveries = nil
	s.authDetailIDs = make(map[string][]uint64)
	s.requestDetailIDs = nil
	clearAggregateBucketDetailRefs(s.minuteBuckets)
	clearAggregateBucketDetailRefs(s.hourBuckets)
	clearAggregateBucketDetailRefs(s.dayBuckets)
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
					detail.internalID = s.allocateDetailIDLocked()
				} else if _, duplicate := seen[detail.internalID]; duplicate {
					detail.internalID = s.allocateDetailIDLocked()
				} else if detail.internalID > s.nextDetailID {
					s.nextDetailID = detail.internalID
				}
				seen[detail.internalID] = struct{}{}
				modelStatsValue.Details[offset] = detail
				ref := usageDetailRef{
					Timestamp: detail.Timestamp,
					ID:        detail.internalID,
				}
				s.detailIndex = append(s.detailIndex, ref)
				if detail.ImageAggregation.Role == "attempt" {
					s.imageAttempts = append(s.imageAttempts, ref)
				}
				appendAggregateBucketDetailID(s.minuteBuckets, time.Minute, ref.Timestamp, ref.ID)
				appendAggregateBucketDetailID(s.hourBuckets, time.Hour, ref.Timestamp, ref.ID)
				appendAggregateBucketDetailID(s.dayBuckets, 24*time.Hour, ref.Timestamp, ref.ID)
				s.indexLocationLocked(apiName, modelName, offset, ref.ID)
			}
		}
	}
	s.detailIndexDirty = true
	s.sortDetailIndexLocked()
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

func (s *RequestStatistics) compactDetailIndexLocked() {
	if s.detailIndexTombstones == 0 {
		return
	}
	if s.detailIndexTombstones < usageDetailCompactionThreshold && s.detailIndexTombstones*2 < len(s.detailIndex) {
		return
	}
	s.detailIndex = s.compactRefsLocked(s.detailIndex)
	s.imageAttempts = s.compactRefsLocked(s.imageAttempts)
	s.imageAttemptsSorted = 0
	s.detailIndexTombstones = 0
	s.removedDeliveries = nil
	s.detailIndexSorted = 0
	s.detailIndexDirty = true
}

func (s *RequestStatistics) compactRefsLocked(index []usageDetailRef) []usageDetailRef {
	kept := index[:0]
	for _, ref := range index {
		if _, ok := s.detailLocations[ref.ID]; ok {
			kept = append(kept, ref)
		}
	}
	clear(index[len(kept):])
	return kept
}

func (s *RequestStatistics) sortDetailIndexLocked() {
	_ = s.sortDetailIndexContextLocked(context.Background())
}

func (s *RequestStatistics) forEachIndexedDetailLocked(timeRange TimeRange, visit func(string, string, RequestDetail)) {
	if visit == nil {
		return
	}
	start := 0
	if !timeRange.From.IsZero() {
		start = sort.Search(len(s.detailIndex), func(i int) bool {
			return !s.detailIndex[i].Timestamp.Before(timeRange.From)
		})
	}
	for index := start; index < len(s.detailIndex); index++ {
		ref := s.detailIndex[index]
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

func (s *RequestStatistics) detailForIDLocked(detailID uint64) (RequestDetail, usageDetailLocation, bool) {
	detail, location := s.lookupDetailLocked(detailID)
	if detail == nil {
		return RequestDetail{}, usageDetailLocation{}, false
	}
	return *detail, location, true
}

// lookupDetailLocked borrows a row for filtering without copying the complete
// detail for every candidate. The pointer must not outlive the statistics lock.
func (s *RequestStatistics) lookupDetailLocked(detailID uint64) (*RequestDetail, usageDetailLocation) {
	location, ok := s.detailLocations[detailID]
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
