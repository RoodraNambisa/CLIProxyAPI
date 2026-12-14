package usage

import (
	"hash/maphash"
	"slices"
	"strings"
	"time"
)

// The intern table is only an optimization. Rows own their strings, so a
// full table can bypass new values without affecting recording or queries.
const (
	maxInternStrings     = 65536
	maxInternStringBytes = 256
)

type internEntry struct {
	value string
	refs  uint64
}

func (s *RequestStatistics) internStringLocked(v string) string {
	if v == "" || len(v) > maxInternStringBytes {
		return v
	}
	entry, ok := s.stringPool[v]
	if !ok {
		if len(s.stringPool) >= maxInternStrings {
			return v
		}
		entry.value = strings.Clone(v)
	}
	entry.refs++
	s.stringPool[entry.value] = entry
	return entry.value
}

func (s *RequestStatistics) releaseStringsLocked(api, model string, d *RequestDetail) {
	for _, v := range [...]string{api, model, d.Source, d.ClientIP, d.RequestMethod, d.RequestPath, d.AuthIndex, d.RequestServiceTier, d.ServiceTierSource, d.EffectiveServiceTier, d.ResponseModel, d.ResponseServiceTier} {
		if v == "" || len(v) > maxInternStringBytes {
			continue
		}
		if entry, ok := s.stringPool[v]; ok {
			entry.refs--
			if entry.refs == 0 {
				delete(s.stringPool, v)
			} else {
				s.stringPool[entry.value] = entry
			}
		}
	}
}

// Back references permit swap-delete in constant time even when a
// completion arrives late. These lists are never used for chronological order.
const (
	authSlot = iota
	minuteSlot
	hourSlot
	daySlot
	requestSlot
	detailSlotCount
)

// Store only row IDs in at most 65,536 buckets, averaging about 15 candidates
// per lookup at the default million-row limit. The full ID is checked on the
// retained row, so hash collisions and repeated local IDs are both safe.
var requestIDSeed = maphash.MakeSeed()

func requestIDBucket(id string) uint16 {
	return uint16(maphash.String(requestIDSeed, id))
}

func (s *RequestStatistics) indexLocationLocked(api, model string, offset int, id uint64) {
	d := &s.apis[api].Models[model].Details[offset]
	loc := usageDetailLocation{API: api, Model: model, Offset: uint32(offset)}
	if key := strings.TrimSpace(d.AuthIndex); key != "" {
		loc.positions[authSlot] = uint32(len(s.authDetailIDs[key]))
		s.authDetailIDs[key] = append(s.authDetailIDs[key], id)
	}
	if d.RequestID != "" {
		if s.requestDetailIDs == nil {
			s.requestDetailIDs = make(map[uint16][]uint64)
		}
		key := requestIDBucket(d.RequestID)
		ids := s.requestDetailIDs[key]
		loc.positions[requestSlot] = uint32(len(ids))
		s.requestDetailIDs[key] = append(ids, id)
	}
	for i, b := range s.timeBucketsLocked(d.Timestamp) {
		if b != nil && len(b.detailIDs) > 0 && b.detailIDs[len(b.detailIDs)-1] == id {
			loc.positions[minuteSlot+i] = uint32(len(b.detailIDs) - 1)
		}
	}
	s.detailLocations[id] = loc
}

func (s *RequestStatistics) timeBucketsLocked(at time.Time) [3]*usageAggregateBucket {
	return [3]*usageAggregateBucket{
		s.minuteBuckets[truncateAggregateTime(at, time.Minute).Unix()],
		s.hourBuckets[truncateAggregateTime(at, time.Hour).Unix()],
		s.dayBuckets[truncateAggregateTime(at, 24*time.Hour).Unix()],
	}
}

func (s *RequestStatistics) unlinkTimeIDsLocked(d *RequestDetail, loc usageDetailLocation) {
	for i, b := range s.timeBucketsLocked(d.Timestamp) {
		if b != nil {
			b.detailIDs = s.unlinkIDLocked(b.detailIDs, loc, minuteSlot+i, d.internalID)
		}
	}
}

func (s *RequestStatistics) unlinkIDLocked(ids []uint64, loc usageDetailLocation, slot int, id uint64) []uint64 {
	pos := int(loc.positions[slot])
	if pos >= len(ids) || ids[pos] != id {
		return ids
	}
	last := len(ids) - 1
	if pos != last {
		other := ids[last]
		ids[pos] = other
		moved := s.detailLocations[other]
		moved.positions[slot] = uint32(pos)
		s.detailLocations[other] = moved
	}
	return shrinkHistorySlice(ids[:last])
}

func shrinkHistorySlice[T any](v []T) []T {
	if len(v) == 0 {
		return nil
	}
	if cap(v) > 32 && len(v) <= cap(v)/4 {
		return slices.Clone(v)
	}
	return v
}

func (s *RequestStatistics) invalidateFailuresLocked() {
	c := &s.failureQueries
	c.mu.Lock()
	c.entries = nil
	c.order = nil
	c.mu.Unlock()
}
