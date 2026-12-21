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

func (s *detailLookup) internStringLocked(v string) string {
	if v == "" || len(v) > maxInternStringBytes {
		return v
	}
	entry, ok := s.strings[v]
	if !ok {
		if len(s.strings) >= maxInternStrings {
			return v
		}
		entry.value = strings.Clone(v)
	}
	entry.refs++
	s.strings[entry.value] = entry
	return entry.value
}

func (s *detailLookup) releaseStringsLocked(api, model string, d *RequestDetail) {
	for _, v := range [...]string{api, model, d.Source, d.ClientIP, d.RequestMethod, d.RequestPath, d.AuthIndex, d.RequestServiceTier, d.ServiceTierSource, d.EffectiveServiceTier, d.ResponseModel, d.ResponseServiceTier} {
		if v == "" || len(v) > maxInternStringBytes {
			continue
		}
		if entry, ok := s.strings[v]; ok {
			entry.refs--
			if entry.refs == 0 {
				delete(s.strings, v)
			} else {
				s.strings[entry.value] = entry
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

func (s *retainedWindow) indexLocationLocked(api, model string, offset int, id uint64) {
	d := &s.apis[api].Models[model].Details[offset]
	loc := usageDetailLocation{API: api, Model: model, Offset: uint32(offset)}
	if key := strings.TrimSpace(d.AuthIndex); key != "" {
		loc.positions[authSlot] = uint32(len(s.index.byAuth[key]))
		s.index.byAuth[key] = append(s.index.byAuth[key], id)
	}
	if d.RequestID != "" {
		if s.index.byRequest == nil {
			s.index.byRequest = make(map[uint16][]uint64)
		}
		key := requestIDBucket(d.RequestID)
		ids := s.index.byRequest[key]
		loc.positions[requestSlot] = uint32(len(ids))
		s.index.byRequest[key] = append(ids, id)
	}
	for i, b := range s.timeline.bucketsAtLocked(d.Timestamp) {
		if b != nil && len(b.detailIDs) > 0 && b.detailIDs[len(b.detailIDs)-1] == id {
			loc.positions[minuteSlot+i] = uint32(len(b.detailIDs) - 1)
		}
	}
	s.index.locations[id] = loc
}

func (s *usageTimeline) bucketsAtLocked(at time.Time) [3]*usageAggregateBucket {
	return [3]*usageAggregateBucket{
		s.minutes[truncateAggregateTime(at, time.Minute).Unix()],
		s.hours[truncateAggregateTime(at, time.Hour).Unix()],
		s.days[truncateAggregateTime(at, 24*time.Hour).Unix()],
	}
}

func (s *retainedWindow) unlinkTimeIDsLocked(d *RequestDetail, loc usageDetailLocation) {
	for i, b := range s.timeline.bucketsAtLocked(d.Timestamp) {
		if b != nil {
			b.detailIDs = s.index.unlinkIDLocked(b.detailIDs, loc, minuteSlot+i, d.internalID)
		}
	}
}

func (s *detailLookup) unlinkIDLocked(ids []uint64, loc usageDetailLocation, slot int, id uint64) []uint64 {
	pos := int(loc.positions[slot])
	if pos >= len(ids) || ids[pos] != id {
		return ids
	}
	last := len(ids) - 1
	if pos != last {
		other := ids[last]
		ids[pos] = other
		moved := s.locations[other]
		moved.positions[slot] = uint32(pos)
		s.locations[other] = moved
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

func (s *usageQueries) invalidateFailuresLocked() {
	c := &s.failures
	c.mu.Lock()
	c.entries = nil
	c.order = nil
	c.mu.Unlock()
}
