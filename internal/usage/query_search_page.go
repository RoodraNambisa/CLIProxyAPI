package usage

import (
	"context"
	"time"
)

// The time index is already ordered. Keep just the requested page plus the
// IDs of one timestamp group. Only ties crossing the visible window need the
// API/model/auth tie-break used by ordinary details. Continue counting after
// the page is full without growing a heap proportional to the page offset.
type searchTimeWindow struct {
	stats       *RequestStatistics
	skip, limit int
	order       string
	at          time.Time
	ids         []uint64
}

func (p *searchTimeWindow) add(ctx context.Context, d *RequestDetail, page *[]usageQueryCandidate) error {
	if len(*page) == p.limit {
		return nil
	}
	if len(p.ids) > 0 && !p.at.Equal(d.Timestamp) {
		if err := p.flush(ctx, page); err != nil || len(*page) == p.limit {
			return err
		}
	}
	p.at = d.Timestamp
	p.ids = append(p.ids, d.internalID)
	return nil
}

func (p *searchTimeWindow) flush(ctx context.Context, page *[]usageQueryCandidate) error {
	ids := p.ids
	p.ids = p.ids[:0]
	if len(ids) <= p.skip {
		p.skip -= len(ids)
		return nil
	}
	if len(ids) > 1 {
		key := func(id uint64) usageQueryCandidate {
			d, l := p.stats.window.lookupDetailLocked(id)
			if d == nil {
				return usageQueryCandidate{id: id}
			}
			return usageQueryCandidate{id: id, api: l.API, model: l.Model, auth: d.AuthIndex}
		}
		if err := sortUsageQuerySlice(ctx, ids, func(a, b uint64) int {
			return compareUsageCandidates(key(a), key(b), SortByCreatedAt, p.order)
		}); err != nil {
			return err
		}
	}
	for _, id := range ids[p.skip:min(len(ids), p.skip+p.limit-len(*page))] {
		*page = append(*page, usageQueryCandidate{id: id})
	}
	p.skip = 0
	return nil
}
