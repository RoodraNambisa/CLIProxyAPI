package usage

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"
)

// SourceFacetPolicy is immutable during a query. Allow must be a pure local
// predicate; it runs under the statistics read lock.
type SourceFacetPolicy struct {
	Withheld map[string]struct{}
	Allow    func(string) bool
}

// SourceFacets preserves the SDK's unfiltered view for internal reports.
func (s *RequestStatistics) SourceFacets(r TimeRange, query string, limit int) ([]SourceFacet, int) {
	items, total, _ := s.VisibleSourceFacets(context.Background(), r, query, limit, SourceFacetPolicy{})
	return items, total
}

// A source is one exact filter value across all credentials. When any
// credential withheld that value, exposing it under a sibling would reveal
// the same string. Day buckets retain these associations with the details.
func (s *usageTimeline) withheldSourcesLocked(ctx context.Context, indexes map[string]struct{}) (map[string]bool, error) {
	if len(indexes) == 0 {
		return nil, nil
	}
	blocked := make(map[string]bool)
	for _, bucket := range s.days {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if bucket == nil {
			continue
		}
		for index, sources := range bucket.AuthSources {
			if _, withheld := indexes[index]; !withheld {
				continue
			}
			for value := range sources {
				blocked[value] = true
			}
		}
	}
	return blocked, nil
}

func compareSourceFacets(a, b SourceFacet) int {
	if order := cmp.Compare(b.TotalRequests, a.TotalRequests); order != 0 {
		return order
	}
	return strings.Compare(a.Value, b.Value)
}

// VisibleSourceFacets applies privacy rules before matching, counting and
// limiting. Only the best limit rows are held, even with many unique sources.
func (s *RequestStatistics) VisibleSourceFacets(ctx context.Context, r TimeRange, query string, limit int, policy SourceFacetPolicy) ([]SourceFacet, int, error) {
	if s == nil {
		return []SourceFacet{}, 0, nil
	}
	ctx = usageQueryContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	s.flushPending()
	search := NewDetailSearch(query)
	if limit <= 0 {
		limit = 100
	}
	s.lockAggregatesForRead(time.Now().UTC())
	defer s.mu.RUnlock()
	blocked, err := s.window.timeline.withheldSourcesLocked(ctx, policy.Withheld)
	if err != nil {
		return nil, 0, err
	}
	sources := s.window.sources
	if !r.IsZero() {
		sources = s.aggregateProjectedRangeLocked(r, sourceAggregateProjection()).Sources
	}
	items := make([]SourceFacet, 0, min(len(sources), limit))
	total := 0
	for source, stats := range sources {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		if stats == nil || blocked[source] || policy.Allow != nil && !policy.Allow(source) || search != nil && !search.Match(source) {
			continue
		}
		total++
		item := SourceFacet{Value: source, TotalRequests: stats.TotalRequests, TotalTokens: stats.TotalTokens}
		if len(items) == limit && compareSourceFacets(items[limit-1], item) <= 0 {
			continue
		}
		if len(items) == limit {
			items = items[:limit-1]
		}
		i, _ := slices.BinarySearchFunc(items, item, compareSourceFacets)
		item.LastUsedAt = usageTimePointer(stats.LastUsedAt)
		items = slices.Insert(items, i, item)
	}
	return items, total, nil
}
