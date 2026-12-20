package usage

import (
	"errors"
	"strconv"
	"testing"
	"time"
)

func TestDetailCatalogSnapshotAcrossLargeMatchedSets(t *testing.T) {
	// Distinct identities normally allow retention to remove old records
	// without invalidating every page. Above the budget we track row sets.
	for _, n := range []int{detailCatalogLimit, detailCatalogLimit + 2} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			s := NewRequestStatistics()
			from := time.Now().Add(-time.Hour).UTC()
			batch := make([]preparedUsageRecord, n+1)
			newSearch := func(skip int) *DetailSearch {
				filter := NewDetailSearch("alias-set")
				for i := range batch {
					if i != skip {
						filter.MatchCredential(strconv.Itoa(i), "alias-set")
					}
				}
				return filter
			}
			for i := range batch {
				batch[i] = preparedUsageRecord{
					apiName: "client", modelName: "plain",
					detail: RequestDetail{AuthIndex: strconv.Itoa(i), Timestamp: from.Add(time.Duration(i) * time.Second)},
				}
			}
			s.recordPreparedBatch(batch)
			q := DetailQuery{Search: newSearch(0), Limit: 1, Snapshot: "new"}
			first, err := s.DetailsContext(t.Context(), q)
			if err != nil || first.Total != n || first.Snapshot == "" || first.NextOffset != 1 {
				t.Fatalf("first page total=%d offset=%d err=%v", first.Total, first.NextOffset, err)
			}
			q.Offset, q.Snapshot = first.NextOffset, first.Snapshot
			q.Search = newSearch(0)
			next, err := s.DetailsContext(t.Context(), q)
			if err != nil || len(next.Items) != 1 || next.Items[0].AuthIndex != strconv.Itoa(n-1) {
				t.Fatalf("same selection shifted the second page, count=%d err=%v", len(next.Items), err)
			}
			q.Search = newSearch(n)
			if page, err := s.DetailsContext(t.Context(), q); !errors.Is(err, ErrDetailSnapshotExpired) || len(page.Items) != 0 {
				t.Fatalf("replacement with equal total returned %d items, err=%v", len(page.Items), err)
			}
		})
	}
}
