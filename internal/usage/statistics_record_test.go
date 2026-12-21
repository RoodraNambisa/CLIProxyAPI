package usage

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

// The same rows may arrive through the live batcher, the snapshot importer or
// a persistence stream. Rebuilding indexes must not bill any of them twice.
func TestUsageRecordPathsAgree(t *testing.T) {
	live := NewRequestStatistics()
	persisted := NewRequestStatistics()
	base := time.Now().UTC().Truncate(24 * time.Hour).Add(-30 * time.Hour)
	var rows []persistedUsageRecord
	for n := range 36 {
		model := fmt.Sprintf("model-%d", n%2)
		detail := RequestDetail{
			RequestID: fmt.Sprintf("fixture-%d", n), Timestamp: base.Add(time.Duration(n) * time.Hour),
			Source: "fixture", ClientIP: "192.0.2.1", AuthIndex: fmt.Sprintf("auth-%d", n%3),
			RequestMethod: "POST", RequestPath: "/v1/responses", ResponseModel: model,
			LatencyMs: 120, TTFTMs: 60, Auxiliary: n%6 == 2, Failed: n%6 == 3,
			RequestServiceTier: "priority", EffectiveServiceTier: "priority",
			ResponseServiceTier: "default", ServiceTierSource: "credential",
			Tokens: TokenStats{InputTokens: 5, CachedTokens: 2, OutputTokens: 4, TotalTokens: 9},
		}
		if n%6 == 4 {
			detail.ImageAggregation.Role = "attempt"
		}
		rows = append(rows, persistedUsageRecord{API: "api", Model: model, Detail: detail})
		live.recordPreparedBatch([]preparedUsageRecord{{apiName: "api", modelName: model, detail: detail}})
	}
	snapshot := live.Snapshot()
	if snapshot.TotalRequests != 24 || snapshot.TotalTokens != 36*9 || snapshot.FailureCount != 6 {
		t.Fatalf("incorrect request or token counts: %d/%d/%d", snapshot.TotalRequests, snapshot.TotalTokens, snapshot.FailureCount)
	}
	imported := NewRequestStatistics()
	if r := imported.MergeSnapshot(snapshot); r.Added != int64(len(rows)) {
		t.Fatalf("merged %+v", r)
	}
	if n, err := insertPersistedUsageBatch(t.Context(), persisted, rows); err != nil || n != int64(len(rows)) {
		t.Fatalf("restored %d rows: %v", n, err)
	}
	price := ModelPrice{InputPerMillion: 3, OutputPerMillion: 9, CachedInputPerMillion: 1}
	query := CostQuery{Prices: map[string]ModelPrice{"model-0": price, "model-1": price}}
	wantCost := live.Costs(query)
	if wantCost.Total.AmountMicros != 36*(3*3+2*1+4*9) {
		t.Fatalf("unexpected cost: %+v", wantCost.Total)
	}
	wantAuth := live.AuthSummaries()
	for name, candidate := range map[string]*RequestStatistics{"snapshot": imported, "stream": persisted} {
		t.Run(name, func(t *testing.T) {
			for _, phase := range []string{"import", "rebuild"} {
				if phase == "rebuild" {
					candidate.mu.Lock()
					candidate.rebuildLocked()
					candidate.mu.Unlock()
				}
				checkWindow(t, candidate, len(rows))
				got := candidate.Snapshot()
				if got.TotalRequests != snapshot.TotalRequests || got.FailureCount != snapshot.FailureCount ||
					got.SuccessCount != snapshot.SuccessCount || got.TotalTokens != snapshot.TotalTokens ||
					!reflect.DeepEqual(got.RequestsByDay, snapshot.RequestsByDay) || !reflect.DeepEqual(got.RequestsByHour, snapshot.RequestsByHour) ||
					!reflect.DeepEqual(got.TokensByDay, snapshot.TokensByDay) || !reflect.DeepEqual(got.TokensByHour, snapshot.TokensByHour) {
					t.Errorf("%s: totals or time series differ", phase)
				}
				if !reflect.DeepEqual(candidate.AuthSummaries(), wantAuth) {
					t.Errorf("%s: credential totals differ", phase)
				}
				if gotCost := candidate.Costs(query); gotCost.Total != wantCost.Total || !reflect.DeepEqual(gotCost.Coverage, wantCost.Coverage) {
					t.Errorf("%s: cost or coverage differs", phase)
				}
				if !reflect.DeepEqual(candidate.window.index.strings, live.window.index.strings) {
					t.Errorf("%s: interned strings or reference counts differ", phase)
				}
			}
		})
	}
}
