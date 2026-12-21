package usage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageExecutionFilters(t *testing.T) {
	s := NewRequestStatistics()
	base := time.Now().UTC().Add(-time.Minute)
	s.Record(t.Context(), core.Record{RequestedAt: base, WorkMode: "persistent", RequestID: "legacy-mode"})
	s.Record(t.Context(), core.Record{RequestedAt: base, Failed: true, RequestID: "legacy-failed"})
	rows := []struct {
		id string
		e  core.ExecutionInfo
	}{
		{"full-ws", core.ExecutionInfo{ClientTransport: core.WSTransportWebSocket, WSConnection: core.WSConnectionNew}},
		{"ws-sent", core.ExecutionInfo{WSTransfer: core.WSTransferIncremental}},
		{"replay-ws", core.ExecutionInfo{WSTransfer: core.WSTransferReplay}},
		{"ws-fallback", core.ExecutionInfo{WSRecovery: core.WSRecoveryFallback}},
		{"receipt", core.ExecutionInfo{WSInterrupt: executor.WSInterruptAccepted}},
		{"refusal", core.ExecutionInfo{WSInterrupt: executor.WSInterruptRejected}},
		{"ws-legacy", core.ExecutionInfo{ClientTransport: core.WSTransportWebSocket, IncompleteReason: core.IncompleteInterrupted}},
		{"non-ws-interrupt", core.ExecutionInfo{ClientTransport: core.WSTransportHTTP, IncompleteReason: core.IncompleteInterrupted}},
		{"client-replay", core.ExecutionInfo{WSTransfer: core.WSTransferClientReplay}},
		{"ws-resumed", core.ExecutionInfo{WSRecovery: core.WSRecoveryResumed}},
		{"cause", core.ExecutionInfo{WSRecoveryReason: executor.WSRecoveryReasonUpstreamDisconnected}},
		{"confirmed", core.ExecutionInfo{ResponsePersistent: true}},
		{"persistent-response", core.ExecutionInfo{ResponseEffort: core.EffortPersistent}},
		{"mode-and-level", core.ExecutionInfo{OutboundEffort: core.EffortPersistent, ResponsePersistent: true, ResponseEffort: core.EffortHigh}},
		{"deadline", core.ExecutionInfo{DeadlineAt: base.Unix()}},
		{"inherited-deadline", core.ExecutionInfo{DeadlineReason: core.DeadlineInherited}},
		{"expired", core.ExecutionInfo{IncompleteReason: core.IncompleteDeadline, Status: core.StatusIncomplete}},
		{"renewal-only", core.ExecutionInfo{RenewalRequested: true}},
		{"update", core.ExecutionInfo{EffortSource: core.SourceUpdate}},
		{"inherited", core.ExecutionInfo{EffortSource: core.SourcePreviousResponse, OutboundEffort: core.EffortLow, ResponseEffort: core.EffortHigh}},
		{"client", core.ExecutionInfo{ClientUpdate: core.EffortUnknown}},
		{"outbound", core.ExecutionInfo{OutboundUpdate: core.EffortNone}},
		{"folded", core.ExecutionInfo{ClientUpdate: core.EffortHigh, OutboundEffort: core.EffortHigh, Transform: core.TransformCompatibility}},
		{"default", core.ExecutionInfo{OutboundEffort: core.EffortMedium, Transform: core.TransformCompatibility}},
		{"removed", core.ExecutionInfo{Transform: core.TransformRemoved}},
		{"baseline", core.ExecutionInfo{ClientEffort: core.EffortMedium, OutboundEffort: core.EffortHigh}},
		{"rewritten", core.ExecutionInfo{ClientUpdate: core.EffortHigh, OutboundUpdate: core.EffortLow}},
		{"response", core.ExecutionInfo{OutboundEffort: core.EffortMedium, ResponseEffort: core.EffortLow}},
		{"echo-top", core.ExecutionInfo{ClientEffort: core.EffortLow, OutboundEffort: core.EffortLow, ClientUpdate: core.EffortHigh, OutboundUpdate: core.EffortHigh, ResponseEffort: core.EffortLow, EffortSource: core.SourceUpdate}},
		{"echo-update", core.ExecutionInfo{OutboundEffort: core.EffortLow, OutboundUpdate: core.EffortHigh, ResponseEffort: core.EffortHigh}},
		{"auto", core.ExecutionInfo{OutboundEffort: core.EffortAuto, ResponseEffort: core.EffortHigh}},
		{"unknown", core.ExecutionInfo{ClientEffort: core.EffortUnknown, OutboundEffort: core.EffortMedium, ResponseEffort: core.EffortUnknown}},
		{"response-only", core.ExecutionInfo{ResponseEffort: core.EffortHigh}},
		{"ordinary", core.ExecutionInfo{Attempts: 1, EffortSource: core.SourceTopLevel, Status: core.StatusCompleted}},
		{"retry", core.ExecutionInfo{Attempts: 2}},
		{"switch", core.ExecutionInfo{CredentialSwitches: 1}},
		{"failed", core.ExecutionInfo{Status: core.StatusFailed}},
		{"disconnected", core.ExecutionInfo{Status: core.StatusDisconnected}},
		{"cancelled", core.ExecutionInfo{Status: core.StatusCancelled}},
	}
	for i, row := range rows {
		s.Record(t.Context(), core.Record{RequestedAt: base.Add(time.Duration(i+1) * time.Second), RequestID: row.id, Execution: row.e})
	}
	for filter, want := range map[string][]string{
		"persistent":  {"legacy-mode", "confirmed", "persistent-response", "mode-and-level", "deadline", "expired", "renewal-only"},
		"updates":     {"update", "inherited", "client", "outbound", "folded", "rewritten", "echo-top", "echo-update"},
		"changed":     {"folded", "default", "removed", "baseline", "rewritten", "response"},
		"websocket":   {"full-ws", "ws-sent", "replay-ws", "ws-fallback", "receipt", "refusal", "ws-legacy", "client-replay", "ws-resumed", "cause"},
		"ws_recovery": {"replay-ws", "ws-fallback", "receipt", "refusal", "ws-legacy", "client-replay", "ws-resumed", "cause"},
		"retried":     {"retry", "switch"},
		"issues":      {"legacy-failed", "expired", "failed", "disconnected", "cancelled"},
	} {
		page := s.Details(DetailQuery{ExecutionFilter: filter, SortOrder: SortOrderAsc})
		var got []string
		for _, item := range page.Items {
			got = append(got, item.RequestID)
		}
		if !ValidExecutionFilter(filter) || !slices.Equal(got, want) || page.Total != len(want) || page.TotalMatched != len(want) {
			t.Errorf("%s: got %v (total %d/%d), want %v", filter, got, page.Total, page.TotalMatched, want)
		}
	}
}

func TestUsageExecutionSnapshotAndAccounting(t *testing.T) {
	evidence := core.ExecutionInfo{
		ClientEffort: core.EffortHigh, ClientUpdate: core.EffortDisabled,
		OutboundEffort: core.EffortMedium, OutboundUpdate: core.EffortDisabled, ResponseEffort: core.EffortMedium,
		EffortSource: core.SourceUpdate, Transform: core.TransformPayload, ResponsePersistent: true,
		DeadlineAt: 1800000000, DeadlineReason: core.DeadlineUpdated, RenewalRequested: true,
		Status: core.StatusIncomplete, IncompleteReason: core.IncompleteDeadline,
		Attempts: 3, CredentialSwitches: 2,
		ClientTransport: core.WSTransportHTTP, UpstreamTransport: core.WSTransportWebSocket,
		WSTransfer: core.WSTransferReplay, WSConnection: core.WSConnectionNew, WSRecovery: core.WSRecoverySwitched,
	}
	s := NewRequestStatistics()
	s.Record(t.Context(), core.Record{
		APIKey: "fixture", Model: "model", AuthIndex: "slot", ReasoningEffort: "medium", WorkMode: "persistent",
		Persistent: core.PersistentInfo{Client: core.PersistentCodex, Outbound: core.PersistentResponses, Sent: true, OutboundRenewal: true, Clock: true},
		Execution:  evidence, UpstreamTransport: core.TransportWebSocket, Detail: core.Detail{TotalTokens: 9},
	})
	snapshot := s.Snapshot()
	details := snapshot.APIs["fixture"].Models["model"].Details
	if len(details) != 1 || details[0].Execution != evidence || details[0].UpstreamTransport != core.TransportWebSocket {
		t.Fatal("missing execution evidence in snapshot")
	}
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	if err := SaveSnapshotFile(path, snapshot); err != nil {
		t.Fatal(err)
	}
	loaded, restored, merge, err := PrepareRequestStatistics(t.Context(), path)
	if err != nil || !loaded || merge.Added != 1 {
		t.Fatalf("restore: loaded=%v merge=%+v err=%v", loaded, merge, err)
	}
	// An import from before the new field was added has the same identity.
	persistent := details[0].Persistent
	if persistent.Client != core.PersistentCodex || persistent.Outbound != core.PersistentResponses || !persistent.Sent || !persistent.Clock || !persistent.OutboundRenewal {
		t.Fatalf("missing protocol evidence in snapshot: %+v", persistent)
	}
	details[0].Persistent = core.PersistentInfo{}
	details[0].Execution = core.ExecutionInfo{}
	details[0].UpstreamTransport = core.TransportUnset
	if got := restored.MergeSnapshot(snapshot); got.Added != 0 || got.Skipped != 1 {
		t.Fatalf("execution evidence changed accounting identity: %+v", got)
	}
	page := restored.Details(DetailQuery{ExecutionFilter: "issues", Failed: new(false)})
	if len(page.Items) != 1 || page.Items[0].Execution != evidence || page.Items[0].ReasoningEffort != "medium" ||
		page.Items[0].WorkMode != "persistent" || page.Items[0].Persistent != persistent || page.Items[0].UpstreamTransport != core.TransportWebSocket || page.Items[0].Stream {
		t.Fatal("lost execution or legacy fields after restore and import")
	}
	summary := restored.Summary()
	if summary.TotalRequests != 1 || summary.SuccessCount != 1 || summary.FailureCount != 0 || summary.TotalTokens != 9 || restored.FailureSummary(FailureSummaryQuery{}).Total != 0 {
		t.Fatal("upstream status or attempts changed billing or failure aggregates")
	}
	raw, err := json.Marshal(summary)
	if err != nil || bytes.Contains(raw, []byte(`"execution"`)) || bytes.Contains(raw, []byte(`"upstream_transport"`)) {
		t.Fatal("execution leaked into aggregate JSON")
	}
}

func TestUsageExecutionQueryCancellationAndFastPath(t *testing.T) {
	s := queryPerformanceFixture(8 * usageQueryBatchSize)
	for _, q := range []DetailQuery{{}, {ExecutionFilter: "all"}, {ImageAggregationRole: "delivery"}, {ExecutionFilter: "retried"}, {SessionID: "absent"}} {
		q.Limit = 1
		ctx := &cancelQueryAfterChecks{Context: t.Context()}
		ctx.remaining.Store(9)
		page, err := s.DetailsContext(ctx, q)
		if q.ExecutionFilter == "retried" || q.SessionID != "" {
			if !errors.Is(err, context.Canceled) || len(page.Items) != 0 {
				t.Fatalf("filtered scan ignored cancellation: %v", err)
			}
		} else if err != nil || page.Total != len(s.window.index.byTime) || len(page.Items) != 1 {
			t.Fatalf("unfiltered first page scanned history: total=%d err=%v", page.Total, err)
		}
	}
}

func TestExecutionFilterBroadWindowsMatchTimeIndex(t *testing.T) {
	stats := queryPerformanceFixture(480)
	for _, api := range stats.window.apis {
		for _, series := range api.Models {
			for i := range series.Details {
				row := &series.Details[i]
				if row.internalID%3 != 0 {
					row.SessionID = "thread"
				}
				if row.internalID%7 != 0 {
					row.Execution.Attempts = 2
				}
			}
		}
	}
	// Removal swaps the last row into a hole, breaking insertion order.
	stats.RemoveAuthIndexes([]string{"auth-2"})
	q := DetailQuery{SessionID: "thread", ExecutionFilter: ExecutionFilterRetried, Snapshot: "new", Limit: 9, Offset: 17}
	type sample struct {
		q    DetailQuery
		want DetailPage
	}
	var samples []sample
	for _, sortBy := range []string{SortByCreatedAt, SortByTokens, SortByModel, SortByAPI, SortByAuthIndex} {
		for _, order := range []string{SortOrderAsc, SortOrderDesc} {
			q.SortBy, q.SortOrder = sortBy, order
			for _, window := range []TimeRange{{}, {From: stats.window.timeline.newestAt.Add(-370 * time.Millisecond)}, {From: stats.window.timeline.newestAt.Add(-100 * time.Millisecond)}} {
				q.TimeRange = window
				want := legacyQueryDetails(stats, q)
				token := stats.Details(q).Snapshot
				if token == "" || len(want.Items) == 0 {
					t.Fatal("empty test snapshot")
				}
				fixed := q
				fixed.Snapshot = token
				samples = append(samples, sample{fixed, want})
			}
		}
	}
	late := stats.window.timeline.newestAt.Add(-5 * time.Millisecond)
	stats.Record(t.Context(), core.Record{RequestedAt: late, RequestID: "late", CorrelationIDs: core.CorrelationIDs{SessionID: "thread"}, Execution: core.ExecutionInfo{Attempts: 2}})
	for _, tc := range samples {
		got := stats.Details(tc.q)
		if got.Total != tc.want.Total || !reflect.DeepEqual(got.Items, tc.want.Items) {
			t.Fatalf("window, ordering or snapshot mismatch for %+v, totals %d/%d", tc.q, got.Total, tc.want.Total)
		}
	}
}

func TestUsageExecutionIndexesAfterPrune(t *testing.T) {
	s := NewRequestStatistics()
	start := time.Now().UTC().Add(-time.Hour)
	for i := range 128 {
		r := core.Record{
			APIKey: "fixture", Model: "model", AuthIndex: "other", RequestedAt: start.Add(time.Duration(127-i) * time.Second),
			CorrelationIDs: core.CorrelationIDs{SessionID: "session"}, Execution: core.ExecutionInfo{Attempts: 2},
		}
		if i%4 == 0 {
			r.AuthIndex = "slot"
		}
		if i%3 == 0 {
			r.SessionID = "unrelated"
		}
		if i%5 == 0 {
			r.Execution.Attempts = 1
		}
		s.Record(t.Context(), r)
	}
	query := DetailQuery{SessionID: "session", AuthIndex: "slot", ExecutionFilter: "retried", Offset: 1, Limit: 2}
	check := func() {
		t.Helper()
		// The full history favors auth IDs. The narrow window favors time.
		for _, window := range []TimeRange{{}, {From: start, To: start.Add(28 * time.Second)}} {
			q := query
			q.TimeRange = window
			if got, want := s.Details(q), legacyQueryDetails(s, q); len(got.Items) != q.Limit || !reflect.DeepEqual(got, want) {
				t.Fatalf("indexed page differs after filtering: got %d/%d, want %d/%d", len(got.Items), got.Total, len(want.Items), want.Total)
			}
		}
	}
	check()
	paged := query
	paged.Snapshot = "new"
	paged.Snapshot = s.Details(paged).Snapshot
	if paged.Snapshot == "" || s.RemoveAuthIndexes([]string{"other"}) != 96 {
		t.Fatal("failed to establish and invalidate a filtered paging boundary")
	}
	if _, err := s.DetailsContext(t.Context(), paged); !errors.Is(err, ErrDetailSnapshotExpired) {
		t.Fatalf("pruned snapshot was accepted: %v", err)
	}
	check()
}

func BenchmarkUsageExecutionDetailPageJSON(b *testing.B) {
	page := queryPerformanceFixture(DefaultDetailsLimit).Details(DetailQuery{})
	for _, tc := range []struct {
		name      string
		execution core.ExecutionInfo
		transport core.Transport
	}{
		{"legacy", core.ExecutionInfo{}, core.TransportUnset},
		{"attempt", core.ExecutionInfo{Attempts: 1}, core.TransportHTTP},
		{"evidence", core.ExecutionInfo{
			Attempts: 2, CredentialSwitches: 1, ClientEffort: core.EffortMedium, ClientUpdate: core.EffortHigh,
			OutboundEffort: core.EffortMedium, OutboundUpdate: core.EffortHigh, ResponseEffort: core.EffortMedium,
			EffortSource: core.SourceUpdate, Status: core.StatusIncomplete, IncompleteReason: core.IncompleteTokens,
		}, core.TransportWebSocket},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for i := range page.Items {
				page.Items[i].Execution = tc.execution
				page.Items[i].UpstreamTransport = tc.transport
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := json.Marshal(page); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkUsageExecutionQuery(b *testing.B) {
	s := queryPerformanceFixture(100000)
	for _, api := range s.window.apis {
		for _, model := range api.Models {
			for i := range model.Details {
				row := &model.Details[i]
				if row.internalID%5 == 0 {
					row.Execution.Attempts = 2
					row.SessionID = "fixture"
				}
			}
		}
	}
	for name, q := range map[string]DetailQuery{
		"all":       {ExecutionFilter: "all"},
		"retried":   {ExecutionFilter: "retried"},
		"session":   {SessionID: "fixture"},
		"auth":      {SessionID: "fixture", ExecutionFilter: "retried", AuthIndex: "auth-3"},
		"auth-time": {SessionID: "fixture", ExecutionFilter: "retried", AuthIndex: "auth-3", TimeRange: TimeRange{From: s.window.timeline.newestAt.Add(-time.Second)}},
	} {
		b.Run(name, func(b *testing.B) {
			q.Limit = 50
			b.ReportAllocs()
			for b.Loop() {
				if page := s.Details(q); len(page.Items) == 0 {
					b.Fatal("empty page")
				}
			}
		})
	}
}

// Reproduce the management client's default query, including its image
// delivery filter, over ordinary traffic and occasional fan-out attempts.
func BenchmarkUsageDeliveredPage(b *testing.B) {
	for _, n := range []int{10000, 100000} {
		s := queryPerformanceFixture(n)
		query := DetailQuery{Limit: 200, ImageAggregationRole: "delivery", Snapshot: "new"}
		for _, mixed := range []bool{false, true} {
			if mixed {
				for _, api := range s.window.apis {
					for _, model := range api.Models {
						for i := range model.Details {
							d := &model.Details[i]
							if d.internalID%100 == 0 {
								d.ImageAggregation.Role = "attempt"
							}
						}
					}
				}
				s.window.rebuildDetailIndexLocked()
			}
			b.Run(fmt.Sprintf("n=%d/mixed=%t", n, mixed), func(b *testing.B) {
				want := n
				if mixed {
					want -= n / 100
				}
				b.ReportAllocs()
				for b.Loop() {
					result := s.Details(query)
					if result.Total != want || len(result.Items) != query.Limit {
						b.Fatalf("got %d/%d", len(result.Items), result.Total)
					}
				}
			})
		}
	}
}

func TestTierAdjustmentEvidence(t *testing.T) {
	for _, tc := range []struct {
		in, out, source, response string
		changed                   bool
	}{
		{"fast", "priority", "global", "priority", false},
		{"Standard", "default", "credential", "default", false},
		{"auto", "auto", "", "priority", false},
		{"auto", "flex", "global", "", true},
		{"priority", "", "global", "", true},
		{"priority", "", "", "", false},
		{"", "", "", "priority", false},
		{"", "priority", "priority", "priority", true},
		{"default", "priority", "", "", true},
		{"priority", "priority", "", "default", true},
		{"ultrafast", "ultrafast", "", "auto", false},
		{"future", "future", "", "", false},
	} {
		row := RequestDetail{RequestServiceTier: tc.in, EffectiveServiceTier: tc.out, ServiceTierSource: tc.source, ResponseServiceTier: tc.response}
		if row.matchesExecutionFilter(ExecutionFilterChanged) != tc.changed {
			t.Errorf("unexpected tier comparison: %+v", tc)
		}
	}
}

func TestImportedDeadlineRange(t *testing.T) {
	for _, v := range []int64{-1, 253402300799, 253402300800} {
		stats := NewRequestStatistics()
		stats.Record(t.Context(), core.Record{Execution: core.ExecutionInfo{DeadlineAt: v, DeadlineReason: core.DeadlineActivated}})
		copy := NewRequestStatistics()
		if copy.MergeSnapshot(stats.Snapshot()).Added != 1 {
			t.Fatal("lost imported record")
		}
		page := copy.Details(DetailQuery{ExecutionFilter: ExecutionFilterPersistent})
		if (page.Total == 1) != (v == 253402300799) {
			t.Errorf("deadline_at=%d: %d persistent rows", v, page.Total)
		}
	}
}

// The full ordered page is the oracle for cut points that bisect timestamp
// ties. Insertions after the snapshot include old timestamps and attempts.
func TestDeliveredTimePagesAcrossLateCompletions(t *testing.T) {
	stats := NewRequestStatistics()
	base := time.Now().UTC().Add(-time.Hour)
	seed := func(i int) {
		record := core.Record{RequestedAt: base.Add(time.Duration((i*19)%41) * time.Millisecond), APIKey: fmt.Sprintf("api-%d", i%4), Model: fmt.Sprintf("model-%d", i%7), RequestID: fmt.Sprint(i), AuthIndex: fmt.Sprintf("auth-%d", i%3)}
		if i%4 == 0 || i%9 == 0 {
			record.ImageAggregation.Role = "attempt"
		}
		stats.Record(t.Context(), record)
	}
	for i := 0; i < 179; i++ {
		seed(i)
	}
	type expected struct {
		q    DetailQuery
		rows []DetailEntry
	}
	var tests []expected
	for _, order := range []string{SortOrderAsc, SortOrderDesc} {
		for _, r := range []TimeRange{{}, {From: base.Add(3 * time.Millisecond), To: base.Add(21 * time.Millisecond)}, {From: base.Add(40 * time.Millisecond)}, {To: base.Add(6 * time.Millisecond)}} {
			for _, role := range []string{"all", "delivery"} {
				q := DetailQuery{TimeRange: r, SortOrder: order, ImageAggregationRole: role, Limit: 200}
				want := stats.Details(q)
				q.Snapshot = "new"
				q.Limit = 1
				q.Snapshot = stats.Details(q).Snapshot
				if q.Snapshot == "" {
					t.Fatal("snapshot token missing")
				}
				tests = append(tests, expected{q, want.Items})
			}
		}
	}
	check := func() {
		t.Helper()
		for _, tc := range tests {
			q := tc.q
			q.Limit = 7
			for i := 0; i <= len(tc.rows)+2; i++ {
				q.Offset = i
				got := stats.Details(q)
				want := tc.rows[min(i, len(tc.rows)):min(i+q.Limit, len(tc.rows))]
				if got.Total != len(tc.rows) || !reflect.DeepEqual(got.Items, want) || got.HasMore != (i+q.Limit < len(tc.rows)) {
					t.Fatalf("wrong page at %+v: got %d/%d, want %d/%d", q, len(got.Items), got.Total, len(want), len(tc.rows))
				}
			}
		}
	}
	check()
	for i := 179; i < 216; i++ {
		seed(i)
	}
	check()
}

func TestDeliveredIndexLifecycle(t *testing.T) {
	stats := NewRequestStatistics()
	for i := 0; i < 100; i++ {
		r := core.Record{RequestID: fmt.Sprint(i), AuthIndex: []string{"gone", "keep"}[i%2]}
		if i%3 == 0 {
			r.ImageAggregation.Role = "attempt"
		}
		stats.Record(t.Context(), r)
	}
	copy := NewRequestStatistics()
	copy.MergeSnapshot(stats.Snapshot())
	check := func(s *RequestStatistics, want int) {
		t.Helper()
		q := DetailQuery{ImageAggregationRole: "delivery"}
		if got := s.Details(q); got.Total != want || len(got.Items) != want {
			t.Fatalf("visible %d/%d, want %d", len(got.Items), got.Total, want)
		}
	}
	check(copy, 66)
	if copy.RemoveAuthIndexes([]string{"gone"}) != 50 {
		t.Fatal("remove failed")
	}
	check(copy, 33)
	copy.mu.Lock()
	copy.window.rebuildDetailIndexLocked()
	copy.mu.Unlock()
	check(copy, 33)
	copy.Clear()
	check(copy, 0)
}

func TestUsageResponseComparisons(t *testing.T) {
	base := core.ExecutionInfo{Attempts: 1, OutboundEffort: core.EffortLow, OutboundUpdate: core.EffortHigh, EffortSource: core.SourceUpdate, ResponseEffort: core.EffortLow}
	for _, tc := range []struct {
		id      string
		parent  core.Effort
		edit    func(*core.ExecutionInfo)
		filters []string
	}{
		{"switch", core.EffortLow, nil, []string{"switched", "echoed"}},
		{"replay", core.EffortHigh, nil, []string{"echoed"}},
		{"unlinked", 0, nil, []string{"echoed"}},
		{"no-echo", 0, func(e *core.ExecutionInfo) { e.ResponseEffort = 0 }, []string{"unreported"}},
		{"deadline", 0, func(e *core.ExecutionInfo) { e.ResponseEffort = 0; e.ResponsePersistent = true }, nil},
		{"local", 0, func(e *core.ExecutionInfo) { e.ResponseEffort = 0; e.Attempts = 0 }, nil},
		{"unresolved", core.EffortAuto, func(e *core.ExecutionInfo) { e.ResponseEffort = core.EffortHigh }, nil},
		{"legacy", 0, func(e *core.ExecutionInfo) { *e = core.ExecutionInfo{} }, nil},
		{"fallback", core.EffortLow, func(e *core.ExecutionInfo) {
			e.OutboundUpdate = 0
			e.OutboundEffort = core.EffortHigh
			e.EffortSource = core.SourceTopLevel
			e.Transform = core.TransformCompatibility
		}, []string{"switched", "compatibility"}},
		{"continuation", core.EffortHigh, func(e *core.ExecutionInfo) { e.OutboundUpdate = 0; e.EffortSource = core.SourcePreviousResponse }, nil},
	} {
		record := core.Record{RequestID: tc.id, PreviousEffort: tc.parent, Execution: base}
		if tc.edit != nil {
			tc.edit(&record.Execution)
		}
		stats := NewRequestStatistics()
		stats.Record(t.Context(), record)
		for _, filter := range []string{"switched", "echoed", "unreported", "compatibility"} {
			page := stats.Details(DetailQuery{ExecutionFilter: filter})
			if !ValidExecutionFilter(filter) || (page.Total != 0) != slices.Contains(tc.filters, filter) {
				t.Errorf("%s/%s: total %d", tc.id, filter, page.Total)
			}
		}
	}
}

func TestDeliveryBoundaryBeforeZeroTime(t *testing.T) {
	s := NewRequestStatistics()
	stamp := time.Time{}.Add(-time.Nanosecond)
	for i, ts := range []time.Time{stamp.Add(-time.Nanosecond), stamp, stamp.Add(time.Second)} {
		s.Record(t.Context(), core.Record{APIKey: "fixture", Model: "model", RequestedAt: ts, RequestID: fmt.Sprint(i)})
	}
	restored := NewRequestStatistics()
	if m := restored.MergeSnapshot(s.Snapshot()); m.Added != 3 {
		t.Fatal(m)
	}
	for _, limit := range []int{1, 3, 200} {
		page, err := restored.DetailsContext(t.Context(), DetailQuery{ImageAggregationRole: "delivery", Snapshot: "new", Offset: 1, Limit: limit})
		if err != nil || page.Total != 3 || len(page.Items) != min(limit, 2) || page.Items[0].RequestID != "1" {
			t.Errorf("unexpected zero-time boundary: %v, total %d, got %d", err, page.Total, len(page.Items))
		}
	}
}
func TestDeliveryWindowWithHoles(t *testing.T) {
	n := 1001
	s := NewRequestStatistics()
	base := time.Now().UTC().Add(-time.Hour)
	for i := range n {
		id := "keep"
		if i%33 == 1 || i%50 == 0 {
			id = "remove"
		}
		r := core.Record{RequestID: fmt.Sprint(i), AuthIndex: id, RequestedAt: base.Add(time.Duration((i*23)%n) * time.Millisecond)}
		if i%2 == 0 {
			r.ImageAggregation.Role = "attempt"
		}
		s.Record(t.Context(), r)
	}
	if s.RemoveAuthIndexes([]string{"remove"}) == 0 || s.window.index.tombstones == 0 {
		t.Fatal("expected holes")
	}
	check := func() {
		for _, order := range []string{SortOrderAsc, SortOrderDesc} {
			for _, offset := range []int{0, 1, 7, 200, 343, 510, 1500} {
				for _, tr := range []TimeRange{{}, {From: base.Add(50 * time.Millisecond), To: base.Add(510 * time.Millisecond)}} {
					q := DetailQuery{ImageAggregationRole: "delivery", Offset: offset, Limit: 17, SortOrder: order, TimeRange: tr}
					if got, want := s.Details(q), legacyQueryDetails(s, q); !reflect.DeepEqual(got, want) {
						t.Fatalf("different window %+v: %d vs %d", q, got.Total, want.Total)
					}
				}
			}
		}
	}
	check()
	restored := NewRequestStatistics()
	if _, ok := restored.ApplyPreparedRestore(s, restored.HistoryGeneration()); !ok {
		t.Fatal("restore failed")
	}
	s = restored
	check()
}

func TestPersistentFilterUsesModeEvidence(t *testing.T) {
	for i, d := range []RequestDetail{
		{ReasoningEffort: "persistent"},
		{Execution: core.ExecutionInfo{ClientEffort: core.EffortPersistent}},
		{Execution: core.ExecutionInfo{OutboundUpdate: core.EffortPersistent}},
		{Persistent: core.PersistentInfo{Client: core.PersistentCodex}},
		{Persistent: core.PersistentInfo{OutboundRenewal: true}},
	} {
		if !d.matchesExecutionFilter(ExecutionFilterPersistent) {
			t.Errorf("mode %d missing", i)
		}
	}
	for i, d := range []RequestDetail{
		{Execution: core.ExecutionInfo{DeadlineReason: core.DeadlineUpdated}},
		{Execution: core.ExecutionInfo{ResponseEffort: core.EffortDisabled}},
		{Persistent: core.PersistentInfo{Clock: true, Sent: true}},
	} {
		if d.matchesExecutionFilter(ExecutionFilterPersistent) {
			t.Errorf("marker %d treated as proof", i)
		}
	}
}
