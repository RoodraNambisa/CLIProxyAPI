package usage

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestDetailSearchUnicodeSubstrings(t *testing.T) {
	// Match the lowercasing semantics of the credential picker, including
	// mappings where the UTF-8 width changes in either direction.
	for _, value := range []string{
		"İSTANBUL", "Kelvin", "x-İSTANBUL", "abcK", "ŁÓDŹ", "中文/ÉCOLE",
		"İzmir@fixture.invalid", "aȺb", "αΒΓδ", "filename.json", "ASCII",
	} {
		for _, term := range []string{value, strings.ToLower(value), "istan", "x-i", "KEL", "bcK", "éco", "aⱥ", "βγ", "absent"} {
			search := NewDetailSearch(term)
			want := strings.Contains(strings.ToLower(value), strings.ToLower(term))
			if got := search.Match(value); got != want {
				t.Errorf("Match(%q, %q) = %t, want %t", value, term, got, want)
			}
		}
	}
	detail := RequestDetail{RequestID: "İSTANBUL", ResponseModel: "ŁÓDŹ/中文"}
	detail.ClientRequestID = "Kelvin"
	for _, term := range []string{"stan", "x-istanbul", "某渠道", "łódź"} {
		search := NewDetailSearch(term)
		if n := testing.AllocsPerRun(100, func() { _ = search.match(&detail, "fixture", "x-İSTANBUL", nil) }); n != 0 {
			t.Errorf("search %q allocated %.1f times per row", term, n)
		}
	}
}

func TestDetailSearchFieldsAndRetryIndexes(t *testing.T) {
	var attempts coreusage.AttemptHistory
	if err := json.Unmarshal([]byte(`[{"number":1,"auth_index":"fedcba9876543210","outcome":"failed","upstream_target":"https://origin.example.invalid/tenant/v1/responses?api_key=untrusted"},{"number":2,"auth_index":"0123456789abcdef","outcome":"success"}]`), &attempts); err != nil {
		t.Fatal(err)
	}
	d := RequestDetail{
		CorrelationIDs: coreusage.CorrelationIDs{SessionID: "thread-56", ParentSessionID: "parent-17", ClientRequestID: "Client-81"},
		RequestID:      "CPA-97", UpstreamRequestID: "REMOTE-33", AttemptDetails: &attempts, UpstreamTarget: "wss://final.example.invalid/v1/responses",
		ImageAggregation: coreusage.ImageAggregation{BatchID: "batch-48"},
		AuthIndex:        "0123456789abcdef", Source: "Archive+5@example.invalid", SourceIsAccount: true,
		ClientIP: "192.0.2.91", RequestMethod: "POST", RequestPath: "/v1/responses",
		ResponseModel: "resolved-77", ErrorCode: "http_429", ErrorType: "too_many",
		ErrorMessage: "untrusted-message", ErrorResponse: "untrusted-payload",
	}
	for _, term := range []string{" thread-5 ", "origin.example", "FINAL.EXAMPLE", "PARENT-17", "client-81", "cpa-9", "remote-3", "BATCH-4",
		"89ABCDEF", "FEDCBA98", "ARCHIVE+5@", "192.0.2.9", "post", "/V1/RESP", "resolved-7", "HTTP_429", "TOO_MANY",
		"request-08", "南京", "大阪", "cluster-z", "••••ABC2", "caller-id"} {
		s := NewDetailSearch(term)
		s.MatchCredential("fedcba9876543210", "南京 / 1")
		s.MatchCredential(d.AuthIndex, "大阪")
		s.MatchCaller("fixture-key", "caller-id", "Cluster-Z · ••••abc2")
		if s.match(&d, "fixture-key", "request-08", nil) == noDetailMatch {
			t.Errorf("missing match %q", term)
		}
	}
	for _, term := range []string{"untrusted", "fixture-key", "other-55", "*", "[a-z]"} {
		s := NewDetailSearch(term)
		if s.match(&d, "fixture-key", "request-08", nil) != noDetailMatch {
			t.Errorf("matched excluded field or expression %q", term)
		}
	}
	// The retry index is immutable even if its current label also matches.
	for _, tc := range []struct {
		term string
		want detailMatch
	}{{"南京", catalogDetailMatch}, {"fedcba98", recordedDetailMatch}} {
		s := NewDetailSearch(tc.term)
		s.MatchCredential("fedcba9876543210", "南京 fedcba98")
		if got := s.match(&d, "fixture-key", "request-08", nil); got != tc.want {
			t.Errorf("retry %q: match type %d, want %d", tc.term, got, tc.want)
		}
	}
	for _, term := range []string{"absent", "某渠道"} {
		s := NewDetailSearch(term)
		if n := testing.AllocsPerRun(100, func() { _ = s.match(&d, "fixture-key", "request-08", nil) }); n != 0 {
			t.Errorf("field comparisons allocated %.1f times per request", n)
		}
	}
}

func TestDetailSearchExcludesCredentialSources(t *testing.T) {
	for _, source := range []string{"key-shaped@example.invalid", "key-shaped.json"} {
		s := NewDetailSearch("key-shaped")
		s.ExcludeKeySource("one")
		d := RequestDetail{AuthIndex: "one", Source: source}
		if s.match(&d, "fixture", "model", nil) != noDetailMatch {
			t.Fatal("matched key-shaped source")
		}
		d.AuthIndex = "two"
		if s.match(&d, "fixture", "model", nil) != noDetailMatch {
			t.Fatal("legacy source had no provenance")
		}
		d.SourceIsAccount = true
		if s.match(&d, "fixture", "model", nil) != catalogDetailMatch {
			t.Fatal("excluded a different historical credential")
		}
	}
	if NewDetailSearch(" \n") != nil || (*DetailSearch)(nil).Match("anything") {
		t.Fatal("blank search must preserve the unfiltered path")
	}
}

func TestDetailSearchOrderAndDeepPagination(t *testing.T) {
	s := NewRequestStatistics()
	start := time.Now().UTC().Add(-time.Hour)
	records := make([]preparedUsageRecord, 2401)
	for i := range records {
		// Repeated, out-of-order timestamps cross both page and batch boundaries.
		records[i] = preparedUsageRecord{
			apiName: fmt.Sprint("team-", i%3), modelName: fmt.Sprint("model-", i%5),
			detail: RequestDetail{
				Timestamp: start.Add(time.Duration(i%19) * time.Second),
				AuthIndex: fmt.Sprint("auth-", i%7), RequestID: fmt.Sprint("row-", i),
				Tokens: TokenStats{TotalTokens: int64(i % 13)}, Failed: i%2 == 0,
			},
		}
	}
	s.recordPreparedBatch(records)
	for _, order := range []string{SortOrderDesc, SortOrderAsc} {
		for _, sortBy := range []string{SortByCreatedAt, SortByTokens, SortByAPI} {
			for _, offset := range []int{0, 27, 1023, 2250, 2401} {
				query := DetailQuery{Limit: 53, Offset: offset, SortBy: sortBy, SortOrder: order}
				want := s.Details(query)
				query.Search = NewDetailSearch("ROW-")
				got, err := s.DetailsContext(t.Context(), query)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("order %s/%s offset %d returned %d/%d rows, expected %d/%d: %v",
						sortBy, order, offset, len(got.Items), got.Total, len(want.Items), want.Total, err)
				}
			}
		}
	}
}

func TestDetailSearchSnapshotAndIntersection(t *testing.T) {
	s := queryPerformanceFixture(3074)
	q := DetailQuery{Limit: 13, Model: "model-1", API: "api-1", RequestPath: "/images/", Failed: new(true), Search: NewDetailSearch("http_4"), Snapshot: "new"}
	first, err := s.DetailsContext(t.Context(), q)
	if err != nil || first.Snapshot == "" || !first.HasMore || first.Total != 513 {
		t.Fatalf("first page total=%d more=%t err=%v", first.Total, first.HasMore, err)
	}
	tail := s.window.timeline.newestAt
	s.recordPreparedBatch([]preparedUsageRecord{{apiName: "api-1", modelName: "model-1", detail: RequestDetail{
		Timestamp: tail.Add(-time.Millisecond), Failed: true, ErrorCode: "http_429", RequestPath: "/images/edits",
	}}})
	q.Snapshot, q.Offset = first.Snapshot, first.NextOffset
	next, err := s.DetailsContext(t.Context(), q)
	if err != nil || next.Total != first.Total || len(next.Items) != q.Limit ||
		!first.Items[len(first.Items)-1].Timestamp.After(next.Items[0].Timestamp) {
		t.Fatalf("snapshot shifted after a late insertion: total=%d err=%v", next.Total, err)
	}
	q.Snapshot = "new"
	if count := s.Details(q).Total; count != first.Total+1 {
		t.Fatalf("refresh missed late arrival, count %d", count)
	}
}

func TestDetailSearchSnapshotDetectsReplacedMatch(t *testing.T) {
	s := NewRequestStatistics()
	base := time.Now().UTC().Add(-time.Hour)
	for i, source := range []string{"older@fixture.invalid", "middle@fixture.invalid", "newer@fixture.invalid"} {
		s.Record(t.Context(), coreusage.Record{
			APIKey: "client", Model: "plain", Source: source, SourceIsAccount: true,
			RequestID: fmt.Sprint(i), RequestedAt: base.Add(time.Duration(i) * time.Minute),
		})
	}
	q := DetailQuery{
		Limit: 1, Snapshot: "new", Search: NewDetailSearch("@fixture"),
		CallerLabels: map[string]string{"older@fixture.invalid": "masked"},
	}
	first, err := s.DetailsContext(t.Context(), q)
	if err != nil || first.Total != 2 || first.Snapshot == "" || len(first.Items) != 1 || first.Items[0].RequestID != "2" {
		t.Fatalf("initial search: total=%d err=%v", first.Total, err)
	}
	q.CallerLabels = map[string]string{"newer@fixture.invalid": "masked"}
	q.Offset, q.Snapshot = first.NextOffset, first.Snapshot
	if stale, err := s.DetailsContext(t.Context(), q); !errors.Is(err, ErrDetailSnapshotExpired) || len(stale.Items) != 0 {
		t.Fatalf("same count with different rows: got %d rows, err=%v", len(stale.Items), err)
	}
	q.Offset, q.Snapshot = 0, "new"
	if fresh, err := s.DetailsContext(t.Context(), q); err != nil || fresh.Total != 2 || len(fresh.Items) != 1 || fresh.Items[0].RequestID != "1" {
		t.Fatalf("fresh search: total=%d err=%v", fresh.Total, err)
	}
}

func TestDetailSearchNewestPageSurvivesOlderEviction(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(4, 0)
	base := time.Now().UTC().Add(-time.Hour)
	add := func(i int) {
		s.Record(t.Context(), coreusage.Record{
			APIKey: "client", Model: "stable", RequestID: fmt.Sprint(i),
			RequestedAt: base.Add(time.Duration(i) * time.Minute),
		})
	}
	for i := range 4 {
		add(i)
	}
	q := DetailQuery{Limit: 1, Snapshot: "new", Search: NewDetailSearch("stable")}
	first, err := s.DetailsContext(t.Context(), q)
	if err != nil || first.Total != 4 || first.Snapshot == "" || len(first.Items) != 1 || first.Items[0].RequestID != "3" {
		t.Fatalf("first page: total=%d err=%v", first.Total, err)
	}
	add(4)
	q.Offset, q.Snapshot = first.NextOffset, first.Snapshot
	next, err := s.DetailsContext(t.Context(), q)
	if err != nil || next.Total != 3 || len(next.Items) != 1 || next.Items[0].RequestID != "2" {
		t.Fatalf("retiring only the oldest row shifted the next page: total=%d err=%v", next.Total, err)
	}
}

func BenchmarkUsageDetailSearch(b *testing.B) {
	for _, size := range []int{10_000, 100_000, 1_000_000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			s := queryPerformanceFixture(size)
			for _, tc := range []struct {
				name, term string
				offset     int
			}{{"default", "", 0}, {"miss", "client-unmatched", 0}, {"wide", "images", 0}, {"last", "images", size - 200}, {"caller", "", size/3 - 200}} {
				b.Run(tc.name, func(b *testing.B) {
					q := DetailQuery{Limit: 200, Offset: tc.offset, Search: NewDetailSearch(tc.term)}
					if tc.name == "caller" {
						q.API = "api-1"
					}
					b.ReportAllocs()
					for b.Loop() {
						p, err := s.DetailsContext(b.Context(), q)
						if err != nil || tc.name == "miss" && p.Total != 0 || tc.name != "miss" && len(p.Items) != 200 {
							b.Fatalf("unexpected page total=%d size=%d err=%v", p.Total, len(p.Items), err)
						}
					}
				})
			}
		})
	}
}

func TestDetailFilterAttemptTransport(t *testing.T) {
	var trace coreusage.AttemptHistory
	raw := `[{"number":1,"upstream_transport":"websocket","ws_recovery":"reconnected","ws_connection":"new","upstream_target":"wss://one.invalid/v1/responses"},{"number":2,"upstream_transport":"sse","ws_recovery":"fallback","upstream_target":"https://two.invalid/v1/responses"}]`
	if err := json.Unmarshal([]byte(raw), &trace); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(trace)
	if err != nil {
		t.Fatal(err)
	}
	var restored coreusage.AttemptHistory
	if err = json.Unmarshal(encoded, &restored); err != nil {
		t.Fatal(err)
	}
	d := RequestDetail{AttemptDetails: &restored}
	for _, filter := range []string{"websocket", "ws_recovery", "ws_fallback", "ws_reconnect", "target_switch", "upstream_ws", "upstream_sse"} {
		if !ValidExecutionFilter(filter) || !d.matchesExecutionFilter(filter) {
			t.Error("missing filter", filter)
		}
	}
	if d.matchesExecutionFilter("upstream_http") {
		t.Fatal("counted SSE as plain HTTP")
	}
	d = RequestDetail{UpstreamTransport: coreusage.TransportHTTP}
	if !d.matchesExecutionFilter("upstream_http") || d.matchesExecutionFilter("upstream_sse") || d.matchesExecutionFilter("target_switch") {
		t.Fatal("incorrect single transport")
	}
}
