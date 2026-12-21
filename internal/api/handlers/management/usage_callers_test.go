package management

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageCallerLabelMasking(t *testing.T) {
	for _, tc := range []struct{ api, want string }{
		{"x", "••••"},
		{"tiny", "••••"},
		{"甲乙丙丁", "••••"},
		{"abcde", "••••de"},
		{"合成样例尾号码", "••••号码"},
		{"fixture-12345", "••••2345"},
		{"fixture-甲乙丙丁", "••••甲乙丙丁"},
	} {
		label := usageCallerLabel(tc.api, "  Team  ")
		if !utf8.ValidString(label) || label != "Team · "+tc.want {
			t.Errorf("unexpected mask for a %d-character key", utf8.RuneCountInString(tc.api))
		}
		unnamed := usageCallerLabel(tc.api, "")
		if unnamed != tc.want {
			t.Error("a unique unnamed caller should only show its mask")
		}
	}
	const api = "synthetic-private-1234"
	if strings.Contains(usageCallerLabel(api, "Team "+api+" "+api), api) {
		t.Fatal("key in display name was not protected")
	}
}

type callerFacetsForTest struct {
	SearchApplied bool   `json:"search_applied"`
	Kind          string `json:"kind"`
	Items         []struct {
		Value         string `json:"value"`
		Label         string `json:"label"`
		TotalRequests int64  `json:"total_requests"`
	} `json:"items"`
	Total int `json:"total"`
}

func requestCallerFacets(t *testing.T, h *Handler, r usage.TimeRange, query string, limit int) callerFacetsForTest {
	t.Helper()
	params := url.Values{"kind": {"caller"}, "limit": {strconv.Itoa(limit)}}
	if !r.From.IsZero() {
		params.Set("from", r.From.Format(time.RFC3339))
	}
	if !r.To.IsZero() {
		params.Set("to", r.To.Format(time.RFC3339))
	}
	c, recorder := newUsageRequestContext("/v0/management/usage/facets?" + params.Encode())
	if query != "" {
		c.Request.Header.Set("X-CPA-Usage-Search", base64.RawURLEncoding.EncodeToString([]byte(query)))
	}
	h.UsageReports().GetUsageFacets(c)
	if recorder.Code != http.StatusOK || recorder.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("expected an uncached success response")
	}
	var response callerFacetsForTest
	decoder := json.NewDecoder(recorder.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&response); err != nil {
		t.Fatal("invalid caller facet response")
	}
	if response.SearchApplied != (query != "") {
		t.Fatal("caller facet search acknowledgement did not match the supplied search header")
	}
	if response.Kind != "caller" || response.Items == nil {
		t.Fatal("expected caller kind and an items array")
	}
	return response
}

func TestUsageCallerFacetsRetainedRangeAndSearch(t *testing.T) {
	const (
		first   = "fixture-hidden-first-Z9Y8"
		second  = "fixture-hidden-second-Z9Y8"
		unnamed = "fixture-ungrouped-X5W4"
		removed = "fixture-retired-X5W4"
		idle    = "fixture-no-requests-0000"
	)
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{
		APIKeys: []string{first, second, unnamed, idle},
		APIKeyGroups: []config.APIKeyGroup{
			{APIKey: first, Name: "研发 Team"},
			{APIKey: second, Name: "研发 Team"},
			{APIKey: idle, Name: "Idle"},
		},
	}})
	start := time.Now().UTC().Truncate(time.Minute).Add(-time.Hour)
	r := usage.TimeRange{From: start, To: start.Add(20 * time.Minute)}
	for api, count := range map[string]int{first: 3, second: 4, unnamed: 1, removed: 2} {
		for i := range count {
			h.usage.stats.Record(t.Context(), coreusage.Record{
				APIKey: api, Model: "fixture", RequestedAt: start.Add(time.Duration(i) * time.Minute), Failed: i == 1,
			})
		}
	}
	for _, at := range []time.Time{start.Add(-time.Second), r.To} {
		h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: idle, Model: "fixture", RequestedAt: at})
	}
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: idle, Model: "fixture", RequestedAt: start, Auxiliary: true})

	all := requestCallerFacets(t, h, r, "", 100)
	if all.Total != 4 || len(all.Items) != 4 {
		t.Fatal("range boundaries or auxiliary requests affected the caller list")
	}
	labels, err := h.usageReport().usageCallerLabelsContext(t.Context(), h.usage.stats)
	if err != nil {
		t.Fatal(err)
	}
	if labels[first] == labels[second] || labels[unnamed] == labels[removed] {
		t.Fatal("same-suffix callers must have distinguishable labels")
	}
	for i, api := range []string{second, first, removed, unnamed} {
		got := all.Items[i]
		if got.Value != admission.KeyID(api) || got.Label != labels[api] || got.TotalRequests != int64(4-i) {
			t.Errorf("unexpected ID, label or request count at position %d", i)
		}
		if strings.Contains(got.Label, api) {
			t.Fatal("caller key exposed in response")
		}
	}
	for _, tc := range []struct {
		query string
		total int
		top   string
	}{
		{"研发 tEAm", 2, second},
		{"z9Y8", 2, second},
		{"x5w4", 2, removed},
		{strings.ToUpper(admission.KeyID(first)), 1, first},
		{labels[first], 1, first},
		{labels[removed], 1, removed},
		{"hidden-first", 0, ""},
		{first, 0, ""},
		{removed, 0, ""},
		{"Idle", 0, ""},
	} {
		got := requestCallerFacets(t, h, r, tc.query, 1)
		if got.Total != tc.total || len(got.Items) != min(1, tc.total) || tc.total > 0 && got.Items[0].Value != admission.KeyID(tc.top) {
			t.Errorf("unexpected filtered result, want %d matches before limiting", tc.total)
		}
	}
}

func TestUsageCallerFacetsNumberOnlyCollisions(t *testing.T) {
	const (
		current = "fixture-current-9012"
		removed = "fixture-retired-9012"
		named   = "fixture-named-9012"
		idle    = "fixture-idle-9012"
	)
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{
		APIKeys:      []string{current, named, idle},
		APIKeyGroups: []config.APIKeyGroup{{APIKey: named, Name: "Named"}},
	}})
	start := time.Now().UTC().Truncate(time.Minute).Add(-time.Hour)
	for api, at := range map[string]time.Time{current: start, named: start.Add(5 * time.Minute), removed: start.Add(30 * time.Minute)} {
		h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: api, Model: "fixture", RequestedAt: at})
	}
	// A sparse window excludes the retired caller. An idle key or a named
	// caller with the same suffix must not force an ID into the visible label.
	r := usage.TimeRange{From: start, To: start.Add(12 * time.Minute)}
	unique := requestCallerFacets(t, h, r, "9012", 100)
	if unique.Total != 2 || len(unique.Items) != 2 || unique.Items[0].Label != "Named · ••••9012" || unique.Items[1].Label != "••••9012" {
		t.Fatal("unique visible labels should have no ID suffix")
	}
	labels, err := h.usageReport().usageCallerLabelsContext(t.Context(), h.usage.stats)
	if err != nil {
		t.Fatal(err)
	}
	for _, api := range []string{current, removed} {
		want := "••••9012 · #" + admission.KeyID(api)[:8]
		if labels[api] != want {
			t.Fatal("expected only the two colliding callers to be numbered")
		}
		got := requestCallerFacets(t, h, usage.TimeRange{}, want, 1)
		if got.Total != 1 || len(got.Items) != 1 || got.Items[0].Value != admission.KeyID(api) || got.Items[0].Label != want {
			t.Fatal("searching a numbered label should retain that label")
		}
	}
}

func TestUsageCallerFacetsRedactNotesAndRefreshSnapshot(t *testing.T) {
	const first, other = "fixture-private-first-4321", "fixture-private-other-8765"
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	for _, api := range []string{first, other} {
		h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: api, Model: "fixture"})
	}
	store := func(name string) {
		h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{
			APIKeys:      []string{first, other},
			APIKeyGroups: []config.APIKeyGroup{{APIKey: first, Name: name}, {APIKey: other, Name: "Zulu"}},
		}})
	}
	store("Alpha " + first + " " + other)
	items := requestCallerFacets(t, h, usage.TimeRange{}, "", 100).Items
	if len(items) != 2 || items[0].Value != admission.KeyID(first) || !strings.Contains(items[0].Label, "Alpha") {
		t.Fatal("equal counts should retain the safe note and sort by label")
	}
	if strings.Contains(items[0].Label, first) || strings.Contains(items[0].Label, other) {
		t.Fatal("a configured key was returned through a note")
	}
	if got := requestCallerFacets(t, h, usage.TimeRange{}, "fixture-private", 100); got.Total != 0 {
		t.Fatal("search matched a protected part of a note")
	}
	store("Beta")
	if got := requestCallerFacets(t, h, usage.TimeRange{}, "beta", 100); got.Total != 1 {
		t.Fatal("updated configuration snapshot ignored")
	}
}

func TestUsageCallerNoteWithUpstreamKey(t *testing.T) {
	const caller, key = "fixture-ci-client-Q234", "fixture-紫-cedar-9821"
	h := newUsageIdentityHandler(t, &config.Config{})
	registerUsageIdentity(t, h, &coreauth.Auth{
		ID: "unrelated-channel", Provider: "fixture", Attributes: map[string]string{"api_key": "  " + key + " "},
	})
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: caller, Source: caller, Model: "orchid-model"})
	for _, tc := range []struct{ name, note string }{
		{"exact", key},
		{"whitespace", "　 " + key + "  "},
		{"prefix", key + "工程"},
		{"suffix", "工程" + key},
		{"embedded", "工程[" + key + "]CI"},
		{"long", strings.Repeat("甲", config.MaxAPIKeyNameLength-utf8.RuneCountInString(key)) + key},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{
				APIKeys:      []string{caller},
				APIKeyGroups: []config.APIKeyGroup{{APIKey: caller, Name: tc.note}},
			}})
			const mask = "••••Q234"
			page := requestCallerFacets(t, h, usage.TimeRange{}, "", 10)
			if len(page.Items) != 1 || page.Items[0].Label != mask || page.Items[0].Value != admission.KeyID(caller) {
				t.Error("caller picker must retain just the masked caller and its reference")
			}
			for _, term := range []string{key, "cedar-9821"} {
				if requestCallerFacets(t, h, usage.TimeRange{}, term, 10).Total != 0 ||
					getSearchDetails(t, h, "", term).Total != 0 {
					t.Error("upstream material matched a caller or detail search")
				}
			}
			for _, filter := range []struct{ query, term string }{
				{"caller_id=" + admission.KeyID(caller), ""}, {"", "orchid-model"}, {"", "Q234"},
			} {
				details := getSearchDetails(t, h, filter.query, filter.term)
				if len(details.Items) != 1 || details.Items[0].API != mask || details.Items[0].Source != mask || !details.Items[0].SourceMasked {
					t.Error("filtered detail did not use the same protected caller label")
				}
			}
		})
	}
}

func TestUsageCallerNoteFollowsUpstreamRotation(t *testing.T) {
	const caller, note = "fixture-ci-client-R567", "Orchid team"
	h := newUsageIdentityHandler(t, &config.Config{SDKConfig: config.SDKConfig{
		APIKeys:      []string{caller},
		APIKeyGroups: []config.APIKeyGroup{{APIKey: caller, Name: note}},
	}})
	registerUsageIdentity(t, h, &coreauth.Auth{ID: "sibling", Provider: "fixture", Label: note})
	// Change only the protected key, keeping all public catalog fields stable.
	a := registerUsageIdentity(t, h, &coreauth.Auth{
		ID: "channel", Provider: "fixture", Metadata: map[string]any{"api_key": "unrelated"},
	})
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: caller, Model: "fixture-model"})
	check := func(want int) {
		t.Helper()
		if requestCallerFacets(t, h, usage.TimeRange{}, note, 1).Total != want ||
			getSearchDetails(t, h, "", note).Total != want {
			t.Error("caller note visibility must follow the current key, not an ordinary credential label")
		}
	}
	check(1)
	for _, tc := range []struct {
		key  string
		want int
	}{{note, 0}, {"replacement", 1}} {
		a.Metadata["api_key"] = tc.key
		if _, err := h.authManager.Update(coreauth.WithSkipPersist(t.Context()), a); err != nil {
			t.Fatal(err)
		}
		check(tc.want)
	}
}

func TestUsageCallerFacetsRedactRetiredKeyOutsideSelectedRange(t *testing.T) {
	const current, retired = "fixture-current-Q234", "fixture-retired-K123"
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{
		APIKeys:      []string{current},
		APIKeyGroups: []config.APIKeyGroup{{APIKey: current, Name: "Team " + retired}},
	}})
	start := time.Now().UTC().Truncate(time.Minute).Add(-time.Hour)
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: retired, Model: "fixture", RequestedAt: start.Add(-time.Minute)})
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: current, Model: "fixture", RequestedAt: start})
	page := requestCallerFacets(t, h, usage.TimeRange{From: start}, "team", 100)
	if page.Total != 1 || len(page.Items) != 1 || strings.Contains(page.Items[0].Label, retired) {
		t.Fatal("narrowing the time range must not unmask a retired key in a note")
	}
}

func TestUsageCallerFacetSelectsRetiredCallerDetails(t *testing.T) {
	const current, retired = "fixture-active-T123", "fixture-retired-T123"
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{APIKeys: []string{current}}})
	for _, api := range []string{current, retired} {
		h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: api, Source: api, Model: "fixture"})
	}
	facets := requestCallerFacets(t, h, usage.TimeRange{}, admission.KeyID(retired), 1)
	if facets.Total != 1 || len(facets.Items) != 1 || facets.Items[0].Value != admission.KeyID(retired) {
		t.Fatal("retired caller missing from picker")
	}
	item := facets.Items[0]
	for _, byID := range []bool{true, false} {
		path := "/v0/management/usage/details"
		if byID {
			path += "?caller_id=" + item.Value
		}
		c, recorder := newUsageRequestContext(path)
		if !byID {
			c.Request.Header.Set("X-CPA-Usage-Search", base64.RawURLEncoding.EncodeToString([]byte(item.Label)))
		}
		h.UsageReports().GetUsageDetails(c)
		if recorder.Code != http.StatusOK || strings.Contains(recorder.Body.String(), current) || strings.Contains(recorder.Body.String(), retired) {
			t.Fatal("detail selection failed or exposed a caller key")
		}
		var page usage.DetailPage
		if err := json.Unmarshal(recorder.Body.Bytes(), &page); err != nil || len(page.Items) != 1 || page.Items[0].API != item.Label {
			t.Fatal("detail selection did not preserve the retired caller's label")
		}
	}
}

func TestUsageCallerSnapshotAfterHistoryClear(t *testing.T) {
	const model = "search-model"
	for _, api := range []string{searchOther, "fixture-retired-8T43"} {
		query := "limit=1&caller_id=" + admission.KeyID(api)
		for _, term := range []string{"", model} {
			h := newDetailSearchHandler()
			for _, id := range []string{"first", "second"} {
				h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: api, Model: model, RequestID: id})
			}
			var headers []string
			if term != "" {
				headers = []string{detailSearchHeader(term)}
			}
			first := getSearchDetails(t, h, query, term)
			if first.Total != 2 || first.Snapshot == "" || first.NextOffset != 1 {
				t.Fatal("expected two results with a continuation")
			}
			cursor := "&offset=1&snapshot=" + first.Snapshot
			if next := getSearchDetails(t, h, query+cursor, term); len(next.Items) != 1 {
				t.Fatal("missing second page before clear")
			}
			h.usage.stats.Clear()
			h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: searchCaller, Model: model, RequestID: "unrelated"})
			for suffix, expected := range map[string]int{
				cursor:                         http.StatusConflict,
				"&offset=1&snapshot=malformed": http.StatusBadRequest,
			} {
				r := runUsageSearch(t, h, searchDetailsURL+"?"+query+suffix, headers...)
				if r.Code != expected || (expected == http.StatusConflict && !strings.Contains(r.Body.String(), "usage_detail_snapshot_expired")) {
					t.Errorf("expected snapshot status %d, got %d", expected, r.Code)
				}
			}
			if page := getSearchDetails(t, h, query, term); page.Total != 0 || len(page.Items) != 0 {
				t.Fatal("a missing caller must not widen the query")
			}
		}
	}
}

func TestUsageCallerFilterDoesNotIncludeSameNamedProvider(t *testing.T) {
	const name = "codex"
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{
		APIKeys:      []string{name},
		APIKeyGroups: []config.APIKeyGroup{{APIKey: name, Name: "Orbit group"}},
	}})
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: name, Provider: name, RequestID: "actual", Model: "fixture"})
	h.usage.stats.Record(t.Context(), coreusage.Record{Provider: name, Source: name, RequestID: "fallback", Model: "fixture"})
	getSearchDetails(t, h, "caller_id="+admission.KeyID(name), "").checkRows(t, 1, "actual")
	getSearchDetails(t, h, "", "Orbit group").checkRows(t, 1, "actual")
	fallback := getSearchDetails(t, h, "", "fallback")
	fallback.checkRows(t, 1, "fallback")
	if fallback.Items[0].API != "" || !fallback.Items[0].SourceMasked || fallback.Items[0].Source != "••••" {
		t.Fatal("a provider fallback must not be labelled as a calling key")
	}
	if page := getSearchDetails(t, h, "api="+name, ""); page.Total != 2 {
		t.Fatal("legacy API grouping must still include both records")
	}
}

func TestUsageCallerFacetsWithoutStatistics(t *testing.T) {
	got := requestCallerFacets(t, &Handler{}, usage.TimeRange{}, "", 100)
	if got.Total != 0 || len(got.Items) != 0 {
		t.Fatal("expected empty caller facets")
	}
}

func TestUsageCallerNoteRedactionSurvivesEviction(t *testing.T) {
	const active, past, auxiliary = "fixture-active-Q234", "fixture-past-hidden-K123", "fixture-aux-only-A123"
	const note = "Team " + past + " / " + auxiliary
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	// A shorter configured prefix must not leave the end of the retired key in a note.
	h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{
		APIKeys:      []string{active, "fixture-past"},
		APIKeyGroups: []config.APIKeyGroup{{APIKey: active, Name: note}},
	}})
	start := time.Now().UTC().Truncate(time.Minute).Add(-time.Hour)
	for i, api := range []string{past, auxiliary, active} {
		h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: api, Model: "fixture", RequestedAt: start.Add(time.Duration(i) * time.Minute), Auxiliary: api == auxiliary})
	}
	const want = "Team … / … · ••••Q234"
	if before := requestCallerFacets(t, h, usage.TimeRange{}, "team", 1); len(before.Items) != 1 || before.Items[0].Label != want {
		t.Fatal("retained keys in a note should be redacted")
	}
	if n := h.usage.stats.SetMemoryRetention(2, 0); n != 1 {
		t.Fatalf("evicted %d rows, want 1", n)
	}
	check := func(t *testing.T) {
		labels, err := h.usageReport().usageCallerLabelsContext(t.Context(), h.usage.stats)
		if err != nil {
			t.Fatal(err)
		}
		if _, archived := labels[past]; archived || labels[active] != want {
			t.Fatal("the archived key must redact the note without creating a caller label")
		}
		if labels[auxiliary] != "••••A123" {
			t.Fatal("the retained auxiliary row must have a masked label without a caller count")
		}
		for _, r := range []usage.TimeRange{{}, {From: start.Add(2 * time.Minute)}} {
			page := requestCallerFacets(t, h, r, "", 100)
			if page.Total != 1 || len(page.Items) != 1 || page.Items[0].Label != want || page.Items[0].TotalRequests != 1 {
				t.Fatal("eviction changed the safe label or added a caller")
			}
			for _, term := range []string{"hidden", admission.KeyID(past), admission.KeyID(auxiliary)} {
				if match := requestCallerFacets(t, h, r, term, 100); match.Total != 0 {
					t.Fatal("redaction-only data matched caller search")
				}
			}
		}
		c, rec := newUsageRequestContext("/v0/management/usage/details?caller_id=" + admission.KeyID(active))
		h.UsageReports().GetUsageDetails(c)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), want) || strings.Contains(rec.Body.String(), past) || strings.Contains(rec.Body.String(), auxiliary) {
			t.Fatal("caller-filtered detail did not use the redacted note")
		}
		c, rec = newUsageRequestContext("/v0/management/usage/details")
		c.Request.Header.Set("X-CPA-Usage-Search", base64.RawURLEncoding.EncodeToString([]byte("hidden")))
		h.UsageReports().GetUsageDetails(c)
		var page usage.DetailPage
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &page) != nil || !page.SearchApplied || page.Total != 0 {
			t.Fatal("detail search matched the protected part of the note")
		}
	}
	t.Run("evicted", check)
	snapshot := h.usage.stats.Snapshot()
	if snapshot.Archive == nil {
		t.Fatal("expected an archive")
	}
	restored := usage.NewRequestStatistics()
	if _, err := restored.ImportSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	h.usage.stats = restored
	t.Run("restored", check)
}

func TestUsageCallerLegacyRoutesRequireConfiguredKey(t *testing.T) {
	const route, configured, grouped, ordinary = "POST /v1/responses", "GET /v1/configured", "POST /v1/grouped", "POST not-a-path"
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{
		APIKeys:      []string{configured},
		APIKeyGroups: []config.APIKeyGroup{{APIKey: grouped, Name: "group"}},
	}})
	for _, api := range []string{route, configured, grouped, ordinary} {
		h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: api, Model: "fixture"})
	}
	labels, err := h.usageReport().usageCallerLabelsContext(t.Context(), h.usage.stats)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := labels[route]; exists {
		t.Fatal("legacy route indexed as a caller")
	}
	page := requestCallerFacets(t, h, usage.TimeRange{}, "", 100)
	if page.Total != 3 || len(page.Items) != 3 {
		t.Fatal("unexpected number of caller options")
	}
	for _, api := range []string{configured, grouped, ordinary} {
		match := requestCallerFacets(t, h, usage.TimeRange{}, admission.KeyID(api), 1)
		if len(match.Items) != 1 || match.Items[0].Label != labels[api] || strings.Contains(match.Items[0].Label, api) {
			t.Fatal("missing or unmasked caller")
		}
	}
	if page := requestCallerFacets(t, h, usage.TimeRange{}, admission.KeyID(route), 1); page.Total != 0 {
		t.Fatal("legacy route matched a caller lookup")
	}
}

func TestUsageCallerLabelsUseQueryStore(t *testing.T) {
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: "fixture-replacement", Model: "fixture"})
	stats := usage.NewRequestStatistics()
	stats.Record(t.Context(), coreusage.Record{APIKey: "fixture-original", Model: "fixture"})
	labels, err := h.usageReport().usageCallerLabelsContext(t.Context(), stats)
	if err != nil || len(labels) != 1 || labels["fixture-original"] == "" {
		t.Fatal("labels came from another statistics store")
	}
}

func TestUsageCallerCancellation(t *testing.T) {
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: "fixture-active", Model: "fixture"})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	labels, err := h.usageReport().usageCallerLabelsContext(ctx, h.usage.stats)
	if !errors.Is(err, context.Canceled) || labels != nil {
		t.Fatal("cancelled label query returned partial data")
	}
	c, rec := newUsageRequestContext("/v0/management/usage/facets?kind=caller")
	c.Request = c.Request.WithContext(ctx)
	h.UsageReports().GetUsageFacets(c)
	c.Writer.WriteHeaderNow()
	if rec.Code != http.StatusRequestTimeout || rec.Body.Len() != 0 {
		t.Fatalf("cancelled facet query returned %d with %d bytes", rec.Code, rec.Body.Len())
	}
}
