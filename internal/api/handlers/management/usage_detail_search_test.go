package management

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

const (
	searchDetailsURL = "/v0/management/usage/details"
	searchFacetsURL  = "/v0/management/usage/facets"
	searchCaller     = "fixture-private-orchid-Z9Q4"
	searchOther      = "fixture-private-cedar-P7Y2"
	searchNote       = "用量☃🔎?"
	searchEmail      = "jade+lab@example.invalid"
	searchUpstream   = "sk-fixture-upstream-saffron"
	searchAccount    = "fixture-key-account-kestrel"
	searchToken      = "fixture-token-marigold"
)

// Exercise the wire contract independently of the internal search and label builders.
type searchDetailRow struct {
	RequestID    string `json:"request_id"`
	API          string `json:"api"`
	Source       string `json:"source"`
	SourceMasked bool   `json:"source_masked"`
	Method       string `json:"request_method"`
	Path         string `json:"request_path"`
}

type searchDetailPage struct {
	SearchSupported    bool              `json:"search_supported"`
	SearchApplied      bool              `json:"search_applied"`
	CallerSupported    bool              `json:"caller_filter_supported"`
	CallerApplied      bool              `json:"caller_filter_applied"`
	RequestIDSupported bool              `json:"request_id_supported"`
	Items              []searchDetailRow `json:"items"`
	Details            []searchDetailRow `json:"details"`
	Total              int               `json:"total"`
	Matched            int               `json:"total_matched"`
	Snapshot           string            `json:"snapshot"`
	HasMore            bool              `json:"has_more"`
	NextOffset         int               `json:"next_offset"`
}

type searchFacetPage struct {
	Kind  string `json:"kind"`
	Total int    `json:"total"`
	Items []struct {
		Value string `json:"value"`
		Label string `json:"label"`
		Count int    `json:"total_requests"`
	} `json:"items"`
}

func newDetailSearchHandler() *Handler {
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}}
	h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{
		APIKeys: []string{searchCaller, searchOther},
		APIKeyGroups: []config.APIKeyGroup{
			{APIKey: searchCaller, Name: searchNote},
			{APIKey: searchOther, Name: "Other team"},
		},
	}})
	return h
}

func detailSearchHeader(term string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(term))
}

func runUsageSearch(t *testing.T, h *Handler, target string, headers ...string) *httptest.ResponseRecorder {
	t.Helper()
	c, w := newUsageRequestContext(target)
	for _, value := range headers {
		c.Request.Header.Add("X-CPA-Usage-Search", value)
	}
	switch c.Request.URL.Path {
	case searchDetailsURL:
		h.UsageReports().GetUsageDetails(c)
	case searchFacetsURL:
		h.UsageReports().GetUsageFacets(c)
	default:
		t.Fatal("unexpected search route")
	}
	c.Writer.WriteHeaderNow()
	return w
}

func readUsageSearch(t *testing.T, h *Handler, target, term string, out any) {
	t.Helper()
	var headers []string
	if term != "" {
		headers = append(headers, detailSearchHeader(term))
	}
	w := runUsageSearch(t, h, target, headers...)
	if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected uncached success, got status %d", w.Code)
	}
	if term != "" || strings.Contains(target, "caller_id=") || strings.Contains(target, "kind=caller") {
		body := w.Body.String()
		for _, secret := range []string{searchCaller, searchOther, searchUpstream, searchAccount, searchToken, searchEmail} {
			if strings.Contains(body, secret) {
				t.Fatal("search response exposed a raw key or private catalog field")
			}
		}
		if term != "" && strings.Contains(body, detailSearchHeader(term)) {
			t.Fatal("search response reflected the encoded header")
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), out); err != nil {
		t.Fatalf("invalid search payload: %v", err)
	}
}

func getSearchDetails(t *testing.T, h *Handler, query, term string) searchDetailPage {
	t.Helper()
	var page searchDetailPage
	readUsageSearch(t, h, searchDetailsURL+"?"+query, term, &page)
	if !page.SearchSupported || !page.CallerSupported || !page.RequestIDSupported ||
		page.SearchApplied != (term != "") || page.CallerApplied != strings.Contains(query, "caller_id=") {
		t.Fatalf("incorrect filter flags: search %t/%t, caller %t/%t, request ID %t",
			page.SearchSupported, page.SearchApplied, page.CallerSupported, page.CallerApplied, page.RequestIDSupported)
	}
	if page.Items == nil || page.Details == nil || !slices.Equal(page.Items, page.Details) || page.Total != page.Matched {
		t.Fatal("inconsistent items/details or filtered totals")
	}
	return page
}

func (p searchDetailPage) checkRows(t *testing.T, total int, ids ...string) {
	t.Helper()
	if p.Total != total || len(p.Items) != len(ids) {
		t.Fatalf("got total %d and %d rows, want %d and %d", p.Total, len(p.Items), total, len(ids))
	}
	for i, id := range ids {
		if p.Items[i].RequestID != id {
			t.Fatalf("unexpected request at position %d, want %q", i, id)
		}
	}
}

func TestUsageDetailSearchCredentialCatalog(t *testing.T) {
	h := newDetailSearchHandler()
	h.authManager = coreauth.NewManager(nil, nil, nil)
	for id, auth := range map[string]*coreauth.Auth{
		"row-one": {
			ID: "credential-violet-48", FileName: "quartz-lab.json", Provider: "harbor-channel",
			Label: "北岸组", Metadata: map[string]any{"email": searchEmail, "access_token": searchToken},
		},
		"row-two": {
			ID: "credential-amber-62", FileName: "secondary.json", Provider: "backup-channel",
			Label: searchUpstream, Attributes: map[string]string{"api_key": searchAccount},
		},
	} {
		registered, err := h.authManager.Register(coreauth.WithSkipPersist(t.Context()), auth)
		if err != nil || registered == nil || registered.Index == "" {
			t.Fatal("could not register synthetic catalog entry")
		}
		h.usage.stats.Record(t.Context(), coreusage.Record{
			APIKey: searchCaller, Source: searchCaller, AuthIndex: registered.Index,
			RequestID: id, Model: "model-test",
		})
	}

	for _, tc := range []struct{ name, term, want string }{
		{"email", "JADE+Lab@EXAMPLE.invalid", "row-one"},
		{"filename", "QUARTZ-lab.json", "row-one"},
		{"label", "北岸", "row-one"},
		{"channel", "HARBOR-channel", "row-one"},
		{"credential ID", "violet-48", "row-one"},
		{"key credential ID", "amber-62", "row-two"},
		{"key account", searchAccount, ""},
		{"key-shaped label", searchUpstream, ""},
		{"key fragment", "saffron", ""},
		{"account fragment", "kestrel", ""},
		{"token metadata", searchToken, ""},
		{"caller as source", searchCaller, ""},
		{"caller fragment", "private-orchid", ""},
		{"no match", "unassigned@example.invalid", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := getSearchDetails(t, h, "", tc.term)
			if tc.want == "" {
				page.checkRows(t, 0)
				return
			}
			page.checkRows(t, 1, tc.want)
			row := page.Items[0]
			if !strings.Contains(row.API, searchNote) || row.Source != row.API {
				t.Fatal("caller-backed source and API must share the safe caller label")
			}
		})
	}
}

func TestUsageDetailSearchFacetIntersection(t *testing.T) {
	h := newDetailSearchHandler()
	const id = "Trace.A9"
	base := coreusage.Record{
		RequestID: id, APIKey: searchCaller, Model: "mint-v2",
		Source: "cluster-east", AuthIndex: "slot-indigo",
		RequestedAt: time.Date(2026, 10, 4, 12, 0, 0, 0, time.UTC),
	}
	// Each additional request differs in exactly one filter dimension.
	for i, change := range []func(*coreusage.Record){
		nil,
		func(r *coreusage.Record) { r.RequestID += "-extra" },
		func(r *coreusage.Record) { r.RequestID = strings.ToLower(id) },
		func(r *coreusage.Record) { r.APIKey = searchOther },
		func(r *coreusage.Record) { r.Model = "mint-v3" },
		func(r *coreusage.Record) { r.Source = "cluster-west" },
		func(r *coreusage.Record) { r.AuthIndex = "slot-gold" },
	} {
		row := base
		row.RequestedAt = base.RequestedAt.Add(time.Duration(i) * time.Second)
		if change != nil {
			change(&row)
		}
		ctx := coreusage.WithRequestMetadata(t.Context(), coreusage.RequestMetadata{Method: "POST", Path: "/v1/responses"})
		h.usage.stats.Record(ctx, row)
	}
	h.usage.stats.Record(coreusage.WithRequestMetadata(t.Context(), coreusage.RequestMetadata{Method: "POST", Path: "/v1/messages"}), base)

	const filters = "source=cluster-east&model=mint-v2&request_path=%2Fresponses"
	var callerID string
	for _, term := range []string{searchNote, "z9q4", admission.KeyID(searchCaller)} {
		var facets searchFacetPage
		readUsageSearch(t, h, searchFacetsURL+"?kind=caller", term, &facets)
		if facets.Kind != "caller" || facets.Total != 1 || len(facets.Items) != 1 {
			t.Fatal("caller search should resolve a single facet")
		}
		item := facets.Items[0]
		if item.Value != admission.KeyID(searchCaller) || item.Count != 7 ||
			!strings.Contains(item.Label, searchNote) || !strings.Contains(item.Label, "Z9Q4") {
			t.Fatal("incorrect caller identity, masked label or request count")
		}
		callerID = item.Value
		getSearchDetails(t, h, filters+"&request_id="+id, term).checkRows(t, 2, id, id)
	}
	query := filters + "&caller_id=" + callerID + "&request_id=" + url.QueryEscape(id)
	getSearchDetails(t, h, query, "INDIGO").checkRows(t, 1, id)
	getSearchDetails(t, h, query, "").checkRows(t, 2, id, id)
	getSearchDetails(t, h, filters+"&request_id="+id, "INDIGO").checkRows(t, 2, id, id)
	getSearchDetails(t, h, query, "no-such-slot").checkRows(t, 0)
	getSearchDetails(t, h, filters+"&caller_id="+strings.Repeat("0", 32), "INDIGO").checkRows(t, 0)
	getSearchDetails(t, h, filters+"&request_id=Trace", "INDIGO").checkRows(t, 0)
	getSearchDetails(t, h, "request_path=messages", "").checkRows(t, 1, id)
}

func TestUsageDetailSearchRejectsInvalidFilters(t *testing.T) {
	h := newDetailSearchHandler()
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: searchCaller, Model: "fixture", RequestID: "sentinel-row"})
	valid := detailSearchHeader(searchEmail)
	reject := func(t *testing.T, target string, headers ...string) {
		t.Helper()
		w := runUsageSearch(t, h, target, headers...)
		var failure struct {
			Error   string          `json:"error"`
			Items   json.RawMessage `json:"items"`
			Details json.RawMessage `json:"details"`
		}
		if w.Code != http.StatusBadRequest || json.Unmarshal(w.Body.Bytes(), &failure) != nil ||
			failure.Error == "" || failure.Items != nil || failure.Details != nil {
			t.Fatalf("expected a 400 error without results, got status %d", w.Code)
		}
		for _, marker := range []string{searchEmail, valid, searchCaller, "sentinel-row"} {
			if strings.Contains(w.Body.String(), marker) {
				t.Fatal("invalid search reflected request or row data")
			}
		}
	}

	for _, endpoint := range []struct{ name, prefix string }{
		{"details", searchDetailsURL + "?"},
		{"callers", searchFacetsURL + "?kind=caller&"},
	} {
		t.Run(endpoint.name, func(t *testing.T) {
			for _, tc := range []struct {
				name   string
				values []string
			}{
				{"empty", []string{""}},
				{"duplicate", []string{valid, valid}},
				{"two different values", []string{valid, detailSearchHeader(searchNote)}},
				{"padded", []string{base64.URLEncoding.EncodeToString([]byte("test"))}},
				{"standard alphabet", []string{base64.RawStdEncoding.EncodeToString([]byte(searchNote))}},
				{"noncanonical bits", []string{"YR"}},
				{"malformed", []string{valid + "!"}},
				{"newline in header", []string{valid + "\r\n"}},
				{"invalid UTF-8", []string{detailSearchHeader("\xff")}},
				{"leading space", []string{detailSearchHeader(" " + searchEmail)}},
				{"trailing space", []string{detailSearchHeader(searchEmail + "\u3000")}},
				{"control", []string{detailSearchHeader("lab\x00search")}},
				{"too many bytes", []string{detailSearchHeader(strings.Repeat("測", 85) + "xy")}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					reject(t, endpoint.prefix, tc.values...)
				})
			}
			for _, key := range []string{"q", "search"} {
				reject(t, endpoint.prefix+key+"="+url.QueryEscape(searchEmail))
				reject(t, endpoint.prefix+key+"=", valid)
				reject(t, endpoint.prefix+key+"=%ZZ")
			}
		})
	}

	for _, pair := range []string{"kind=caller&kind=source", "kind=source&kind=caller", "kind=caller&limit=5&limit=10"} {
		reject(t, searchFacetsURL+"?"+pair, valid)
	}
	id := admission.KeyID(searchCaller)
	for _, tc := range []struct{ name, query string }{
		{"empty caller", "caller_id="},
		{"short caller", "caller_id=" + id[:31]},
		{"long caller", "caller_id=" + id + "0"},
		{"uppercase caller", "caller_id=" + strings.ToUpper(id)},
		{"nonhex caller", "caller_id=" + strings.Repeat("g", 32)},
		{"raw key as caller", "caller_id=" + searchCaller},
		{"duplicate caller", "caller_id=" + id + "&caller_id=" + id},
		{"conflicting caller", "caller_id=" + id + "&caller_id=" + admission.KeyID(searchOther)},
		{"mixed identifiers", "caller_id=" + id + "&api=" + searchCaller},
		{"empty api and caller", "api=&caller_id=" + id},
		{"blank api and caller", "api=%20&caller_id=" + id},
		{"duplicate api and caller", "api=&api=other&caller_id=" + id},
		{"duplicate request", "request_id=sentinel-row&request_id=sentinel-row"},
		{"empty request", "request_id="},
		{"malformed query", "caller_id=%ZZ"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reject(t, searchDetailsURL+"?"+tc.query, valid)
		})
	}
}

func TestUsageDetailSearchPagingAndFallback(t *testing.T) {
	// A missing credential catalog must not disable recorded fields or caller filters.
	h := newDetailSearchHandler()
	base := time.Date(2026, 10, 4, 13, 0, 0, 0, time.UTC)
	record := func(id, model, caller string, minute int) {
		h.usage.stats.Record(t.Context(), coreusage.Record{
			RequestID: id, Model: model, APIKey: caller, Source: "east-lab",
			RequestedAt: base.Add(time.Duration(minute) * time.Minute),
		})
	}
	record("oldest", "teal-model", searchCaller, 0)
	record("other-model", "gold-model", searchCaller, 1)
	record("newest", "teal-model", searchCaller, 2)
	record("other-caller", "teal-model", searchOther, 3)
	query := "limit=1&sort_order=desc&caller_id=" + admission.KeyID(searchCaller)
	first := getSearchDetails(t, h, query, "TEAL")
	first.checkRows(t, 2, "newest")
	if !first.HasMore || first.Snapshot == "" || first.NextOffset != 1 {
		t.Fatal("missing continuation for filtered results")
	}
	record("late", "teal-model", searchCaller, 4)
	for range 2 {
		next := getSearchDetails(t, h, query+"&offset=1&snapshot="+url.QueryEscape(first.Snapshot), "TEAL")
		next.checkRows(t, 2, "oldest")
		if next.HasMore || next.NextOffset != 0 {
			t.Fatal("last filtered page incorrectly advertised more results")
		}
	}
	getSearchDetails(t, h, query, "TEAL").checkRows(t, 3, "late")
	getSearchDetails(t, h, "source=east-lab", "MODEL").checkRows(t, 5, "late", "other-caller", "newest", "other-model", "oldest")
	getSearchDetails(t, h, "source=east-lab", "NEWEST").checkRows(t, 1, "newest")
	getSearchDetails(t, h, "source=west-lab", "TEAL").checkRows(t, 0)
	getSearchDetails(t, h, "model=gold-model", "").checkRows(t, 1, "other-model")
	var sources searchFacetPage
	readUsageSearch(t, h, searchFacetsURL+"?kind=source&q=east", "", &sources)
	if sources.Kind != "source" || sources.Total != 1 || len(sources.Items) != 1 || sources.Items[0].Value != "east-lab" || sources.Items[0].Count != 5 {
		t.Fatal("legacy source suggestions changed after searching")
	}
	var unmatched searchFacetPage
	readUsageSearch(t, h, searchFacetsURL+"?kind=source&q=west", "", &unmatched)
	if unmatched.Total != 0 || unmatched.Items == nil || len(unmatched.Items) != 0 {
		t.Fatal("legacy source query returned unrelated suggestions")
	}
}

func TestUsageDetailSearchEmptyResults(t *testing.T) {
	h := newDetailSearchHandler()
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: searchCaller, Source: searchCaller, Model: "fixture", RequestID: "row"})
	checkEmpty := func(term string) {
		t.Helper()
		getSearchDetails(t, h, "", term).checkRows(t, 0)
		var callers searchFacetPage
		readUsageSearch(t, h, searchFacetsURL+"?kind=caller", term, &callers)
		if callers.Kind != "caller" || callers.Items == nil || len(callers.Items) != 0 || callers.Total != 0 {
			t.Fatal("an unmatched search should return an empty caller list")
		}
	}
	// Historical sources can also contain an upstream key unrelated to the caller.
	h.usage.stats.Record(t.Context(), coreusage.Record{
		APIKey: searchCaller, Source: searchUpstream, Model: "fixture", RequestID: "secondary",
	})
	checkEmpty(searchUpstream)
	checkEmpty("saffron")
	checkEmpty(searchCaller)
	checkEmpty("private-orchid")
	checkEmpty("no-such-caller")
	checkEmpty(strings.Repeat("測", 85) + "x")
	h.usage.stats = nil
	checkEmpty(searchNote)
	getSearchDetails(t, h, "caller_id="+admission.KeyID(searchCaller), searchNote).checkRows(t, 0)
}

func TestUsageDetailSearchChannelNamesAndKeySources(t *testing.T) {
	h := newDetailSearchHandler()
	h.authManager = coreauth.NewManager(nil, nil, nil)
	t.Cleanup(h.authManager.TrafficController().Close)
	for _, source := range []string{"fixture-leaf@example.invalid", "fixture-leaf.json"} {
		registered, err := h.authManager.Register(coreauth.WithSkipPersist(t.Context()), &coreauth.Auth{
			Provider: "fixture", ID: "synthetic-channel", Label: "NorthLake / 1", Attributes: map[string]string{"api_key": source},
		})
		if err != nil || registered == nil || registered.Index == "" {
			t.Fatal("no synthetic credential")
		}
		h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: searchCaller, Source: source, AuthIndex: registered.Index, Model: "sample", RequestID: "record"})
	}
	for _, params := range []struct{ query, term string }{{"", "northlake"}, {"caller_id=" + admission.KeyID(searchCaller), ""}} {
		p := getSearchDetails(t, h, params.query, params.term)
		if p.Total != 2 {
			t.Fatalf("missing channel results: %d", p.Total)
		}
		for _, row := range p.Items {
			if !row.SourceMasked || strings.Contains(row.Source, "fixture-leaf") {
				t.Fatal("key-shaped account data was exposed as an exact source")
			}
		}
	}
	getSearchDetails(t, h, "", "fixture-leaf").checkRows(t, 0)
}

func TestUsageDetailSearchPreservesLegacyRoute(t *testing.T) {
	h := newDetailSearchHandler()
	c, _ := newUsageRequestContext("/v1/responses")
	c.Request.Method = http.MethodPost
	h.usage.stats.Record(context.WithValue(t.Context(), "gin", c), coreusage.Record{Model: "legacy", RequestID: "before"})
	p := getSearchDetails(t, h, "request_path=responses", "/V1/RESP")
	p.checkRows(t, 1, "before")
	if row := p.Items[0]; row.API != "POST /v1/responses" || row.Path != "/v1/responses" || row.Method != "POST" {
		t.Fatal("legacy route treated as an API key")
	}
}

func TestUsageDetailSearchUnregisteredSourceNeedsEvidence(t *testing.T) {
	const email = "retired@example.invalid"
	h := newDetailSearchHandler()
	for _, r := range []coreusage.Record{
		{APIKey: searchCaller, Model: "fixture", Source: email, SourceIsAccount: true, RequestID: "account"},
		{APIKey: searchCaller, Model: "fixture", Source: email, RequestID: "legacy"},
		{APIKey: searchCaller, Model: "fixture", Source: "retired.json", RequestID: "unknown"},
	} {
		h.usage.stats.Record(t.Context(), r)
	}
	getSearchDetails(t, h, "", "retired").checkRows(t, 1, "account")
	page := getSearchDetails(t, h, "caller_id="+admission.KeyID(searchCaller), "")
	if len(page.Items) != 3 {
		t.Fatalf("lost history: %d", len(page.Items))
	}
	for _, row := range page.Items {
		want := row.RequestID == "account"
		if strings.Contains(row.Source, "retired") != want || row.SourceMasked == want {
			t.Errorf("unsafe source policy for %s", row.RequestID)
		}
	}
}

func TestUsageDetailSearchConfiguredKeyNeverBecomesARoute(t *testing.T) {
	const key = "POST /v1/private-fixture"
	h := newDetailSearchHandler()
	h.settings.published.Store(&config.Config{SDKConfig: config.SDKConfig{APIKeys: []string{key}}})
	h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: key, Model: "fixture", RequestID: "raw"})
	getSearchDetails(t, h, "request_path=private-fixture", "").checkRows(t, 0)
	getSearchDetails(t, h, "", "private-fixture").checkRows(t, 0)
	p := getSearchDetails(t, h, "", "fixture")
	p.checkRows(t, 1, "raw")
	if p.Items[0].API == key || p.Items[0].Path != "" {
		t.Fatal("configured key was treated as a route")
	}
}

func TestUsagePrivateSourceAndPickerSearch(t *testing.T) {
	h := newDetailSearchHandler()
	const email = "team@example.invalid"
	for _, source := range []string{email, "other@example.invalid"} {
		h.usage.stats.Record(t.Context(), coreusage.Record{Source: source, SourceIsAccount: true, Model: "fixture", APIKey: searchCaller})
	}
	c, w := newUsageRequestContext(searchDetailsURL)
	c.Request.Header.Set("X-CPA-Usage-Source", detailSearchHeader(email))
	c.Request.Header.Set("X-CPA-Usage-Search", detailSearchHeader("fixture"))
	h.UsageReports().GetUsageDetails(c)
	var page usage.DetailPage
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil || !page.SourceHeaderSupported || !page.SourceHeaderApplied || !page.SearchApplied || page.Total != 1 || page.Items[0].Source != email {
		t.Fatal("private source and term did not intersect")
	}
	for _, kind := range []string{"duplicate", "malformed", "mixed", "too-long"} {
		target := searchDetailsURL
		if kind == "mixed" {
			target += "?source=other"
		}
		c, w := newUsageRequestContext(target)
		c.Request.Header.Set("X-CPA-Usage-Source", detailSearchHeader(email))
		switch kind {
		case "duplicate":
			c.Request.Header.Add("X-CPA-Usage-Source", detailSearchHeader(email))
		case "malformed":
			c.Request.Header.Set("X-CPA-Usage-Source", "%")
		case "too-long":
			c.Request.Header.Set("X-CPA-Usage-Source", detailSearchHeader(strings.Repeat("x", 2049)))
		}
		h.UsageReports().GetUsageDetails(c)
		if w.Code != 400 || strings.Contains(w.Body.String(), email) {
			t.Fatalf("unsafe source response for %s", kind)
		}
	}
	var choices searchFacetPage
	readUsageSearch(t, h, searchFacetsURL+"?kind=source", "team@", &choices)
	if len(choices.Items) != 1 || choices.Items[0].Value != email {
		t.Fatal("source picker ignored header")
	}
	c, w = newUsageRequestContext("/usage/auths?paged=true")
	c.Request.Header.Set("X-CPA-Usage-Search", detailSearchHeader(email))
	query, ok := parseUsageAuthPageQuery(c)
	if !ok || query.Search != email || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("credential picker lost the private query")
	}
}
