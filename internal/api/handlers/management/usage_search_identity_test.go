package management

import (
	"encoding/base64"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func newUsageIdentityHandler(t *testing.T, cfg *config.Config) *Handler {
	t.Helper()
	manager := coreauth.NewManager(nil, nil, nil)
	t.Cleanup(manager.TrafficController().Close)
	h := &Handler{usage: usageManagement{stats: usage.NewRequestStatistics()}, authManager: manager}
	h.settings.published.Store(cfg)
	return h
}

func registerUsageIdentity(t *testing.T, h *Handler, auth *coreauth.Auth) *coreauth.Auth {
	t.Helper()
	item, err := h.authManager.Register(coreauth.WithSkipPersist(t.Context()), auth)
	if err != nil || item == nil || item.Index == "" {
		t.Fatal("could not register in-memory search fixture")
	}
	return item
}

func usageIdentityDetails(h *Handler, term string, params url.Values) *httptest.ResponseRecorder {
	c, w := newUsageRequestContext("/v0/management/usage/details?" + params.Encode())
	c.Request.Header.Set("X-CPA-Usage-Search", base64.RawURLEncoding.EncodeToString([]byte(term)))
	h.UsageReports().GetUsageDetails(c)
	return w
}

func readUsageIdentityPage(t *testing.T, h *Handler, term string, params url.Values) usage.DetailPage {
	t.Helper()
	w := usageIdentityDetails(h, term, params)
	var page usage.DetailPage
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil ||
		!page.SearchSupported || !page.SearchApplied {
		t.Fatalf("expected an applied detail search, got status %d", w.Code)
	}
	return page
}

func TestUsageSearchIdentityDetailsAndCandidates(t *testing.T) {
	// Migration preserves a slash-bearing runtime ID and assigns a distinct
	// management ID. Neither child inherits the parent's display label.
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{
		Name: "team/backend", BaseURL: "https://fixture.invalid",
		APIManagement: config.APIManagement{ChannelName: "Violet District"},
		APIKeyEntries: []config.OpenAICompatibilityAPIKey{
			{APIKey: "fixture-east", APIManagement: config.APIManagement{ChannelName: "Sable Entry"}},
			{APIKey: "fixture-west", APIManagement: config.APIManagement{ChannelName: "Copper Entry"}},
		},
	}}}
	if _, err := synthesizer.PrepareManagedCredentials(cfg); err != nil {
		t.Fatal(err)
	}
	entries, err := synthesizer.NewConfigSynthesizer().Synthesize(&synthesizer.SynthesisContext{
		Config: cfg, Now: time.Now().UTC(), IDGenerator: synthesizer.NewStableIDGenerator(),
	})
	if err != nil || len(entries) != 2 {
		t.Fatal("expected two synthetic channel entries")
	}
	parent := cfg.OpenAICompatibility[0]
	managedID := parent.APIKeyEntries[0].CredentialID
	runtimeID := entries[0].ID
	if parent.CredentialID == "" || managedID == "" || managedID == runtimeID || !strings.Contains(runtimeID, "team/backend") {
		t.Fatal("fixture did not exercise distinct managed and runtime identities")
	}

	h := newUsageIdentityHandler(t, cfg)
	first := registerUsageIdentity(t, h, entries[0])
	second := registerUsageIdentity(t, h, entries[1])
	file := registerUsageIdentity(t, h, &coreauth.Auth{
		ID: "archive/old-sky.json", FileName: "archive/old-sky.json",
		Provider: "codex", Label: "Cloud", Status: coreauth.StatusActive,
	})
	for _, a := range []*coreauth.Auth{first, second, file} {
		// No search term is copied into the historical source or model.
		h.usage.stats.Record(t.Context(), coreusage.Record{APIKey: "fixture-caller", AuthIndex: a.Index, Model: "fixture-model"})
	}

	for _, tc := range []struct {
		name, term string
		want       []string
	}{
		{"parent ID", parent.CredentialID, []string{first.Index, second.Index}},
		{"parent name", parent.ChannelName, []string{first.Index, second.Index}},
		{"provider with slash", parent.Name, []string{first.Index, second.Index}},
		{"management ID", managedID, []string{first.Index}},
		{"runtime ID", runtimeID, []string{first.Index}},
		{"child label", second.Label, []string{second.Index}},
		{"file basename", "old-sky.json", []string{file.Index}},
	} {
		slices.Sort(tc.want)
		check := func(t *testing.T, total int, got []string) {
			t.Helper()
			slices.Sort(got)
			if total != len(tc.want) || !slices.Equal(got, tc.want) {
				t.Fatalf("got total %d and indexes %v, want %v", total, got, tc.want)
			}
		}
		t.Run(tc.name+"/details", func(t *testing.T) {
			page := readUsageIdentityPage(t, h, tc.term, nil)
			indexes := make([]string, len(page.Items))
			for i, row := range page.Items {
				indexes[i] = row.AuthIndex
			}
			check(t, page.Total, indexes)
		})
		t.Run(tc.name+"/auths", func(t *testing.T) {
			params := url.Values{"paged": {"true"}, "page": {"1"}, "page_size": {"50"}, "q": {tc.term}}
			c, w := newUsageRequestContext("/v0/management/usage/auths?" + params.Encode())
			h.UsageReports().GetUsageAuthSummaries(c)
			var page struct {
				Total int `json:"total"`
				Auths []struct {
					Index string `json:"auth_index"`
				} `json:"auths"`
			}
			if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil {
				t.Fatalf("invalid credential candidates response: status %d", w.Code)
			}
			indexes := make([]string, len(page.Auths))
			for i, row := range page.Auths {
				indexes[i] = row.Index
			}
			check(t, page.Total, indexes)
		})
	}
}

func TestUsageSearchIdentitySnapshotExpiresOnRename(t *testing.T) {
	const a, b, term = "fixture-caller-a", "fixture-caller-b", "Quartz"
	callers := func(name string) *config.Config {
		return &config.Config{SDKConfig: config.SDKConfig{
			APIKeys:      []string{a, b},
			APIKeyGroups: []config.APIKeyGroup{{APIKey: a, Name: "Quartz team"}, {APIKey: b, Name: name}},
		}}
	}
	for _, by := range []string{"caller note", "credential label"} {
		t.Run(by, func(t *testing.T) {
			h := newUsageIdentityHandler(t, callers("Other team"))
			first := registerUsageIdentity(t, h, &coreauth.Auth{ID: "a.json", FileName: "a.json", Provider: "codex", Label: "Alpha"})
			second := registerUsageIdentity(t, h, &coreauth.Auth{ID: "b.json", FileName: "b.json", Provider: "codex", Label: "Beta"})
			base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			for i, row := range []coreusage.Record{
				{APIKey: a, AuthIndex: first.Index, RequestID: "oldest"},
				{APIKey: a, AuthIndex: first.Index, RequestID: "middle"},
				{APIKey: b, AuthIndex: second.Index, RequestID: "newest"},
			} {
				row.Model = "fixture-model"
				row.RequestedAt = base.Add(time.Duration(i) * time.Minute)
				h.usage.stats.Record(t.Context(), row)
			}
			params := url.Values{"limit": {"1"}, "sort_order": {"desc"}, "image_aggregation_role": {"delivery"}}
			page := readUsageIdentityPage(t, h, term, params)
			if page.Total != 2 || len(page.Items) != 1 || page.Items[0].RequestID != "middle" ||
				!page.HasMore || page.NextOffset != 1 || page.Snapshot == "" {
				t.Fatal("expected two initial matches and a continuation")
			}
			next := maps.Clone(params)
			next.Set("snapshot", page.Snapshot)
			next.Set("offset", strconv.Itoa(page.NextOffset))
			control := readUsageIdentityPage(t, h, term, next)
			if control.Total != 2 || len(control.Items) != 1 || control.Items[0].RequestID != "oldest" {
				t.Fatal("unchanged snapshot did not return the second match")
			}

			// Only the catalog changes. Reusing the old offset would repeat the middle row.
			if by == "caller note" {
				h.settings.published.Store(callers("Quartz second team"))
			} else {
				renamed := second.Clone()
				renamed.Label = "Quartz credential"
				updated, err := h.authManager.Update(coreauth.WithSkipPersist(t.Context()), renamed)
				if err != nil || updated == nil || updated.Index != second.Index {
					t.Fatal("expected a label change without replacing the credential")
				}
			}
			w := usageIdentityDetails(h, term, next)
			var failure struct {
				Error string `json:"error"`
			}
			if w.Code != http.StatusConflict || json.Unmarshal(w.Body.Bytes(), &failure) != nil || failure.Error != "usage_detail_snapshot_expired" {
				t.Errorf("old continuation returned status %d, want 409 usage_detail_snapshot_expired", w.Code)
			}
			fresh := readUsageIdentityPage(t, h, term, params)
			if fresh.Total != 3 || len(fresh.Items) != 1 || fresh.Items[0].RequestID != "newest" {
				t.Fatal("a fresh search should include the newly matching request")
			}
		})
	}
}
