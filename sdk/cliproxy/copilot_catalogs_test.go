package cliproxy

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

type copilotAccountTransport func(*coreauth.Auth) http.RoundTripper

func (f copilotAccountTransport) RoundTripperFor(a *coreauth.Auth) http.RoundTripper { return f(a) }

type copilotCatalogTransport func(*http.Request) (*http.Response, error)

func (f copilotCatalogTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCopilotCatalogIsolationAndRevocation(t *testing.T) {
	cfg := &config.Config{OAuthModelAlias: map[string][]config.OAuthModelAlias{"copilot": {{Name: "copilot/gpt-6-luna", Alias: "test-luna", Fork: true}}}}
	m := coreauth.NewManager(nil, nil, nil)
	m.SetConfig(cfg)
	s := &Service{cfg: cfg, coreManager: m}
	r := &copilotCatalogRefresher{service: s}
	a, err := m.Register(t.Context(), &coreauth.Auth{ID: "test-copilot-catalog", Provider: "copilot", Status: coreauth.StatusActive, Metadata: map[string]any{"base_url": "https://api.business.githubcopilot.com", "access_token": "fixture"}})
	if err != nil {
		t.Fatal(err)
	}
	defer GlobalModelRegistry().UnregisterClient(a.ID)
	if a.ActiveCopilotCatalog(time.Now()) != copilot.PresetCatalog {
		t.Fatal("missing initial directory")
	}
	if _, ok := copilot.PresetCatalog.Route("gpt-6-luna-decisions"); ok {
		t.Fatal("preset granted Decisions")
	}
	status := 200
	m.SetRoundTripperProvider(copilotAccountTransport(func(auth *coreauth.Auth) http.RoundTripper {
		return copilotCatalogTransport(func(req *http.Request) (*http.Response, error) {
			if auth.ID != a.ID || req.Header.Get("Authorization") != "Bearer fixture" || req.URL.Host != "api.business.githubcopilot.com" || req.Header.Get("Copilot-Integration-Id") == "" {
				t.Fatal("incorrect identity")
			}
			body := `{"data":[{"id":"gpt-6-luna","supported_endpoints":["/responses"]},{"id":"gpt-6-sol","policy":{"state":"disabled"}},{"id":"claude-opus-5","model_picker_enabled":false}]}`
			if req.URL.Path == "/meta" {
				body = `{"auto":{"tiers":[{"id":"balance","enabled":true}]}}`
			} else if req.URL.Path != "/models" {
				t.Fatal(req.URL)
			}
			return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
		})
	}))
	fetch := func(a *coreauth.Auth) error {
		return r.fetch(&copilotCatalogJob{auth: a, identity: copilotCatalogIdentityFor(a), ctx: t.Context()})
	}
	if err := fetch(a); err != nil {
		t.Fatal(err)
	}
	current, _ := m.GetByID(a.ID)
	s.publishCopilotModels(t.Context(), current)
	for _, id := range []string{"copilot/gpt-6-luna", "test-luna", "copilot/fusion-standard"} {
		if !GlobalModelRegistry().ClientSupportsModel(a.ID, id) {
			t.Fatalf("missing %s", id)
		}
	}
	for _, id := range []string{"gpt-6-luna", "copilot/gpt-6-sol", "copilot/claude-opus-5", "copilot/fusion-max"} {
		if GlobalModelRegistry().ClientSupportsModel(a.ID, id) {
			t.Fatalf("unexpected %s", id)
		}
	}
	if err := fetch(a); !errors.Is(err, errCopilotCatalogSuperseded) {
		t.Fatalf("late result %v", err)
	}
	status = 503
	if err := fetch(current); err == nil {
		t.Fatal("expected failure")
	}
	retained, _ := m.GetByID(a.ID)
	if retained.CopilotCatalog != current.CopilotCatalog || retained.ActiveCopilotCatalog(time.Now().Add(copilot.CatalogMaxAge)) != nil {
		t.Fatal("invalid TTL")
	}
	status = 403
	if err := fetch(current); err != nil {
		t.Fatal(err)
	}
	revoked, _ := m.GetByID(a.ID)
	s.publishCopilotModels(t.Context(), revoked)
	if revoked.ActiveCopilotCatalog(time.Now()) != nil || GlobalModelRegistry().ClientSupportsModel(a.ID, "test-luna") {
		t.Fatal("retained revoked grant")
	}
}
