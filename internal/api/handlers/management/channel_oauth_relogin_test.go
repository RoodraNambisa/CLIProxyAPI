package management

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/meta"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestChannelOAuthReloginPreservesPolicy(t *testing.T) {
	for _, provider := range []string{"devin", "meta", "copilot"} {
		for _, mode := range []string{"default", "temporary", "save"} {
			t.Run(provider+"/"+mode, func(t *testing.T) {
				dir := t.TempDir()
				store := sdkAuth.NewFileTokenStore()
				store.SetBaseDir(dir)
				m := auth.NewManager(store, nil, nil)
				h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: dir}, m)
				h.tokenStore = store
				id := provider + "-fixture.json"
				incoming := &auth.Auth{ID: id, FileName: id, Provider: provider, Status: auth.StatusActive, Metadata: map[string]any{"type": provider, "access_token": "new-access"}}
				switch provider {
				case "meta":
					incoming = sdkAuth.MetaAuthRecord(&meta.MetaAuthBundle{}, &meta.MetaTokenStorage{Email: "demo@example.invalid", AccessToken: "new-access", DCAToken: "new-grant"})
					id = incoming.ID
				case "devin":
					incoming.Metadata["user_id"] = "devin-id"
					incoming.Metadata["api_key"] = "new-key"
				case "copilot":
					incoming.Metadata["account_id"] = "73"
					incoming.Metadata["refresh_token"] = "new-refresh"
				}
				prev := &auth.Auth{ID: id, Provider: provider, FileName: id, ProxyURL: "direct", Prefix: "team", Disabled: true, Status: auth.StatusDisabled, Metadata: map[string]any{
					"type": provider, "account_id": "73", "user_id": "devin-id", "email": "demo@example.invalid",
					"access_token": "old-access", "disabled": true, "priority": float64(6), "prefix": "team", "proxy_url": "direct", "note": "keep",
					"excluded_models": []any{"blocked"}, "weight": float64(2), "routing_alias": "team-route",
				}}
				if provider == "meta" {
					prev.Metadata["api_key"] = "expired-mint"
					prev.Metadata["subs_tier_id"] = "stale"
				}
				file := filepath.Join(dir, id)
				if err := os.WriteFile(file, mustChannelJSON(t, prev.Metadata), 0600); err != nil {
					t.Fatal(err)
				}
				if _, err := m.Register(auth.WithSkipPersist(t.Context()), prev); err != nil {
					t.Fatal(err)
				}
				ctx := t.Context()
				if mode != "default" {
					ctx = context.WithValue(ctx, loginProxyKey{}, loginProxy{URL: "http://proxy.invalid:8080", Save: mode == "save"})
				}
				if provider == "devin" {
					state := "devin-relogin-" + mode
					RegisterOAuthSession(state, provider)
					t.Cleanup(func() { CancelOAuthSession(state) })
					cb := filepath.Join(dir, ".oauth-devin-"+state+".oauth")
					if err := os.WriteFile(cb, mustChannelJSON(t, map[string]any{"state": state, "code": "demo"}), 0600); err != nil {
						t.Fatal(err)
					}
					h.completeDevinOAuth(ctx, dir, state, "verifier", &fakeDevinOAuthService{create: func(context.Context, string) (*auth.Auth, error) { return incoming, nil }})
				} else {
					if provider == "copilot" && !h.preserveCopilotSettings(incoming) {
						t.Fatal("unexpected account conflict")
					}
					save := h.saveChannelOAuthRecord
					if provider == "copilot" {
						save = h.saveTokenRecord
					}
					if _, err := save(ctx, incoming); err != nil {
						t.Fatal(err)
					}
				}
				data, err := os.ReadFile(file)
				if err != nil {
					t.Fatal(err)
				}
				var saved map[string]any
				if err = json.Unmarshal(data, &saved); err != nil {
					t.Fatal(err)
				}
				if saved["access_token"] != "new-access" {
					t.Fatal("new login was not stored")
				}
				if saved["disabled"] != true || saved["priority"] != float64(6) || saved["prefix"] != "team" || saved["note"] != "keep" || saved["weight"] != float64(2) || saved["routing_alias"] != "team-route" || string(mustChannelJSON(t, saved["excluded_models"])) != `["blocked"]` {
					t.Fatal("re-login reset disabled state or routing controls")
				}
				want := "direct"
				if mode == "save" {
					want = "http://proxy.invalid:8080"
				}
				if saved["proxy_url"] != want {
					t.Fatal("login proxy replaced the wrong route")
				}
				if provider == "meta" && (saved["api_key"] != nil || saved["subs_tier_id"] != nil) {
					t.Fatal("restored stale subscription credentials")
				}
			})
		}
	}
}

func mustChannelJSON(t *testing.T, value any) []byte {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestChannelOAuthReloginBeforeWatcher(t *testing.T) {
	dir := t.TempDir()
	store := sdkAuth.NewFileTokenStore()
	store.SetBaseDir(dir)
	h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: dir}, nil)
	h.tokenStore = store
	const name = "devin-account.json"
	file := filepath.Join(dir, name)
	initial := []byte(`{"type":"devin","user_id":"one","disabled":true,"proxy_url":"direct","api_key":"old"}`)
	if err := os.WriteFile(file, initial, 0600); err != nil {
		t.Fatal(err)
	}
	login := func(user string) error {
		_, err := h.saveChannelOAuthRecord(t.Context(), &auth.Auth{Provider: "devin", ID: name, FileName: name, Metadata: map[string]any{"user_id": user, "api_key": "fresh", "type": "devin"}})
		return err
	}
	if err := login("two"); err == nil {
		t.Fatal("another identity overwrote the account")
	}
	if data, err := os.ReadFile(file); err != nil || string(data) != string(initial) {
		t.Fatal("conflict changed credential")
	}
	if err := login("one"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err = json.Unmarshal(data, &got); err != nil || got["api_key"] != "fresh" || got["disabled"] != true || got["proxy_url"] != "direct" {
		t.Fatal("lost settings before watcher publication")
	}
}
