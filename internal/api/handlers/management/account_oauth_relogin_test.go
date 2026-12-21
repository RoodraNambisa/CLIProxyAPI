package management

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/googleultra"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestGoogleUltraAccountRelogin(t *testing.T) {
	_, key, err := googleultra.GenerateDPoPKey()
	if err != nil {
		t.Fatal(err)
	}
	runAccountRelogin(t, func() *auth.Auth {
		return sdkAuth.BuildGoogleUltraLoginAuth(
			&googleultra.TokenResponse{AccessToken: "new", RefreshToken: "rotated", ExpiresIn: 3600},
			key, &googleultra.Identity{Sub: "73", Email: "changed@example.invalid"},
		)
	})
}

func TestCopilotAccountRelogin(t *testing.T) {
	runAccountRelogin(t, func() *auth.Auth {
		return &auth.Auth{Provider: "copilot", ID: "copilot-73.json", FileName: "copilot-73.json", Metadata: map[string]any{
			"type": "copilot", "account_id": "73", "username": "octo", "access_token": "new", "refresh_token": "rotated",
			"base_url": "https://api.business.githubcopilot.com",
		}}
	})
}

func runAccountRelogin(t *testing.T, login func() *auth.Auth) {
	for _, source := range []string{"runtime", "unversioned", "disk"} {
		for _, mode := range []string{"default", "temporary", "save", "conflict", "changed"} {
			t.Run(source+"/"+mode, func(t *testing.T) {
				dir := t.TempDir()
				store := sdkAuth.NewFileTokenStore()
				store.SetBaseDir(dir)
				manager := auth.NewManager(store, nil, nil)
				h := &Handler{settings: configurationStore{draft: &config.Config{AuthDir: dir}}, tokenStore: store, authManager: manager}
				record := login()
				path := filepath.Join(dir, record.ID)
				meta := map[string]any{
					"type": record.Provider, "account_id": "73", "email": "old@example.invalid",
					"access_token": "old", "refresh_token": "old", "dpop": map[string]any{"nonce": "stale"},
					"disabled": true, "priority": float64(9), "weight": float64(3), "prefix": "team", "note": "keep",
					"proxy_url": "direct", "proxy_region": "us", "routing_alias": "team-route",
					"excluded_models": []any{"blocked"}, "model_aliases": []any{map[string]any{"name": "source", "alias": "local"}},
					auth.ProxyBindingMemoryKey: map[string]any{"pool": "fixture"},
					"headers":                  map[string]any{"X-Example": "custom"},
				}
				if mode == "conflict" {
					meta["account_id"] = "other"
				}
				raw := mustChannelJSON(t, meta)
				if err := os.WriteFile(path, raw, 0600); err != nil {
					t.Fatal(err)
				}
				if source == "unversioned" {
					prev := &auth.Auth{
						ID: record.ID, FileName: record.ID, Provider: record.Provider, Disabled: true, Status: auth.StatusDisabled,
						ProxyURL: "direct", Prefix: "team", Metadata: meta,
					}
					if _, err := manager.Register(auth.WithSkipPersist(t.Context()), prev); err != nil {
						t.Fatal(err)
					}
				}
				if source == "runtime" {
					if err := manager.Load(t.Context()); err != nil {
						t.Fatal(err)
					}
					if _, ok := manager.GetByID(record.ID); !ok {
						t.Fatal("missing original auth")
					}
				}
				ctx := t.Context()
				if mode == "temporary" || mode == "save" {
					ctx = context.WithValue(ctx, loginProxyKey{}, loginProxy{URL: "http://proxy.invalid:8080", Save: mode == "save"})
				}
				hooks := 0
				h.hooks.value.postAuth = func(_ context.Context, a *auth.Auth) error {
					hooks++
					if mode == "changed" {
						meta["note"] = "external edit"
						raw = mustChannelJSON(t, meta)
						return os.WriteFile(path, raw, 0600)
					}
					return nil
				}
				_, err := h.saveChannelOAuthRecord(ctx, record)
				data, readErr := os.ReadFile(path)
				if readErr != nil {
					t.Fatal(readErr)
				}
				current, found := manager.GetByID(record.ID)
				if mode == "changed" || mode == "conflict" {
					if err == nil || !bytes.Equal(raw, data) || found != (source != "disk") || found && current.Metadata["access_token"] != "old" {
						t.Fatalf("conflicting login changed file or runtime: err=%v", err)
					}
					return
				}
				if err != nil || hooks != 1 {
					t.Fatalf("save err=%v hooks=%d", err, hooks)
				}
				var saved map[string]any
				if err := json.Unmarshal(data, &saved); err != nil {
					t.Fatal(err)
				}
				wantProxy := "direct"
				if mode == "save" {
					wantProxy = "http://proxy.invalid:8080"
				}
				if saved["disabled"] != true || saved["prefix"] != "team" || saved["priority"] != float64(9) || saved["weight"] != float64(3) || saved["note"] != "keep" || saved["routing_alias"] != "team-route" || saved["model_aliases"] == nil || saved["excluded_models"] == nil || saved["headers"] == nil {
					t.Fatal("operator settings lost on disk")
				}
				if saved["proxy_url"] != wantProxy || (saved["proxy_region"] != nil) != (mode != "save") || (saved[auth.ProxyBindingMemoryKey] != nil) != (mode != "save") {
					t.Fatal("wrong inference proxy on disk")
				}
				if saved["access_token"] != "new" || saved["refresh_token"] != "rotated" || !bytes.Equal(mustChannelJSON(t, saved["dpop"]), mustChannelJSON(t, login().Metadata["dpop"])) {
					t.Fatal("stale login material")
				}
				if !found || !current.Disabled || current.Status != auth.StatusDisabled || current.ProxyURL != wantProxy || current.Prefix != "team" || current.Attributes["priority"] != "9" || current.Attributes["weight"] != "3" || current.Metadata["access_token"] != "new" || !auth.SourceHashMatchesBytes(current.Attributes[auth.SourceHashAttributeKey], data) {
					t.Fatal("runtime does not match committed file")
				}
			})
		}
	}
}
