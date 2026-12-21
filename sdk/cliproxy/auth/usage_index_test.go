package auth

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	metaauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/meta"
)

func TestUsageAuthInfosExcludeCredentialSecrets(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	t.Cleanup(manager.TrafficController().Close)
	auth := &Auth{
		ID:       "api-key-auth",
		Provider: "openai",
		FileName: "api-key.json",
		Status:   StatusActive,
		Attributes: map[string]string{
			"api_key":       "secret-api-key",
			"session_token": "secret-session",
		},
		Metadata: map[string]any{
			"access_token": "secret-access-token",
		},
	}
	authIndex := auth.EnsureIndex()
	if _, err := manager.Register(WithSkipPersist(context.Background()), auth); err != nil {
		t.Fatal(err)
	}

	items := manager.ListUsageAuthInfos()
	if len(items) != 1 {
		t.Fatalf("items len = %d, want 1", len(items))
	}
	if items[0].AuthIndex != authIndex || items[0].AccountType != "api_key" || items[0].Account != "" {
		t.Fatalf("usage auth info = %+v, want index and redacted API key", items[0])
	}
	if got, ok := manager.UsageAuthInfoByIndex(authIndex); !ok || got != items[0] {
		t.Fatalf("UsageAuthInfoByIndex() = %+v, %v; want %+v", got, ok, items[0])
	}
}

func TestUsageAuthInfoSearchMetadata(t *testing.T) {
	a := &Auth{
		ID: "channel-a", Provider: "fixture", Label: "Team / 1",
		Attributes: map[string]string{
			"api_key":            "synthetic-private-key",
			"config_id":          "  config/alpha ",
			"config_parent_id":   " parent/beta ",
			"config_parent_name": "  Parent Team ",
		},
	}
	info := usageAuthInfoLocked(a, " aabbccddeeff0011 ")
	if info.ConfigID != "config/alpha" || info.ParentID != "parent/beta" || info.ParentName != "Parent Team" {
		t.Fatal("search metadata was not preserved")
	}
	if info.ID != a.ID || info.Name != a.ID || info.Label != a.Label || info.AuthIndex != "aabbccddeeff0011" {
		t.Fatal("ordinary credential identity changed")
	}
	data, err := json.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"ConfigID", "ParentID", "ParentName", info.ConfigID, info.ParentID, info.ParentName} {
		if strings.Contains(string(data), field) {
			t.Fatal("search-only metadata appeared in JSON")
		}
	}
}

func TestUsageAuthInfoExcludesOwnMaterialFromEveryDisplayField(t *testing.T) {
	const index = "1234abcdef123456"
	const key, other = "fixture-private-orchid", "fixture-metadata-lime"
	a := &Auth{
		ID: "id-" + key, Provider: "provider-" + other, FileName: key + ".json",
		Label: "Team " + key + " / 1", Status: Status(other),
		Attributes: map[string]string{
			"api_key": "  " + key + "  ", "config_id": "prefix-" + key,
			"config_parent_id": other, "config_parent_name": "  Team " + key,
		},
		// AccountInfo prefers an email over the API key on mixed credentials.
		Metadata: map[string]any{"api_key": other, "email": key + "@example.invalid"},
	}
	info := usageAuthInfoLocked(a, index)
	hidden := usageSourceID(key + "@example.invalid")
	if info != (UsageAuthInfo{AuthIndex: index, AccountType: "oauth", SourceWithheld: true,
		protected: usageSourceIDs{usageSourceID(key), usageSourceID(other), 0, hidden, hidden}}) {
		t.Fatal("a display or search field retained the credential's own material")
	}
	if data, err := json.Marshal(info); err != nil || strings.Contains(string(data), "SourceWithheld") ||
		strings.Contains(string(data), "protected") || strings.Contains(string(data), key) || strings.Contains(string(data), other) {
		t.Fatal("internal source policy appeared in the usage projection")
	}
	if a.Label != "Team "+key+" / 1" || a.Attributes["config_parent_id"] != other || a.Metadata["email"] != key+"@example.invalid" {
		t.Fatal("projection modified the credential")
	}
}

func TestUsageAuthInfoProtectsMetaDCAToken(t *testing.T) {
	const token = "dca:synthetic-orchid-leaf"
	for _, field := range []string{"attributes", "metadata", "storage"} {
		t.Run(field, func(t *testing.T) {
			a := &Auth{
				ID: "safe-id", Provider: "meta", FileName: "copy-" + token + ".json",
				Label:      "Team " + token,
				Attributes: map[string]string{"config_parent_name": "parent/" + token},
				Metadata:   map[string]any{"auth_kind": "oauth", "access_token": "synthetic-minted", "email": token + "@example.invalid"},
			}
			switch field {
			case "attributes":
				a.Attributes["dca_token"] = token
			case "metadata":
				a.Metadata["dca_token"] = token
			case "storage":
				a.Storage = &metaauth.MetaTokenStorage{DCAToken: token}
			}
			info := usageAuthInfoLocked(a, "1234abcdef123456")
			if info.Label != "" || info.ParentName != "" || info.Email != "" || info.Account != "" ||
				!info.SourceWithheld || info.Name != a.ID || info.Provider != "meta" {
				t.Fatal("DCA material survived in the usage projection or safe metadata was lost")
			}
			if a.AllowsUsageAccountSource(token+"@example.invalid", "") || a.OAuthRefreshTarget(a.FileName).Name != a.ID {
				t.Fatal("account or refresh projection exposed DCA material")
			}
		})
	}
}

func TestUsageAuthInfoDistinguishesMissingAndWithheldSource(t *testing.T) {
	const source = "demo+orchid@example.invalid"
	a := &Auth{Provider: "copilot", Metadata: map[string]any{"session_token": " orchid ", "cookie": " "}}
	if info := usageAuthInfoLocked(a, "index"); info.SourceWithheld || a.AllowsUsageAccountSource(" ", "") {
		t.Fatal("an absent account is not a redacted account")
	}
	a.Metadata["username"] = source
	if info := usageAuthInfoLocked(a, "index"); !info.SourceWithheld || a.AllowsUsageAccountSource(source, "") {
		t.Fatal("account and reporter disagree on a protected username")
	}
	a.Metadata["session_token"] = "different"
	a.Label = "hidden-different-label"
	if info := usageAuthInfoLocked(a, "index"); info.SourceWithheld || info.Label != "" || !a.AllowsUsageAccountSource(source, "") {
		t.Fatal("a hidden label should not disable a safe account source")
	}
}

func TestUsageAuthInfoCatalogPreservesRuntimeLookup(t *testing.T) {
	const key = "fixture-private-cascade"
	m := NewManager(nil, nil, nil)
	t.Cleanup(m.TrafficController().Close)
	a := &Auth{
		ID: "fixture-" + key, Provider: "fixture", Label: key,
		Attributes: map[string]string{"api_key": key, "email": key, "config_id": "safe-channel"},
	}
	index := a.EnsureIndex()
	if _, err := m.Register(WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	_, snapshot := m.UsageAuthCatalogSnapshot()
	items := m.ListUsageAuthInfos()
	info, ok := m.UsageAuthInfoByIndex(index)
	if !ok || len(items) != 1 || len(snapshot) != 1 || items[0] != info || snapshot[0] != info {
		t.Fatal("the usage catalog projections disagree")
	}
	if info.ID != "" || info.Name != "" || info.Label != "" || info.Account != "" || info.Email != "" || info.AuthIndex != index || info.ConfigID != "safe-channel" || info.AccountType != "api_key" {
		t.Fatal("unexpected projection of an API key credential")
	}
	actual, ok := m.GetByID(a.ID)
	if !ok || actual.Index != index || actual.ID != a.ID || actual.Attributes["api_key"] != key || actual.Label != key {
		t.Fatal("real credential lookup or key changed")
	}
}

func TestUsageAuthInfoHiddenIDDoesNotChangeIndexOwner(t *testing.T) {
	const index = "1234abcdef123456"
	m := &Manager{
		credentials: credentialDirectory{indexes: credentialIndexes{byIndex: map[string]map[string]struct{}{index: {"a-safe": {}, "z-private": {}}},
			usage: map[string]UsageAuthInfo{
				"a-safe":    {AuthIndex: index, ID: "a-safe", Label: "first"},
				"z-private": {AuthIndex: index, Label: "second"},
			}}},
	}
	for range 32 {
		if got, ok := m.UsageAuthInfoByIndex(index); !ok || got.Label != "first" {
			t.Fatal("lookup used a withheld display ID to select the index owner")
		}
	}
}

func TestUsageSourceCacheSnapshots(t *testing.T) {
	const oldKey = "fixture-original@example.invalid"
	const nextKey = "fixture-replacement@example.invalid"
	ctx := WithSkipPersist(t.Context())
	newManager := func(key string) (*Manager, *Auth) {
		t.Helper()
		m := NewManager(nil, nil, nil)
		t.Cleanup(m.TrafficController().Close)
		a, err := m.Register(ctx, &Auth{
			ID: "fixture", Provider: "fixture", Label: "shared label",
			Attributes: map[string]string{"api_key": key, "config_usage_index": "1234567890abcdef"},
		})
		if err != nil {
			t.Fatal(err)
		}
		return m, a
	}
	var cache UsageSourceCache
	m, a := newManager(oldKey)
	other, _ := newManager(nextKey)
	first, err := cache.Matcher(ctx, m)
	if err != nil || first == nil || !first("  "+oldKey+" ") || first("shared label") || first("prefix-"+oldKey) {
		t.Fatal("expected only the exact upstream source to be protected")
	}

	// Switching managers at the same catalog revision must not reuse a
	// matcher. Readers of an earlier page retain their immutable snapshot.
	var group sync.WaitGroup
	for _, item := range []struct {
		manager     *Manager
		want, other string
	}{{m, oldKey, nextKey}, {other, nextKey, oldKey}} {
		group.Go(func() {
			for range 16 {
				match, err := cache.Matcher(ctx, item.manager)
				if err != nil || match == nil || !match(item.want) || match(item.other) {
					t.Error("source policy crossed manager boundaries")
					return
				}
			}
		})
	}
	group.Wait()
	a.Attributes["api_key"] = nextKey
	if _, err := m.Update(ctx, a); err != nil {
		t.Fatal(err)
	}
	updated, err := cache.Matcher(ctx, m)
	if err != nil || updated == nil || !updated(nextKey) || updated(oldKey) || first(nextKey) || !first(oldKey) {
		t.Fatal("key rotation mutated an existing snapshot or retained a stale source")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := cache.Matcher(canceled, m); !errors.Is(err, context.Canceled) {
		t.Fatal("cached matcher ignored cancellation")
	}
	if err := m.Delete(ctx, a.ID); err != nil {
		t.Fatal(err)
	}
	if match, err := cache.Matcher(ctx, m); err != nil || match != nil {
		t.Fatal("retired source remained in the current manager snapshot")
	}
}
