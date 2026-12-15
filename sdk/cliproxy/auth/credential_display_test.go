package auth

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestCredentialDisplayExcludesSecretsAndPaths(t *testing.T) {
	m := NewManager(nil, nil, nil)
	for i, a := range []*Auth{
		{ID: "internal-a", Provider: "codex", Label: "test-private-material", Attributes: map[string]string{"config_id": "c", "api_key": "private-material", "config_parent_name": "Parent", "priority": "-4"}},
		{ID: "internal-b", Provider: "codex", Label: "/private/location/file.json", FileName: "/private/location/file.json", Metadata: map[string]any{"email": "user@example.test", "access_token": "private-token"}},
		{ID: "internal-c", Provider: "codex", Label: "Office-apikey", Attributes: map[string]string{"config_id": "b", "api_key": "private-key"}},
	} {
		got, err := m.Register(WithSkipPersist(t.Context()), a)
		if err != nil {
			t.Fatal(err)
		}
		d, ok := m.CredentialDisplayByIndex(got.Index)
		if !ok || d.Name != []string{"Parent", "user@example.test", "Office-apikey"}[i] || i == 1 && d.File != "file.json" {
			t.Fatalf("unexpected name for %d: %+v", i, d)
		}
		data, _ := json.Marshal(d)
		if strings.Contains(string(data), "private") || strings.Contains(string(data), "internal-") {
			t.Fatal("unexpected credential material")
		}
		if p, ok := m.CredentialPriorityByIndex(got.Index); !ok || p != d.Priority {
			t.Fatal("priority mismatch")
		}
	}
}

func TestCredentialDisplayRejectsAmbiguousUnbind(t *testing.T) {
	selector := NewSessionAffinitySelector(nil)
	t.Cleanup(selector.Stop)
	m := NewManager(nil, selector, nil)
	for _, id := range []string{"a", "b"} {
		_, err := m.Register(WithSkipPersist(t.Context()), &Auth{ID: id, Provider: "codex", Label: "Studio", Attributes: map[string]string{"config_usage_index": "collision", "priority": "3"}})
		if err != nil {
			t.Fatal(err)
		}
		selector.BindSession(t.Context(), "codex", "demo", core.Options{Headers: http.Header{"Session-Id": {"demo-" + id}}}, id)
	}
	if _, found := m.CredentialDisplayByIndex("collision"); found {
		t.Fatal("ambiguous label")
	}
	if _, found := m.CredentialPriorityByIndex("collision"); found {
		t.Fatal("ambiguous priority")
	}
	if n := m.UnbindSession("", "collision"); n != 0 {
		t.Fatalf("removed %d", n)
	}
	rows, enabled := m.SessionBindings("collision")
	if !enabled || len(rows) != 2 {
		t.Fatal("lost active bindings")
	}
	if m.UnbindSession(rows[0].SessionID, "") != 1 {
		t.Fatal("exact handle must still work")
	}
	rows, _ = m.SessionBindings("collision")
	if len(rows) != 1 {
		t.Fatal("removed wrong account")
	}
}
