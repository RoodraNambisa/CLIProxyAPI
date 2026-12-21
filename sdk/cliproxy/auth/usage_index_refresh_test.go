package auth

import (
	"encoding/json"
	"testing"
)

func TestSnapshotOAuthRefreshTargets(t *testing.T) {
	const material = "synthetic-private-leaf"
	m := &Manager{credentials: newCredentialDirectory()}
	for _, a := range []*Auth{
		{ID: "key", Provider: "fixture", Attributes: map[string]string{"api_key": material}},
		// The display provider is withheld, but this provider must still be excluded.
		{ID: "browser", Provider: "chatgpt-web", Metadata: map[string]any{"cookie": "web"}},
		{ID: "a-" + material, FileName: "safe.json", Provider: "fixture", instanceID: "instance-a", Attributes: map[string]string{"refresh_token": material}},
		{ID: "b-visible", FileName: material + ".json", Provider: "fixture", instanceID: "instance-b", Metadata: map[string]any{"access_token": material}},
	} {
		m.credentials.records[a.ID] = a
		m.credentials.indexes.usage[a.ID] = usageAuthInfoLocked(a, "same-index")
	}
	targets := m.SnapshotOAuthRefreshTargets()
	if len(targets) != 2 || targets[0].ID != "a-"+material || targets[1].ID != "b-visible" {
		t.Fatal("refresh targets lost runtime identity or included an excluded provider")
	}
	for _, target := range targets {
		a := m.credentials.records[target.ID]
		if target.InstanceID != a.RuntimeInstanceID() || a.OAuthRefreshTarget(a.FileName) != target {
			t.Fatal("individual and bulk file targets disagree")
		}
	}
	data, err := json.Marshal(targets)
	if err != nil || string(data) != `[{"name":"safe.json"},{"name":"b-visible"}]` {
		t.Fatal("only redacted display names should be serializable")
	}
}
