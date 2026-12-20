package helps

import (
	"testing"

	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageAccountSourceExcludesCredentialMaterial(t *testing.T) {
	const secret = "fixture-orchid-leaf"
	const source = "team+" + secret + "@example.invalid"
	for _, field := range []string{"api_key", "access_token", "refresh_token", "id_token", "session_token", "cookie", "session_cookie"} {
		for _, location := range []string{"attributes", "metadata"} {
			t.Run(location+"/"+field, func(t *testing.T) {
				a := &cliproxyauth.Auth{
					ID: "synthetic", Provider: "fixture",
					Attributes: map[string]string{}, Metadata: map[string]any{"email": source},
				}
				if location == "attributes" {
					a.Attributes[field] = " " + secret + " "
				} else {
					a.Metadata[field] = " " + secret + " "
				}
				r := NewUsageReporter(t.Context(), a.Provider, "model", a)
				for _, row := range []usage.Record{r.buildRecord(usage.Detail{}, false), r.buildRecordForModel("aux", usage.Detail{}, false)} {
					if row.Source != source || row.SourceIsAccount {
						t.Fatal("a protected source must retain exact identity without account evidence")
					}
				}
			})
		}
	}
	// Copilot uses its account identifier first and falls back to the email.
	for _, field := range []string{"username", "email"} {
		a := &cliproxyauth.Auth{Provider: "copilot", Metadata: map[string]any{field: source, "session_cookie": secret}}
		if _, account := resolveUsageSource(a, ""); account {
			t.Fatalf("protected %s classified as an account", field)
		}
		a.Metadata["session_cookie"] = "different-material"
		if value, account := resolveUsageSource(a, ""); !account || value != source {
			t.Fatalf("safe %s lost its account identity", field)
		}
		if _, account := resolveUsageSource(a, secret); account {
			t.Fatalf("caller key in %s classified as an account", field)
		}
	}
}

func TestUsageAccountSourcePreservesFallbacks(t *testing.T) {
	for _, tc := range []struct {
		name string
		auth *cliproxyauth.Auth
		want string
	}{
		{"vertex project ID", &cliproxyauth.Auth{Provider: "vertex", Metadata: map[string]any{"project_id": " project-a ", "email": "safe@example.invalid"}}, "project-a"},
		{"vertex project", &cliproxyauth.Auth{Provider: "vertex", Metadata: map[string]any{"project": "project-b"}}, "project-b"},
		{"key fallback", &cliproxyauth.Auth{Provider: "copilot", Attributes: map[string]string{"api_key": "fixture-value"}}, "fixture-value"},
		{"no source", nil, ""},
	} {
		if got, account := resolveUsageSource(tc.auth, ""); got != tc.want || account {
			t.Errorf("%s: unexpected non-account source", tc.name)
		}
	}
}
