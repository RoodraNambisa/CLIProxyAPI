package loginrecord

import (
	"reflect"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/antigravity"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/claude"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/kimi"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/xai"
)

func TestVerifiedLoginRecords(t *testing.T) {
	const email = "fixture@example.com"
	now := time.UnixMilli(1234567890000).In(time.FixedZone("fixture", 2*3600))
	t.Run("claude", func(t *testing.T) {
		token := &claude.ClaudeTokenStorage{Email: email, AccessToken: "fixture"}
		a := Claude(token)
		if a == nil || a.ID != "claude-"+email+".json" || a.FileName != a.ID || a.Provider != "claude" ||
			a.Storage != token || !reflect.DeepEqual(a.Metadata, map[string]any{"email": email}) {
			t.Fatal("unexpected Claude identity or metadata")
		}
	})
	t.Run("kimi", func(t *testing.T) {
		client := &kimi.KimiAuth{}
		storage := client.CreateTokenStorage(&kimi.KimiAuthBundle{
			TokenData: &kimi.KimiTokenData{AccessToken: "fixture", ExpiresAt: 3600}, DeviceID: " device ",
		})
		a := Kimi(storage, now)
		if a == nil || a.ID != "kimi-1234567890000.json" || a.FileName != a.ID || a.Provider != "kimi" ||
			a.Storage != storage || a.Label != "Kimi User" || a.Metadata["timestamp"] != now.UnixMilli() ||
			a.Metadata["expired"] != "1970-01-01T01:00:00Z" || a.Metadata["device_id"] != "device" {
			t.Fatal("unexpected Kimi time or device")
		}
		b := Kimi(&kimi.KimiTokenStorage{AccessToken: "fixture"}, now)
		for _, key := range []string{"device_id", "expired"} {
			if _, exists := b.Metadata[key]; exists {
				t.Fatalf("unavailable field %s must stay absent", key)
			}
		}
	})
	t.Run("antigravity", func(t *testing.T) {
		token := &antigravity.TokenResponse{AccessToken: "fixture", ExpiresIn: 3600}
		a := Antigravity(token, email, " test ", now)
		if a == nil || a.ID != antigravity.CredentialFileName(email) || a.FileName != a.ID ||
			a.Provider != "antigravity" || a.Label != email || a.Storage != nil ||
			a.Metadata["project_id"] != "test" || a.Metadata["timestamp"] != now.UnixMilli() ||
			a.Metadata["expired"] != now.Add(time.Hour).Format(time.RFC3339) {
			t.Fatal("unexpected Antigravity account or clock")
		}
	})
	t.Run("xai", func(t *testing.T) {
		token := &xai.TokenStorage{AccessToken: "fixture", Subject: "test", BaseURL: "https://example.invalid"}
		a := XAI(token)
		if a == nil || a.Provider != "xai" || a.ID != xai.CredentialFileName("", "test") ||
			a.FileName != a.ID || a.Label != "xAI" || a.Storage != token || a.Metadata["sub"] != "test" ||
			a.Attributes["base_url"] != token.BaseURL || a.Metadata["using_api"] != false ||
			a.Attributes["websockets"] != "false" {
			t.Fatal("unexpected xAI routing defaults")
		}
		a.Metadata["sub"], a.Attributes["base_url"] = "changed", "changed"
		b := XAI(token)
		if b.Metadata["sub"] != "test" || b.Attributes["base_url"] != token.BaseURL {
			t.Fatal("login records shared a mutable map")
		}
	})
}

func TestMissingLoginData(t *testing.T) {
	now := time.Unix(1, 0)
	client := &kimi.KimiAuth{}
	if Claude(nil) != nil || Claude(&claude.ClaudeTokenStorage{Email: " "}) != nil ||
		XAI(nil) != nil || XAI(&xai.TokenStorage{}) != nil ||
		Kimi(client.CreateTokenStorage(nil), now) != nil || Kimi(client.CreateTokenStorage(&kimi.KimiAuthBundle{}), now) != nil ||
		Kimi(&kimi.KimiTokenStorage{}, now) != nil ||
		Antigravity(&antigravity.TokenResponse{AccessToken: "fixture"}, "fixture@example.com", " ", now) != nil ||
		Antigravity(nil, "", "", now) != nil {
		t.Fatal("incomplete login produced a credential")
	}
}
