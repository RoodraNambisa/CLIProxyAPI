package executor

import (
	"fmt"
	"testing"

	web "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestWebCredentialSnapshotDoesNotShareMutableFields(t *testing.T) {
	source := &web.Credential{
		Type:                web.Provider,
		ImageQuotaRemaining: new(7), Cookies: []web.Cookie{{Name: "example"}},
		BrowserEnvironment: &web.BrowserEnvironmentIdentity{CatalogID: "original"},
		WebAuthn:           &web.WebAuthnCredential{Transports: []string{"internal"}},
	}
	snapshot := source.Clone()
	*snapshot.ImageQuotaRemaining = 1
	snapshot.Cookies[0].Name = "changed"
	snapshot.BrowserEnvironment.CatalogID = "changed"
	snapshot.WebAuthn.Transports[0] = "changed"
	if *source.ImageQuotaRemaining != 7 || source.Cookies[0].Name != "example" || source.BrowserEnvironment.CatalogID != "original" || source.WebAuthn.Transports[0] != "internal" {
		t.Fatal("credential snapshot changed its source")
	}
}

func TestWebCredentialProjectionDoesNotMutateInput(t *testing.T) {
	c := &web.Credential{Type: web.Provider, CredentialUID: "example", ImageQuotaRemaining: new(0)}
	m := map[string]any{"custom": "preserve"}
	c.ApplyToMetadata(m)
	if c.Persona.Profile != "" || c.BrowserEnvironment != nil {
		t.Fatal("metadata projection changed the credential")
	}
	if m["custom"] != "preserve" || m["image_quota_remaining"] != 0 || m["persona"] == nil {
		t.Fatal("incomplete projection")
	}
}

func TestWebCloneRetainsIndependentRequestRules(t *testing.T) {
	rules := []any{map[string]any{"action": "original"}}
	a := &coreauth.Auth{ID: "example", Provider: web.Provider, Metadata: map[string]any{"type": web.Provider, "request_scoped_errors": rules}}
	clone := cloneChatGPTWebAuth(a)
	clone.Metadata["request_scoped_errors"].([]any)[0].(map[string]any)["action"] = "changed"
	if rules[0].(map[string]any)["action"] != "original" {
		t.Fatal("reprojection replaced the independent rule set")
	}
}

func BenchmarkWebCredentialProjection(b *testing.B) {
	for _, count := range []int{0, 64, 512} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			c := &web.Credential{Type: web.Provider, CredentialUID: "example", Cookies: make([]web.Cookie, count)}
			for i := range c.Cookies {
				c.Cookies[i].Name = "example"
			}
			auth := &coreauth.Auth{Provider: web.Provider, Metadata: map[string]any{"custom": "preserve"}}
			b.ReportAllocs()
			for b.Loop() {
				if result := applyChatGPTWebCredential(auth, c); result.Metadata["custom"] != "preserve" {
					b.Fatal("lost custom field")
				}
			}
		})
	}
}
