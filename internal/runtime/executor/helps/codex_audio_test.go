package helps

import (
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"testing"
)

func TestResponsesAudioRouting(t *testing.T) {
	key := &auth.Auth{Attributes: map[string]string{"auth_kind": "apikey"}}
	for base, want := range map[string]bool{
		"https://api.openai.com/v1": true, "https://EU.api.openai.com:443/v1": true, "https://chatgpt.com/backend-api/codex": true,
		"https://api.openai.com.invalid/v1": false, "https://notapi.openai.com/": false, "https://a.b.api.openai.com": false,
		"https://-.api.openai.com": false, "https://api.openai.com@invalid.test": false, "https://invalid.test/?api.openai.com": false,
	} {
		if UsesResponsesAudio(key, base) != want {
			t.Errorf("route %q", base)
		}
	}
	if !UsesResponsesAudio(&auth.Auth{Provider: "codex"}, "https://gateway.invalid/") {
		t.Error("lost OAuth contract")
	}
}
