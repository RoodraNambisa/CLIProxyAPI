package helps

import (
	"bytes"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestCodexPromptCacheLookupKeyDoesNotRetainAPIKey(t *testing.T) {
	const caller = "test-downstream"
	first := promptCacheLookupKey(translator.FormatOpenAI, caller, "", "")
	if first != promptCacheLookupKey(translator.FormatOpenAI, caller, "", "") || bytes.Contains(first[:], []byte(caller)) {
		t.Fatal("unstable key or plaintext caller")
	}
	if promptCacheLookupKey(translator.FormatClaude, caller, "m-a", "b") == promptCacheLookupKey(translator.FormatClaude, caller, "m", "a-b") {
		t.Fatal("ambiguous model and user")
	}
}

func TestClientSessionStoreIsolation(t *testing.T) {
	var owner, peer ClientSessions
	defer owner.Close()
	defer peer.Close()
	cfg := &config.Config{}
	cfg.Client.Codex.WebSearchResultCache = config.WebSearchResultCacheConfig{Enabled: true, Limit: 2}
	cred := &auth.Auth{ID: "same", Provider: "codex"}
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Headers: http.Header{"Session_id": {"s"}}, Metadata: map[string]any{core.CallerScopeMetadataKey: "same"}}
	prepare := func(s *ClientSessions, start bool) bool {
		body := []byte(`{"client_metadata":{"cpa_session_instructions":"reuse"},"input":[]}`)
		if start {
			body = []byte(`{"client_metadata":{"cpa_session_instructions":"start"},"instructions":"fixture","input":"user"}`)
		}
		got, _, err := s.PrepareCodexSessionInstructions(t.Context(), cfg, cred, core.Request{Model: "m", Payload: body}, opts, body, true)
		return err == nil && bytes.Contains(got, []byte("fixture"))
	}
	if !prepare(&owner, true) || !prepare(&owner, false) || prepare(&peer, false) {
		t.Fatal("instruction scoping")
	}
	search := func(s *ClientSessions) *WebSearchReplay {
		return s.NewWebSearchReplay(t.Context(), cfg, cred, core.Request{Model: "m"}, opts)
	}
	r := search(&owner)
	item := []byte(`{"type":"response.output_item.done","item":{"type":"web_search_call","id":"same","results":[{"url":"fixture"}]}}`)
	last := []byte(`{"type":"response.completed","response":{"output":[]}}`)
	save := func() { r.Observe(t.Context(), item); r.Observe(t.Context(), last) }
	restored := func(s *ClientSessions) bool {
		return bytes.Contains(search(s).Restore([]byte(`{"input":[{"type":"web_search_call","id":"same"}]}`)), []byte("fixture"))
	}
	save()
	if !restored(&owner) || restored(&peer) {
		t.Fatal("search result scoping")
	}
	owner.Close()
	save()
	if prepare(&owner, false) || restored(&owner) {
		t.Fatal("closed session retained data")
	}
}

func TestIdleClientSessionDataExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s sessionValueCache
		defer s.close()
		now := time.Now()
		s.load([32]byte{1}, "a", false, now, 2*time.Hour, 3, 6)
		s.load([32]byte{2}, "b", false, now, time.Hour, 3, 6)
		time.Sleep(time.Hour)
		synctest.Wait()
		check := func(want int) {
			t.Helper()
			s.mu.Lock()
			defer s.mu.Unlock()
			if len(s.entries) != want || s.bytes != want || (s.timer != nil) != (want > 0) {
				t.Fatalf("stored=%d, bytes=%d, want=%d", len(s.entries), s.bytes, want)
			}
		}
		check(1)
		time.Sleep(time.Hour)
		synctest.Wait()
		check(0)
	})
}
