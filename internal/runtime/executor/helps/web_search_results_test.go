package helps

import (
	"bytes"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestSearchReplayBoundsAndIsolation(t *testing.T) {
	cfg := &config.Config{}
	cfg.Client.Codex.WebSearchResultCache = config.WebSearchResultCacheConfig{Enabled: true, Limit: 2}
	scope := func(id, caller, session, thread string) *WebSearchReplay {
		return standaloneClients.NewWebSearchReplay(t.Context(), cfg, &auth.Auth{ID: id, Provider: "codex"}, core.Request{Model: "m"}, core.Options{SourceFormat: translator.FormatOpenAIResponse, Headers: http.Header{"Session-Id": {session}, "Thread-Id": {thread}}, Metadata: map[string]any{core.CallerScopeMetadataKey: caller}})
	}
	r := scope("a", "client", "s", "thread")
	body := []byte(`{"input":[{"type":"web_search_call","id":"same","results":[]},{"type":"web_search_call","id":"same","results":[{"url":"own"}]},{"type":"web_search_call","id":"same"}]}`)
	save := func(id, value string) {
		r.Observe(t.Context(), []byte(`{"type":"response.output_item.done","item":{"type":"web_search_call","id":"`+id+`","results":[{"url":"`+value+`"}]}}`))
	}
	finish := func() { r.Observe(t.Context(), []byte(`{"type":"response.completed","response":{"output":[]}}`)) }
	save("same", "cached")
	if !bytes.Equal(r.Restore(body), body) {
		t.Fatal("uncommitted result replayed")
	}
	finish()
	out := r.Restore(body)
	if !gjson.ValidBytes(out) || bytes.Count(out, []byte("cached")) != 2 || gjson.GetBytes(out, "input.1.results.0.url").Str != "own" {
		t.Fatal(string(out))
	}
	for _, other := range []*WebSearchReplay{scope("b", "client", "s", "thread"), scope("a", "other", "s", "thread"), scope("a", "client", "s2", "thread"), scope("a", "client", "s", "peer"), scope("a", "client", "", "")} {
		if !bytes.Equal(other.Restore(body), body) {
			t.Fatal("scope leak")
		}
	}
	save("same", strings.Repeat("x", maxSearchResultBytes))
	finish()
	if !bytes.Equal(r.Restore(body), out) {
		t.Fatal("oversized result cached")
	}
	for _, id := range []string{"next", "last"} {
		save(id, id)
		finish()
	}
	if !bytes.Equal(r.Restore(body), body) {
		t.Fatal("oldest result not evicted")
	}
	var cache sessionValueCache
	defer cache.close()
	now := time.Now()
	key := [32]byte{1}
	cache.load(key, "value", false, now, time.Minute, 3, 8)
	if cache.load(key, "", false, now.Add(time.Minute), time.Minute, 3, 8) != "" || cache.bytes != 0 {
		t.Fatal("expired entry")
	}
	cache.load(key, "value", false, now, time.Minute, 3, 8)
	cache.load([32]byte{2}, "next", false, now, time.Minute, 3, 8)
	if cache.bytes != 4 || len(cache.entries) != 1 {
		t.Fatal("byte bound")
	}
}
