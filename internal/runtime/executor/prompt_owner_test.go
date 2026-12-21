package executor

import (
	"context"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

func promptCaller(caller string) context.Context {
	g := &gin.Context{}
	g.Set("apiKey", caller)
	return context.WithValue(context.Background(), "gin", g)
}

func TestPromptCacheFirstTurnConverges(t *testing.T) {
	var runtime SessionRuntime
	defer runtime.Close()
	e := runtime.Codex(nil).httpExec
	const workers = 32
	for round := range 12 {
		req := core.Request{Model: "model", Payload: []byte(`{"metadata":{"user_id":"shared"}}`)}
		req.Model += string(rune('a' + round))
		ctx := promptCaller("client")
		keys := make([]string, workers)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range workers {
			wg.Go(func() {
				<-start
				body, _, err := e.applyCodexPromptCacheHeaders(ctx, "claude", req, core.Options{}, []byte("{}"))
				if err != nil {
					t.Error(err)
					return
				}
				keys[i] = gjson.GetBytes(body, "prompt_cache_key").String()
			})
		}
		close(start)
		wg.Wait()
		for _, got := range keys {
			if got == "" || got != keys[0] {
				t.Fatal("concurrent writers produced inconsistent prompt identities")
			}
		}
	}

}

func TestPromptCacheSeparatesDownstreamClients(t *testing.T) {
	var owner SessionRuntime
	defer owner.Close()
	e := owner.Codex(nil).httpExec
	req := core.Request{Model: "model", Payload: []byte(`{"metadata":{"user_id":"same"}}`)}
	read := func(caller string) string {
		r, _, _, err := e.cacheHelper(promptCaller(caller), "claude", "http://localhost", nil, req, core.Options{}, nil, []byte("{}"), false)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		return r.Header.Get("Session-Id")
	}
	if got := read("one"); got == "" || got == read("two") {
		t.Fatal("caller-scoped prompt identities not separated")
	}
}

func TestPromptCacheReuseAcrossHTTPWebsocketAndReload(t *testing.T) {
	var owner, peer SessionRuntime
	defer owner.Close()
	defer peer.Close()
	req := core.Request{Model: "m", Payload: []byte(`{"metadata":{"user_id":"same"}}`)}
	ctx := promptCaller("same")
	r, _, _, err := owner.Codex(nil).httpExec.cacheHelper(ctx, "claude", "http://localhost", nil, req, core.Options{}, nil, []byte("{}"), false)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	ws := func(rt *SessionRuntime) string {
		payload, _, err := rt.Codex(nil).wsExec.applyCodexPromptCacheHeaders(ctx, "claude", req, core.Options{}, []byte("{}"))
		if err != nil {
			t.Fatal(err)
		}
		return gjson.GetBytes(payload, "prompt_cache_key").String()
	}
	if id := r.Header.Get("Session-Id"); id == "" || ws(&owner) != id || ws(&peer) == id {
		t.Fatal("prompt continuity and isolation")
	}
}
