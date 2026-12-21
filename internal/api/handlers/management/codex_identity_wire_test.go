package management

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestCodexIdentityPreviewMatchesFinalRequest(t *testing.T) {
	type capture struct {
		headers http.Header
		body    []byte
	}
	sent := make(chan capture, 2)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		sent <- capture{r.Header.Clone(), body}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "data: "+`{"type":"response.completed","response":{"id":"resp_preview","status":"completed","output":[]}}`+"\n\n")
	}))
	defer upstream.Close()
	on, off := true, false
	cfg := &config.Config{Routing: config.RoutingConfig{PriorityOverrides: []config.RoutingPriorityOverride{
		{Priority: 5, Codex: &config.CodexIdentityOverride{IdentityConfuse: &on, RequireSessionAffinity: &off, PassthroughPromptCacheKey: &on}},
	}}}
	m := auth.NewManager(nil, nil, nil)
	m.SetConfig(cfg)
	h := &Handler{settings: configurationStore{draft: cfg}, authManager: m}
	exec := executor.NewCodexExecutor(cfg)
	const body = `{"model":"gpt-5.4","prompt_cache_key":"stable","client_metadata":{"session_id":"pinned","thread_id":"client","x-codex-window-id":"client:3"},"input":"hello"}`
	for _, priority := range []string{"5", "1"} {
		a, err := m.Register(auth.WithSkipPersist(t.Context()), &auth.Auth{ID: t.Name() + priority, Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{
			"priority": priority, "api_key": "fixture", "base_url": upstream.URL, "header:X-Codex-Exclude": "credential",
		}})
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/preview", strings.NewReader(`{"auth_index":"`+a.Index+`"}`))
		h.PreviewCodexIdentityPolicy(c)
		preview := gjson.ParseBytes(w.Body.Bytes())
		enabled := priority == "5"
		protected := preview.Get("protected_fields.#").Int() == 2
		if w.Code != http.StatusOK || preview.Get("policy.identity-confuse-effective").Bool() != enabled || protected != enabled || len(sent) != 0 {
			t.Fatal("invalid preview or unexpected upstream request")
		}
		headers := http.Header{"Thread-Id": {"client"}, "Session-Id": {"pinned"}, "X-Codex-Window-Id": {"client:3"}, "X-Codex-Exclude": {"ignored"}}
		_, err = exec.Execute(t.Context(), a, core.Request{Model: "gpt-5.4", Payload: []byte(body)}, core.Options{SourceFormat: translator.FormatOpenAIResponse, Headers: headers})
		if err != nil {
			t.Fatal(err)
		}
		got := <-sent
		thread := "client"
		if enabled {
			thread = helps.StableCodexIdentity(a.ID, "conversation", thread)
		}
		if got.headers.Get("Thread-Id") != thread || got.headers.Get("X-Codex-Window-Id") != thread+":3" || gjson.GetBytes(got.body, "client_metadata.thread_id").Str != thread || got.headers.Get("Session-Id") != "pinned" || gjson.GetBytes(got.body, "prompt_cache_key").Str != "stable" || got.headers.Get("X-Codex-Exclude") != "credential" {
			t.Errorf("wire identity diverged from priority %s preview or credential settings", priority)
		}
	}
}
