package executor

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestCodexFailureScopeAndHints(t *testing.T) {
	for _, tc := range []struct {
		name, node        string
		status            int
		account, capacity bool
		seconds           int
	}{
		{"shared", `{"code":" SUBSCRIPTION_SHARING_USAGE_LIMIT_EXCEEDED ","resets_in_seconds":77}`, 429, true, false, 77},
		{"billing", `{"type":"insufficient_quota"}`, 429, true, false, 13},
		{"credit", `{"code":"credit_balance_exhausted"}`, 429, true, false, 13},
		{"model quota", `{"type":"usage_limit_reached","code":"turn_rate_limit_exceeded","resets_in_seconds":56}`, 429, false, false, 56},
		{"admission", `{"code":"turn_rate_limit_exceeded"}`, 429, false, true, 13},
		{"model", `{"code":"model_is_at_capacity"}`, 429, false, true, 13},
		{"legacy", `{"type":"rate_limit_error","message":"Codex is at capacity"}`, 429, false, true, 13},
		{"ordinary", `{"code":"rate_limit_exceeded","message":"model is at capacity"}`, 429, false, false, 13},
		{"overload", `{"code":"server_is_overloaded","type":"service_unavailable_error"}`, 503, false, false, 13},
		{"policy", `{"code":"invalid_prompt","message":"turn_rate_limit_exceeded","param":"model is at capacity"}`, 400, false, false, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := tc.status
			if tc.account || tc.capacity {
				status = 503
			}
			headers := http.Header{"Retry-After": {"13"}}
			body := []byte(`{"error":` + tc.node + `}`)
			event := []byte(fmt.Sprintf(`{"type":"response.failed","status":%d,"headers":{"RETRY-after":"13"},"response":{"error":%s}}`, status, tc.node))
			ws := []byte(fmt.Sprintf(`{"type":"error","body":{"status_code":%d,"headers":{"retry-after":13},"error":%s}}`, status, tc.node))
			wsErr, ok := parseCodexWebsocketError(ws)
			if !ok {
				t.Fatal("missing WS error")
			}
			terminal, ok := codexTerminalStreamError(event)
			if !ok {
				t.Fatal("missing SSE error")
			}
			for _, err := range []error{newCodexStatusErr(status, body, headers), newCodexWebsocketHandshakeStatusErr(status, body, headers), wsErr, terminal, newCodexBootstrapStatusErr(status, event, nil)} {
				var failure interface {
					StatusCode() int
					IsCredentialScoped() bool
					IsTransientRateLimit() bool
					RetryAfter() *time.Duration
				}
				if !errors.As(err, &failure) || failure.StatusCode() != tc.status || failure.IsCredentialScoped() != tc.account || failure.IsTransientRateLimit() != tc.capacity {
					t.Fatalf("classification: %#v", err)
				}
				got := failure.RetryAfter()
				if tc.seconds < 0 && got != nil || tc.seconds >= 0 && (got == nil || *got != time.Duration(tc.seconds)*time.Second) {
					t.Fatalf("hint = %v for %#v", got, err)
				}
			}
		})
	}
}

func TestCodexFailureRetryAfterPrecedence(t *testing.T) {
	now := time.Unix(1800000000, 0)
	for _, tc := range []struct {
		value string
		want  time.Duration
	}{
		{`"24"`, 24 * time.Second}, {`"0"`, 0}, {`""`, -1}, {`null`, -1}, {`"invalid"`, -1}, {`{}`, -1}, {`-1`, -1},
		{fmt.Sprintf("%q", now.Add(-time.Minute).UTC().Format(http.TimeFormat)), 0},
		{fmt.Sprintf("%q", now.Add(time.Minute).UTC().Format(http.TimeFormat)), time.Minute},
		{`"18446744074"`, time.Duration((1<<63-1)/int64(time.Second)) * time.Second},
	} {
		payload := []byte(fmt.Sprintf(`{"headers":{"ReTrY-AftER":%s},"response":{"error":{"headers":{"retry-after":26}}}}`, tc.value))
		got := helps.CodexRetryAfter(503, helps.CodexNoLimit, payload, now)
		if tc.want < 0 && got != nil || tc.want >= 0 && (got == nil || *got != tc.want) {
			t.Errorf("%s: got %v", tc.value, got)
		}
	}
}

func TestCodexFailureRotationAndCooldown(t *testing.T) {
	for _, transport := range []string{"http", "sse", "ws"} {
		for _, tc := range []struct {
			name, code string
			committed  bool
		}{
			{"account", "subscription_sharing_usage_limit_exceeded", false},
			{"model-only", "insufficient_quota", false},
			{"capacity", "turn_rate_limit_exceeded", false},
			{"ordinary", "rate_limit_exceeded", false},
			{"overload", "server_is_overloaded", false},
			{"committed", "server_is_overloaded", true},
		} {
			t.Run(transport+"/"+tc.name, func(t *testing.T) {
				if tc.committed && transport == "http" {
					return
				}
				var calls atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					attempt := calls.Add(1)
					node := fmt.Sprintf(`{"code":%q,"message":"busy","resets_in_seconds":79,"headers":{"rEtRy-AfTeR":"27","Authorization":"private"}}`, tc.code)
					if attempt == 1 && transport == "http" {
						w.Header().Set("Retry-After", "27")
						status := 429
						if tc.code == "server_is_overloaded" || tc.name == "account" {
							status = 503
						}
						w.WriteHeader(status)
						_, _ = fmt.Fprintf(w, `{"error":%s}`, node)
						return
					}
					events := []string{codexTestBootstrapCompleted}
					if attempt == 1 {
						prefix := codexTestBootstrapCreated
						if tc.committed {
							prefix = `{"type":"response.output_text.delta","delta":"sent"}`
						}
						events = []string{prefix, fmt.Sprintf(`{"type":"response.failed","response":{"error":%s}}`, node)}
					}
					if transport == "ws" {
						up := websocket.Upgrader{}
						conn, err := up.Upgrade(w, r, nil)
						if err != nil {
							t.Error(err)
							return
						}
						defer func() { _ = conn.Close() }()
						_, _, _ = conn.ReadMessage()
						for _, event := range events {
							_ = conn.WriteMessage(websocket.TextMessage, []byte(event))
						}
						_, _, _ = conn.ReadMessage()
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					for _, event := range events {
						_, _ = fmt.Fprintf(w, "data: %s\n\n", event)
					}
				}))
				defer srv.Close()
				var selector auth.Selector = &auth.FillFirstSelector{}
				var sticky *auth.SessionAffinitySelector
				cfg := &config.Config{Codex: config.CodexConfig{StreamBootstrapBuffering: true}}
				if tc.name == "capacity" || tc.name == "ordinary" {
					cfg.Routing = config.RoutingConfig{SessionAffinity: true, SessionAffinityRebindOn: "quota"}
					sticky = auth.NewSessionAffinitySelector(selector)
					t.Cleanup(sticky.Stop)
					selector = sticky
				}
				manager := auth.NewManager(nil, selector, nil)
				manager.SetRetryConfig(0, 0, 2)
				if tc.name == "model-only" {
					cfg.ModelLevelCooling = map[string]bool{"codex": true}
				}
				manager.SetConfig(cfg)
				var exec auth.ProviderExecutor = NewCodexExecutor(cfg)
				if transport == "ws" {
					exec = NewCodexWebsocketsExecutor(cfg)
				}
				manager.RegisterExecutor(exec)
				for _, id := range []string{"limit-fixture-a", "limit-fixture-b"} {
					if _, err := manager.Register(t.Context(), &auth.Auth{ID: id, Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"api_key": id, "base_url": srv.URL}}); err != nil {
						t.Fatal(err)
					}
					registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "gpt-5.4"}, {ID: "gpt-5.5"}})
					t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
				}
				req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"model":"gpt-5.4","input":[]}`)}
				opts := core.Options{SourceFormat: translator.FromString("codex"), Stream: transport != "http"}
				var originalIndex string
				if sticky != nil {
					opts.Headers = http.Header{"X-Session-Id": {"capacity-session"}}
					sticky.BindSession(t.Context(), "codex", req.Model, opts, "limit-fixture-a")
					rows, _ := manager.SessionBindings("")
					if len(rows) != 1 || rows[0].AuthIndex == "" {
						t.Fatal("missing initial binding")
					}
					originalIndex = rows[0].AuthIndex
				}
				var err error
				if opts.Stream {
					ctx := core.WithRequestBodyReleaseController(t.Context(), core.NewRequestBodyReleaseController(int64(len(req.Payload)), []byte("released")))
					var stream *core.StreamResult
					stream, err = manager.ExecuteStream(ctx, []string{"codex"}, req, opts)
					if err == nil {
						for chunk := range stream.Chunks {
							if chunk.Err != nil {
								err = chunk.Err
							}
							if !tc.committed && strings.Contains(string(chunk.Payload), "busy") {
								t.Fatal("rejected attempt leaked")
							}
						}
					}
				} else {
					_, err = manager.Execute(t.Context(), []string{"codex"}, req, opts)
				}
				if tc.committed && (calls.Load() != 1 || err == nil) || !tc.committed && (calls.Load() != 2 || err != nil) {
					t.Fatalf("calls=%d err=%v", calls.Load(), err)
				}
				a, _ := manager.GetByID("limit-fixture-a")
				if sticky != nil {
					rows, _ := manager.SessionBindings("")
					if len(rows) != 1 || (rows[0].AuthIndex == originalIndex) != (tc.name == "capacity") {
						t.Fatalf("unexpected binding after %s: original=%s rows=%v", tc.code, originalIndex, rows)
					}
				}
				until := a.NextRetryAfter
				want := 27 * time.Second
				if tc.name == "account" {
					want = 79 * time.Second
					if a.CooldownScope != "auth" || !a.Quota.Exceeded || a.Quota.NextRecoverAt != until {
						t.Fatalf("account state: scope=%s, quota=%+v", a.CooldownScope, a.Quota)
					}
				} else {
					state := a.ModelStates[req.Model]
					quota := tc.name == "ordinary" || tc.name == "model-only"
					if tc.name == "model-only" {
						want = 79 * time.Second
					}
					if state == nil || a.CooldownScope == "auth" || state.Quota.Exceeded != quota || !quota && state.Quota.StrikeCount != 0 {
						t.Fatalf("model state: scope=%s, state=%+v error=%#v last=%+v", a.CooldownScope, state, err, a.LastError)
					}
					until = state.NextRetryAfter
				}
				if tc.name == "model-only" && transport == "http" {
					opts.Metadata = map[string]any{core.PinnedAuthMetadataKey: a.ID}
					sibling := core.Request{Model: "gpt-5.5", Payload: []byte(`{"model":"gpt-5.5","input":[]}`)}
					if _, err := manager.Execute(t.Context(), []string{"codex"}, sibling, opts); err != nil || calls.Load() != 3 {
						t.Fatalf("sibling blocked on original credential: calls=%d err=%v", calls.Load(), err)
					}
				}
				if remaining := time.Until(until); remaining > want || remaining < want-4*time.Second {
					t.Fatalf("cooldown=%s want %s", remaining, want)
				}
			})
		}
	}
}

func TestCodexFailurePublicRetryAfter(t *testing.T) {
	for _, tc := range []struct {
		payload string
		status  int
		hint    string
	}{
		{`{"type":"error","headers":{"Retry-After":2},"error":{"code":"subscription_sharing_usage_limit_exceeded","resets_in_seconds":90}}`, 429, "90"},
		{`{"type":"error","error":{"type":"service_unavailable_error","code":"server_is_overloaded","headers":{"Retry-After":"23","Authorization":"private"}}}`, 503, "23"},
		{`{"type":"error","body":{"error":{"type":"rate_limit_error","headers":{"retry-after":7}}}}`, 429, "7"},
	} {
		err, ok := parseCodexWebsocketError([]byte(tc.payload))
		var response interface {
			StatusCode() int
			Headers() http.Header
			RetryAfter() *time.Duration
		}
		if !ok || !errors.As(err, &response) || response.StatusCode() != tc.status {
			t.Fatalf("wrong error: %v", err)
		}
		header := response.Headers()
		if header.Get("Retry-After") != tc.hint || header.Get("Authorization") != "" || response.RetryAfter() == nil || fmt.Sprint(int64(*response.RetryAfter()/time.Second)) != tc.hint {
			t.Fatalf("status=%d header=%v hint=%v", response.StatusCode(), header, response.RetryAfter())
		}
		header.Set("Retry-After", "changed")
		if response.Headers().Get("Retry-After") != tc.hint {
			t.Fatal("header returned by reference")
		}
	}
}
