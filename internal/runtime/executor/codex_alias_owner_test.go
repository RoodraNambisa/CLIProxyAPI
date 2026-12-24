package executor

import (
	"context"
	"net/http"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestReturnedSessionAliasesStayWithTheirOwner(t *testing.T) {
	for _, managed := range []bool{false, true} {
		kind := "runtime"
		if managed {
			kind = "manager"
		}
		t.Run(kind, func(t *testing.T) {
			on, off := true, false
			cfg := &config.Config{Routing: config.RoutingConfig{PriorityOverrides: []config.RoutingPriorityOverride{{Priority: 5, Codex: &config.CodexIdentityOverride{IdentityConfuse: &on, RequireSessionAffinity: &off, RestoreResponse: &off}}}}}
			account := &auth.Auth{ID: "same-account", Provider: "codex", Attributes: map[string]string{"priority": "5"}}
			type owner struct {
				runtime SessionRuntime
				manager *auth.Manager
			}
			newOwner := func() *owner {
				target := &owner{}
				if managed {
					target.manager = auth.NewManagerWithIsolatedModels(nil, nil, nil)
					target.manager.SetConfig(cfg)
					t.Cleanup(func() { _ = target.manager.CloseExecutors() })
				}
				t.Cleanup(target.runtime.Close)
				return target
			}
			first, other := newOwner(), newOwner()
			create := func(o *owner, stream bool) *helps.CodexIdentityTransform {
				ctx := context.Background()
				if managed {
					ctx = o.manager.WithRoutingPolicySnapshot(ctx)
				}
				e := o.runtime.Codex(cfg)
				httpExec := e.httpExec
				if stream {
					httpExec = e.wsExec.CodexExecutor
				}
				opt := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream}
				req := core.Request{Payload: []byte(`{"input":[]}`)}
				prepared := httpExec.codexPreparedSessionIdentity(ctx, req, opt)
				_, state := applyCodexPreparedIdentityConfuseBody(cfg, account, req.Payload, req.Payload, prepared)
				if state.transform == nil || state.transform.Restore {
					t.Fatal("expected returned session identifiers")
				}
				return state.transform
			}
			original, alias := "example-original-"+kind, "example-session-"+kind
			observed := create(first, false)
			observed.Record("conversation", original, alias, false)
			observed.ObserveReturned([]byte(`{"response":{"session_id":"` + alias + `"}}`))
			if managed {
				first.manager.SetConfig(cfg)
				isolated := other.manager.WithRoutingPolicySnapshot(context.Background())
				request := core.Options{Headers: http.Header{"Session-Id": {alias}}}
				raw := core.Options{Headers: http.Header{"Session-Id": {original}}}
				identity := func(m *auth.Manager, opt core.Options) string {
					value, _ := auth.ProviderSessionFingerprint(m.WithRoutingPolicySnapshot(isolated), core.Request{}, opt, false)
					return value
				}
				if identity(first.manager, request) != identity(first.manager, raw) {
					t.Error("replacing policy lost a live alias")
				}
				if identity(other.manager, request) == identity(other.manager, raw) {
					t.Error("other manager resolved a private alias")
				}
			}
			if got := create(first, true).Map("session_id", alias); got != alias {
				t.Error("new WebSocket executor lost the HTTP session alias")
			}
			if got := create(other, true).Map("session_id", alias); got == alias {
				t.Error("another owner inherited a returned alias")
			}
			if managed {
				_ = first.manager.CloseExecutors()
			} else {
				first.runtime.Close()
			}
			observed.ObserveReturned([]byte(`{"session_id":"` + alias + `"}`))
			if got := create(first, true).Map("session_id", alias); got == alias {
				t.Error("late response retained an alias after close")
			}
		})
	}
}
