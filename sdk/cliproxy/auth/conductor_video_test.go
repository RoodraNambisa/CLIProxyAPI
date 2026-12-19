package auth

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsondoc"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

const (
	videoModel = "video-routing-test"
	videoFile  = "file-cpav-control"
	stagedBody = `{"model":"video-routing-test","tools":[{"type":"video_read","execution":"server"}],"input":[{"role":"user","content":[{"type":"input_text","text":"Describe"},{"type":"input_video_reference","execution":"server","file_id":"file-cpav-control"}]}]}`
	nativeBody = `{"input":[{"role":"user","content":[{"type":"input_video_reference","file_id":"file-upstream"}]}]}`
	clientBody = `{"tools":[{"type":"video_read","execution":"client"}],"input":[{"role":"user","content":[{"type":"input_video_reference","execution":"client","video_id":"clip"}]}]}`
)

func videoRequest(body string) core.Request {
	return core.Request{Model: videoModel, Payload: []byte(body)}
}

func videoOptions() core.Options {
	return core.Options{SourceFormat: translator.FormatOpenAIResponse}
}

func stagedContext(ctx context.Context) context.Context {
	return codexvideo.WithFile(ctx, videoFile, []byte("fixture"))
}

func videoOAuth(id string) *Auth {
	return &Auth{ID: id, Provider: "codex", Status: StatusActive, Attributes: map[string]string{}, Metadata: map[string]any{"access_token": "fixture", "account_id": id}}
}

func videoKey(id, provider string) *Auth {
	a := &Auth{ID: id, Provider: provider, Status: StatusActive, Attributes: map[string]string{"api_key": "fixture", "auth_kind": "apikey"}}
	if provider == "compat" {
		a.Attributes["compat_name"] = provider
		a.Attributes["config_kind"] = "openai"
	}
	return a
}

func TestIsOfficialCodexVideoOAuth(t *testing.T) {
	claims := base64.RawURLEncoding.EncodeToString([]byte(`{"https://api.openai.com/auth":{"chatgpt_account_id":"claim"}}`))
	for _, tc := range []struct {
		name   string
		update func(*Auth, *config.Config)
		want   bool
	}{
		{"official", func(*Auth, *config.Config) {}, true},
		{"chatgpt-account", func(a *Auth, _ *config.Config) {
			delete(a.Metadata, "account_id")
			a.Metadata["chatgpt_account_id"] = "chat"
		}, true},
		{"claim", func(a *Auth, _ *config.Config) {
			delete(a.Metadata, "account_id")
			a.Metadata["id_token"] = "header." + claims + ".fixture"
		}, true},
		{"missing-account", func(a *Auth, _ *config.Config) {
			a.Metadata["account_id"] = "   "
			a.Metadata["accountId"] = "not-a-request-account"
		}, false},
		{"no-credential", func(a *Auth, _ *config.Config) { delete(a.Metadata, "access_token") }, false},
		{"refresh-only", func(a *Auth, _ *config.Config) {
			a.Metadata["access_token"] = " "
			a.Metadata["refresh_token"] = "fixture"
		}, false},
		{"alias-only", func(a *Auth, _ *config.Config) {
			delete(a.Metadata, "access_token")
			a.Metadata["accessToken"] = "fixture"
		}, false},
		{"invalid-token", func(a *Auth, _ *config.Config) { a.Metadata["access_token"] = "one\ntwo" }, false},
		{"invalid-account", func(a *Auth, _ *config.Config) { a.Metadata["account_id"] = "one\ntwo" }, false},
		{"expired", func(a *Auth, _ *config.Config) { a.Metadata["expired"] = "2020-01-01T00:00:00Z" }, false},
		{"agent-alias", func(a *Auth, _ *config.Config) { a.Metadata["authMode"] = "agentIdentity" }, false},
		{"agent", func(a *Auth, _ *config.Config) { a.Metadata["auth_mode"] = "agentIdentity" }, false},
		{"invalid-provider-key", func(a *Auth, _ *config.Config) { a.Attributes["api_key"] = " " }, false},
		{"key", func(a *Auth, _ *config.Config) {
			a.Attributes["api_key"] = "key"
			a.Metadata["email"] = "fixture@example.invalid"
		}, false},
		{"key-alias", func(a *Auth, _ *config.Config) { a.Metadata["OPENAI_API_KEY"] = "key" }, false},
		{"key-kind", func(a *Auth, _ *config.Config) { a.Attributes["auth_kind"] = "apikey" }, false},
		{"foreign", func(a *Auth, _ *config.Config) { a.Provider = "chatgpt-web" }, false},
		{"compat", func(a *Auth, _ *config.Config) { a.Attributes["compat_name"] = "codex" }, false},
		{"metadata-url", func(a *Auth, _ *config.Config) { a.Metadata["base_url"] = "https://example.invalid" }, false},
		{"lookalike", func(a *Auth, _ *config.Config) { a.Attributes["base_url"] = config.DefaultCodexBaseURL + "/other" }, false},
		{"global", func(_ *Auth, cfg *config.Config) { cfg.Codex.BaseURL = "https://example.invalid" }, false},
		{"official-override", func(a *Auth, cfg *config.Config) {
			cfg.Codex.BaseURL = "https://example.invalid"
			a.Attributes["base_url"] = config.DefaultCodexBaseURL + "/"
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, cfg := videoOAuth("account"), &config.Config{}
			tc.update(a, cfg)
			if got := IsOfficialCodexVideoOAuth(a, cfg); got != tc.want {
				t.Fatalf("eligible=%v, want %v", got, tc.want)
			}
		})
	}
	if IsOfficialCodexVideoOAuth(nil) {
		t.Fatal("nil auth accepted")
	}
}

func TestCodexVideoPreflight(t *testing.T) {
	ctx := t.Context()
	file := stagedContext(ctx)
	for _, tc := range []struct {
		name string
		ctx  context.Context
		body string
		op   core.RequestOperation
		opts core.Options
	}{
		{"missing", ctx, stagedBody, core.RequestOperationExecute, videoOptions()},
		{"wrong-id", codexvideo.WithFile(ctx, "file-cpav-other", []byte("fixture")), stagedBody, core.RequestOperationExecute, videoOptions()},
		{"empty", codexvideo.WithFile(ctx, videoFile, nil), stagedBody, core.RequestOperationExecute, videoOptions()},
		{"rewritten", file, nativeBody, core.RequestOperationExecute, videoOptions()},
		{"not-responses", file, stagedBody, core.RequestOperationExecute, core.Options{SourceFormat: translator.FormatOpenAI}},
		{"websocket", core.WithDownstreamWebsocket(file), stagedBody, core.RequestOperationExecute, videoOptions()},
		{"upstream-ws", core.WithRequiredUpstreamWebsocket(file), stagedBody, core.RequestOperationExecute, videoOptions()},
		{"stream", file, stagedBody, core.RequestOperationStream, videoOptions()},
		{"stream-option", file, stagedBody, core.RequestOperationExecute, core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: true}},
		{"stream-payload", file, strings.Replace(stagedBody, "{", `{"stream":true,`, 1), core.RequestOperationExecute, videoOptions()},
		{"compact", file, stagedBody, core.RequestOperationExecute, core.Options{SourceFormat: translator.FormatOpenAIResponse, Alt: "responses/compact"}},
		{"count", file, stagedBody, core.RequestOperationCount, videoOptions()},
		{"non-http-codex", file, stagedBody, core.RequestOperationExecute, core.Options{SourceFormat: translator.FormatCodex}},
		{"codex-count", ctx, nativeBody, core.RequestOperationCount, core.Options{SourceFormat: translator.FormatCodex}},
		{"client-count", ctx, clientBody, core.RequestOperationCount, videoOptions()},
		{"native-count", ctx, nativeBody, core.RequestOperationCount, videoOptions()},
		{"native-compact", ctx, nativeBody, core.RequestOperationExecute, core.Options{SourceFormat: translator.FormatOpenAIResponse, Alt: "responses/compact"}},
		{"client-compact", ctx, clientBody, core.RequestOperationStream, core.Options{SourceFormat: translator.FormatOpenAIResponse, Alt: "responses/compact"}},
		{"client-trigger", ctx, strings.TrimSuffix(clientBody, "]}") + `,{"type":"compaction_trigger"}]}`, core.RequestOperationExecute, videoOptions()},
		{"native-trigger", ctx, strings.TrimSuffix(nativeBody, "]}") + `,{"type":"compaction_trigger"}]}`, core.RequestOperationStream, videoOptions()},
		{"mixed", ctx, strings.Replace(clientBody, `"execution":"client"`, `"execution":"server"`, 1), core.RequestOperationExecute, videoOptions()},
		{"conflicting-reference", ctx, strings.Replace(nativeBody, "file-upstream", videoFile, 1), core.RequestOperationExecute, videoOptions()},
		{"invalid-part", ctx, `{"input":[{"content":[{"type":"input_video"}]}]}`, core.RequestOperationExecute, videoOptions()},
		{"invalid-url", ctx, `{"input":[{"type":"video_url"}]}`, core.RequestOperationExecute, videoOptions()},
		{"invalid-escape", ctx, `{"tools":[{"type":"\u0076ideo_read","execution":"unknown"}]}`, core.RequestOperationExecute, videoOptions()},
		{"image-override", file, stagedBody, core.RequestOperationExecute, core.Options{SourceFormat: translator.FormatOpenAIResponse, Metadata: map[string]any{core.CodexNativeImageRequestMetadataKey: core.NewCodexNativeImageRequest([]byte("{}"), "")}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			e := &videoCompatExecutor{authFallbackExecutor: &authFallbackExecutor{id: "codex"}}
			m.RegisterExecutor(e)
			registerFallbackAuthForModel(t, m, videoOAuth("owner"), videoModel)
			registerFallbackAuthForModel(t, m, videoKey("key", "codex"), videoModel)
			req := videoRequest(tc.body)
			var err error
			switch tc.op {
			case core.RequestOperationStream:
				_, err = m.ExecuteStream(tc.ctx, []string{"codex"}, req, tc.opts)
			case core.RequestOperationCount:
				_, err = m.ExecuteCount(tc.ctx, []string{"codex"}, req, tc.opts)
			default:
				_, err = m.Execute(tc.ctx, []string{"codex"}, req, tc.opts)
			}
			if err == nil || statusCodeFromError(err) != 422 || strings.Contains(err.Error(), videoFile) ||
				e.preflight != 0 || len(e.ExecuteCalls())+len(e.StreamCalls())+len(e.CountCalls()) != 0 {
				t.Fatalf("expected safe preflight rejection, got %v", err)
			}
		})
	}
}

func TestCodexVideoMetadataAndFastPath(t *testing.T) {
	ctx := t.Context()
	opts := videoOptions()
	forged := &codexVideoRoute{mode: codexvideo.Client, compat: []string{"foreign"}}
	opts.Metadata = map[string]any{codexVideoRouteKey: forged, "other": 1}
	opts.OriginalRequest = []byte(clientBody)
	for _, tc := range []struct {
		body string
		want codexvideo.Mode
	}{
		{nativeBody, codexvideo.Native},
		{`{"tools":[{"type":"video_read","execution":"server"}]}`, codexvideo.Native},
		{`{"tools":[{"type":"function","name":"video_read"}],"input":"input_video"}`, codexvideo.None},
		{`{"input":"video_read","metadata":{"type":"input_video_reference"}}`, codexvideo.None},
		{`{"input":[{"type":"function_call_output","output":"input_video"}]}`, codexvideo.None},
	} {
		plan, err := prepareVideoRoute(ctx, videoRequest(tc.body), opts, core.RequestOperationExecute)
		got := plan.bind(opts)
		route := videoRoute(got)
		if err != nil || route == forged || (tc.want == codexvideo.None && route != nil) || (tc.want != codexvideo.None && (route == nil || route.mode != tc.want || len(route.compat) != 0)) {
			t.Fatalf("route=%v err=%v", route, err)
		}
		got.Metadata["other"] = 2
		if opts.Metadata["other"] != 1 || videoRoute(opts) != forged {
			t.Fatal("mutated caller metadata")
		}
	}
	opts = videoOptions()
	req := videoRequest(`{"input":"` + strings.Repeat("text ", 1<<15) + `"}`)
	allocs := testing.AllocsPerRun(50, func() {
		plan, err := prepareVideoRoute(ctx, req, opts, core.RequestOperationExecute)
		if err != nil || plan.bind(opts).Metadata != nil {
			t.Fatal("ordinary payload acquired a route")
		}
	})
	if allocs != 0 {
		t.Fatalf("ordinary Responses preflight allocations = %v", allocs)
	}
}

type videoCompatExecutor struct {
	*authFallbackExecutor
	supported bool
	preflight int
}

func (e *videoCompatExecutor) SupportsCodexVideoResponses() bool { return e.supported }
func (e *videoCompatExecutor) PrepareProviderRequest(context.Context, core.Request, core.Options, core.RequestOperation) (any, error) {
	e.preflight++
	return nil, nil
}

func TestCodexVideoCredentialRouting(t *testing.T) {
	for _, tc := range []struct {
		name, body, want string
		compat           bool
	}{
		{"staged", stagedBody, "oauth", true},
		{"native", nativeBody, "key", false},
		{"native-compat", nativeBody, "compat", true},
		{"client", clientBody, "oauth", false},
		{"client-compat", clientBody, "compat", true},
		{"client-parent", `{"previous_response_id":"resp_parent","input":[{"type":"video_read_call_output","execution":"client","call_id":"read","output":"ok"}]}`, "key", false},
		{"client-conversation", strings.Replace(clientBody, "{", `{"conversation":"conv_1",`, 1), "key", false},
		{"client-stateless", strings.Replace(clientBody, "{", `{"previous_response_id":null,"conversation":null,`, 1), "oauth", false},
		{"ordinary", `{"tools":[{"type":"function","name":"video_read"}]}`, "foreign", false},
	} {
		for _, op := range []core.RequestOperation{core.RequestOperationExecute, core.RequestOperationStream} {
			if tc.body == stagedBody && op != core.RequestOperationExecute {
				continue
			}
			for _, selector := range []Selector{&RoundRobinSelector{}, &trackingSelector{}, &WeightedRoundRobinSelector{}, &FillFirstSelector{}} {
				t.Run(fmt.Sprintf("%s/%v/%T", tc.name, op, selector), func(t *testing.T) {
					m := NewManager(nil, selector, nil)
					m.SetConfig(&config.Config{Routing: config.RoutingConfig{PerAuthRequestLimit: 1, PerAuthRequestWindowMinutes: 1}})
					m.RegisterExecutor(&authFallbackExecutor{id: "codex"})
					compat := &videoCompatExecutor{authFallbackExecutor: &authFallbackExecutor{id: "compat"}, supported: tc.compat}
					foreign := &videoCompatExecutor{authFallbackExecutor: &authFallbackExecutor{id: "claude"}}
					m.RegisterExecutor(compat)
					m.RegisterExecutor(foreign)
					pool := []*Auth{videoKey("foreign", "claude"), videoOAuth("unofficial"), videoOAuth("no-account"), videoKey("compat", "compat"), videoOAuth("oauth"), videoKey("key", "codex")}
					pool[1].Attributes["base_url"] = "https://example.invalid"
					delete(pool[2].Metadata, "account_id")
					for i, a := range pool {
						a.Attributes["priority"] = fmt.Sprint(len(pool) - i)
						registerFallbackAuthForModel(t, m, a, videoModel)
					}
					ctx := t.Context()
					if tc.body == stagedBody {
						ctx = stagedContext(ctx)
					}
					req, opts := videoRequest(tc.body), videoOptions()
					providers := []string{"claude", "compat", "codex"}
					var got string
					var err error
					switch op {
					case core.RequestOperationStream:
						res, streamErr := m.ExecuteStream(ctx, providers, req, opts)
						err = streamErr
						if err == nil {
							for chunk := range res.Chunks {
								if chunk.Err != nil {
									t.Fatal(chunk.Err)
								}
								got += string(chunk.Payload)
							}
						}
					default:
						res, execErr := m.Execute(ctx, providers, req, opts)
						got, err = string(res.Payload), execErr
					}
					if err != nil || got != tc.want {
						t.Fatalf("got %q, %v, want %s", got, err, tc.want)
					}
					if tc.name != "ordinary" && (foreign.preflight != 0 || (tc.body == stagedBody || !tc.compat) && compat.preflight != 0) {
						t.Fatal("incompatible provider observed preflight")
					}
					for _, a := range pool {
						if ok, _ := m.authRequestLimiter().availableAt(a.ID, m.routingAuthRequestLimitPolicyForAuth(a), time.Now()); !ok && a.ID != tc.want {
							t.Fatalf("incorrectly charged %s", a.ID)
						}
					}
				})
			}
		}
	}
}

func TestCodexVideoBinding(t *testing.T) {
	for _, mode := range []string{"strict", "strict-rpm", "failover", "pin", "target"} {
		t.Run(mode, func(t *testing.T) {
			failover := !strings.HasPrefix(mode, "strict")
			selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, Failover: &failover, AcrossPriorities: true})
			t.Cleanup(selector.Stop)
			m := NewManager(nil, selector, nil)
			routing := config.RoutingConfig{Strategy: "fill-first", SessionAffinity: true, SessionAffinityFailover: &failover}
			if mode == "strict-rpm" {
				routing.FillFirstPerAuthRPM = 1
			}
			m.SetConfig(&config.Config{Routing: routing})
			e := &authFallbackExecutor{id: "codex"}
			m.RegisterExecutor(e)
			registerFallbackAuthForModel(t, m, videoOAuth("wrong"), videoModel)
			registerFallbackAuthForModel(t, m, videoKey("key", "codex"), videoModel)
			opts := videoOptions()
			opts.Headers = http.Header{"Session-Id": {"video-session"}}
			ctx := clientPriorityContext(t, "test-key")
			selector.BindSession(ctx, "codex", videoModel, opts, "wrong")
			if mode == "pin" || mode == "target" {
				opts.Metadata = map[string]any{core.PinnedAuthMetadataKey: "wrong"}
				if mode == "target" {
					ctx.Value("gin").(*gin.Context).Set(sdkaccess.CredentialTargetAuthIDContextKey, "wrong")
				}
			}
			_, err := m.Execute(ctx, []string{"codex"}, videoRequest(nativeBody), opts)
			if mode == "failover" {
				if err != nil || !slices.Equal(e.ExecuteCalls(), []string{"key"}) {
					t.Fatalf("compatible failover: %v, %v", e.ExecuteCalls(), err)
				}
			} else if err == nil || len(e.ExecuteCalls()) != 0 {
				t.Fatalf("binding bypassed: %v, %v", e.ExecuteCalls(), err)
			}
		})
	}
}

type videoRequestStop struct{ error }

func (e videoRequestStop) Unwrap() error     { return e.error }
func (videoRequestStop) IsRequestStop() bool { return true }

type videoAttemptExecutor struct {
	*authFallbackExecutor
	run            func(context.Context, *Auth, core.Request, int) error
	refreshes      int
	uploads        int
	changeEndpoint bool
}

func (e *videoAttemptExecutor) ShouldRecoverUnauthorized(_ *Auth, err error) bool {
	return statusCodeFromError(err) == http.StatusUnauthorized
}
func (e *videoAttemptExecutor) RecoverUnauthorized(_ context.Context, a *Auth) (*Auth, error) {
	e.refreshes++
	a.Metadata["access_token"] = "refreshed"
	if e.changeEndpoint {
		a.Metadata["base_url"] = "https://example.invalid"
	}
	return a, nil
}
func (e *videoAttemptExecutor) Execute(ctx context.Context, a *Auth, req core.Request, opts core.Options) (core.Response, error) {
	resp, _ := e.authFallbackExecutor.Execute(ctx, a, req, opts)
	return resp, e.run(ctx, a, req, len(e.ExecuteCalls()))
}
func (e *videoAttemptExecutor) Upload(context.Context, []byte, string) (string, error) {
	e.uploads++
	return "fixture-ref", nil
}
func (*videoAttemptExecutor) View(context.Context, string, float64, float64, float64) ([]string, error) {
	return nil, errors.New("unexpected view")
}

func TestCodexVideoRetryBoundary(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		code                               int
		refreshFirst, upload, stop, retire bool
	}{
		{name: "upload-401", code: 401, upload: true},
		{name: "upload-429-continue", code: 429, upload: true},
		{name: "upload-502", code: 502, upload: true},
		{name: "upload-retired", code: 502, upload: true, retire: true},
		{name: "retry-upload-401", code: 401, refreshFirst: true, upload: true},
		{name: "retry-upload-retired", code: 429, refreshFirst: true, upload: true, retire: true},
		{name: "stop-only", code: 401, stop: true},
		{name: "stop-retired", code: 401, stop: true, retire: true},
		{name: "retry-stop", code: 502, refreshFirst: true, stop: true},
		{name: "create-401", code: 401},
		{name: "create-429", code: 429},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := NewManager(nil, &FillFirstSelector{}, nil)
			m.SetConfig(&config.Config{OAuthRequestScopedErrors: map[string][]config.RequestScopedErrorRule{
				"codex": {{Status: 429, Match: []string{"fixture"}, Action: "continue-and-cooldown"}},
			}})
			m.SetRetryConfig(3, 0, 0)
			e := &videoAttemptExecutor{authFallbackExecutor: &authFallbackExecutor{id: "codex"}}
			m.RegisterExecutor(e)
			for _, id := range []string{"left", "right"} {
				registerFallbackAuthForModel(t, m, videoOAuth(id), videoModel)
			}
			var failure error = &Error{HTTPStatus: tc.code, Message: "fixture"}
			if tc.stop {
				failure = fmt.Errorf("stage: %w", videoRequestStop{failure})
			}
			wantCalls, wantRefresh := 1, 0
			if tc.refreshFirst {
				wantCalls, wantRefresh = 2, 1
			}
			e.run = func(ctx context.Context, a *Auth, req core.Request, n int) error {
				if tc.refreshFirst && n == 1 {
					core.MarkUpstreamAttempt(ctx)
					return &Error{HTTPStatus: 401, Message: "refresh first"}
				}
				if n > wantCalls {
					return nil
				}
				if tc.upload {
					_, err := codexvideo.Run(ctx, req.Payload, e, func(payload []byte, turn *codexvideo.Turn) ([]byte, error) {
						if errPrepare := turn.Prepare(ctx, jsondoc.NewDoc(payload)); errPrepare != nil {
							t.Fatal(errPrepare)
						}
						return nil, failure
					})
					if err == nil || !codexvideo.UploadStarted(ctx) {
						t.Fatal("fixture did not reach the upload boundary")
					}
					// Return the bare status to test protection independent of the error marker.
				}
				if tc.retire {
					a.retireInstance()
					a.instanceState.completeCleanup()
				}
				return failure
			}
			ctx := stagedContext(t.Context())
			_, err := m.Execute(ctx, []string{"codex"}, videoRequest(stagedBody), videoOptions())
			calls := e.ExecuteCalls()
			if !tc.upload && !tc.stop {
				if err != nil || len(calls) != 2 || (tc.code == 401 && (calls[0] != calls[1] || e.refreshes != 1)) || (tc.code == 429 && (calls[0] == calls[1] || e.refreshes != 0)) {
					t.Fatalf("pre-upload retry: %v refresh=%d err=%v", calls, e.refreshes, err)
				}
				return
			}
			if !errors.Is(err, failure) || len(calls) != wantCalls || e.refreshes != wantRefresh || (tc.upload && e.uploads != 1) || (tc.refreshFirst && calls[0] != calls[1]) {
				t.Fatalf("replay or lost cause: %v refresh=%d uploads=%d err=%v", calls, e.refreshes, e.uploads, err)
			}
			if m.SnapshotRequestErrorRetryPolicy()(err) || statusCodeFromError(err) != tc.code {
				t.Fatal("outer retry policy allowed a stopped request or lost its status")
			}
			if _, ok := core.ErrorResponseSourceOf(err); ok {
				t.Fatal("internal credential marker escaped Manager")
			}
			for _, id := range []string{"left", "right"} {
				a, _ := m.GetByID(id)
				if a.Unavailable || a.LastError != nil || a.Quota.Exceeded || !a.NextRetryAfter.IsZero() || len(a.ModelStates) != 0 {
					t.Fatalf("%s received credential failure for a request-only error", id)
				}
			}
			if tc.upload {
				if _, err = m.Execute(ctx, []string{"codex"}, videoRequest(stagedBody), videoOptions()); err == nil || len(e.ExecuteCalls()) != wantCalls {
					t.Fatal("reused started upload context")
				}
			}
		})
	}
}

func TestCodexVideoRejectsChangedEndpointAfterRefresh(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(2, 0, 0)
	e := &videoAttemptExecutor{authFallbackExecutor: &authFallbackExecutor{id: "codex"}, changeEndpoint: true}
	e.run = func(context.Context, *Auth, core.Request, int) error {
		return &Error{HTTPStatus: 401, Message: "fixture"}
	}
	m.RegisterExecutor(e)
	registerFallbackAuthForModel(t, m, videoOAuth("left"), videoModel)
	registerFallbackAuthForModel(t, m, videoOAuth("right"), videoModel)
	_, err := m.Execute(stagedContext(t.Context()), []string{"codex"}, videoRequest(stagedBody), videoOptions())
	if err == nil || len(e.ExecuteCalls()) != 1 || e.refreshes != 1 {
		t.Fatalf("credential changed after recovery: calls=%v refreshes=%d err=%v", e.ExecuteCalls(), e.refreshes, err)
	}
}

func TestCodexVideoStreamStop(t *testing.T) {
	for _, direct := range []bool{true, false} {
		t.Run(fmt.Sprint(direct), func(t *testing.T) {
			hook := &requestScopedResultHook{}
			m := NewManager(nil, &FillFirstSelector{}, hook)
			m.SetRetryConfig(2, 0, 0)
			failure := videoRequestStop{&Error{HTTPStatus: 401, Message: "fixture"}}
			e := &requestScopedStreamExecutor{
				requestScopedRecoveryExecutor: &requestScopedRecoveryExecutor{
					authFallbackExecutor: &authFallbackExecutor{id: "codex", streamFirstErrors: map[string]error{"a": failure}},
				},
				direct: direct,
			}
			m.RegisterExecutor(e)
			for _, id := range []string{"a", "b"} {
				registerFallbackAuthForModel(t, m, videoOAuth(id), videoModel)
			}
			result, err := m.ExecuteStream(t.Context(), []string{"codex"}, videoRequest(clientBody), videoOptions())
			if result != nil || !errors.Is(err, failure) || !slices.Equal(e.StreamCalls(), []string{"a"}) || e.recoveries.Load() != 0 || hook.failures.Load() != 0 {
				t.Fatalf("stream stop was retried or cooled: %v, %v", e.StreamCalls(), err)
			}
		})
	}
}

func TestCodexVideoNonUploadRetry(t *testing.T) {
	for _, body := range []string{nativeBody, clientBody} {
		m := NewManager(nil, &FillFirstSelector{}, nil)
		m.SetConfig(&config.Config{NoCooldownStatusCodes: []int{500}})
		m.SetRetryConfig(2, 0, 0)
		failure := &Error{HTTPStatus: 500, Message: "upstream fixture"}
		e := &authFallbackExecutor{id: "codex", executeErrors: map[string]error{"a": failure, "b": failure}}
		m.RegisterExecutor(e)
		for i, id := range []string{"a", "b"} {
			a := videoKey(id, "codex")
			if body == clientBody && i == 0 {
				a = videoOAuth(id)
			}
			if a.Metadata == nil {
				a.Metadata = make(map[string]any)
			}
			a.Metadata["request_retry"] = i
			registerFallbackAuthForModel(t, m, a, videoModel)
		}
		excluded := videoOAuth("excluded")
		excluded.Metadata["request_retry"] = 3
		excluded.Attributes["base_url"] = "https://example.invalid"
		registerFallbackAuthForModel(t, m, excluded, videoModel)
		_, err := m.Execute(t.Context(), []string{"codex"}, videoRequest(body), videoOptions())
		if !errors.Is(err, failure) || !slices.Equal(e.ExecuteCalls(), []string{"a", "b", "b"}) {
			t.Fatalf("per-credential retry or previous failure lost: %v, %v", e.ExecuteCalls(), err)
		}
	}
}

func TestCodexVideoNoCreditsFallback(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			m.SetConfig(&config.Config{QuotaExceeded: config.QuotaExceeded{AntigravityCredits: true}})
			failure := &Error{HTTPStatus: 429, Message: "quota"}
			e := &authFallbackExecutor{id: "codex", executeErrors: map[string]error{"key": failure}, streamFirstErrors: map[string]error{"key": failure}}
			credits := &authFallbackExecutor{id: "antigravity"}
			m.RegisterExecutor(e)
			m.RegisterExecutor(credits)
			req := videoRequest(nativeBody)
			req.Model = "claude-video-fixture"
			registerFallbackAuthForModel(t, m, videoKey("key", "codex"), req.Model)
			registerFallbackAuthForModel(t, m, &Auth{ID: "credits", Provider: "antigravity"}, req.Model)
			providers := []string{"codex", "antigravity"}
			var err error
			if stream {
				var result *core.StreamResult
				result, err = m.ExecuteStream(t.Context(), providers, req, videoOptions())
				if result != nil {
					for chunk := range result.Chunks {
						if chunk.Err != nil {
							err = chunk.Err
						}
					}
				}
			} else {
				_, err = m.Execute(t.Context(), providers, req, videoOptions())
			}
			if !errors.Is(err, failure) || len(credits.ExecuteCalls())+len(credits.StreamCalls()) != 0 {
				t.Fatalf("video escaped to credits: %v", err)
			}
		})
	}
}

func TestCodexVideoReservesOnlyEligibleCredential(t *testing.T) {
	for _, selector := range []Selector{&RoundRobinSelector{}, &trackingSelector{}} {
		t.Run(fmt.Sprintf("%T", selector), func(t *testing.T) {
			m := NewManager(nil, selector, nil)
			m.SetConfig(&config.Config{Routing: config.RoutingConfig{PerAuthConcurrency: 1}})
			t.Cleanup(m.admission.Close)
			e := &videoAttemptExecutor{authFallbackExecutor: &authFallbackExecutor{id: "codex"}}
			m.RegisterExecutor(e)
			wrong, key := videoOAuth("wrong"), videoKey("key", "codex")
			wrong.Attributes["priority"] = "100"
			for _, a := range []*Auth{wrong, key} {
				registerFallbackAuthForModel(t, m, a, videoModel)
			}
			available := func(a *Auth) bool {
				ok, _ := m.authRequestLimiter().availableAt(a.ID, m.routingAuthRequestLimitPolicyForAuth(a), time.Now())
				return ok
			}
			e.run = func(_ context.Context, selected *Auth, _ core.Request, _ int) error {
				if selected.ID != key.ID || available(key) || !available(wrong) {
					t.Fatal("wrong in-flight credential reservation")
				}
				return nil
			}
			opts := videoOptions()
			opts.Metadata = map[string]any{codexVideoRouteKey: &codexVideoRoute{mode: codexvideo.Client}}
			if _, err := m.Execute(t.Context(), []string{"codex"}, videoRequest(nativeBody), opts); err != nil {
				t.Fatal(err)
			}
			if !available(key) || !available(wrong) || videoRoute(opts).mode != codexvideo.Client {
				t.Fatal("leaked a reservation or changed the caller's route")
			}
		})
	}
}

type videoAuthPreparer struct {
	*videoAttemptExecutor
	preparations int
	failure      error
}

func (*videoAuthPreparer) ShouldPrepareRequestAuth(*Auth) bool { return true }
func (e *videoAuthPreparer) PrepareRequestAuth(_ context.Context, a *Auth) (*Auth, error) {
	e.preparations++
	return a, e.failure
}

func TestCodexVideoPreparationStop(t *testing.T) {
	for _, stop := range []bool{false, true} {
		t.Run(fmt.Sprint(stop), func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			m.SetRetryConfig(2, 0, 0)
			e := &videoAuthPreparer{
				videoAttemptExecutor: &videoAttemptExecutor{authFallbackExecutor: &authFallbackExecutor{id: "codex"}, changeEndpoint: true},
				failure:              &Error{HTTPStatus: 401, Message: "fixture"},
			}
			wantRefresh := 1
			if stop {
				e.failure = videoRequestStop{e.failure}
				wantRefresh = 0
			}
			m.RegisterExecutor(e)
			for _, id := range []string{"first", "second"} {
				registerFallbackAuthForModel(t, m, videoOAuth(id), videoModel)
			}
			_, err := m.Execute(stagedContext(t.Context()), []string{"codex"}, videoRequest(stagedBody), videoOptions())
			if !isRequestScopedStopError(err) || e.preparations != 1 || e.refreshes != wantRefresh || len(e.ExecuteCalls()) != 0 {
				t.Fatalf("preparations=%d refresh=%d calls=%v err=%v", e.preparations, e.refreshes, e.ExecuteCalls(), err)
			}
		})
	}
}

func TestCodexVideoUnsupportedPool(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		a          *Auth
	}{
		{"staged-key", stagedBody, videoKey("key", "codex")},
		{"native-oauth", nativeBody, videoOAuth("oauth")},
		{"client-other", clientBody, videoKey("other", "claude")},
		{"native-undeclared-compat", nativeBody, videoKey("key", "compat")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			e := &authFallbackExecutor{id: tc.a.Provider}
			m.RegisterExecutor(e)
			registerFallbackAuthForModel(t, m, tc.a, videoModel)
			ctx := t.Context()
			if tc.body == stagedBody {
				ctx = stagedContext(ctx)
			}
			_, err := m.Execute(ctx, []string{tc.a.Provider}, videoRequest(tc.body), videoOptions())
			if !isRequestScopedStopError(err) || statusCodeFromError(err) != 422 || len(e.ExecuteCalls()) != 0 {
				t.Fatalf("unsupported route: %v, %v", e.ExecuteCalls(), err)
			}
		})
	}
}
