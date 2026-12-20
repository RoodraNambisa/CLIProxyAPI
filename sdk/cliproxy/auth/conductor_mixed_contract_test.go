package auth

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// Exercise the public entry points so the same selection policy cannot silently
// bypass CountTokens or deliver a failed stream bootstrap to the client.
func TestMixedRoundCredentialContract(t *testing.T) {
	for _, op := range []string{"execute", "count", "stream"} {
		for _, released := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/released=%t", op, released), func(t *testing.T) {
				const model = "mixed-contract"
				m := NewManager(nil, &FillFirstSelector{}, nil)
				m.SetRetryConfig(0, 0, 0)
				m.SetConfig(&config.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})
				failures := map[string]error{"round-a": &Error{HTTPStatus: 500, Message: "first failed"}}
				e := &authFallbackExecutor{id: "claude", executeErrors: failures, countErrors: failures, streamFirstErrors: failures}
				m.RegisterExecutor(e)
				for _, id := range []string{"round-a", "round-b"} {
					registerFallbackAuthForModel(t, m, &Auth{ID: id, Provider: "claude", Status: StatusActive}, model)
				}
				req := core.Request{Model: model, Payload: []byte("{}")}
				ctrl := core.NewRequestBodyReleaseController(2, nil)
				opts := core.Options{OriginalRequest: req.Payload, Metadata: map[string]any{core.BodyReleaseControllerMetadataKey: ctrl}}
				if released {
					ctrl.Release()
				}
				var calls []string
				var resp core.Response
				var err error
				ctx := t.Context()
				providers := []string{"claude"}
				switch op {
				case "execute":
					resp, err = m.Execute(ctx, providers, req, opts)
					calls = e.ExecuteCalls()
				case "count":
					resp, err = m.ExecuteCount(ctx, providers, req, opts)
					calls = e.CountCalls()
				case "stream":
					var stream *core.StreamResult
					stream, err = m.ExecuteStream(ctx, providers, req, opts)
					if err == nil {
						for chunk := range stream.Chunks {
							if chunk.Err != nil {
								t.Fatal(chunk.Err)
							}
							resp.Payload = append(resp.Payload, chunk.Payload...)
						}
					}
					calls = e.StreamCalls()
				}
				if released {
					if err == nil || len(calls) != 0 {
						t.Fatalf("released payload: calls %v, error %v", calls, err)
					}
					return
				}
				if err != nil || string(resp.Payload) != "round-b" || !slices.Equal(calls, []string{"round-a", "round-b"}) {
					t.Fatalf("calls %v, payload %q, error %v", calls, resp.Payload, err)
				}
				if len(e.ExecuteCalls())+len(e.CountCalls())+len(e.StreamCalls()) != 2 {
					t.Fatal("unexpected sibling operation")
				}
			})
		}
	}
}

type mixedBenchExecutor struct{ schedulerBenchmarkExecutor }

func (mixedBenchExecutor) ExecuteStream(context.Context, *Auth, core.Request, core.Options) (*core.StreamResult, error) {
	chunks := make(chan core.StreamChunk, 1)
	chunks <- core.StreamChunk{Payload: []byte("ok")}
	close(chunks)
	return &core.StreamResult{Chunks: chunks}, nil
}

func BenchmarkMixedRound(b *testing.B) {
	for _, op := range []string{"execute", "count", "stream"} {
		b.Run(op, func(b *testing.B) {
			m, providers, model := benchmarkManagerSetup(b, 2, true, false)
			for _, provider := range providers {
				m.RegisterExecutor(mixedBenchExecutor{schedulerBenchmarkExecutor{id: provider}})
			}
			req := core.Request{Model: model, Payload: []byte("{}")}
			opts := core.Options{OriginalRequest: req.Payload}
			ctx := b.Context()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var err error
				switch op {
				case "execute":
					_, err = m.Execute(ctx, providers, req, opts)
				case "count":
					_, err = m.ExecuteCount(ctx, providers, req, opts)
				case "stream":
					var stream *core.StreamResult
					stream, err = m.ExecuteStream(ctx, providers, req, opts)
					if err == nil {
						for chunk := range stream.Chunks {
							if chunk.Err != nil {
								b.Fatal(chunk.Err)
							}
						}
					}
				}
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

type releaseDuringRefreshExecutor struct {
	*errorResponseSourceTestExecutor
	ctrl *core.RequestBodyReleaseController
}

func (e *releaseDuringRefreshExecutor) Refresh(ctx context.Context, auth *Auth) (*Auth, error) {
	e.ctrl.Release()
	return e.errorResponseSourceTestExecutor.Refresh(ctx, auth)
}

func TestMixedRoundReleaseDuringRefresh(t *testing.T) {
	for _, op := range []string{"execute", "count", "stream"} {
		for _, logOnly := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/logOnly=%t", op, logOnly), func(t *testing.T) {
				const provider = "antigravity"
				m := NewManager(nil, &FillFirstSelector{}, nil)
				m.SetRetryConfig(0, 0, 0)
				ctrl := core.NewRequestBodyReleaseControllerWithMode(2, nil, logOnly)
				e := &releaseDuringRefreshExecutor{&errorResponseSourceTestExecutor{id: provider, streamPayloadBefore: true}, ctrl}
				e.runtimeUnauthorized.Store(true)
				m.RegisterExecutor(e)
				req := core.Request{Model: "mixed-refresh-model", Payload: []byte("{}")}
				opts := core.Options{OriginalRequest: req.Payload, Metadata: map[string]any{core.BodyReleaseControllerMetadataKey: ctrl}}
				registerFallbackAuthForModel(t, m, &Auth{ID: "mixed-refresh", Provider: provider, Status: StatusActive, Metadata: map[string]any{"access_token": "old", "refresh_token": "fixture"}}, req.Model)
				ctx := t.Context()
				var err error
				switch op {
				case "execute":
					_, err = m.Execute(ctx, []string{provider}, req, opts)
				case "count":
					_, err = m.ExecuteCount(ctx, []string{provider}, req, opts)
				case "stream":
					var result *core.StreamResult
					result, err = m.ExecuteStream(ctx, []string{provider}, req, opts)
					if err == nil {
						for chunk := range result.Chunks {
							if chunk.Err != nil {
								err = chunk.Err
							}
						}
					}
				}
				if !ctrl.Released() {
					t.Fatal("expected refresh to release the body")
				}
				if (err == nil) != logOnly {
					t.Fatalf("replay after release: logOnly=%t, error=%v", logOnly, err)
				}
			})
		}
	}
}
