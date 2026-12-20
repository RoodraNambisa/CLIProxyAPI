package handlers

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

type streamBoundaryExecutor struct {
	failOnceStreamExecutor
	prefix string
	image  *coreexecutor.ImageGenerationStreamPassthroughState
}

const streamBoundaryWinner = "data: " + `{"type":"response.completed","response":{"id":"winner","output":[]}}` + "\n\n"

func (e *streamBoundaryExecutor) ExecuteStream(_ context.Context, _ *coreauth.Auth, req coreexecutor.Request, opts coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	e.mu.Lock()
	e.calls++
	call := e.calls
	e.mu.Unlock()
	if !opts.Stream || !bytes.Equal(req.Payload, []byte(`{"input":"fixture"}`)) || !bytes.Equal(req.Payload, opts.OriginalRequest) {
		return nil, fmt.Errorf("replay lost its request payload")
	}
	if e.image != nil {
		if opts.Metadata[coreexecutor.ImageGenerationStreamPassthroughStateMetadataKey] != e.image || opts.Metadata[coreexecutor.ImageGenerationStreamPassthroughMetadataKey] != true {
			return nil, fmt.Errorf("image passthrough metadata missing")
		}
		e.image.SetEnabled(call == 1)
	}
	chunks := make(chan coreexecutor.StreamChunk, 3)
	defer close(chunks)
	headers := http.Header{"X-Attempt": {fmt.Sprint(call)}}
	if call == 1 {
		headers.Set("X-Discarded", "first")
		chunks <- coreexecutor.StreamChunk{Payload: []byte(e.prefix)}
		chunks <- coreexecutor.StreamChunk{Err: &coreauth.Error{HTTPStatus: http.StatusServiceUnavailable, Message: "temporary failure"}}
	} else if e.image != nil {
		chunks <- coreexecutor.StreamChunk{Payload: []byte(streamBoundaryWinner[:15])}
		chunks <- coreexecutor.StreamChunk{Payload: []byte(streamBoundaryWinner[15:])}
	} else {
		chunks <- coreexecutor.StreamChunk{Payload: []byte(streamBoundaryWinner)}
	}
	return &coreexecutor.StreamResult{Headers: headers, Chunks: chunks}, nil
}

func TestHandlerStreamRetryDiscardsProvisionalProtocolState(t *testing.T) {
	for _, tc := range []struct {
		name, prefix   string
		trusted, image bool
	}{
		{"unfinished JSON", ": waiting\n\nevent: response.created\ndata: {\"type\":", false, false},
		{"trusted bare event", "event: stale", true, false},
		{"effective image mode changes", ": image pending\n\n", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			exec := &streamBoundaryExecutor{prefix: tc.prefix}
			if tc.image {
				exec.image = &coreexecutor.ImageGenerationStreamPassthroughState{}
				ctx = WithImageGenerationStreamPassthrough(ctx, true)
				ctx = WithImageGenerationStreamPassthroughState(ctx, exec.image)
			}
			manager := coreauth.NewManager(nil, nil, nil)
			manager.RegisterExecutor(exec)
			model := "boundary-" + strings.ReplaceAll(tc.name, " ", "-")
			for i := range 2 {
				a := &coreauth.Auth{ID: fmt.Sprintf("%s-%d", model, i), Provider: "codex", Status: coreauth.StatusActive}
				if _, err := manager.Register(coreauth.WithSkipPersist(ctx), a); err != nil {
					t.Fatal(err)
				}
				registry.GetGlobalRegistry().RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: model}})
				t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(a.ID) })
			}
			h := NewBaseAPIHandlers(&config.SDKConfig{PassthroughHeaders: true, Streaming: config.StreamingConfig{BootstrapRetries: 1, TrustUpstreamSSE: tc.trusted}}, manager)
			data, headers, failures := h.ExecuteStreamWithProviders(ctx, []string{"codex"}, "openai-response", model, []byte(`{"input":"fixture"}`), "")
			firstHeaders := headers.Clone()
			var frames [][]byte
			if data != nil {
				for payload := range data {
					frames = append(frames, payload)
				}
			}
			for failure := range failures {
				t.Fatalf("unexpected failure: %v", failure.Error)
			}
			if exec.Calls() != 2 || firstHeaders.Get("X-Attempt") != "2" || firstHeaders.Get("X-Discarded") != "" || headers.Get("X-Attempt") != "2" {
				t.Fatalf("attempts=%d headers=%v final=%v", exec.Calls(), firstHeaders, headers)
			}
			if len(frames) != 1 || string(frames[0]) != streamBoundaryWinner {
				t.Fatalf("provisional state leaked into the replacement stream: %q", frames)
			}
		})
	}
}

func TestHandlerExplicitRouteRejectionContract(t *testing.T) {
	h := NewBaseAPIHandlers(&config.SDKConfig{}, nil)
	for _, tc := range []struct {
		model   string
		status  int
		message string
	}{{"  ", 400, "model is required"}, {"  missing  ", 502, "no provider configured for model missing"}} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			_, _, failure := h.ExecuteWithProvidersAndExecutionModel(t.Context(), nil, "openai", tc.model, "override", nil, "")
			if failure == nil || failure.StatusCode != tc.status || failure.Error.Error() != tc.message {
				t.Fatalf("buffered failure = %v", failure)
			}
			data, headers, errs := h.ExecuteStreamWithProvidersAndExecutionModel(t.Context(), nil, "openai", tc.model, "override", nil, "")
			if data != nil || headers != nil || len(errs) != 1 {
				t.Fatal("local rejection must return only a single buffered error")
			}
			failure = <-errs
			if failure == nil || failure.StatusCode != tc.status || failure.Error.Error() != tc.message {
				t.Fatalf("stream failure = %v", failure)
			}
			if _, ok := <-errs; ok {
				t.Fatal("rejection error channel stayed open")
			}
		})
	}
}

func TestHandlerStreamControlBufferCommitBoundary(t *testing.T) {
	stream := executionStream{
		bootstrap: streamBootstrap{ready: make(chan struct{})},
		data:      make(chan []byte, 2),
	}
	attempt := streamAttempt{stream: &stream}
	prefix := bytes.Repeat([]byte("x"), maxStreamingBootstrapBufferBytes)
	prefix[0] = ':'
	prefix[len(prefix)-1] = '\n'
	if !attempt.forwardPayload(prefix, true, false) || stream.bootstrap.committed || len(stream.data) != 0 {
		t.Fatal("a control prefix at the buffer limit must remain provisional")
	}
	clear(prefix)
	next := []byte(": extra\n")
	if !attempt.forwardPayload(next, true, false) || !stream.bootstrap.committed || len(stream.data) != 2 {
		t.Fatal("overflow must publish the prefix and the new frame in order")
	}
	clear(next)
	first := <-stream.data
	if len(first) != maxStreamingBootstrapBufferBytes || first[0] != ':' || first[len(first)-1] != '\n' || string(<-stream.data) != ": extra\n" {
		t.Fatal("delivered frames aliased their input or changed order")
	}
	if attempt.buffer.Len() != 0 {
		t.Fatal("provisional bytes retained after commit")
	}
}

func TestHandlerStreamCancellationReleasesBlockedDelivery(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	request := []byte(`{"input":"held only until commit"}`)
	stream := executionStream{
		bootstrap: streamBootstrap{
			req:   coreexecutor.Request{Payload: request},
			opts:  coreexecutor.Options{OriginalRequest: request, UsageOutcome: coreexecutor.NewBootstrapUsageOutcome()},
			ready: make(chan struct{}),
		},
		data:     make(chan []byte),
		failures: make(chan *interfaces.ErrorMessage, 1),
		done:     ctx.Done(),
	}
	chunks := make(chan coreexecutor.StreamChunk, 1)
	chunks <- coreexecutor.StreamChunk{Payload: []byte(streamBoundaryWinner)}
	released := make(chan struct{})
	h := NewBaseAPIHandlers(&config.SDKConfig{}, nil)
	go stream.run(ctx, h, streamProtocol{handlerType: "openai-response"}, chunks, func() { close(released) })
	select {
	case <-stream.bootstrap.ready:
	case <-time.After(3 * time.Second):
		t.Fatal("waiting for a downstream reader blocked header publication")
	}
	if stream.bootstrap.req.Payload != nil || stream.bootstrap.opts.OriginalRequest != nil || !bytes.Contains(request, []byte("held")) {
		t.Fatal("commit must drop local replay copies without mutating the caller's bytes")
	}
	select {
	case <-released:
		t.Fatal("request admission released before delivery or cancellation")
	default:
	}
	cancel()
	select {
	case <-released:
	case <-time.After(3 * time.Second):
		t.Fatal("cancellation left a blocked writer or live request admission")
	}
	if _, ok := <-stream.data; ok {
		t.Fatal("cancelled stream delivered data")
	}
	if _, ok := <-stream.failures; ok {
		t.Fatal("downstream cancellation became an upstream error")
	}
}
