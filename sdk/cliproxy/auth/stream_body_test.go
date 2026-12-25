package auth

import (
	"bytes"
	"testing"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestStreamBodyReleaseAfterBootstrap(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		logOnly, viaContext, release bool
		keep                         bool
	}{
		{"metadata", false, false, true, false},
		{"context", false, true, true, false},
		{"logs only", true, false, true, true},
		{"still active", false, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			selector := &recordingBindSelector{}
			m := NewManagerWithIsolatedModels(nil, selector, nil)
			auth, err := m.Register(t.Context(), &Auth{ID: "stream-body", Provider: "fixture", Status: StatusActive})
			if err != nil {
				t.Fatal(err)
			}
			in := make(chan core.StreamChunk, 2)
			in <- core.StreamChunk{Payload: []byte("first")}
			provider := &streamResultTestExecutor{id: auth.Provider, results: map[string]*core.StreamResult{"model": {Chunks: in}}}
			body := bytes.Repeat([]byte("a"), 1<<20)
			ctrl := core.NewRequestBodyReleaseControllerWithMode(int64(len(body)), nil, tc.logOnly)
			opts := core.Options{Stream: true, OriginalRequest: body, Metadata: map[string]any{}}
			ctx := t.Context()
			if tc.viaContext {
				ctx = core.WithRequestBodyReleaseController(ctx, ctrl)
			} else {
				opts.Metadata[core.BodyReleaseControllerMetadataKey] = ctrl
			}
			out, err := m.executeStreamWithModelPool(ctx, ctx, provider, auth, []string{auth.Provider}, auth.Provider,
				core.Request{Model: "model", Payload: body}, opts, "model", []string{"model"}, false, OAuthModelAliasResult{}, nil)
			if err != nil {
				close(in)
				t.Fatal(err)
			}
			if c := <-out.Chunks; string(c.Payload) != "first" || c.Err != nil {
				close(in)
				t.Fatalf("bootstrap: %v", c.Err)
			}
			if tc.release {
				ctrl.Release()
			}
			in <- core.SuccessfulStreamTerminalChunk()
			close(in)
			for chunk := range out.Chunks {
				if chunk.Err != nil {
					t.Fatal(chunk.Err)
				}
			}
			want := 0
			if tc.keep {
				want = len(body)
			}
			if got := selector.BoundOriginalRequestLengths(); len(got) != 1 || got[0] != want {
				t.Errorf("body visible to feedback = %v, want [%d]", got, want)
			}
		})
	}
}

func TestStreamBodyReleaseRetainsCapturedAffinity(t *testing.T) {
	s := NewSessionAffinitySelector(&RoundRobinSelector{})
	defer s.Stop()
	m := NewManagerWithIsolatedModels(nil, s, nil)
	auth, err := m.Register(t.Context(), &Auth{ID: "affinity", Provider: "fixture", Status: StatusActive})
	if err != nil {
		t.Fatal(err)
	}
	in := make(chan core.StreamChunk, 2)
	in <- core.StreamChunk{Payload: []byte("first")}
	provider := &streamResultTestExecutor{id: auth.Provider, results: map[string]*core.StreamResult{"model": {Chunks: in}}}
	body := []byte(`{"prompt_cache_key":"fixture-session","model":"model"}`)
	ctrl := core.NewRequestBodyReleaseController(int64(len(body)), nil)
	req := core.Request{Model: "model", Payload: body}
	opts := s.withBasicAffinityIdentity(t.Context(), req, core.Options{Stream: true, OriginalRequest: body, Metadata: map[string]any{core.BodyReleaseControllerMetadataKey: ctrl}})
	primary, _ := s.sessionIDs(t.Context(), opts)
	if primary == "" {
		t.Fatal("fixture did not yield a session identity")
	}
	out, err := m.executeStreamWithModelPool(t.Context(), t.Context(), provider, auth, []string{auth.Provider}, auth.Provider, req, opts, "model", []string{"model"}, false, OAuthModelAliasResult{}, nil)
	if err != nil {
		close(in)
		t.Fatal(err)
	}
	if got := <-out.Chunks; string(got.Payload) != "first" {
		close(in)
		t.Fatal("lost first chunk")
	}
	ctrl.Release()
	in <- core.SuccessfulStreamTerminalChunk()
	close(in)
	for c := range out.Chunks {
		if c.Err != nil {
			t.Fatal(c.Err)
		}
	}
	if got, ok := s.cache.Get(auth.Provider + "::" + primary + "::model"); !ok || got != auth.ID {
		t.Errorf("captured binding=%q, present=%t", got, ok)
	}
}

func TestStreamBodySnapshotsAndReleaseRace(t *testing.T) {
	for i := range 128 {
		body := []byte("payload")
		original := []byte("original")
		ctrl := core.NewRequestBodyReleaseController(int64(len(body)), nil)
		opts := core.Options{OriginalRequest: original, Metadata: map[string]any{core.BodyReleaseControllerMetadataKey: ctrl}}
		req := core.Request{Payload: body}
		held := holdStreamBodies(t.Context(), &req, &opts)
		if held == nil || req.Payload != nil || opts.OriginalRequest != nil {
			t.Fatal("pool retained an untracked reference")
		}
		a, b := req, opts
		if !held.load(&a, &b) || &a.Payload[0] != &body[0] || &b.OriginalRequest[0] != &original[0] {
			t.Fatal("an eligible retry must share both immutable slices")
		}
		done := make(chan struct{})
		go func() { defer close(done); ctrl.Release() }()
		if held.load(&req, &opts) && (!bytes.Equal(req.Payload, body) || !bytes.Equal(opts.OriginalRequest, original)) {
			t.Fatalf("incomplete snapshot at %d", i)
		}
		<-done
		if held.load(&req, &opts) || req.Payload != nil || opts.OriginalRequest != nil || held.feedbackBody() != nil {
			t.Fatal("released request remained replayable")
		}
		held.close()
	}
}

func TestStreamBodiesDisabledDoesNotAllocate(t *testing.T) {
	ctrl := core.NewRequestBodyReleaseControllerWithMode(1024, nil, true)
	for _, opts := range []core.Options{{}, {Metadata: map[string]any{core.BodyReleaseControllerMetadataKey: ctrl}}} {
		req := core.Request{Payload: []byte("unchanged")}
		ctx := t.Context()
		if n := testing.AllocsPerRun(500, func() {
			if holdStreamBodies(ctx, &req, &opts) != nil || len(req.Payload) == 0 {
				panic("inactive controller took ownership")
			}
		}); n != 0 {
			t.Errorf("disabled allocations: %f", n)
		}
	}
}
