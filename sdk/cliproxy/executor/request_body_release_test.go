package executor

import (
	"io"
	"testing"
)

func TestRequestBodyReleaseControllerReleaseCallbacks(t *testing.T) {
	ctrl := NewRequestBodyReleaseController(12, []byte("<released>"))
	var got string
	ctrl.RegisterReleaseCallback(func(placeholder []byte) {
		got = string(placeholder)
	})
	if !ctrl.Replayable() {
		t.Fatal("Replayable() = false before release")
	}
	if !ctrl.Release() {
		t.Fatal("Release() = false, want first release to win")
	}
	if ctrl.Replayable() {
		t.Fatal("Replayable() = true after release")
	}
	if got != "<released>" {
		t.Fatalf("callback placeholder = %q, want <released>", got)
	}
	if ctrl.Release() {
		t.Fatal("second Release() = true, want false")
	}
}

func TestRequestBodyReleaseControllerLogOnlyStaysReplayable(t *testing.T) {
	ctrl := NewRequestBodyReleaseControllerWithMode(12, []byte("<released>"), true)
	if !ctrl.LogOnly() {
		t.Fatal("LogOnly() = false, want true")
	}
	if !ctrl.Release() {
		t.Fatal("Release() = false, want first release to win")
	}
	if !ctrl.Replayable() {
		t.Fatal("Replayable() = false after log-only release")
	}
}

func TestRequestBodyReleasePlaceholders(t *testing.T) {
	if got := string(RequestBodyReleaseTimerPlaceholder(12, 0, false)); got != "<request body released; original size 12 bytes>" {
		t.Fatalf("timer placeholder without timer = %q", got)
	}
	if got := string(RequestBodyReleaseTimerPlaceholder(12, 30, true)); got != "<request body log released after 30s; original size 12 bytes>" {
		t.Fatalf("log timer placeholder = %q", got)
	}
	if got := string(RequestBodyReleaseStreamPlaceholder(12, false)); got != "<request body released after stream established; original size 12 bytes>" {
		t.Fatalf("stream placeholder = %q", got)
	}
}

func TestReleasableBytesReleaseDropsReference(t *testing.T) {
	holder := NewReleasableBytes([]byte("large-body"))
	if got := string(holder.Bytes()); got != "large-body" {
		t.Fatalf("Bytes() = %q, want large-body", got)
	}
	holder.Release()
	if got := holder.Bytes(); got != nil {
		t.Fatalf("Bytes() after Release() = %q, want nil", got)
	}
}

func TestReleasableBytesReplaceSwapsReference(t *testing.T) {
	holder := NewReleasableBytes([]byte("large-body"))
	holder.Replace([]byte("metadata"))
	if got := string(holder.Bytes()); got != "metadata" {
		t.Fatalf("Bytes() after Replace() = %q, want metadata", got)
	}
}

func TestRegisterRequestBodyReleaseCleanupClearsLocalCopies(t *testing.T) {
	ctrl := NewRequestBodyReleaseController(1024, []byte("<released>"))
	req := Request{Payload: []byte("payload")}
	opts := Options{
		OriginalRequest: []byte("original"),
		Metadata: map[string]any{
			BodyReleaseControllerMetadataKey: ctrl,
		},
	}
	unregister := RegisterRequestBodyReleaseCleanup(nil, &req, &opts)
	defer unregister()

	ctrl.Release()

	if req.Payload != nil {
		t.Fatalf("req.Payload after release = %q, want nil", req.Payload)
	}
	if opts.OriginalRequest != nil {
		t.Fatalf("opts.OriginalRequest after release = %q, want nil", opts.OriginalRequest)
	}
}

func TestReleasableReadCloserReleasesOnEOF(t *testing.T) {
	released := false
	reader := NewReleasableReadCloser([]byte("hello"), func() {
		released = true
	})
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll() error = %v", err)
	}
	if string(data) != "hello" {
		t.Fatalf("data = %q, want hello", data)
	}
	if !released {
		t.Fatal("released = false after EOF")
	}
}

func TestRequestBodyCleanupControllerPrecedence(t *testing.T) {
	contextController := NewRequestBodyReleaseController(1, nil)
	ctx := WithRequestBodyReleaseController(t.Context(), contextController)
	logs := NewRequestBodyReleaseControllerWithMode(1, nil, true)
	opts := Options{Metadata: map[string]any{BodyReleaseControllerMetadataKey: logs}, OriginalRequest: []byte("a")}
	req := Request{Payload: []byte("b")}
	defer RegisterRequestBodyReleaseCleanup(ctx, &req, &opts)()
	contextRequest := Request{Payload: []byte("c")}
	defer RegisterRequestBodyReleaseCleanup(ctx, &contextRequest, nil)()
	called := false
	defer RegisterRequestBodyReleaseCallback(ctx, opts, func([]byte) { called = true })()
	logs.Release()
	contextController.Release()
	if called || string(req.Payload) != "b" || string(opts.OriginalRequest) != "a" {
		t.Fatal("log-only metadata must suppress the context release")
	}
	if contextRequest.Payload != nil {
		t.Fatal("missing options should fall back to the context controller")
	}
}

func TestRequestBodyCleanupDisabledAllocations(t *testing.T) {
	req := Request{}
	opts := Options{}
	for _, metadata := range []map[string]any{nil, {BodyReleaseControllerMetadataKey: NewRequestBodyReleaseControllerWithMode(1, nil, true)}} {
		opts.Metadata = metadata
		if allocs := testing.AllocsPerRun(100, func() { RegisterRequestBodyReleaseCleanup(nil, &req, &opts)() }); allocs != 0 {
			t.Fatalf("inactive cleanup allocated %v times; want zero", allocs)
		}
	}
}
