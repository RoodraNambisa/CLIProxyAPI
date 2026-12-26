package executor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestChatGPTWebLibraryCancellationClosesOwnedBody(t *testing.T) {
	for _, source := range []string{"request", "executor"} {
		t.Run(source, func(t *testing.T) { testLibraryReadCancellation(t, source) })
	}
}
func testLibraryReadCancellation(t *testing.T, source string) {
	reading, disconnected := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/backend-api/files/library/storage/usage" || r.Method != http.MethodGet {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") == "" {
			t.Error("missing authentication")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{"))
		w.(http.Flusher).Flush()
		close(reading)
		<-r.Context().Done()
		close(disconnected)
	}))
	defer server.Close()
	executor := NewChatGPTWebExecutor(nil, nil)
	executor.runtimeBaseURL = server.URL
	defer func() { _ = executor.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := executor.CleanupLibrary(ctx, chatGPTWebRuntimeAuth(), nil); done <- err }()
	select {
	case <-reading:
	case <-time.After(3 * time.Second):
		t.Fatal("body read did not start")
	}
	if source == "request" {
		cancel()
	} else {
		stopped := make(chan error, 1)
		go func() { stopped <- executor.Close() }()
		select {
		case err := <-stopped:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("executor failed to drain the library read")
		}
	}
	select {
	case <-disconnected:
	case <-time.After(3 * time.Second):
		t.Fatal("owned connection was not closed")
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled operation succeeded")
		}
		if source == "request" && !errors.Is(err, context.Canceled) && ctx.Err() == nil {
			t.Fatal("missing cancellation")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("body reader did not exit")
	}
}

func TestChatGPTWebLibraryRejectsCallsAfterClose(t *testing.T) {
	calls := make(chan struct{}, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls <- struct{}{}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	e := NewChatGPTWebExecutor(nil, nil)
	e.runtimeBaseURL = server.URL
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	_, manual := e.CleanupLibrary(t.Context(), chatGPTWebRuntimeAuth(), nil)
	_, auto := e.CleanupLibraryWhenFull(t.Context(), chatGPTWebRuntimeAuth(), 1, nil)
	if !errors.Is(manual, context.Canceled) || !errors.Is(auto, context.Canceled) || len(calls) != 0 {
		t.Fatalf("retired executor made %d library requests", len(calls))
	}
}
