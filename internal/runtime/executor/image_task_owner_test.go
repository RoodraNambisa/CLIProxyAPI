package executor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestWebImageTaskOwnershipDuringRequest(t *testing.T) {
	started := make(chan struct{})
	var once sync.Once
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		once.Do(func() { close(started) })
		<-r.Context().Done()
	}))
	defer upstream.Close()
	owner, peer := NewChatGPTWebExecutor(nil, nil), NewChatGPTWebExecutor(nil, nil)
	owner.runtimeBaseURL = upstream.URL
	defer owner.Close()
	defer peer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := owner.Execute(ctx, chatGPTWebRuntimeAuth(), core.Request{Model: "gpt-image-2", Payload: []byte(`{"model":"gpt-image-2","input":"sample","tools":[{"type":"image_generation"}]}`)}, core.Options{SourceFormat: translator.FormatCodex, ResponseFormat: translator.FormatCodex})
		done <- err
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("did not reach fixture: %v", err)
	case <-ctx.Done():
		t.Fatal("timeout")
	}
	snapshot := owner.ChatGPTWebImageTasksSnapshot()
	if snapshot.Active != 1 || len(snapshot.Tasks) != 1 {
		t.Fatalf("active=%d", snapshot.Active)
	}
	id := snapshot.Tasks[0].ID
	if peer.ChatGPTWebImageTasksSnapshot().Active != 0 {
		t.Error("unrelated executor exposed an active task")
	}
	if _, ok := peer.CancelChatGPTWebImageTask(id); ok {
		t.Error("unrelated executor accepted cancellation")
	}
	if _, ok := owner.CancelChatGPTWebImageTask(id); !ok {
		t.Fatal("owner could not cancel its task")
	}
	select {
	case err := <-done:
		if err == nil {
			t.Error("task ignored cancellation")
		}
	case <-ctx.Done():
		t.Fatal("task did not stop")
	}
	if owner.ChatGPTWebImageTasksSnapshot().Active != 0 {
		t.Fatal("finished task retained")
	}
	if _, ok := peer.CancelChatGPTWebImageTask(id); ok {
		t.Error("peer learned about canceled task")
	}
}
