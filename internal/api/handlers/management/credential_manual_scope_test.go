package management

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	web "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestCredentialTaskManualLookupRequiresExactIdentity(t *testing.T) {
	h, _, _ := newChatGPTWebManagementTestHandler(t, &chatGPTWebManagementTestExecutor{})
	configureChatGPTWebManualReloginJournalForTest(t, h)
	tasks := h.chatGPTWebTaskManager()
	_, _, err := tasks.createManualReloginOperation(&coreauth.Auth{ID: "sample.json"}, "sample.json", "original", "example")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := tasks.findManualReloginOperation("", "sample.json", "replacement", true); ok {
		t.Fatal("new credential reused a task for a different identity")
	}
	if _, ok := tasks.findManualReloginOperation("unknown", "sample.json", "", false); ok {
		t.Fatal("unknown key matched an unrelated task")
	}
	if _, ok := tasks.findManualReloginOperation("", "sample.json", "original", true); !ok {
		t.Fatal("original task missing")
	}
}

func TestCredentialTaskManualWorkCanceledOnReplacement(t *testing.T) {
	for _, suffix := range []string{"", "?async=true"} {
		t.Run("relogin"+suffix, func(t *testing.T) {
			started, stopped := make(chan struct{}), make(chan struct{})
			executor := &chatGPTWebManagementTestExecutor{reloginFn: func(ctx context.Context, a *coreauth.Auth) (*coreauth.Auth, bool, error) {
				close(started)
				<-ctx.Done()
				close(stopped)
				return a, false, ctx.Err()
			}}
			h, manager, _ := newChatGPTWebManagementTestHandler(t, executor)
			configureChatGPTWebManualReloginJournalForTest(t, h)
			c := activeChatGPTWebManagementTestCredential(web.LoginInput{Email: "manual@example.invalid"})
			auth, err := h.webCredentialWork().persistChatGPTWebLoginCredential(t.Context(), chatGPTWebCredentialFileName(c.Email), c, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, "/chatgpt-web/auth-files/"+url.PathEscape(auth.FileName)+"/relogin"+suffix, nil)
			r := chatGPTWebManagementTestRouter(h)
			response := httptest.NewRecorder()
			done := make(chan struct{})
			go func() { defer close(done); r.ServeHTTP(response, req) }()
			select {
			case <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("operation never started")
			}
			store, _ := manager.CredentialStoreSnapshot()
			manager.SetStore(store)
			select {
			case <-stopped:
			case <-time.After(time.Second):
				t.Fatal("provider not canceled on replacement")
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("response not completed")
			}
			if suffix == "" && response.Code != http.StatusConflict || suffix != "" && response.Code != http.StatusAccepted {
				t.Fatalf("status %d", response.Code)
			}
		})
	}
}
