package management

import (
	"bytes"
	"context"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type rebindOnRead struct {
	io.Reader
	apply func()
}

func (r *rebindOnRead) Read(b []byte) (int, error) {
	if r.apply != nil {
		r.apply()
		r.apply = nil
	}
	return r.Reader.Read(b)
}

func TestManagementUploadRefusesReboundTask(t *testing.T) {
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	writeChatGPTWebImportParts(t, w, []chatGPTWebImportTestFile{{field: "files", name: "fixture.json", data: "{}"}}, nil)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name        string
		start       func(*Handler, *gin.Context)
		contentType string
		input       string
	}{
		{"import", (*Handler).StartChatGPTWebImportTask, w.FormDataContentType(), body.String()},
		{"conversion", (*Handler).StartChatGPTWebConversionTask, "application/json", `{"names":["fixture.json"]}`},
		{"login", (*Handler).StartChatGPTWebLoginTask, "text/plain", "fixture@example.invalid---sample---JBSWY3DPEHPK3PXP"},
		{"identity", (*Handler).StartCodexAgentIdentityConversionTask, "application/json", `{"names":["fixture.json"]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, first, _ := newChatGPTWebManagementTestHandler(t, &chatGPTWebManagementTestExecutor{})
			payload := &rebindOnRead{Reader: bytes.NewBufferString(tc.input), apply: func() {
				h.SetAuthManager(coreauth.NewManagerWithIsolatedModels(nil, nil, nil))
				h.SetAuthManager(first)
			}}
			response := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(response)
			c.Request = httptest.NewRequest(http.MethodPost, "/", payload)
			c.Request.Header.Set("Content-Type", tc.contentType)
			tc.start(h, c)
			if response.Code != http.StatusConflict || payload.apply != nil {
				t.Fatalf("retired task status = %d, want conflict", response.Code)
			}
		})
	}
}

func TestRetiredWebTaskDoesNotBeginLogin(t *testing.T) {
	executor := &chatGPTWebManagementTestExecutor{}
	executor.loginFn = func(context.Context, chatgptwebauth.LoginInput) (*chatgptwebauth.Credential, error) {
		t.Fatal("called executor from retired task")
		return nil, nil
	}
	h, manager, _ := newChatGPTWebManagementTestHandler(t, executor)
	work := h.webCredentialWork()
	store, _ := manager.CredentialStoreSnapshot()
	manager.SetStore(store)
	result := work.executeChatGPTWebLogin(t.Context(), chatGPTWebLoginInput{Email: "fixture@example.invalid"}, executor, nil)
	if result.HTTPStatus != http.StatusConflict || result.ErrorCategory != "credential_changed" {
		t.Fatalf("retired login status= %d, reason = %q", result.HTTPStatus, result.ErrorCategory)
	}
}

func TestWebCredentialWriteChecksOwnerAfterHook(t *testing.T) {
	h, first, dir := newChatGPTWebManagementTestHandler(t, &chatGPTWebManagementTestExecutor{})
	h.SetPostAuthHook(func(context.Context, *coreauth.Auth) error {
		h.SetAuthManager(coreauth.NewManagerWithIsolatedModels(nil, nil, nil))
		return nil
	})
	credential := activeChatGPTWebManagementTestCredential(chatgptwebauth.LoginInput{Email: "fixture@example.invalid"})
	_, err := h.webCredentialWork().persistChatGPTWebLoginCredential(t.Context(), "fixture.json", credential, nil, nil)
	if !errors.Is(err, errCredentialOwnerChanged) {
		t.Errorf("post-hook write error = %v", err)
	}
	if _, ok := first.GetByID("fixture.json"); ok {
		t.Error("stale registration became visible")
	}
	if entries, errRead := os.ReadDir(dir); errRead != nil || len(entries) > 0 {
		t.Errorf("retired write changed credential directory: %d files, %v", len(entries), errRead)
	}
}
