package management

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	web "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestCredentialTaskScopeRetiresInFlightLogin(t *testing.T) {
	started, finished := make(chan struct{}), make(chan struct{})
	e := &chatGPTWebManagementTestExecutor{loginFn: func(ctx context.Context, _ web.LoginInput) (*web.Credential, error) {
		close(started)
		<-ctx.Done()
		close(finished)
		return nil, ctx.Err()
	}}
	h, manager, _ := newChatGPTWebManagementTestHandler(t, e)
	r := chatGPTWebManagementTestRouter(h)
	create := performChatGPTWebManagementRequest(t, r, http.MethodPost, "/chatgpt-web/login-tasks", "fixture@example.invalid---sample---JBSWY3DPEHPK3PXP")
	var task chatGPTWebLoginTask
	decodeChatGPTWebManagementResponse(t, create, &task)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("login did not start")
	}
	store, _ := manager.CredentialStoreSnapshot()
	manager.SetStore(store)
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Error("login still running after store replacement")
	}
	assertRetiredTaskHidden(t, r, "/chatgpt-web/login-tasks/"+task.ID)
}

func TestCredentialTaskScopeHidesOldResultsAfterRebind(t *testing.T) {
	h, manager, _ := newChatGPTWebManagementTestHandler(t, &chatGPTWebManagementTestExecutor{})
	r := chatGPTWebManagementTestRouter(h)
	r.POST("/identity", h.StartCodexAgentIdentityConversionTask)
	r.GET("/identity/:id", h.GetCodexAgentIdentityConversionTask)
	r.DELETE("/identity/:id", h.CancelCodexAgentIdentityConversionTask)
	start := func(path string) string {
		t.Helper()
		result := performChatGPTWebManagementRequest(t, r, http.MethodPost, path, `{"names":["missing.json"]}`)
		if result.Code != http.StatusAccepted {
			t.Fatalf("%s returned %d", path, result.Code)
		}
		var task struct{ ID string }
		decodeChatGPTWebManagementResponse(t, result, &task)
		return path + "/" + task.ID
	}
	imported := startChatGPTWebImportTask(t, r, []chatGPTWebImportTestFile{{field: "files", name: "sample.json", data: "{}"}})
	paths := []string{"/chatgpt-web/import-tasks/" + imported.ID, start("/chatgpt-web/conversion-tasks"), start("/identity")}
	h.chatGPTWebMutationTaskManager().workers.Wait()
	h.codexAgentIdentityTaskManager().workers.Wait()
	for _, p := range paths {
		if got := performChatGPTWebManagementRequest(t, r, http.MethodGet, p, ""); got.Code != http.StatusOK && got.Code != http.StatusMultiStatus {
			t.Fatalf("missing prior result %d", got.Code)
		}
	}
	h.SetAuthManager(coreauth.NewManagerWithIsolatedModels(nil, nil, nil))
	h.SetAuthManager(manager)
	for _, p := range paths {
		assertRetiredTaskHidden(t, r, p)
	}
}

func assertRetiredTaskHidden(t *testing.T, r http.Handler, path string) {
	t.Helper()
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		if got := performChatGPTWebManagementRequest(t, r, method, path, ""); got.Code != http.StatusNotFound {
			t.Errorf("%s %s returned %d after retirement", method, path, got.Code)
		}
	}
}

func TestCredentialTaskScopeRefusesRetiredAdmission(t *testing.T) {
	h, _, _ := newChatGPTWebManagementTestHandler(t, &chatGPTWebManagementTestExecutor{})
	original := h.credentialTaskOperation()
	h.credentialResources().retireBinding()
	if _, _, err := h.chatGPTWebTaskManager().create(original.lifetime, nil); !errors.Is(err, errCredentialOwnerChanged) {
		t.Errorf("login admission %v", err)
	}
	if _, _, err := h.chatGPTWebMutationTaskManager().create(original.lifetime, chatGPTWebMutationTaskImport, nil); !errors.Is(err, errCredentialOwnerChanged) {
		t.Errorf("import admission %v", err)
	}
	if _, _, err := h.codexAgentIdentityTaskManager().create(original.lifetime, []codexAgentIdentityTaskResult{{SourceName: "old.json"}}); !errors.Is(err, errCredentialOwnerChanged) {
		t.Errorf("identity admission %v", err)
	}
}
