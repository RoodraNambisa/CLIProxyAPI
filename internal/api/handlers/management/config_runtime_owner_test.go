package management

import (
	"context"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"net/http"
	"testing"
)

func TestWebSettingsUseOneRuntimeOwner(t *testing.T) {
	handler, _ := newPersistedChatGPTWebSentinelHandler(t, explicitSentinelConfig(true, 2, 9, 4))
	manager := coreauth.NewManager(nil, nil, nil)
	executor := &sentinelConfigUpdateTestExecutor{}
	manager.RegisterExecutor(executor)
	handler.SetAuthManager(manager)
	handler.SetRuntimeConfigApplier(func(_ context.Context, cfg *config.Config) (config.RuntimeApplyResult, error) {
		executor.UpdateConfig(cfg)
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	c, rec := newChatGPTWebSentinelRequest(http.MethodPatch, `{"sdk-workers":6}`)
	handler.PatchChatGPTWebSentinel(c)
	if rec.Code != 200 || executor.updates != 1 {
		t.Fatalf("status %d, executor applied %d times", rec.Code, executor.updates)
	}
	assertResolvedSentinelConfig(t, executor.resolved, true, 6, 9, 4)
}

func TestWebImportReadsPublishedMaintenancePolicy(t *testing.T) {
	h, _, _ := newChatGPTWebManagementTestHandler(t, &chatGPTWebManagementTestExecutor{})
	credential := &chatgptwebauth.Credential{}
	plan := h.webCredentialWork().chatGPTWebImportMaintenancePlan(credential, false)
	enabled := !plan.refreshAccount
	h.settings.draft.ChatGPTWeb.Import.RefreshAccountInfoAfterUpload = &enabled
	if got := h.webCredentialWork().chatGPTWebImportMaintenancePlan(credential, false); got != plan {
		t.Fatal("unpublished import settings changed the plan")
	}
	if err := h.SetConfig(h.settings.draft); err != nil {
		t.Fatal(err)
	}
	if got := h.webCredentialWork().chatGPTWebImportMaintenancePlan(credential, false); got.refreshAccount != enabled {
		t.Fatal("published settings not applied")
	}
}
