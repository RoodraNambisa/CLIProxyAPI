package cliproxy

import (
	"context"
	"net/http"
	"strings"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexcookie"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type authMaintenanceHook struct {
	service *Service
}

func (h authMaintenanceHook) OnAuthRegistered(ctx context.Context, auth *coreauth.Auth) {
	h.handleAuthChange(ctx, auth)
}

func (h authMaintenanceHook) OnAuthUpdated(ctx context.Context, auth *coreauth.Auth) {
	h.handleAuthChange(ctx, auth)
}

func (h authMaintenanceHook) handleAuthChange(ctx context.Context, auth *coreauth.Auth) {
	if h.service == nil || auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	if h.service.coreManager != nil {
		if current, ok := h.service.coreManager.CurrentAuthInstallation(auth); ok {
			if current.ExecutionProvider() == "codex" && current.Attributes["api_key"] == "" {
				codexcookie.Default.IdentityChanged(current.ID, executorhelps.StateCredential(current, "").Owner)
			} else {
				codexcookie.Default.Forget(current.ID)
			}
		}
	}
	if auth.Provider == "copilot" {
		h.service.wakeCopilotDiscovery(auth)
	}
	h.service.markAuthMaintenanceChange(auth.ID)
	if ctx != nil && ctx.Value(modelSyncHookSuppressedContextKey{}) != nil {
		if h.service.coreManager != nil {
			current, ok := h.service.coreManager.CurrentAuthInstallation(auth)
			if !ok {
				return
			}
			auth = current
		}
		if nativeChatGPTWeb := isNativeChatGPTWebAuth(auth); nativeChatGPTWeb {
			h.service.ensureExecutorsForAuth(auth)
			if auth.Disabled || auth.Status == coreauth.StatusDisabled || !auth.LifecycleSelectable() ||
				coreauth.ChatGPTWebImportIntent(auth, coreauth.ChatGPTWebImportSessionIntent) {
				h.service.cancelChatGPTWebBackgroundMaintenance(auth, "auth_lifecycle_unavailable")
			} else {
				h.service.syncChatGPTWebAccountInfoRecovery(auth)
				h.service.restoreChatGPTWebImportAccountInfoIntent(auth)
			}
		}
		return
	}
	unlockTransition, errTransition := h.service.lockAuthModelTransitionContext(ctx, auth.ID)
	if errTransition != nil {
		if h.service.coreManager != nil {
			if current, ok := h.service.coreManager.CurrentAuthInstallation(auth); ok {
				if isNativeChatGPTWebAuth(current) {
					h.service.ensureExecutorsForAuth(current)
					if current.Disabled || current.Status == coreauth.StatusDisabled || !current.LifecycleSelectable() ||
						coreauth.ChatGPTWebImportIntent(current, coreauth.ChatGPTWebImportSessionIntent) {
						h.service.cancelChatGPTWebBackgroundMaintenance(current, "auth_lifecycle_unavailable")
					} else {
						h.service.syncChatGPTWebAccountInfoRecovery(current)
						h.service.restoreChatGPTWebImportAccountInfoIntent(current)
					}
					h.service.triggerChatGPTWebRelogin(current)
				}
				if !isNativeChatGPTWebAuth(current) ||
					(current.LifecycleSelectable() && !coreauth.ChatGPTWebImportIntent(current, coreauth.ChatGPTWebImportSessionIntent)) {
					h.service.enqueueModelSyncTaskForInstallation(
						current.ID,
						current.RuntimeInstallationID(),
						true,
					)
				}
			}
		}
		return
	}
	if h.service.coreManager != nil {
		current, ok := h.service.coreManager.CurrentAuthInstallation(auth)
		if !ok {
			unlockTransition()
			return
		}
		auth = current
	}
	provider := strings.ToLower(strings.TrimSpace(auth.Provider))
	nativeChatGPTWeb := isNativeChatGPTWebAuth(auth)
	registeredProvider := registry.GetGlobalRegistry().GetProviderForClient(auth.ID)
	if nativeChatGPTWeb {
		h.service.ensureExecutorsForAuth(auth)
		if auth.Disabled || auth.Status == coreauth.StatusDisabled || !auth.LifecycleSelectable() ||
			coreauth.ChatGPTWebImportIntent(auth, coreauth.ChatGPTWebImportSessionIntent) {
			h.service.cancelChatGPTWebBackgroundMaintenance(auth, "auth_lifecycle_unavailable")
		} else {
			h.service.syncChatGPTWebAccountInfoRecovery(auth)
			h.service.restoreChatGPTWebImportAccountInfoIntent(auth)
		}
	}
	if provider != "antigravity" {
		h.service.antigravityModelCapabilities.Delete(auth.ID)
	}
	if !nativeChatGPTWeb {
		h.service.chatGPTWebModelCatalog.Delete(auth.ID)
	}
	if auth.Disabled || auth.Status == coreauth.StatusDisabled {
		h.service.chatGPTWebModelCatalog.Delete(auth.ID)
		GlobalModelRegistry().UnregisterClient(auth.ID)
		if provider == "antigravity" {
			h.service.antigravityModelCapabilities.Delete(auth.ID)
		}
		unlockTransition()
		return
	}
	registryAction := chatGPTWebRegistryStateNone
	antigravityProviderChanged := false
	antigravityInitialRegistration := false
	if nativeChatGPTWeb {
		if coreauth.ChatGPTWebCredentialRefreshed(ctx) {
			h.service.migrateOpaqueChatGPTWebCatalogAfterRefreshLocked(auth)
		}
		resetTransientState := coreauth.ChatGPTWebCredentialReplaced(ctx)
		registryAction = h.service.reconcileChatGPTWebAuthStateLocked(ctx, auth, resetTransientState, resetTransientState)
	} else if provider != "antigravity" {
		providerChanged := registeredProvider != "" && !strings.EqualFold(registeredProvider, provider)
		preserveTransientState := registeredProvider != "" && !providerChanged && authHasTransientState(auth)
		if preserveTransientState {
			h.service.registerModelsForAuthPreservingState(auth)
		} else {
			h.service.registerModelsForAuth(auth)
		}
		unlockTransition()
		if h.service.coreManager != nil {
			if preserveTransientState {
				h.service.coreManager.PruneRegistryModelStatesIfCurrent(ctx, auth)
			} else {
				h.service.coreManager.ReconcileRegistryModelStatesIfCurrent(ctx, auth)
			}
			h.service.coreManager.RefreshSchedulerEntry(auth.ID)
		}
		return
	} else {
		antigravityProviderChanged = registeredProvider != "" && !strings.EqualFold(registeredProvider, provider)
		if antigravityProviderChanged {
			GlobalModelRegistry().UnregisterClient(auth.ID)
		}
		if registeredProvider == "" && h.service.coreManager != nil {
			// Base routing must not wait for the background capability queue.
			h.service.registerModelsForAuth(auth)
			antigravityInitialRegistration = true
		}
	}
	unlockTransition()
	if nativeChatGPTWeb {
		h.service.applyChatGPTWebRegistryState(ctx, auth, registryAction)
	} else if (antigravityProviderChanged || antigravityInitialRegistration) && h.service.coreManager != nil {
		h.service.coreManager.ReconcileRegistryModelStatesIfCurrent(ctx, auth)
		h.service.coreManager.RefreshSchedulerEntry(auth.ID)
	}
	importPolicy, imported := coreauth.ChatGPTWebImportPolicyFromContext(ctx)
	modelSyncReady := !nativeChatGPTWeb ||
		(auth.LifecycleSelectable() && !coreauth.ChatGPTWebImportIntent(auth, coreauth.ChatGPTWebImportSessionIntent))
	if modelSyncReady && (!imported || importPolicy.ValidateModels) {
		if imported {
			h.service.enqueueImportModelSyncTaskForInstallation(
				auth.ID,
				auth.RuntimeInstallationID(),
				true,
			)
		} else {
			h.service.enqueueModelSyncTaskForInstallation(
				auth.ID,
				auth.RuntimeInstallationID(),
				true,
			)
		}
	}
	if nativeChatGPTWeb {
		h.service.triggerChatGPTWebRelogin(auth)
	}
}

func (s *Service) cancelChatGPTWebBackgroundMaintenance(auth *coreauth.Auth, reason string) {
	if s == nil || auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	s.cancelModelSyncTask(auth.ID)
	if s.coreManager == nil {
		return
	}
	registered, ok := s.coreManager.Executor(chatgptwebauth.Provider)
	if !ok || registered == nil {
		return
	}
	closer, ok := registered.(coreauth.AuthInstanceExecutionSessionCloser)
	if !ok {
		return
	}
	closer.CloseAuthInstanceExecutionSessions(auth.ID, auth.RuntimeInstanceID(), reason)
}

func (s *Service) restoreChatGPTWebImportAccountInfoIntent(auth *coreauth.Auth) {
	if s == nil || s.coreManager == nil || auth == nil || auth.Disabled ||
		auth.Status == coreauth.StatusDisabled || !auth.LifecycleSelectable() ||
		!coreauth.ChatGPTWebImportIntent(auth, coreauth.ChatGPTWebImportAccountInfoIntent) {
		return
	}
	cfg := s.currentConfig()
	if cfg == nil || !cfg.ChatGPTWeb.AccountInfo.Resolved().AutomaticRefreshEnabled() ||
		!cfg.ChatGPTWeb.Import.Resolved().RefreshAccountInfoAfterUpload {
		return
	}
	registered, ok := s.coreManager.Executor(chatgptwebauth.Provider)
	if !ok || registered == nil {
		return
	}
	trigger, ok := registered.(interface {
		TriggerImportAccountInfoRefreshState(string) string
	})
	if ok {
		trigger.TriggerImportAccountInfoRefreshState(auth.ID)
	}
}

func (h authMaintenanceHook) OnResult(ctx context.Context, result coreauth.Result) {
	if h.service != nil {
		h.service.triggerChatGPTWebAccountInfoRefresh(result)
		h.service.handleAuthMaintenanceResult(ctx, result)
	}
}

func (s *Service) triggerChatGPTWebAccountInfoRefresh(result coreauth.Result) {
	if s == nil || s.coreManager == nil || result.Success ||
		!strings.EqualFold(strings.TrimSpace(result.Provider), chatgptwebauth.Provider) ||
		!strings.EqualFold(strings.TrimSpace(result.Model), chatgptwebauth.ImageModel) ||
		result.Error == nil || result.Error.StatusCode() != http.StatusTooManyRequests {
		return
	}
	authID := strings.TrimSpace(result.AuthID)
	if authID == "" {
		return
	}
	registered, ok := s.coreManager.Executor(chatgptwebauth.Provider)
	if !ok || registered == nil {
		return
	}
	trigger, ok := registered.(interface {
		TriggerAutomaticAccountInfoRefresh(string) bool
	})
	if !ok {
		return
	}
	trigger.TriggerAutomaticAccountInfoRefresh(authID)
}
