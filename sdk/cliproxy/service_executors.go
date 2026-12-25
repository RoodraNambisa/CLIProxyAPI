package cliproxy

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func openAICompatInfoFromAuth(a *coreauth.Auth) (providerKey string, compatName string, ok bool) {
	if a == nil {
		return "", "", false
	}
	if len(a.Attributes) > 0 {
		providerKey = strings.TrimSpace(a.Attributes["provider_key"])
		compatName = strings.TrimSpace(a.Attributes["compat_name"])
		if compatName != "" {
			if providerKey == "" {
				providerKey = compatName
			}
			return strings.ToLower(providerKey), compatName, true
		}
	}
	if strings.EqualFold(strings.TrimSpace(a.Provider), "openai-compatibility") {
		return "openai-compatibility", strings.TrimSpace(a.Label), true
	}
	return "", "", false
}

type providerBinding struct {
	name   string
	compat bool
}

// Resolve the binding once for both incremental registration and reload.
// Disabled compatibility rows cannot shadow an active provider. Codex keeps
// a transport wrapper even while its credentials are disabled.
func bindingForAuth(a *coreauth.Auth) (providerBinding, bool) {
	if a == nil {
		return providerBinding{}, false
	}
	name := strings.ToLower(strings.TrimSpace(a.Provider))
	if name == "codex" {
		return providerBinding{name: name}, true
	}
	if a.Disabled {
		return providerBinding{}, false
	}
	if key, _, compat := openAICompatInfoFromAuth(a); compat {
		return providerBinding{name: key, compat: true}, true
	}
	if name == "" {
		return providerBinding{name: "openai-compatibility", compat: true}, true
	}
	return providerBinding{name: name}, true
}

func (s *Service) ensureExecutorsForAuth(a *coreauth.Auth) {
	s.ensureExecutorsForAuthWithMode(a, false)
}

func (s *Service) ensureExecutorsForAuthWithMode(a *coreauth.Auth, forceReplace bool) {
	if s == nil || s.coreManager == nil {
		return
	}
	if target, ok := bindingForAuth(a); ok {
		s.bindProviderExecutor(target, a.ID, forceReplace)
	}
}

func (s *Service) bindProviderExecutor(target providerBinding, authID string, forceReplace bool) {
	cfg := s.currentConfig()
	if target.compat {
		s.bindCompatibilityFallback(target.name, cfg)
		return
	}
	if target.name == "codex" {
		if !forceReplace {
			existingExecutor, hasExecutor := s.coreManager.Executor("codex")
			if hasExecutor {
				_, isCodexAutoExecutor := existingExecutor.(*executor.CodexAutoExecutor)
				if isCodexAutoExecutor {
					return
				}
			}
		}
		next := s.providerSessions.Codex(cfg)
		next.SetIPRegionService(s.coreManager.IPRegions())
		if forceReplace {
			s.coreManager.RegisterExecutor(next)
		} else {
			// An unused Codex wrapper owns no connections. In particular, do not
			// close shared session state when another binding won this race.
			s.coreManager.RegisterExecutorIfTypeChanged(next)
		}
		return
	}
	if target.name == "chatgpt-web" {
		s.ensureChatGPTWebExecutor(forceReplace)
		return
	}
	switch target.name {
	case "gemini":
		s.coreManager.RegisterExecutor(executor.NewGeminiExecutor(cfg))
	case "google-ultra":
		s.coreManager.RegisterExecutor(executor.NewGoogleUltraExecutor(cfg))
	case "gemini-interactions":
		s.coreManager.RegisterExecutor(executor.NewGeminiInteractionsExecutor(cfg))
	case "vertex":
		s.coreManager.RegisterExecutor(executor.NewGeminiVertexExecutor(cfg))
	case "aistudio":
		if s.wsGateway != nil {
			s.coreManager.RegisterExecutor(executor.NewAIStudioExecutor(cfg, authID, s.wsGateway))
		}
		return
	case "antigravity":
		s.coreManager.RegisterExecutor(s.providerSessions.Antigravity(cfg))
	case "claude":
		s.coreManager.RegisterExecutor(s.providerSessions.Claude(cfg))
	case "copilot":
		if existing, ok := s.coreManager.Executor("copilot"); ok {
			if prior, ok := existing.(*executor.CopilotExecutor); ok {
				if forceReplace {
					s.coreManager.RegisterExecutor(prior.WithConfig(cfg))
				}
				return
			}
		}
		s.coreManager.RegisterExecutorIfTypeChanged(executor.NewCopilotExecutor(cfg))
	case "devin":
		registry.EnableDevinDiscovery()
		s.coreManager.RegisterExecutor(s.providerSessions.Devin(cfg))
	case "kimi":
		s.coreManager.RegisterExecutor(executor.NewKimiExecutor(cfg))
	case "meta":
		s.coreManager.RegisterExecutor(s.providerSessions.Meta(cfg))
	case "xai":
		s.coreManager.RegisterExecutor(s.providerSessions.XAI(cfg))
	default:
		s.bindCompatibilityFallback(target.name, cfg)
	}
}

func (s *Service) bindCompatibilityFallback(name string, cfg *config.Config) {
	// Removing a host executor must not silently redirect its credentials
	// to the automatic HTTP implementation under the same provider key.
	if len(s.customModels[name]) == 0 {
		s.coreManager.RegisterFallbackExecutor(executor.NewOpenAICompatExecutor(name, cfg))
	}
}

func (s *Service) ensureChatGPTWebExecutor(forceReplace bool) {
	if s == nil || s.coreManager == nil {
		return
	}
	cfg := s.currentConfig()
	s.chatGPTWebExecutorMu.Lock()
	defer s.chatGPTWebExecutorMu.Unlock()
	if s.chatGPTWebLoginCoordinator == nil {
		s.chatGPTWebLoginCoordinator = executor.NewChatGPTWebLoginCoordinator()
	}
	coordinator := s.chatGPTWebLoginCoordinator
	existingExecutor, hasExecutor := s.coreManager.Executor("chatgpt-web")
	if hasExecutor {
		if chatGPTWebExecutor, isChatGPTWebExecutor := existingExecutor.(*executor.ChatGPTWebExecutor); isChatGPTWebExecutor {
			if forceReplace {
				chatGPTWebExecutor.UpdateConfig(cfg)
			}
			return
		}
	}
	s.coreManager.RegisterExecutor(executor.NewChatGPTWebExecutorWithLoginCoordinator(cfg, s.coreManager, coordinator))
}

func (s *Service) registerResolvedModelsForAuth(a *coreauth.Auth, providerKey string, models []*ModelInfo) {
	s.registerResolvedModelsForAuthWithState(a, providerKey, models, false)
}

func (s *Service) registerResolvedModelsForAuthPreservingState(a *coreauth.Auth, providerKey string, models []*ModelInfo) {
	s.registerResolvedModelsForAuthWithState(a, providerKey, models, true)
}

func (s *Service) registerResolvedModelsForAuthWithState(a *coreauth.Auth, providerKey string, models []*ModelInfo, preserveTransientState bool) {
	if a == nil || a.ID == "" {
		return
	}
	if len(models) == 0 {
		s.modelDirectory().UnregisterClient(a.ID)
		return
	}
	if preserveTransientState {
		s.modelDirectory().RegisterClientPreservingState(a.ID, providerKey, models)
		return
	}
	s.modelDirectory().RegisterClient(a.ID, providerKey, models)
}

// rebindExecutors refreshes provider executors so they observe the latest configuration.
func (s *Service) rebindExecutors() {
	if s == nil || s.coreManager == nil {
		return
	}
	s.rebindExecutorsForAuths(s.coreManager.List())
}

func (s *Service) rebindExecutorsForAuths(auths []*coreauth.Auth) {
	// All credentials of a provider share one executor for this generation.
	// The AI Studio gateway additionally binds a particular client ID.
	seen := make(map[providerBinding]bool)
	s.ensureChatGPTWebExecutor(true)
	seen[providerBinding{name: "chatgpt-web"}] = true
	for _, auth := range auths {
		target, ok := bindingForAuth(auth)
		if !ok || seen[target] {
			continue
		}
		if target.name != "aistudio" || target.compat {
			seen[target] = true
		}
		s.bindProviderExecutor(target, auth.ID, true)
	}
	for _, auth := range auths {
		s.triggerChatGPTWebRelogin(auth)
	}
}
