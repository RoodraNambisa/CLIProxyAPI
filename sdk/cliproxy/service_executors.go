package cliproxy

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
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

func (s *Service) ensureExecutorsForAuth(a *coreauth.Auth) {
	s.ensureExecutorsForAuthWithMode(a, false)
}

func (s *Service) ensureExecutorsForAuthWithMode(a *coreauth.Auth, forceReplace bool) {
	if s == nil || s.coreManager == nil || a == nil {
		return
	}
	cfg := s.currentConfig()
	if strings.EqualFold(strings.TrimSpace(a.Provider), "codex") {
		if !forceReplace {
			existingExecutor, hasExecutor := s.coreManager.Executor("codex")
			if hasExecutor {
				_, isCodexAutoExecutor := existingExecutor.(*executor.CodexAutoExecutor)
				if isCodexAutoExecutor {
					return
				}
			}
		}
		next := executor.NewCodexAutoExecutor(cfg)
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
	// Skip disabled auth entries when (re)binding executors.
	// Disabled auths can linger during config reloads (e.g., removed OpenAI-compat entries)
	// and must not override active provider executors.
	if a.Disabled {
		return
	}
	if compatProviderKey, _, isCompat := openAICompatInfoFromAuth(a); isCompat {
		if compatProviderKey == "" {
			compatProviderKey = strings.ToLower(strings.TrimSpace(a.Provider))
		}
		if compatProviderKey == "" {
			compatProviderKey = "openai-compatibility"
		}
		s.coreManager.RegisterExecutor(executor.NewOpenAICompatExecutor(compatProviderKey, cfg))
		return
	}
	if strings.EqualFold(strings.TrimSpace(a.Provider), "chatgpt-web") {
		s.ensureChatGPTWebExecutor(forceReplace)
		return
	}
	switch strings.ToLower(a.Provider) {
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
			s.coreManager.RegisterExecutor(executor.NewAIStudioExecutor(cfg, a.ID, s.wsGateway))
		}
		return
	case "antigravity":
		s.coreManager.RegisterExecutor(executor.NewAntigravityExecutor(cfg))
	case "claude":
		s.coreManager.RegisterExecutor(executor.NewClaudeExecutor(cfg))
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
		s.coreManager.RegisterExecutor(executor.NewDevinExecutor(cfg))
	case "kimi":
		s.coreManager.RegisterExecutor(executor.NewKimiExecutor(cfg))
	case "meta":
		s.coreManager.RegisterExecutor(executor.NewMetaExecutor(cfg))
	case "xai":
		s.coreManager.RegisterExecutor(executor.NewXAIAutoExecutor(cfg))
	default:
		providerKey := strings.ToLower(strings.TrimSpace(a.Provider))
		if providerKey == "" {
			providerKey = "openai-compatibility"
		}
		s.coreManager.RegisterExecutor(executor.NewOpenAICompatExecutor(providerKey, cfg))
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
		GlobalModelRegistry().UnregisterClient(a.ID)
		return
	}
	if preserveTransientState {
		registry.GetGlobalRegistry().RegisterClientPreservingState(a.ID, providerKey, models)
		return
	}
	GlobalModelRegistry().RegisterClient(a.ID, providerKey, models)
}

// rebindExecutors refreshes provider executors so they observe the latest configuration.
func (s *Service) rebindExecutors() {
	if s == nil || s.coreManager == nil {
		return
	}
	s.rebindExecutorsForAuths(s.coreManager.List())
}

func (s *Service) rebindExecutorsForAuths(auths []*coreauth.Auth) {
	reboundCodex := false
	s.ensureChatGPTWebExecutor(true)
	for _, auth := range auths {
		if auth != nil && strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
			if reboundCodex {
				continue
			}
			reboundCodex = true
		}
		if auth != nil && strings.EqualFold(strings.TrimSpace(auth.Provider), "chatgpt-web") {
			if _, _, isCompat := openAICompatInfoFromAuth(auth); !isCompat {
				continue
			}
		}
		s.ensureExecutorsForAuthWithMode(auth, true)
	}
	for _, auth := range auths {
		s.triggerChatGPTWebRelogin(auth)
	}
}
