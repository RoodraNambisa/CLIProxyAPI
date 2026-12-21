package management

import (
	"context"
	"errors"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// SetClientConfigUpdater binds a standalone HTTP server. A service uses
// SetRuntimeConfigApplier instead and owns the entire executor lifecycle.
func (h *Handler) SetClientConfigUpdater(update func(*config.Config) error) {
	h.mu.Lock()
	h.runtimeConfigApplier = nil
	h.clientConfigUpdater = update
	h.mu.Unlock()
}

type webConfigUpdater interface {
	UpdateConfig(*config.Config)
}

func (h *Handler) configApplier() configApplier {
	h.mu.Lock()
	applier := h.runtimeConfigApplier
	serverUpdate := h.clientConfigUpdater
	proxyPoolManager := h.proxyPoolManager
	authManager := h.authManager
	mutationTasks := h.tasks.ready().mutations
	h.mu.Unlock()
	if applier != nil {
		return applier
	}
	// A standalone handler has no service to rebind its executors. Capture
	// the participant once so compensation targets the same generation.
	var web webConfigUpdater
	if authManager != nil {
		if executor, ok := authManager.Executor(chatgptwebauth.Provider); ok {
			web, _ = executor.(webConfigUpdater)
		}
	}
	return func(_ context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
		if candidate == nil {
			return config.RuntimeApplyResult{}, errors.New("runtime configuration is unavailable")
		}
		var webConfig *config.Config
		if web != nil {
			var err error
			webConfig, err = config.Clone(candidate)
			if err != nil {
				return config.RuntimeApplyResult{}, err
			}
		}
		if serverUpdate != nil {
			if err := serverUpdate(candidate); err != nil {
				return config.RuntimeApplyResult{}, err
			}
		} else {
			if proxyPoolManager != nil {
				if errProxyConfig := proxyPoolManager.UpdateConfig(candidate); errProxyConfig != nil {
					return config.RuntimeApplyResult{}, errProxyConfig
				}
			}
			if authManager != nil {
				authManager.ApplyServiceConfig(candidate, nil)
			}
			if mutationTasks != nil {
				mutationTasks.updateWorkerLimit(candidate.ChatGPTWeb.Import.Resolved().Workers)
			}
		}
		if web != nil {
			web.UpdateConfig(webConfig)
		}
		return config.RuntimeApplyResult{Applied: true}, nil
	}
}
