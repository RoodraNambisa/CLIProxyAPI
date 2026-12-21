package cliproxy

import (
	"errors"
	"fmt"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

// Hooks run outside service locks. Both sides own independent snapshots:
// a rejected edit must not affect running components, and a retained hook
// argument must not become a second writer after startup.
func (s *Service) startupConfig(base *config.Config) (*config.Config, error) {
	if base == nil {
		return nil, errors.New("cliproxy: missing startup configuration")
	}
	hook := s.hooks.OnBeforeStart
	if hook == nil {
		return base, base.ValidateServiceUpdate(s.isolated)
	}
	draft, err := config.Clone(base)
	if err != nil {
		return nil, err
	}
	hook(draft)
	if draft.AuthDir != base.AuthDir {
		return nil, errors.New("cliproxy: set auth-dir before building the service")
	}
	if err := draft.ValidateServiceUpdate(s.isolated); err != nil {
		return nil, err
	}
	return config.Clone(draft)
}

func (s *Service) applyBeforeStartConfig() error {
	before := s.currentConfig()
	cfg, err := s.startupConfig(before)
	if err != nil {
		return err
	}

	s.runtimeConfigApplyMu.Lock()
	defer s.runtimeConfigApplyMu.Unlock()
	if s.runtimeConfigClosed.Load() {
		return errServiceShuttingDown
	}
	if s.currentConfig() != before {
		return errors.New("cliproxy: configuration changed during the startup hook")
	}
	if s.proxyPoolManager != nil {
		if errProxyConfig := s.proxyPoolManager.UpdateConfig(cfg); errProxyConfig != nil {
			return fmt.Errorf("cliproxy: apply proxy configuration after before-start hook: %w", errProxyConfig)
		}
	}
	s.cfgMu.Lock()
	s.cfg = cfg
	s.cfgMu.Unlock()
	// Management login is available even before the first web credential.
	s.ensureChatGPTWebExecutor(true)
	if s.coreManager != nil {
		var selector coreauth.Selector
		if s.initialSelector != nil {
			if next := routingSelectorSettingsForConfig(cfg); next != *s.initialSelector {
				selector = next.build()
			}
			s.initialSelector = nil
		}
		// Retry and provider rules can change independently of the selector.
		if selector != nil || cfg != before {
			s.coreManager.ApplyServiceConfig(cfg, selector)
			s.coreManager.SetOAuthModelAlias(cfg.OAuthModelAlias)
		}
	}
	s.chatGPTWebImportModelsEnabled.Store(cfg.ChatGPTWeb.Import.Resolved().ValidateModelsAfterUpload)
	if s.usageRuntime != nil {
		s.usageRuntime.SetEnabled(cfg.UsageStatisticsEnabled)
	}
	s.usageStatisticsStore().SetMemoryRetention(cfg.UsageMemoryLimits())
	return nil
}
