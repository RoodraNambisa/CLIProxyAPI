package cliproxy

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/googleultra"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func appendModelCatalogOverrides[T modelEntry](out [][]string, family string, index int, models []T) [][]string {
	for _, model := range models {
		label, limit := strings.TrimSpace(model.GetDisplayName()), model.GetMaxContextLength()
		thinking := config.ModelThinkingSignature(model.GetThinking())
		modalities := ""
		if declared, ok := any(model).(interface{ GetInputModalities() []string }); ok {
			modalities = strings.Join(declared.GetInputModalities(), ",")
		}
		updates := false
		if declared, ok := any(model).(interface{ GetSupportConfigurationUpdate() bool }); ok {
			updates = declared.GetSupportConfigurationUpdate()
		}
		if label != "" || limit > 0 || thinking != "" || model.GetIsCompat() || modalities != "" || updates {
			out = append(out, []string{family, strconv.Itoa(index), model.GetName(), model.GetAlias(), label, strconv.Itoa(limit), thinking, strconv.FormatBool(model.GetIsCompat()), modalities, strconv.FormatBool(updates)})
		}
	}
	return out
}

// Catalog declarations are excluded from credential routing hashes. Editing them
// must not retire an in-flight credential or clear its availability state.
func configuredModelCatalogOverrides(cfg *config.Config) [][]string {
	if cfg == nil {
		return nil
	}
	var out [][]string
	if googleultra.IsConfigured(cfg) {
		out = append(out, []string{"google-ultra"})
	}
	for i, entry := range cfg.GeminiKey {
		out = appendModelCatalogOverrides(out, "gemini", i, entry.Models)
	}
	for i, entry := range cfg.InteractionsKey {
		out = appendModelCatalogOverrides(out, "interactions", i, entry.Models)
	}
	for i, entry := range cfg.ClaudeKey {
		out = appendModelCatalogOverrides(out, "claude", i, entry.Models)
	}
	for i, entry := range cfg.CodexKey {
		out = appendModelCatalogOverrides(out, "codex", i, entry.Models)
	}
	for i, entry := range cfg.XAIKey {
		out = appendModelCatalogOverrides(out, "xai", i, entry.Models)
	}
	for i, entry := range cfg.VertexCompatAPIKey {
		out = appendModelCatalogOverrides(out, "vertex", i, entry.Models)
	}
	for i, entry := range cfg.OpenAICompatibility {
		out = appendModelCatalogOverrides(out, "openai", i, entry.Models)
	}
	providers := make([]string, 0, len(cfg.OAuthModelAlias))
	for provider := range cfg.OAuthModelAlias {
		providers = append(providers, provider)
	}
	sort.Strings(providers)
	for _, provider := range providers {
		for index, alias := range cfg.OAuthModelAlias[provider] {
			if label := strings.TrimSpace(alias.DisplayName); label != "" {
				out = append(out, []string{"oauth", provider, strconv.Itoa(index), alias.Name, alias.Alias, label})
			}
		}
	}
	return out
}

func (s *Service) refreshConfiguredModelCatalog(ctx context.Context, before, after *config.Config) error {
	if s == nil || s.coreManager == nil {
		return nil
	}
	var ids []string
	onlyOAuth := reflect.DeepEqual(configuredModelCatalogOverrides(before), configuredModelCatalogOverrides(after))
	if onlyOAuth {
		channels := changedOAuthSettingChannels(before, after)
		if len(channels) == 0 {
			return nil
		}
		ids = s.coreManager.AuthIDsForProviders(channels...)
	} else {
		ids = s.coreManager.AuthIDs()
	}
	for _, id := range ids {
		current, exists := s.coreManager.GetByID(id)
		if !exists || current == nil || isNativeChatGPTWebAuth(current) || (onlyOAuth && !coreauth.SupportsOAuthModelAliases(current)) {
			continue
		}
		if _, err := s.refreshCatalogRegistration(ctx, current, false); err != nil {
			return fmt.Errorf("refresh model catalog overrides: %w", err)
		}
	}
	return nil
}

// A Codex catalog refresh can change the route set. Preserve cooldowns for
// surviving routes and prune obsolete states only after publishing the new set.
func (s *Service) refreshCatalogRegistration(ctx context.Context, current *coreauth.Auth, refreshCodexRoutes bool) (bool, error) {
	lockedCtx, unlockMutation, err := s.coreManager.LockAuthMutation(ctx, current)
	if err != nil {
		return false, err
	}
	defer unlockMutation()
	unlockTransition, err := s.lockAuthModelTransitionContext(lockedCtx, current.ID)
	if err != nil {
		return false, err
	}
	defer unlockTransition()
	installed, ok := s.coreManager.CurrentAuthInstallation(current)
	if !ok {
		return false, nil
	}
	if !refreshCodexRoutes {
		s.registerModelsForAuthPreservingState(installed)
		return true, nil
	}
	if installed.Disabled || installed.Status == coreauth.StatusDisabled || !strings.EqualFold(strings.TrimSpace(installed.Provider), "codex") {
		return false, nil
	}
	s.ensureExecutorsForAuth(installed)
	// Keep aliases, exclusions and prefix policy on one configuration while
	// the independent Codex catalog worker republishes the route.
	s.cfgMu.RLock()
	s.registerModelsForAuthPreservingState(installed)
	s.cfgMu.RUnlock()
	s.coreManager.PruneRegistryModelStatesIfCurrent(lockedCtx, installed)
	s.coreManager.RefreshSchedulerEntry(installed.ID)
	return true, nil
}
