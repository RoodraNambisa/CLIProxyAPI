package auth

import (
	"errors"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

const CodexImageGenerationAttributeKey = "disable_image_generation"
const CodexImageGenerationField = "disable-image-generation"

// CodexImageGenerationMetadata also accepts the snake_case spelling used by OAuth files.
func CodexImageGenerationMetadata(metadata map[string]any) (config.DisableImageGenerationMode, error) {
	raw, ok := metadata[CodexImageGenerationField]
	if alt, exists := metadata[CodexImageGenerationAttributeKey]; exists {
		if ok {
			return "", errors.New("duplicate disable-image-generation setting")
		}
		raw = alt
	}
	if raw == nil {
		return "", nil
	}
	return config.ParseDisableImageGenerationMode(raw)
}

func ApplyCodexImageGenerationMetadata(a *Auth) error {
	if a == nil || !isCodexProvider(a, "") {
		return nil
	}
	mode, err := CodexImageGenerationMetadata(a.Metadata)
	if err != nil {
		return err
	}
	if mode == "" {
		delete(a.Attributes, CodexImageGenerationAttributeKey)
	} else {
		if a.Attributes == nil {
			a.Attributes = make(map[string]string)
		}
		a.Attributes[CodexImageGenerationAttributeKey] = string(mode)
	}
	return nil
}

// Refresh results must not change the administrator's choice, including an explicit reset.
func carryForwardCodexAdminSettings(current, next *Auth) {
	if current == nil || next == nil || !isCodexProvider(current, "") || current.Attributes["config_kind"] != "" {
		return
	}
	for _, key := range []string{CodexImageGenerationField, CodexImageGenerationAttributeKey, TierPolicyField, TierModelsField} {
		v, ok := current.Metadata[key]
		setAuthMetadataEntry(next, key, v, ok)
	}
	_ = ApplyCodexImageGenerationMetadata(next)
}

// CodexCredentialImageGeneration returns the explicit setting, or "" for inheritance.
// Synthesized credentials carry the policy snapshot of their own revision.
func CodexCredentialImageGeneration(cfg *config.Config, a *Auth) config.DisableImageGenerationMode {
	if a == nil || !isCodexProvider(a, "") {
		return ""
	}
	if raw := a.Attributes[CodexImageGenerationAttributeKey]; raw != "" {
		mode, _ := config.ParseDisableImageGenerationMode(raw)
		return mode
	}
	if a.Metadata != nil {
		mode, _ := CodexImageGenerationMetadata(a.Metadata)
		if mode != "" {
			return mode
		}
	}
	if cfg == nil || a.Attributes["config_slot"] != "" {
		return ""
	}
	if id := a.Attributes["config_id"]; id != "" {
		if ref, ok := cfg.APICredentialByID(id); ok && ref.Kind == "codex" {
			if key, ok := ref.Value.(*config.CodexKey); ok && key.DisableImageGeneration != nil {
				return *key.DisableImageGeneration
			}
		}
		return ""
	}
	// Legacy SDK callers can provide a raw key. Never match OAuth by URL alone
	// or infer a policy across two different channels using the same key.
	key := strings.TrimSpace(a.Attributes["api_key"])
	if key == "" {
		return ""
	}
	base := strings.TrimRight(strings.TrimSpace(a.Attributes["base_url"]), "/")
	var match *config.CodexKey
	for i := range cfg.CodexKey {
		entry := &cfg.CodexKey[i]
		if strings.TrimSpace(entry.APIKey) != key || strings.TrimRight(strings.TrimSpace(entry.BaseURL), "/") != base {
			continue
		}
		if match != nil {
			return ""
		}
		match = entry
	}
	if match != nil && match.DisableImageGeneration != nil {
		return *match.DisableImageGeneration
	}
	return ""
}

// CodexImageGenerationPolicy resolves the hard exclusion rules before any per-key setting.
func CodexImageGenerationPolicy(cfg *config.Config, a *Auth, provider string) config.DisableImageGenerationMode {
	if authImageGenerationExcluded(cfg, a, provider) {
		return config.DisableImageGenerationAll
	}
	return CodexCredentialImageGeneration(cfg, a)
}

// CodexImageToolPolicy carries only the settings needed to filter a declaration.
type CodexImageToolPolicy struct {
	Mode      config.DisableImageGenerationMode
	Action    string
	ToolError config.DisabledImageGenerationToolErrorConfig
}

func ResolveCodexImageToolPolicy(cfg *config.Config, a *Auth) CodexImageToolPolicy {
	policy := CodexImageToolPolicy{Mode: CodexImageGenerationPolicy(cfg, a, "codex")}
	if cfg != nil {
		policy.Action = cfg.DisabledImageGenerationToolAction
		policy.ToolError = cfg.DisabledImageGenerationToolError
	}
	return policy
}

func AuthDisablesImageGeneration(cfg *config.Config, a *Auth, provider string) bool {
	return CodexImageGenerationPolicy(cfg, a, provider) == config.DisableImageGenerationAll
}

func AuthDisablesChatImageGeneration(cfg *config.Config, a *Auth, provider string) bool {
	mode := CodexImageGenerationPolicy(cfg, a, provider)
	return mode == config.DisableImageGenerationAll || mode == config.DisableImageGenerationChat
}
