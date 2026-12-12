package openai

import (
	"path"
	"slices"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
)

// Check actual executors, including arbitrary names of compatibility channels.
// Unknown or mixed routes must all implement the advertised tool contract.
func applyCodexClientToolCapabilities(entry map[string]any, providers []string, base *handlers.BaseAPIHandler, cfg *config.SDKConfig) {
	if cfg == nil || (!cfg.Client.Codex.EnableApplyPatch && !cfg.Client.Codex.EnableToolSearch) {
		return
	}
	enabled := cfg.Client.Codex
	id := strings.ToLower(path.Base(stringModelValue(entry, "slug")))
	text := entry["visibility"] != "hide" && !strings.HasPrefix(id, "gpt-image-") && !strings.HasPrefix(id, "grok-imagine-") && !strings.HasPrefix(id, "sora-") && !strings.HasPrefix(id, "tts-") && !strings.HasPrefix(id, "whisper-")
	switch m := entry["input_modalities"].(type) {
	case []string:
		text = text && slices.Contains(m, "text")
	case []any:
		text = text && slices.Contains(m, any("text"))
	}
	supported := text && len(providers) > 0 && base != nil && base.AuthManager != nil
	for _, p := range providers {
		if !supported {
			break
		}
		exec, ok := base.AuthManager.Executor(p)
		if !ok {
			supported = false
			break
		}
		tools, ok := exec.(interface{ SupportsCodexClientTools() bool })
		supported = ok && tools.SupportsCodexClientTools()
	}
	if enabled.EnableApplyPatch {
		if supported {
			entry["apply_patch_tool_type"] = "freeform"
		} else {
			delete(entry, "apply_patch_tool_type")
		}
	}
	if enabled.EnableToolSearch {
		entry["supports_search_tool"] = supported
	}
}
