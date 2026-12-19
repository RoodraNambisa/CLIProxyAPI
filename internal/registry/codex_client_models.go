package registry

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/modelcatalog"
	log "github.com/sirupsen/logrus"
)

//go:embed models/codex_client_models.json
var codexClientModelsJSON []byte

const maxModelsCatalogBytes = 8 << 20

type codexClientModelsPayload struct {
	Models []map[string]any `json:"models"`
}

type codexClientCatalog struct {
	data  []byte
	index modelcatalog.CodexClientModels
}

// Keep only the immutable embedded index when a remote catalog replaces the templates.
var embeddedCodexClientIndex modelcatalog.CodexClientModels

func init() {
	catalog, err := prepareCodexClientModels(codexClientModelsJSON)
	if err != nil {
		log.Errorf("registry: embedded Codex client catalog is invalid: %v", err)
		return
	}
	embeddedCodexClientIndex = catalog.index
	modelsCatalogStore.publishCodexClient(catalog)
}

// GetCodexClientModelsJSON returns a copy of the current validated catalog.
func GetCodexClientModelsJSON() []byte {
	data, _ := GetCodexClientModelsSnapshot()
	return data
}

// GetCodexClientModelsSnapshot captures the bytes and revision together. Callers
// must use one snapshot for a complete response, including cached templates.
func GetCodexClientModelsSnapshot() ([]byte, uint64) {
	store := modelsCatalogStore
	store.mu.RLock()
	data, revision := store.codex.data, store.codexRevision
	store.mu.RUnlock()
	return bytes.Clone(data), revision
}

func loadCodexClientModelsFromBytes(data []byte, source string) (bool, error) {
	prepared, err := prepareCodexClientModels(data)
	if err != nil {
		return false, fmt.Errorf("%s: %w", source, err)
	}
	_, plansChanged := modelsCatalogStore.publishCodexClient(prepared)
	return plansChanged, nil
}

// Template revisions also track metadata edits that need no route refresh.
func (s *modelStore) publishCodexClient(client *codexClientCatalog) (changed, plansChanged bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if bytes.Equal(client.data, s.codex.data) {
		return false, false
	}
	s.codex = *client
	s.codex.data = bytes.Clone(client.data)
	s.codexRevision++
	if s.data != nil {
		next := *s.data
		if next.ApplyCodexEffortUpdates(client.index) {
			s.data = &next
			return true, true
		}
	}
	return true, false
}

// CodexClientMinimumVersions reads both indexes without copying the catalog.
// A partial remote update must not erase a known minimum for a built-in model.
func CodexClientMinimumVersions(slug string) (embedded, current string) {
	modelsCatalogStore.mu.RLock()
	index := modelsCatalogStore.codex.index
	modelsCatalogStore.mu.RUnlock()
	return embeddedCodexClientIndex.MinimumClientVersion(slug), index.MinimumClientVersion(slug)
}

// CodexClientModelUsesResponsesLite checks the actual model template, including remote updates.
func CodexClientModelUsesResponsesLite(slug string) bool {
	modelsCatalogStore.mu.RLock()
	defer modelsCatalogStore.mu.RUnlock()
	return modelsCatalogStore.codex.index.UsesResponsesLite(slug)
}

// ValidateCodexClientModelsJSON checks a remote catalog without publishing it.
func ValidateCodexClientModelsJSON(data []byte) error {
	_, err := prepareCodexClientModels(data)
	return err
}

func prepareCodexClientModels(data []byte) (*codexClientCatalog, error) {
	if len(data) > maxModelsCatalogBytes {
		return nil, fmt.Errorf("Codex client catalog exceeds %d bytes", maxModelsCatalogBytes)
	}
	if !json.Valid(data) {
		return nil, fmt.Errorf("Codex client catalog is not valid JSON")
	}
	var payload map[string]any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&payload); err != nil {
		return nil, fmt.Errorf("decode Codex client catalog: %w", err)
	}
	models, ok := payload["models"].([]any)
	if !ok || len(models) == 0 {
		return nil, fmt.Errorf("Codex client catalog has no models")
	}
	templates := make([]map[string]any, len(models))
	hasFallback := false
	for i, rawModel := range models {
		model, ok := rawModel.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("Codex client model %d must be an object", i)
		}
		templates[i] = model
	}
	index, err := modelcatalog.IndexCodexClientModels(templates)
	if err != nil {
		return nil, err
	}
	for _, model := range templates {
		slug, _ := model["slug"].(string)
		// Current Codex catalogs omit the deprecated mirror. Keep an explicit
		// legacy value intact and use the literal template when it is missing.
		if model["base_instructions"] == nil {
			messages, _ := model["model_messages"].(map[string]any)
			model["base_instructions"] = messages["instructions_template"]
		}
		if err := validateCodexClientModel(model); err != nil {
			return nil, fmt.Errorf("Codex client model %q: %w", slug, err)
		}
		if slug == "gpt-5.5" {
			hasFallback = true
			messages, _ := model["model_messages"].(map[string]any)
			template, _ := messages["instructions_template"].(string)
			if strings.TrimSpace(template) == "" {
				return nil, fmt.Errorf("Codex client fallback model requires instructions_template")
			}
		}
		if slug == "gpt-6-astra" {
			correctKnownAstraTemplate(model)
		}
	}
	if !hasFallback {
		return nil, fmt.Errorf("Codex client catalog is missing the gpt-5.5 fallback template")
	}
	// Canonical encoding prevents whitespace or object key order from invalidating
	// templates and retains exact integer values during validation.
	canonical, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return &codexClientCatalog{data: canonical, index: index}, nil
}

func validateCodexClientModel(model map[string]any) error {
	for _, key := range []string{"display_name", "base_instructions", "minimal_client_version"} {
		if value, ok := model[key].(string); !ok || strings.TrimSpace(value) == "" {
			return fmt.Errorf("%s must be a non-empty string", key)
		}
	}
	for _, key := range []string{"description", "tool_mode", "multi_agent_version"} {
		if value := model[key]; value != nil {
			if _, ok := value.(string); !ok {
				return fmt.Errorf("%s must be a string or null", key)
			}
		}
	}
	priority, ok := model["priority"].(json.Number)
	priorityValue, err := priority.Int64()
	if !ok || err != nil || priorityValue < math.MinInt32 || priorityValue > math.MaxInt32 {
		return fmt.Errorf("priority must be a signed 32-bit integer")
	}
	for key, allowed := range map[string][]string{
		"visibility": {"list", "hide", "none"},
		"shell_type": {"unified_exec", "default", "local", "shell_command", "disabled"},
	} {
		value, _ := model[key].(string)
		valid := false
		for _, candidate := range allowed {
			valid = valid || value == candidate
		}
		if !valid {
			return fmt.Errorf("%s has an unsupported value", key)
		}
	}
	integers := make(map[string]int64, 3)
	for _, key := range []string{"context_window", "max_context_window", "auto_compact_token_limit"} {
		value := model[key]
		if value == nil {
			continue
		}
		number, ok := value.(json.Number)
		integer, err := number.Int64()
		if !ok || err != nil || integer <= 0 || integer > 1<<53-1 {
			return fmt.Errorf("%s must be an in-range integer", key)
		}
		integers[key] = integer
	}
	if maxContext, exists := integers["max_context_window"]; exists && integers["context_window"] > maxContext {
		return fmt.Errorf("context_window exceeds max_context_window")
	}
	truncation, ok := model["truncation_policy"].(map[string]any)
	mode, _ := truncation["mode"].(string)
	limit, isNumber := truncation["limit"].(json.Number)
	limitValue, err := limit.Int64()
	if !ok || (mode != "bytes" && mode != "tokens") || !isNumber || err != nil || limitValue < 0 || limitValue > 1<<53-1 {
		return fmt.Errorf("truncation_policy requires a supported mode and non-negative integer limit")
	}
	for _, key := range []string{"supported_in_api", "support_verbosity"} {
		if _, ok := model[key].(bool); !ok {
			return fmt.Errorf("%s must be a boolean", key)
		}
	}
	for _, key := range []string{"prefer_websockets", "support_verbosity", "supports_image_detail_original", "supports_parallel_tool_calls", "node_repl_auto_review_required", "node_repl_disabled", "requires_sandboxed_review", "supported_in_api", "supports_search_tool", "supports_reasoning_summary_parameter", "supports_reasoning_summaries"} {
		if value, exists := model[key]; exists {
			if _, ok := value.(bool); !ok {
				return fmt.Errorf("%s must be a boolean", key)
			}
		}
	}
	for _, key := range []string{"input_modalities", "experimental_supported_tools", "available_in_plans"} {
		if _, exists := model[key]; key == "experimental_supported_tools" && !exists {
			return fmt.Errorf("%s must be an array", key)
		}
		if value, exists := model[key]; exists {
			items, ok := value.([]any)
			if !ok {
				return fmt.Errorf("%s must be an array", key)
			}
			for _, item := range items {
				if name, ok := item.(string); !ok || strings.TrimSpace(name) == "" {
					return fmt.Errorf("%s must contain non-empty strings", key)
				}
			}
		}
	}
	if value := model["model_messages"]; value != nil {
		messages, ok := value.(map[string]any)
		if !ok {
			return fmt.Errorf("model_messages must be an object or null")
		}
		if raw := messages["persistent_turn_budget"]; raw != nil {
			budget, ok := raw.(map[string]any)
			if !ok {
				return fmt.Errorf("persistent_turn_budget must be an object")
			}
			for _, key := range []string{"instructions", "deadline_template"} {
				if _, ok := budget[key].(string); !ok {
					return fmt.Errorf("persistent_turn_budget.%s must be a string", key)
				}
			}
			// Both durations are u32. A missing, null or zero refresh interval
			// means the original deadline stays fixed.
			for _, k := range []string{"budget_seconds", "refresh_interval_seconds"} {
				if budget[k] == nil && k == "refresh_interval_seconds" {
					continue
				}
				n, ok := budget[k].(json.Number)
				i, err := n.Int64()
				if !ok || err != nil || i < 0 || i > math.MaxUint32 {
					return fmt.Errorf("invalid persistent_turn_budget.%s", k)
				}
			}
		}
		for _, key := range []string{"instructions_template", "persistent_instructions"} {
			if value := messages[key]; value != nil {
				if _, ok := value.(string); !ok {
					return fmt.Errorf("model_messages.%s must be a string or null", key)
				}
			}
		}
	}
	// The shared index validates the levels and their default. Client wire
	// templates additionally require descriptions and known effort names.
	levels, _ := model["supported_reasoning_levels"].([]any)
	for _, raw := range levels {
		level, _ := raw.(map[string]any)
		effort, _ := level["effort"].(string)
		if _, ok := level["description"].(string); !ok {
			return fmt.Errorf("reasoning effort description must be a string")
		}
		switch effort {
		case "none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra", "persistent":
		default:
			return fmt.Errorf("unsupported reasoning effort")
		}
	}
	return nil
}

func correctKnownAstraTemplate(model map[string]any) {
	const obsolete = "408a3625ee04de5c3e8aadfca916fa0d729efb7565fa304df3d1f583186b4856"
	replace := func(value any) bool {
		text, ok := value.(string)
		if !ok {
			return false
		}
		hash := sha256.Sum256([]byte(text))
		return hex.EncodeToString(hash[:]) == obsolete
	}
	messages, _ := model["model_messages"].(map[string]any)
	if !replace(messages["instructions_template"]) && !replace(model["base_instructions"]) {
		return
	}
	var reviewed codexClientModelsPayload
	if json.Unmarshal(codexClientModelsJSON, &reviewed) != nil {
		return
	}
	for _, candidate := range reviewed.Models {
		if candidate["slug"] != "gpt-6-astra" {
			continue
		}
		canonical, _ := candidate["model_messages"].(map[string]any)
		if replace(messages["instructions_template"]) {
			messages["instructions_template"] = canonical["instructions_template"]
		}
		if replace(model["base_instructions"]) {
			model["base_instructions"] = canonical["instructions_template"]
		}
		return
	}
}
