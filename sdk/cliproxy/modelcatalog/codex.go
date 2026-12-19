// Package modelcatalog parses provider model metadata shared by SDK clients and the proxy.
package modelcatalog

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// CodexClientModels is an immutable index of one Codex client catalog.
// Its zero value provides no defaults.
type CodexClientModels struct {
	minimumVersions map[string]string
	responsesLite   map[string]bool
	thinkingLevels  map[string][]string
	effortUpdates   map[string]bool
}

// ParseCodexClientModels indexes shared client capabilities. The server separately
// validates its wire templates, fallback model and instruction fields.
func ParseCodexClientModels(data []byte) (CodexClientModels, error) {
	var payload struct {
		Models []map[string]any `json:"models"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return CodexClientModels{}, fmt.Errorf("decode Codex client model catalog: %w", err)
	}
	return IndexCodexClientModels(payload.Models)
}

// IndexCodexClientModels builds an independent index from decoded JSON templates.
func IndexCodexClientModels(models []map[string]any) (CodexClientModels, error) {
	if len(models) == 0 {
		return CodexClientModels{}, fmt.Errorf("Codex client model catalog has no models")
	}
	index := CodexClientModels{
		minimumVersions: make(map[string]string, len(models)),
		responsesLite:   make(map[string]bool, len(models)),
		thinkingLevels:  make(map[string][]string, len(models)),
		effortUpdates:   make(map[string]bool, len(models)),
	}
	for i, model := range models {
		slug, ok := model["slug"].(string)
		if !ok || slug == "" || strings.TrimSpace(slug) != slug {
			return CodexClientModels{}, fmt.Errorf("Codex client model catalog models[%d]: invalid slug", i)
		}
		if _, exists := index.effortUpdates[slug]; exists {
			return CodexClientModels{}, fmt.Errorf("Codex client model catalog contains duplicate slug %q", slug)
		}
		const effortUpdatesField = "supports_reasoning_effort_updates"
		raw, exists := model[effortUpdatesField]
		supported, ok := raw.(bool)
		if exists && !ok {
			return CodexClientModels{}, fmt.Errorf("Codex client model catalog model %q: field %q must be a boolean", slug, effortUpdatesField)
		}
		index.effortUpdates[slug] = supported
		key := strings.ToLower(slug)
		if version, ok := model["minimal_client_version"].(string); ok {
			index.minimumVersions[key] = strings.TrimSpace(version)
		}
		levels, ok := model["supported_reasoning_levels"].([]any)
		if !ok {
			return CodexClientModels{}, fmt.Errorf("Codex client model %q: supported_reasoning_levels must be an array", slug)
		}
		efforts := make([]string, 0, len(levels))
		seen := make(map[string]bool, len(levels))
		for _, rawLevel := range levels {
			level, _ := rawLevel.(map[string]any)
			effort, _ := level["effort"].(string)
			if strings.TrimSpace(effort) == "" || seen[effort] {
				return CodexClientModels{}, fmt.Errorf("Codex client model %q: invalid or duplicate effort", slug)
			}
			seen[effort] = true
			efforts = append(efforts, effort)
		}
		if rawDefault := model["default_reasoning_level"]; rawDefault != nil {
			level, ok := rawDefault.(string)
			if !ok || (level != "" && !seen[level]) {
				return CodexClientModels{}, fmt.Errorf("Codex client model %q: invalid default_reasoning_level", slug)
			}
		}
		index.thinkingLevels[key] = efforts
		if rawLite, exists := model["use_responses_lite"]; exists {
			lite, ok := rawLite.(bool)
			if !ok {
				return CodexClientModels{}, fmt.Errorf("Codex client model %q: use_responses_lite must be a boolean", slug)
			}
			if lite {
				index.responsesLite[key] = true
			}
		}
	}
	return index, nil
}

// SupportsConfigurationUpdate reports whether the exact upstream slug accepts effort updates.
func (c CodexClientModels) SupportsConfigurationUpdate(slug string) bool {
	return c.effortUpdates[strings.TrimSpace(slug)]
}

// CodexPlanModel exposes the upstream ID and a writable capability flag.
// A nil flag leaves an explicit local policy unchanged.
type CodexPlanModel[T any] interface {
	*T
	CodexEffortFields() (string, *bool)
}

// CodexPlans holds the OAuth sections of a general model catalog.
type CodexPlans[T any, M CodexPlanModel[T]] struct {
	CodexFree []M `json:"codex-free"`
	CodexTeam []M `json:"codex-team"`
	CodexPlus []M `json:"codex-plus"`
	CodexPro  []M `json:"codex-pro"`
}

// ApplyCodexEffortUpdates replaces legacy plan flags with client template capabilities.
// Only changed entries and their slices are copied, preserving earlier snapshots.
func (p *CodexPlans[T, M]) ApplyCodexEffortUpdates(client CodexClientModels) bool {
	changed := false
	for _, plan := range []*[]M{&p.CodexFree, &p.CodexTeam, &p.CodexPlus, &p.CodexPro} {
		var updated []M
		for i, model := range *plan {
			if model == nil {
				continue
			}
			id, current := model.CodexEffortFields()
			if current == nil {
				continue
			}
			supported := client.SupportsConfigurationUpdate(id)
			if *current == supported {
				continue
			}
			if updated == nil {
				updated = slices.Clone(*plan)
			}
			next := M(new(*model))
			_, flag := next.CodexEffortFields()
			*flag = supported
			updated[i] = next
		}
		if updated != nil {
			*plan = updated
			changed = true
		}
	}
	return changed
}

// MinimumClientVersion returns the declared version for the exact model, or an empty string.
func (c CodexClientModels) MinimumClientVersion(slug string) string {
	return c.minimumVersions[strings.ToLower(strings.TrimSpace(slug))]
}

// UsesResponsesLite reports whether a client template requests Responses Lite.
func (c CodexClientModels) UsesResponsesLite(slug string) bool {
	return c.responsesLite[strings.ToLower(strings.TrimSpace(slug))]
}

// ThinkingLevels returns a private copy of the template's reasoning levels.
func (c CodexClientModels) ThinkingLevels(slug string) []string {
	return slices.Clone(c.thinkingLevels[strings.ToLower(strings.TrimSpace(slug))])
}
