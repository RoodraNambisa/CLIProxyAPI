package auth

import (
	"slices"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// ParseAuthModelExclusionModels parses the shared block or allow list.
func ParseAuthModelExclusionModels(models []string) (bool, []string, []string) {
	if len(models) == 0 {
		return false, nil, nil
	}
	firstModelIndex := -1
	for i, raw := range models {
		if strings.TrimSpace(raw) != "" {
			firstModelIndex = i
			break
		}
	}
	if firstModelIndex < 0 {
		return false, nil, nil
	}
	allMode := strings.ToLower(strings.TrimSpace(models[firstModelIndex])) == "-all"
	blocked := make([]string, 0, len(models))
	allowed := make([]string, 0, len(models))
	for i, raw := range models {
		modelID := strings.ToLower(strings.TrimSpace(raw))
		if modelID == "" {
			continue
		}
		if i == firstModelIndex && allMode {
			continue
		}
		if allMode {
			if strings.HasPrefix(modelID, "+") {
				modelID = strings.TrimSpace(strings.TrimPrefix(modelID, "+"))
				if modelID != "" {
					allowed = append(allowed, modelID)
				}
			}
			continue
		}
		if strings.HasPrefix(modelID, "+") {
			modelID = strings.TrimSpace(strings.TrimPrefix(modelID, "+"))
		}
		if modelID != "" {
			blocked = append(blocked, modelID)
		}
	}
	return allMode, blocked, allowed
}

// MatchModelWildcard matches a normalized ID and exclusion pattern.
func MatchModelWildcard(pattern, value string) bool {
	if pattern == "" {
		return false
	}

	// Fast path for exact match (no wildcard present).
	if !strings.Contains(pattern, "*") {
		return pattern == value
	}

	parts := strings.Split(pattern, "*")
	// Handle prefix.
	if prefix := parts[0]; prefix != "" {
		if !strings.HasPrefix(value, prefix) {
			return false
		}
		value = value[len(prefix):]
	}

	// Handle suffix.
	if suffix := parts[len(parts)-1]; suffix != "" {
		if !strings.HasSuffix(value, suffix) {
			return false
		}
		value = value[:len(value)-len(suffix)]
	}

	// Handle middle segments in order.
	for i := 1; i < len(parts)-1; i++ {
		segment := parts[i]
		if segment == "" {
			continue
		}
		idx := strings.Index(value, segment)
		if idx < 0 {
			return false
		}
		value = value[idx+len(segment):]
	}

	return true
}

type previewExclusion struct {
	rule             config.AuthModelExclusionRule
	index            int
	only             bool
	blocked, allowed []string
}

func (p *previewScope) modelReason(a *Auth, model string) (string, int) {
	model = strings.ToLower(strings.TrimSpace(rewriteModelForAuth(model, a)))
	allowList := 0
	allowed := false
	for _, rule := range p.rules {
		if !AuthModelExclusionRuleMatches(rule.rule, a, a.Provider) {
			continue
		}
		if rule.only {
			if allowList == 0 {
				allowList = rule.index
			}
			allowed = allowed || slices.Contains(rule.allowed, model)
		} else if slices.Contains(rule.blocked, model) {
			return "excluded", rule.index
		}
	}
	if allowList != 0 && !allowed {
		return "allowlist", allowList
	}
	for pattern := range strings.SplitSeq(a.Attributes["excluded_models"], ",") {
		if MatchModelWildcard(strings.ToLower(strings.TrimSpace(pattern)), model) {
			return "excluded", 0
		}
	}
	if a.Attributes["config_models_mode"] == "selected" {
		return "channel_models", 0
	}
	return "", 0
}
