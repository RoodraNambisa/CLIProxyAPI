// Package interactions applies native Interactions thinking configuration.
package interactions

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/tidwall/gjson"
)

// Applier implements thinking.ProviderApplier for the native Interactions API.
type Applier struct{}

// NewApplier creates a new Interactions thinking applier.
func NewApplier() *Applier {
	return &Applier{}
}

func init() {
	thinking.RegisterProvider("interactions", NewApplier())
}

// Apply writes thinking configuration using native Interactions generation_config fields.
func (a *Applier) Apply(body []byte, config thinking.ThinkingConfig, modelInfo *registry.ModelInfo) ([]byte, error) {
	if config.Mode != thinking.ModeBudget && config.Mode != thinking.ModeLevel && config.Mode != thinking.ModeNone && config.Mode != thinking.ModeAuto {
		return body, nil
	}
	if len(body) == 0 || !gjson.ValidBytes(body) {
		body = []byte(`{}`)
	}

	level, keepSummary := interactionLevel(config)
	return thinking.ApplyInteractionsFields(body, normalizeInteractionsLevel(level, modelInfo), keepSummary), nil
}

// Preserve visibility intent for automatic or clamped amounts, including
// explicit zero budgets. ModeNone without a minimum disables it entirely.
func interactionLevel(config thinking.ThinkingConfig) (string, bool) {
	switch config.Mode {
	case thinking.ModeAuto:
		return "", true
	case thinking.ModeLevel:
		return string(config.Level), true
	case thinking.ModeNone:
		if config.Level != "" {
			return string(config.Level), true
		}
		if config.Budget <= 0 {
			return "", false
		}
	}
	level, _ := thinking.ConvertBudgetToLevel(config.Budget)
	return level, true
}

func normalizeInteractionsLevel(level string, modelInfo *registry.ModelInfo) string {
	level = strings.ToLower(strings.TrimSpace(level))
	if level == "" || level == string(thinking.LevelNone) || level == string(thinking.LevelAuto) {
		return ""
	}
	if modelInfo != nil && modelInfo.Thinking != nil && len(modelInfo.Thinking.Levels) > 0 {
		for _, candidate := range modelInfo.Thinking.Levels {
			if strings.EqualFold(candidate, level) {
				return strings.ToLower(candidate)
			}
		}
		return strings.ToLower(modelInfo.Thinking.Levels[len(modelInfo.Thinking.Levels)-1])
	}
	switch level {
	case string(thinking.LevelMax), string(thinking.LevelXHigh):
		return string(thinking.LevelHigh)
	default:
		return level
	}
}
