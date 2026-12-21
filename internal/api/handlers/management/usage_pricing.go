package management

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

// Keep the read-only catalog separate. Older clients round-trip only models
// and must never freeze the built-in rates into user configuration.
var standardMediaPrices = config.DefaultUsageMediaPrices()
var standardModelPrices = config.DefaultUsageModelPrices()
var standardLongContextPrices = config.DefaultUsageLongContextPrices()
var fastPrices, ultrafastPrices = config.DefaultUsageAcceleratedPrices()

func flatCostPrice(p config.UsageModelPrice) usage.ModelPrice {
	return usage.ModelPrice{
		InputPerMillion: p.InputPerMillion, OutputPerMillion: p.OutputPerMillion, CachedInputPerMillion: p.CachedInputPerMillion,
	}
}

var standardCostPrices = func() map[string]usage.ModelPrice {
	out := make(map[string]usage.ModelPrice, len(standardModelPrices))
	for key, p := range standardMediaPrices {
		out[key] = usage.ModelPrice{Media: &p}
	}
	for key, p := range standardModelPrices {
		price := flatCostPrice(p)
		price.Standard = true
		if tier, ok := standardLongContextPrices[key]; ok {
			price.LongContext = &tier
		}
		if rate, ok := fastPrices[key]; ok {
			price.Fast = &rate
		}
		if rate, ok := ultrafastPrices[key]; ok {
			price.Ultrafast = &rate
		}
		out[key] = price
	}
	return out
}()

// GetUsagePrices returns the configured and built-in standard price tables.
func (h SettingsEndpoints) GetUsagePrices(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, usagePriceResponse(cfg))
}

// PutUsagePrices replaces the shared server-side model price table.
func (h SettingsEndpoints) PutUsagePrices(c *gin.Context) {
	patches, ok := bindUsagePricing(c)
	if !ok {
		return
	}
	input := config.UsagePricingConfig{Models: make(map[string]config.UsageModelPrice, len(patches))}
	for model, patch := range patches {
		input.Models[model] = patch.apply(config.UsageModelPrice{})
	}
	normalized, err := config.NormalizeUsagePricing(input)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	h.set(c, func(candidate *config.Config) {
		candidate.UsagePricing = normalized
	})
}

// PatchUsagePrices merges model prices into the shared table.
func (h SettingsEndpoints) PatchUsagePrices(c *gin.Context) {
	patches, ok := bindUsagePricing(c)
	if !ok {
		return
	}
	h.change(c, func(candidate *config.Config) bool {
		// Browser-local legacy prices may be imported by only the first writer.
		if strings.TrimSpace(c.GetHeader("If-None-Match")) == "*" && len(candidate.UsagePricing.Models) > 0 {
			c.JSON(http.StatusPreconditionFailed, gin.H{"error": "custom_usage_prices_exist"})
			return false
		}
		models := cloneUsagePricingModels(candidate.UsagePricing.Models)
		for model, patch := range patches {
			price, configured := models[model]
			if !configured {
				price = standardModelPrices[model]
			}
			models[model] = patch.apply(price)
		}
		merged, err := config.NormalizeUsagePricing(config.UsagePricingConfig{Models: models})
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return false
		}
		candidate.UsagePricing = merged
		return true
	})
}

// DeleteUsagePrices removes all shared model prices.
func (h SettingsEndpoints) DeleteUsagePrices(c *gin.Context) {
	h.set(c, func(candidate *config.Config) {
		candidate.UsagePricing = config.UsagePricingConfig{Models: map[string]config.UsageModelPrice{}}
	})
}

// DeleteUsagePrice removes one shared model price.
func (h SettingsEndpoints) DeleteUsagePrice(c *gin.Context) {
	model := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(c.Param("model"), "/")))
	if model == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "model is required"})
		return
	}
	h.change(c, func(candidate *config.Config) bool {
		models := cloneUsagePricingModels(candidate.UsagePricing.Models)
		if _, exists := models[model]; !exists {
			c.JSON(http.StatusNotFound, gin.H{"error": "model price not found"})
			return false
		}
		delete(models, model)
		candidate.UsagePricing = config.UsagePricingConfig{Models: models}
		return true
	})
}

// Cost callers only read these tables. The common case needs no per-page copy.
func (h *Handler) usageCostPrices() map[string]usage.ModelPrice {
	return effectiveCostPrices(h.currentConfig())
}

func effectiveCostPrices(cfg *config.Config) map[string]usage.ModelPrice {
	if cfg == nil || len(cfg.UsagePricing.Models) == 0 {
		return standardCostPrices
	}
	prices := maps.Clone(standardCostPrices)
	for name, p := range cfg.UsagePricing.Models {
		prices[strings.ToLower(strings.TrimSpace(name))] = flatCostPrice(p)
	}
	return prices
}

func cloneUsagePricingModels(input map[string]config.UsageModelPrice) map[string]config.UsageModelPrice {
	output := make(map[string]config.UsageModelPrice, len(input))
	for model, price := range input {
		output[model] = price
	}
	return output
}

type usageModelPricePatch struct {
	InputPerMillion       *float64
	OutputPerMillion      *float64
	CachedInputPerMillion *float64
}

func (p *usageModelPricePatch) UnmarshalJSON(data []byte) error {
	if p == nil || bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return fmt.Errorf("model price must be an object")
	}
	var raw struct {
		InputPerMillion       json.RawMessage `json:"input-per-million"`
		OutputPerMillion      json.RawMessage `json:"output-per-million"`
		CachedInputPerMillion json.RawMessage `json:"cached-input-per-million"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&raw); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("invalid model price")
	}
	var err error
	if p.InputPerMillion, err = decodeOptionalPrice(raw.InputPerMillion); err != nil {
		return fmt.Errorf("invalid input-per-million: %w", err)
	}
	if p.OutputPerMillion, err = decodeOptionalPrice(raw.OutputPerMillion); err != nil {
		return fmt.Errorf("invalid output-per-million: %w", err)
	}
	if p.CachedInputPerMillion, err = decodeOptionalPrice(raw.CachedInputPerMillion); err != nil {
		return fmt.Errorf("invalid cached-input-per-million: %w", err)
	}
	return nil
}

func (p usageModelPricePatch) apply(current config.UsageModelPrice) config.UsageModelPrice {
	if p.InputPerMillion != nil {
		current.InputPerMillion = *p.InputPerMillion
	}
	if p.OutputPerMillion != nil {
		current.OutputPerMillion = *p.OutputPerMillion
	}
	if p.CachedInputPerMillion != nil {
		current.CachedInputPerMillion = *p.CachedInputPerMillion
	}
	return current
}

func decodeOptionalPrice(raw json.RawMessage) (*float64, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, fmt.Errorf("value must be a number")
	}
	var value float64
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, err
	}
	return &value, nil
}

func bindUsagePricing(c *gin.Context) (map[string]usageModelPricePatch, bool) {
	var body struct {
		Models *map[string]*usageModelPricePatch `json:"models"`
	}
	decoder := json.NewDecoder(c.Request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil || body.Models == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return nil, false
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return nil, false
	}
	patches := make(map[string]usageModelPricePatch, len(*body.Models))
	for rawModel, patch := range *body.Models {
		if patch == nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
			return nil, false
		}
		candidate := patch.apply(config.UsageModelPrice{})
		normalized, err := config.NormalizeUsagePricing(config.UsagePricingConfig{Models: map[string]config.UsageModelPrice{rawModel: candidate}})
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return nil, false
		}
		for model := range normalized.Models {
			if _, exists := patches[model]; exists {
				c.JSON(http.StatusBadRequest, gin.H{"error": "duplicate normalized model"})
				return nil, false
			}
			patches[model] = *patch
		}
	}
	return patches, true
}
