package management

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

func billingRevision(b config.UsageBillingConfig) string {
	// Maps have sorted keys in the canonical JSON encoding.
	data, _ := json.Marshal(b.EffectiveDefaults())
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func usagePriceResponse(cfg *config.Config) gin.H {
	return gin.H{
		"models": cloneUsagePricingModels(cfg.UsagePricing.Models), "defaults": standardModelPrices,
		"media_defaults": standardMediaPrices, "media_defaults_as_of": config.UsageMediaPricesAsOf,
		"long_context_defaults": standardLongContextPrices, "defaults_as_of": config.UsageModelPricesAsOf,
		"fast_defaults": fastPrices, "ultrafast_defaults": ultrafastPrices,
		"billing": cfg.UsageBilling.EffectiveDefaults(), "billing_revision": billingRevision(cfg.UsageBilling),
	}
}

// PutUsageBilling replaces only the billing rules. Editing custom prices
// and editing policy cannot clobber each other.
func (h *Handler) PutUsageBilling(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	var req struct {
		Billing  *config.UsageBillingConfig `json:"billing"`
		Revision string                     `json:"billing_revision"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 4<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || dec.Decode(&struct{}{}) != io.EOF || req.Billing == nil || req.Billing.LongContext == nil || req.Billing.Accelerated == nil || req.Revision == "" {
		c.JSON(400, gin.H{"error": "expected both billing switches and the current revision"})
		return
	}
	if err := req.Billing.Validate(); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	if h.settings.draft == nil {
		c.JSON(503, gin.H{"error": "configuration unavailable"})
		return
	}
	previous := h.settings.draft.UsageBilling
	if billingRevision(previous) != req.Revision {
		c.JSON(http.StatusConflict, gin.H{"error": "usage_billing_changed"})
		return
	}
	h.settings.draft.UsageBilling = *req.Billing
	c.Set(managementResponseFieldsKey, usagePriceResponse(h.settings.draft))
	if !h.persistLocked(c) {
		h.settings.draft.UsageBilling = previous
	}
}

// The report caches resolved flags per credential outside the statistics
// lock. Keep the resolver stateless and skip priority lookups when possible.
func (h *Handler) usageBilling() (map[string]usage.ModelPrice, usage.BillingOptions) {
	cfg := h.currentConfig()
	prices := effectiveCostPrices(cfg)
	if cfg == nil {
		return prices, usage.BillingOptions{}
	}
	b := cfg.UsageBilling
	if len(b.Credentials) == 0 && len(b.Priorities) == 0 {
		long, accelerated := b.Resolve("", 0, false)
		if long && !accelerated {
			return prices, usage.BillingOptions{}
		}
		return prices, usage.BillingOptions{Resolve: func(string) (bool, bool) { return long, accelerated }}
	}
	if len(b.Priorities) == 0 {
		return prices, usage.BillingOptions{Resolve: func(id string) (bool, bool) { return b.Resolve(id, 0, false) }}
	}
	manager := h.routingSnapshot().manager
	return prices, usage.BillingOptions{Resolve: func(id string) (bool, bool) {
		p, ok := manager.CredentialPriorityByIndex(id)
		return b.Resolve(id, p, ok)
	}}
}
