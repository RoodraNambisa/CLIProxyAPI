package management

import (
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

type serviceTierPreviewRequest struct {
	name, configID, model, requestedModel string
}

type serviceTierPreviewResponse struct {
	coreauth.ServiceTierDecision
	OutboundStatus string `json:"outbound_status"`
	OutboundTier   string `json:"outbound_tier,omitempty"`
	Reason         string `json:"reason"`
	Message        string `json:"message,omitempty"`
}

// Keep the original service_tier bytes for the executor, including null,
// duplicate fields and escaped keys. All other fields must be unique strings.
func (r *serviceTierPreviewRequest) parse(raw []byte) bool {
	if !gjson.ValidBytes(raw) {
		return false
	}
	root := gjson.ParseBytes(raw)
	if !root.IsObject() {
		return false
	}
	fields := map[string]*string{"name": &r.name, "config_id": &r.configID, "model": &r.model, "requested_model": &r.requestedModel}
	valid := true
	root.ForEach(func(key, value gjson.Result) bool {
		field := key.String()
		if field == "service_tier" {
			return true
		}
		dst := fields[field]
		if dst == nil || value.Type != gjson.String || strings.ContainsAny(value.String(), "\x00\r\n") {
			valid = false
			return false
		}
		// Configured IDs are opaque. Trimming can select a different credential.
		*dst = value.String()
		if field != "config_id" {
			*dst = strings.TrimSpace(*dst)
		}
		delete(fields, field)
		return true
	})
	return valid
}

func previewTierModelID(model string) string {
	base := thinking.ParseSuffix(model).ModelName
	if len(base) > 256 || strings.ContainsAny(model, " \t?*[]\\") {
		return ""
	}
	return base
}

func previewError(c *gin.Context, status int, code, message string) {
	c.JSON(status, managementRequestError("tier_preview_"+code, message, message, status == http.StatusServiceUnavailable))
}

// PreviewServiceTier explains one hypothetical upstream attempt. It never
// selects a credential, prepares a provider request or mutates runtime state.
func (h *Handler) PreviewServiceTier(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	raw, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 8<<10))
	var req serviceTierPreviewRequest
	if err != nil || !req.parse(raw) {
		previewError(c, http.StatusBadRequest, "invalid_request", "invalid service tier preview")
		return
	}
	if (req.name == "") == (req.configID == "") {
		previewError(c, http.StatusBadRequest, "invalid_target", "provide exactly one of name or config_id")
		return
	}
	model, requested := previewTierModelID(req.model), previewTierModelID(req.requestedModel)
	if model == "" || (req.requestedModel != "" && requested == "") {
		previewError(c, http.StatusBadRequest, "invalid_model", "provide an exact upstream model ID and, optionally, an exact requested_model")
		return
	}
	cfg := h.currentConfig()
	if cfg == nil {
		previewError(c, http.StatusServiceUnavailable, "config_unavailable", "configuration unavailable")
		return
	}
	var a *coreauth.Auth
	var rules []config.CodexServiceTierRule
	if req.name != "" {
		name, errName := normalizeManagedAuthFileName(req.name)
		if errName != nil {
			previewError(c, http.StatusBadRequest, "invalid_name", "invalid credential file name")
			return
		}
		manager := h.coreAuthRuntimeManager()
		if manager == nil {
			previewError(c, http.StatusServiceUnavailable, "manager_unavailable", "credential manager unavailable")
			return
		}
		a = h.credentialFiles().findManagedAuthWithManager(name, manager)
		if a == nil || isRuntimeOnlyAuth(a) || a.Attributes["config_id"] != "" {
			previewError(c, http.StatusNotFound, "file_not_found", "file credential not found")
			return
		}
		if !strings.EqualFold(strings.TrimSpace(a.Provider), "codex") {
			previewError(c, http.StatusBadRequest, "unsupported_provider", "service tier preview requires a Codex file credential")
			return
		}
		rules = cfg.Codex.ServiceTierRules
	} else {
		if strings.TrimSpace(req.configID) == "" || len(req.configID) > 256 || strings.ContainsAny(req.configID, "/\\") {
			previewError(c, http.StatusBadRequest, "invalid_id", "invalid config_id")
			return
		}
		ref, ok := cfg.APICredentialByID(req.configID)
		if !ok {
			previewError(c, http.StatusNotFound, "channel_not_found", "API credential not found")
			return
		}
		if ref.IsParent() {
			previewError(c, http.StatusBadRequest, "key_required", "provide the config_id of one key in this channel")
			return
		}
		var priority int
		switch ref.Kind {
		case "codex":
			priority = cfg.CodexKey[ref.Position].Priority
			rules = cfg.Codex.ServiceTierRules
		case "openai":
			priority = ref.Parent.Priority
			if ref.KeyPosition >= 0 {
				priority = config.EffectiveOpenAIEntry(ref.Parent, &ref.Parent.APIKeyEntries[ref.KeyPosition]).Priority
			}
		default:
			previewError(c, http.StatusBadRequest, "unsupported_provider", "service tier preview requires a Codex or OpenAI-compatible channel")
			return
		}
		// Only the durable ID and effective priority are used by the policy lookup.
		a = &coreauth.Auth{Attributes: map[string]string{"config_id": req.configID, "priority": strconv.Itoa(priority)}}
	}
	result := serviceTierPreviewResponse{ServiceTierDecision: coreauth.ExplainServiceTierPolicy(cfg, a, model)}
	result.selectOutbound(raw, requested, rules)
	c.JSON(http.StatusOK, result)
}

func (r *serviceTierPreviewResponse) selectOutbound(raw []byte, requested string, rules []config.CodexServiceTierRule) {
	if r.Policy == "inherit" {
		r.OutboundStatus, r.Reason = "unknown", "legacy-payload"
		r.Message = "The legacy pipeline applies. Payload rules may change or remove service_tier."
		return
	}
	// "auto" is resolved by routing before the executor sees the public name.
	// Preview never selects a model or assumes the upstream ID is the public ID.
	var rule *config.CodexServiceTierRule
	unresolved := requested == "" || requested == "auto"
	if !unresolved {
		rule = config.CodexServiceTierRuleForModel(rules, requested)
	}
	tier, reason := helps.SelectServiceTier(r.Policy, raw, nil, rule)
	if unresolved && reason == "client" {
		allowed, known := previewTierConsensus(rules, tier)
		if !known {
			r.OutboundStatus, r.Reason = "unknown", "requested-model-required"
			r.Message = "Provide the resolved public model in requested_model to check the client tier."
			return
		}
		if !allowed {
			tier, reason = "", "client-filtered"
		}
	}
	r.OutboundTier, r.Reason, r.OutboundStatus = tier, reason, "set"
	if tier == "" {
		r.OutboundStatus = "omit"
	}
}

// Compare a single normalized client selection against the published rules.
// Standard is always allowed. Other tiers only need a fallback lookup when
// every configured rule rejects them and an unmatched model might allow them.
func previewTierConsensus(rules []config.CodexServiceTierRule, tier string) (allowed, known bool) {
	if tier == "default" {
		return true, true
	}
	var denied bool
	for _, rule := range rules {
		if len(rule.Models) == 0 {
			continue
		}
		if slices.ContainsFunc(rule.Tiers, func(value string) bool {
			return config.NormalizeCodexServiceTier(value) == tier
		}) {
			allowed = true
		} else {
			denied = true
		}
		if allowed && denied {
			return false, false
		}
	}
	if !denied {
		return true, true
	}
	return false, config.CodexServiceTierRuleForModel(rules, "") != nil
}
