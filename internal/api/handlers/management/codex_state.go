package management

import (
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexstate"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
)

func (h *Handler) GetCodexState(c *gin.Context) {
	a := h.credentialFiles().findManagedAuthWithManager(c.Query("name"), h.coreAuthRuntimeManager())
	if a == nil {
		c.JSON(404, gin.H{"error": "credential not found"})
		return
	}
	manager := a.CodexState().Managed
	if c.Query("diagnostic") == "true" {
		if !helps.StateCredentialAvailable(a) {
			c.JSON(400, gin.H{"error": "manual State acquisition requires an enabled Codex OAuth credential"})
			return
		}
		manager = a.CodexState().Diagnostic
	}
	c.JSON(200, gin.H{"models": manager.Snapshots(a.ID, time.Now()), "cookie": manager.CookieSnapshot(a.ID, time.Now(), helps.ResolveStateModel(a, c.Query("model"))), "cookies": manager.CookieSnapshots(a.ID, time.Now())})
}

func (h *Handler) CodexStateAction(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4096)
	var input struct {
		Name       string  `json:"name"`
		Model      string  `json:"model"`
		Action     string  `json:"action"`
		Diagnostic bool    `json:"diagnostic"`
		Strategy   string  `json:"strategy"`
		CookiePool *string `json:"cookie_pool"`
	}
	if c.ShouldBindJSON(&input) != nil || input.Strategy != "" && input.Strategy != "state" && input.Strategy != "cookie-only" || !slices.Contains([]string{"acquire", "pause", "resume", "clear"}, input.Action) {
		c.JSON(400, gin.H{"error": "invalid state action"})
		return
	}
	if input.Strategy == "" {
		input.Strategy = "state"
	}
	a := h.credentialFiles().findManagedAuthWithManager(input.Name, h.coreAuthRuntimeManager())
	if a == nil {
		c.JSON(404, gin.H{"error": "credential not found"})
		return
	}
	cfg := h.currentConfig()
	if cfg != nil && cfg.Codex.AutoCookie && input.Strategy == "cookie-only" && (input.Action == "acquire" || input.Action == "resume") {
		c.JSON(http.StatusConflict, gin.H{"error": "Cookie-only acquisition conflicts with codex.auto-cookie"})
		return
	}
	if input.Diagnostic {
		if input.Action != "acquire" || !helps.StateCredentialAvailable(a) {
			c.JSON(400, gin.H{"error": "manual State acquisition requires an enabled Codex OAuth credential and the acquire action"})
			return
		}
		model := helps.ResolveStateModel(a, input.Model)
		if !helps.StateTextModel(model) || len(model) > 256 || strings.ContainsAny(model, "\r\n\x00") {
			c.JSON(400, gin.H{"error": "manual State acquisition requires a text model"})
			return
		}
		for _, info := range a.ModelCatalog().GetModelsForClient(a.ID) {
			if info != nil && helps.ResolveStateModel(a, info.ID) == model && len(info.SupportedOutputModalities) > 0 && !slices.ContainsFunc(info.SupportedOutputModalities, func(value string) bool { return strings.EqualFold(value, "text") }) {
				c.JSON(400, gin.H{"error": "manual State acquisition requires a text model"})
				return
			}
		}
		credential := helps.StateCredential(a, model)
		credential.Route = strings.TrimSpace(input.Model)
		matched, previous := a.CodexState().Diagnostic.QueueManualStrategy(credential, input.Strategy)
		if !matched {
			c.JSON(409, gin.H{"error": "State runtime is not ready or the manual model limit was reached"})
			return
		}
		c.JSON(200, gin.H{"diagnostic": true, "model": model, "previous_acquired": previous, "models": a.CodexState().Diagnostic.Snapshots(a.ID, time.Now()), "cookie": a.CodexState().Diagnostic.CookieSnapshot(a.ID, time.Now(), model), "cookies": a.CodexState().Diagnostic.CookieSnapshots(a.ID, time.Now())})
		return
	}
	if !helps.ManagedStateCredentialEligible(cfg, a) {
		c.JSON(400, gin.H{"error": "State is disabled or this credential is outside the configured priority/credential scope"})
		return
	}
	if input.Strategy == "cookie-only" {
		model := helps.ResolveStateModel(a, input.Model)
		if input.Model == "" {
			model = ""
		}
		var pools []string
		if input.CookiePool != nil {
			pools = append(pools, *input.CookiePool)
		}
		matched, previous := a.CodexState().Managed.CookieAction(a.ID, model, input.Action, pools...)
		if !matched {
			c.JSON(409, gin.H{"error": "Cookie runtime is not ready or model is outside scope"})
			return
		}
		c.JSON(200, gin.H{"strategy": "cookie-only", "previous_acquired": previous, "models": a.CodexState().Managed.Snapshots(a.ID, time.Now()), "cookie": a.CodexState().Managed.CookieSnapshot(a.ID, time.Now(), model), "cookies": a.CodexState().Managed.CookieSnapshots(a.ID, time.Now())})
		return
	}
	allowed := helps.ManagedStateModels(cfg, a)
	// Explicit card actions also include diagnostic pairs already visible there.
	for _, snapshot := range a.CodexState().Managed.Snapshots(a.ID, time.Now()) {
		if !snapshot.ManualOnly || !helps.ManagedStatePairAllowed(cfg, helps.StateCredential(a, snapshot.Model)) {
			continue
		}
		if slices.ContainsFunc(allowed, func(candidate codexstate.Credential) bool { return candidate.Model == snapshot.Model }) {
			continue
		}
		credential := helps.StateCredential(a, snapshot.Model)
		credential.Route = snapshot.Model
		allowed = append(allowed, credential)
	}
	if len(allowed) == 0 && strings.TrimSpace(input.Model) == "" {
		c.JSON(400, gin.H{"error": "credential has no eligible managed state models"})
		return
	}
	input.Model = strings.TrimSpace(input.Model)
	resolvedModel := ""
	if input.Model != "" {
		resolvedModel = helps.ResolveStateModel(a, input.Model)
		if !slices.ContainsFunc(allowed, func(candidate codexstate.Credential) bool { return candidate.Model == resolvedModel }) {
			if !helps.StateTextModel(resolvedModel) || len(resolvedModel) > 256 || strings.ContainsAny(resolvedModel, "\r\n\x00") || !helps.ManagedStatePairAllowed(cfg, helps.StateCredential(a, resolvedModel)) {
				c.JSON(400, gin.H{"error": "model is outside the configured State model scope"})
				return
			}
			credential := helps.StateCredential(a, resolvedModel)
			credential.Route = resolvedModel
			var matched bool
			var previous uint64
			if input.Action == "acquire" {
				matched, previous = a.CodexState().Managed.QueueManual(credential)
			} else if a.CodexState().Managed.HasManual(credential) {
				matched, previous = a.CodexState().Managed.ActionWithBaseline(a.ID, resolvedModel, input.Action)
			}
			if !matched {
				c.JSON(409, gin.H{"error": "State runtime is not ready or the manual model limit was reached"})
				return
			}
			c.JSON(200, gin.H{"model": resolvedModel, "previous_acquired": previous, "models": a.CodexState().Managed.Snapshots(a.ID, time.Now())})
			return
		}
	}
	var previousAcquired uint64
	matched := false
	for _, candidate := range allowed {
		if resolvedModel == "" || candidate.Model == resolvedModel {
			acted, baseline := a.CodexState().Managed.ActionWithBaseline(a.ID, candidate.Model, input.Action)
			matched = acted || matched
			previousAcquired += baseline
		}
	}
	if !matched {
		c.JSON(409, gin.H{"error": "state runtime is not ready or model is outside scope"})
		return
	}
	c.JSON(200, gin.H{"model": resolvedModel, "previous_acquired": previousAcquired, "models": a.CodexState().Managed.Snapshots(a.ID, time.Now())})
}
