package management

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type clearAuthCooldownRequest struct {
	Items []clearAuthCooldownItem `json:"items"`
	Names []string                `json:"names"`
}

type clearAuthCooldownItem struct {
	Revision credentialRevision `json:"credential_revision"`
	Name     string             `json:"name"`
	ID       string             `json:"id"`
	Models   []string           `json:"models"`
}

type resolvedCooldownTarget struct {
	auth     *coreauth.Auth
	clearAll bool
	models   map[string]struct{}
}

const cooldownAuthReadBatchSize = 128

// ClearAllAuthCooldowns clears transient cooldown state for every known auth.
func (h *Handler) ClearAllAuthCooldowns(c *gin.Context) {
	h.credentialOperation().clearAllAuthCooldowns(c)
}

func (op credentialOperation) clearAllAuthCooldowns(c *gin.Context) {
	if op.resources == nil || op.owner.manager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}

	ctx := c.Request.Context()
	authIDs := op.owner.manager.AuthIDs()
	verifiedIDs := make([]string, 0, len(authIDs))
	for start := 0; start < len(authIDs); start += cooldownAuthReadBatchSize {
		end := min(start+cooldownAuthReadBatchSize, len(authIDs))
		for _, auth := range op.owner.manager.GetByIDs(authIDs[start:end]) {
			retired, errCheck := op.authBackedByRetiredGeminiCLIFile(auth)
			if errCheck != nil {
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": "unable to verify auth file"})
				return
			}
			if !retired {
				verifiedIDs = append(verifiedIDs, auth.ID)
			}
		}
	}

	updated := 0
	for start := 0; start < len(verifiedIDs); start += cooldownAuthReadBatchSize {
		end := min(start+cooldownAuthReadBatchSize, len(verifiedIDs))
		for _, auth := range op.owner.manager.GetByIDs(verifiedIDs[start:end]) {
			changed, err := op.clearCurrentAuthCooldown(ctx, auth, nil, true)
			if err != nil {
				writeCooldownUpdateError(c, auth.ID, err)
				return
			}
			if changed {
				updated++
			}
		}
	}

	c.JSON(http.StatusOK, gin.H{"status": "ok", "total": len(authIDs), "updated": updated})
}

// ClearSelectedAuthCooldowns clears transient cooldown state for selected auths or auth model states.
func (h *Handler) ClearSelectedAuthCooldowns(c *gin.Context) {
	h.credentialOperation().clearSelectedAuthCooldowns(c)
}

func (op credentialOperation) clearSelectedAuthCooldowns(c *gin.Context) {
	if op.resources == nil || op.owner.manager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}

	var req clearAuthCooldownRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	if len(req.Items) == 0 && len(req.Names) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "items or names is required"})
		return
	}
	for _, name := range req.Names {
		if op.rejectRetiredCooldownReference(c, strings.TrimSpace(name)) {
			return
		}
	}
	for _, item := range req.Items {
		ref := strings.TrimSpace(item.ID)
		if ref == "" {
			ref = strings.TrimSpace(item.Name)
		}
		if op.rejectRetiredCooldownReference(c, ref) {
			return
		}
	}
	targets, missing, errTargets := op.resolveCooldownTargets(req)
	if errTargets != nil {
		c.JSON(http.StatusConflict, describeCredentialProblem(errTargets))
		return
	}
	if len(targets) == 0 {
		c.JSON(http.StatusNotFound, gin.H{"error": "selected auths not found", "missing": missing})
		return
	}
	for _, target := range targets {
		if target != nil {
			retired, errCheck := op.authBackedByRetiredGeminiCLIFile(target.auth)
			if errCheck != nil {
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": "unable to verify auth file"})
				return
			}
			if retired {
				c.JSON(http.StatusGone, gin.H{"error": errGeminiCLIAuthGone.Error()})
				return
			}
			if backingName, managed := op.managedAuthBackingFileName(target.auth); managed && !isTopLevelManagedAuthName(backingName) {
				c.JSON(http.StatusBadRequest, gin.H{"error": errInvalidAuthFileName.Error()})
				return
			}
		}
	}

	ctx := c.Request.Context()
	updated := 0
	for _, target := range targets {
		changed, err := op.clearCurrentAuthCooldown(ctx, target.auth, target.models, target.clearAll)
		if err != nil {
			writeCooldownUpdateError(c, target.auth.ID, err)
			return
		}
		if changed {
			updated++
		}
	}

	c.JSON(http.StatusOK, gin.H{
		"status":  "ok",
		"matched": len(targets),
		"updated": updated,
		"missing": missing,
	})
}

func writeCooldownUpdateError(c *gin.Context, id string, err error) {
	if credentialSelectionChanged(err) {
		c.JSON(http.StatusConflict, describeCredentialProblem(err))
		return
	}
	c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("failed to update auth %s: %v", id, err)})
}

func (op credentialOperation) rejectRetiredCooldownReference(c *gin.Context, ref string) bool {
	if !strings.HasSuffix(strings.ToLower(strings.TrimSpace(ref)), ".json") {
		return false
	}
	retired, errCheck := op.isRetiredGeminiCLIManagedFile(ref)
	if errors.Is(errCheck, fs.ErrNotExist) {
		return false
	}
	if errCheck != nil {
		status := http.StatusServiceUnavailable
		message := "unable to verify auth file"
		if errors.Is(errCheck, errInvalidAuthFileName) {
			status = http.StatusBadRequest
			message = errInvalidAuthFileName.Error()
		}
		c.JSON(status, gin.H{"error": message})
		return true
	}
	if retired {
		c.JSON(http.StatusGone, gin.H{"error": errGeminiCLIAuthGone.Error()})
		return true
	}
	normalizedName, errNormalize := normalizeManagedAuthFileName(ref)
	if errNormalize == nil && !isTopLevelManagedAuthName(normalizedName) {
		c.JSON(http.StatusBadRequest, gin.H{"error": errInvalidAuthFileName.Error()})
		return true
	}
	return false
}

func (op credentialOperation) resolveCooldownTargets(req clearAuthCooldownRequest) (map[string]*resolvedCooldownTarget, []string, error) {
	targets := make(map[string]*resolvedCooldownTarget)
	var missing []string
	add := func(item clearAuthCooldownItem) error {
		ref := strings.TrimSpace(item.ID)
		if ref == "" {
			ref = strings.TrimSpace(item.Name)
		}
		auth := op.findAuthForCooldown(ref)
		if item.Revision != "" && !matchesEditTarget(auth, "", string(item.Revision)) {
			return errEditConflict
		}
		if auth == nil {
			missing = append(missing, ref)
			return nil
		}
		target, ok := targets[auth.ID]
		if !ok {
			target = &resolvedCooldownTarget{auth: auth, models: make(map[string]struct{})}
			targets[auth.ID] = target
		} else if !matchesEditTarget(target.auth, auth.ManagementEditRevision(), string(item.Revision)) {
			return errEditConflict
		}
		target.addModels(item.Models)
		return nil
	}
	for _, name := range req.Names {
		if err := add(clearAuthCooldownItem{Name: name}); err != nil {
			return nil, nil, err
		}
	}
	for _, item := range req.Items {
		if err := add(item); err != nil {
			return nil, nil, err
		}
	}
	return targets, missing, nil
}

func (target *resolvedCooldownTarget) addModels(raw []string) {
	models := normalizeCooldownModels(raw)
	if len(models) == 0 {
		target.clearAll = true
		target.models = make(map[string]struct{})
		return
	}
	if target.clearAll {
		return
	}
	for _, model := range models {
		target.models[strings.ToLower(model)] = struct{}{}
	}
}

func (op credentialOperation) findAuthForCooldown(ref string) *coreauth.Auth {
	if op.resources == nil || op.owner.manager == nil {
		return nil
	}
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return nil
	}
	if auth := op.findManagedAuth(ref); auth != nil {
		return auth
	}
	auth, _ := op.owner.manager.GetByAuthIndex(ref)
	return auth
}

func normalizeCooldownModels(models []string) []string {
	if len(models) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(models))
	out := make([]string, 0, len(models))
	for _, model := range models {
		model = strings.TrimSpace(model)
		if model == "" {
			continue
		}
		key := strings.ToLower(model)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, model)
	}
	return out
}

func (op credentialOperation) clearCurrentAuthCooldown(ctx context.Context, auth *coreauth.Auth, models map[string]struct{}, clearAll bool) (bool, error) {
	if op.resources == nil || op.owner.manager == nil || auth == nil {
		return false, nil
	}
	lockedCtx, unlock, errLock := op.owner.manager.LockAuthMutation(op.writeContext(ctx), auth)
	if errLock != nil {
		return false, errLock
	}
	defer unlock()
	current, ok := op.owner.manager.CurrentAuthInstallation(auth)
	if !ok || !op.current() || !matchesEditTarget(current, auth.ManagementEditRevision(), "") {
		return false, staleCredentialEdit("auth changed while clearing cooldown; retry with the current credential")
	}
	updated := current.Clone()
	now := time.Now()
	changed := false
	if clearAll {
		changed = clearFullAuthCooldownState(updated, now)
	} else {
		changed = clearSelectedModelCooldownState(updated, models, now)
	}
	if changed {
		var errUpdate error
		updated, ok, errUpdate = op.owner.manager.UpdateIfCurrent(coreauth.WithSkipStateCarryForward(lockedCtx), current, updated)
		if errUpdate != nil {
			return false, errUpdate
		}
		if !ok || updated == nil {
			return false, staleCredentialEdit("auth changed while clearing cooldown; retry with the current credential")
		}
	}
	// Registry suspension is independent of Auth.ModelStates. Repair it even
	// when an earlier clear already removed all runtime cooldown fields.
	if !updated.Disabled && updated.Status != coreauth.StatusDisabled && updated.LifecycleSelectable() {
		var resumeModels []string
		disabledModels := make(map[string]bool)
		for stateModel, state := range updated.ModelStates {
			if state != nil && state.Status == coreauth.StatusDisabled {
				disabledModels[strings.ToLower(strings.TrimSpace(stateModel))] = true
			}
		}
		for _, model := range op.owner.manager.ModelDirectory().GetModelsForClient(updated.ID) {
			key := strings.ToLower(strings.TrimSpace(model.ID))
			if _, selected := models[key]; (!clearAll && !selected) || disabledModels[key] {
				continue
			}
			resumeModels = append(resumeModels, model.ID)
		}
		if op.owner.manager.ModelDirectory().ClearClientModelCooldowns(updated.ID, resumeModels) {
			changed = true
		}
	}
	if !changed {
		return false, nil
	}
	op.owner.manager.RefreshSchedulerEntry(updated.ID)
	unlock()
	if hook := op.hooks.statusChanged; hook != nil {
		hook(ctx, updated.Clone())
	}
	return true, nil
}

func clearFullAuthCooldownState(auth *coreauth.Auth, now time.Time) bool {
	if auth == nil {
		return false
	}
	changed := clearAuthCooldownFields(auth, now)
	if coreauth.ClearChatGPTWebUploadCooldown(auth) {
		changed = true
	}
	for _, state := range auth.ModelStates {
		if clearModelCooldownFields(state, now) {
			changed = true
		}
	}
	if refreshAuthCooldownAggregate(auth, now) {
		changed = true
	}
	if changed {
		auth.UpdatedAt = now
	}
	return changed
}

func clearSelectedModelCooldownState(auth *coreauth.Auth, models map[string]struct{}, now time.Time) bool {
	if auth == nil || len(models) == 0 || len(auth.ModelStates) == 0 {
		return false
	}
	changed := false
	for model, state := range auth.ModelStates {
		if state == nil {
			continue
		}
		if _, ok := models[strings.ToLower(strings.TrimSpace(model))]; !ok {
			continue
		}
		if clearModelCooldownFields(state, now) {
			changed = true
		}
	}
	if !changed {
		return false
	}
	if refreshAuthCooldownAggregate(auth, now) {
		changed = true
	}
	auth.UpdatedAt = now
	return changed
}

func clearAuthCooldownFields(auth *coreauth.Auth, _ time.Time) bool {
	if auth == nil {
		return false
	}
	hadCooldown := auth.Unavailable || !auth.NextRetryAfter.IsZero() || auth.CooldownScope != "" || auth.Quota != (coreauth.QuotaState{})
	if !hadCooldown {
		return false
	}
	auth.Unavailable = false
	auth.NextRetryAfter = time.Time{}
	auth.CooldownScope = ""
	auth.Quota = coreauth.QuotaState{}
	if !auth.Disabled && auth.Status != coreauth.StatusDisabled {
		if auth.Status == coreauth.StatusError {
			auth.Status = coreauth.StatusActive
		}
		auth.StatusMessage = ""
		auth.LastError = nil
	}
	return true
}

func clearModelCooldownFields(state *coreauth.ModelState, now time.Time) bool {
	if state == nil {
		return false
	}
	hadCooldown := state.Unavailable || !state.NextRetryAfter.IsZero() || state.Quota != (coreauth.QuotaState{})
	if !hadCooldown {
		return false
	}
	state.Unavailable = false
	state.NextRetryAfter = time.Time{}
	state.Quota = coreauth.QuotaState{}
	if state.Status != coreauth.StatusDisabled {
		if state.Status == coreauth.StatusError {
			state.Status = coreauth.StatusActive
		}
		state.StatusMessage = ""
		state.LastError = nil
	}
	state.UpdatedAt = now
	return true
}

func refreshAuthCooldownAggregate(auth *coreauth.Auth, now time.Time) bool {
	if auth == nil || auth.Disabled || auth.Status == coreauth.StatusDisabled || !auth.LifecycleSelectable() {
		return false
	}
	if auth.Unavailable && auth.CooldownScope == "auth" && auth.NextRetryAfter.After(now) {
		return false
	}

	beforeUnavailable := auth.Unavailable
	beforeNextRetry := auth.NextRetryAfter
	beforeScope := auth.CooldownScope
	beforeQuota := auth.Quota
	beforeStatus, beforeMessage, beforeError := auth.Status, auth.StatusMessage, auth.LastError

	anyState := false
	allUnavailable := true
	earliestRetry := time.Time{}
	quota := coreauth.QuotaState{}
	for _, state := range auth.ModelStates {
		if state == nil {
			continue
		}
		anyState = true
		blocked := false
		if state.Status == coreauth.StatusDisabled {
			blocked = true
		} else if state.Unavailable && state.NextRetryAfter.After(now) {
			blocked = true
			if earliestRetry.IsZero() || state.NextRetryAfter.Before(earliestRetry) {
				earliestRetry = state.NextRetryAfter
			}
		}
		if !blocked {
			allUnavailable = false
		}
		if state.Quota.Exceeded {
			quota.Exceeded = true
			quota.Reason = "quota"
			if quota.NextRecoverAt.IsZero() || (!state.Quota.NextRecoverAt.IsZero() && state.Quota.NextRecoverAt.Before(quota.NextRecoverAt)) {
				quota.NextRecoverAt = state.Quota.NextRecoverAt
			}
			if state.Quota.BackoffLevel > quota.BackoffLevel {
				quota.BackoffLevel = state.Quota.BackoffLevel
			}
			if state.Quota.StrikeCount > quota.StrikeCount {
				quota.StrikeCount = state.Quota.StrikeCount
			}
		}
	}

	if anyState && allUnavailable {
		auth.Unavailable = true
		auth.NextRetryAfter = earliestRetry
		auth.CooldownScope = "model"
		auth.Quota = quota
	} else {
		auth.Unavailable = false
		auth.NextRetryAfter = time.Time{}
		auth.CooldownScope = ""
		auth.Quota = coreauth.QuotaState{}
		if auth.Status == coreauth.StatusError {
			auth.Status = coreauth.StatusActive
		}
		auth.StatusMessage = ""
		auth.LastError = nil
	}

	return beforeUnavailable != auth.Unavailable ||
		!beforeNextRetry.Equal(auth.NextRetryAfter) ||
		beforeScope != auth.CooldownScope ||
		beforeQuota != auth.Quota || beforeStatus != auth.Status ||
		beforeMessage != auth.StatusMessage || beforeError != auth.LastError
}
