package management

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// PatchAuthFileStatus toggles the disabled state of an auth file
func (h *Handler) PatchAuthFileStatus(c *gin.Context) {
	if h.authManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}

	var req struct {
		Name     string `json:"name"`
		Disabled *bool  `json:"disabled"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}

	name := strings.TrimSpace(req.Name)
	if name == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "name is required"})
		return
	}
	if req.Disabled == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "disabled is required"})
		return
	}
	if h.rejectRetiredGeminiCLIAuthFileOperation(c, name) {
		return
	}

	ctx := c.Request.Context()

	targetAuth := h.findManagedAuth(name)

	if targetAuth == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "auth file not found"})
		return
	}
	unlockDependency, errDependencyLock := h.chatGPTWebDependencyMu.lock(ctx)
	if errDependencyLock != nil {
		c.JSON(http.StatusRequestTimeout, gin.H{"error": fmt.Sprintf("failed to lock credential dependencies: %v", errDependencyLock)})
		return
	}
	defer unlockDependency()
	lockedCtx, unlockAuth, errLock := h.authManager.LockAuthMutation(ctx, targetAuth)
	if errLock != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("failed to lock auth: %v", errLock)})
		return
	}
	current, currentExists := h.authManager.GetByID(targetAuth.ID)
	if !currentExists || current == nil {
		unlockAuth()
		c.JSON(http.StatusNotFound, gin.H{"error": "auth file not found"})
		return
	}
	if coreauth.ChatGPTWebAuthRetainedForDependents(current) {
		unlockAuth()
		c.JSON(http.StatusConflict, gin.H{"error": "credential is retained for Web dependents; use /auth-files/restore"})
		return
	}
	targetAuth = current.Clone()

	// Update disabled state
	targetAuth.Disabled = *req.Disabled
	if *req.Disabled {
		targetAuth.Status = coreauth.StatusDisabled
		targetAuth.StatusMessage = "disabled via management API"
		if targetAuth.Metadata == nil {
			targetAuth.Metadata = make(map[string]any)
		}
		targetAuth.Metadata["disabled"] = true
	} else {
		now := time.Now()
		targetAuth.Status = coreauth.StatusActive
		targetAuth.StatusMessage = ""
		targetAuth.Unavailable = false
		targetAuth.NextRetryAfter = time.Time{}
		targetAuth.LastError = nil
		targetAuth.Quota = coreauth.QuotaState{}
		for _, state := range targetAuth.ModelStates {
			if state == nil {
				continue
			}
			state.Status = coreauth.StatusActive
			state.StatusMessage = ""
			state.Unavailable = false
			state.NextRetryAfter = time.Time{}
			state.LastError = nil
			state.Quota = coreauth.QuotaState{}
			state.UpdatedAt = now
		}
		if targetAuth.Metadata != nil {
			delete(targetAuth.Metadata, "disabled")
			delete(targetAuth.Metadata, "codex_quota_auto_disable_reason")
			for key := range targetAuth.Metadata {
				if strings.HasPrefix(key, "auth_maintenance_") {
					delete(targetAuth.Metadata, key)
				}
			}
		}
		if strings.EqualFold(strings.TrimSpace(targetAuth.Provider), chatgptwebauth.Provider) {
			targetAuth.Status = coreauth.RuntimeStatusForLifecycle(targetAuth.LifecycleState())
			targetAuth.StatusMessage = chatgptwebauth.SafeLifecycleReason(stringValue(targetAuth.Metadata, "lifecycle_reason"))
		}
	}
	targetAuth.UpdatedAt = time.Now()

	updateCtx := coreauth.WithSkipStateCarryForward(lockedCtx)
	var (
		updated      *coreauth.Auth
		currentMatch bool
		errUpdate    error
	)
	if strings.TrimSpace(targetAuth.Attributes[coreauth.SourceHashAttributeKey]) != "" && h.authManager.SupportsSourceConditionalSave() {
		updated, currentMatch, errUpdate = h.authManager.UpdateIfCurrentSourceHash(updateCtx, current, targetAuth)
	} else {
		updated, currentMatch, errUpdate = h.authManager.UpdateIfCurrent(updateCtx, current, targetAuth)
	}
	unlockAuth()
	unlockDependency()
	if errUpdate != nil {
		if errors.Is(errUpdate, coreauth.ErrRetiredGeminiCLIAuthReadOnly) {
			c.JSON(http.StatusGone, gin.H{"error": errGeminiCLIAuthGone.Error()})
			return
		}
		if outcome, explicit := coreauth.SaveOutcomeFromError(errUpdate); explicit && outcome == coreauth.SaveOutcomeRolledBack {
			c.JSON(http.StatusConflict, gin.H{"error": "auth file changed while status was being updated"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("failed to update auth: %v", errUpdate)})
		return
	}
	if !currentMatch || updated == nil {
		c.JSON(http.StatusConflict, gin.H{"error": "auth file changed while status was being updated"})
		return
	}
	if hook := h.authStatusHookSnapshot(); hook != nil {
		hook(ctx, updated.Clone())
	}

	c.JSON(http.StatusOK, gin.H{"status": "ok", "disabled": *req.Disabled})
}

func (h *Handler) disableAuth(ctx context.Context, id string) {
	if h == nil || h.authManager == nil {
		return
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return
	}
	if auth, ok := h.authManager.GetByID(id); ok {
		auth.Disabled = true
		auth.Status = coreauth.StatusDisabled
		auth.StatusMessage = "removed via management API"
		auth.UpdatedAt = time.Now()
		if _, err := h.authManager.Update(ctx, auth); err != nil {
			log.Errorf("failed to disable auth %s: %v", id, err)
		}
		return
	}
	authID := h.authIDForPath(id)
	if authID == "" {
		return
	}
	if auth, ok := h.authManager.GetByID(authID); ok {
		auth.Disabled = true
		auth.Status = coreauth.StatusDisabled
		auth.StatusMessage = "removed via management API"
		auth.UpdatedAt = time.Now()
		if _, err := h.authManager.Update(ctx, auth); err != nil {
			log.Errorf("failed to disable auth %s: %v", authID, err)
		}
	}
}
