package management

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type refreshOutcome struct {
	Name string `json:"name"`
	OK   bool   `json:"ok"`
	Code string `json:"code"`
}

// RefreshAuthFiles reports per-item results without returning credentials,
// upstream errors or proxy URLs. Explicit lists preserve the requested order.
func (h *Handler) RefreshAuthFiles(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	manager := h.coreAuthRuntimeManager()
	if manager == nil {
		c.JSON(503, gin.H{"error": "credential manager unavailable"})
		return
	}
	var input struct {
		Name      string   `json:"name"`
		AuthIndex string   `json:"auth_index"`
		Names     []string `json:"names"`
		All       bool     `json:"all"`
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 512*1024)
	if c.Request.ContentLength != 0 && c.ShouldBindJSON(&input) != nil {
		c.JSON(400, gin.H{"error": "invalid refresh request"})
		return
	}
	input.Name = strings.TrimSpace(c.DefaultQuery("name", input.Name))
	input.AuthIndex = strings.TrimSpace(c.DefaultQuery("auth_index", input.AuthIndex))
	input.All = input.All || c.Query("all") == "true"
	if len(input.Names) > 500 || input.All && (input.Name != "" || input.AuthIndex != "" || len(input.Names) > 0) || len(input.Names) > 0 && (input.Name != "" || input.AuthIndex != "") {
		c.JSON(400, gin.H{"error": "select one target, up to 500 names, or all"})
		return
	}
	var targets []coreauth.OAuthRefreshTarget
	switch {
	case input.All:
		targets = manager.SnapshotOAuthRefreshTargets()
	case input.AuthIndex != "":
		// Keep the exact index owner. Looking it up again by name can select
		// another credential whose file name happens to match this ID.
		a, ok := manager.GetByAuthIndex(input.AuthIndex)
		if !ok || input.Name != "" && input.Name != a.ID && input.Name != strings.TrimSpace(a.FileName) {
			c.JSON(404, gin.H{"error": "credential not found"})
			return
		}
		if len(a.ID) > 512 {
			c.JSON(400, gin.H{"error": "invalid credential name"})
			return
		}
		targets = []coreauth.OAuthRefreshTarget{a.OAuthRefreshTarget(a.ID)}
	default:
		if input.Name != "" {
			input.Names = []string{input.Name}
		}
		if len(input.Names) == 0 {
			c.JSON(400, gin.H{"error": "missing refresh targets"})
			return
		}
		targets = make([]coreauth.OAuthRefreshTarget, 0, len(input.Names))
		seen := make(map[string]bool, len(input.Names))
		for _, name := range input.Names {
			name = strings.TrimSpace(name)
			if name == "" || len(name) > 512 {
				c.JSON(400, gin.H{"error": "invalid credential name"})
				return
			}
			a := h.credentialFiles().findManagedAuthWithManager(name, manager)
			if a == nil {
				targets = append(targets, coreauth.OAuthRefreshTarget{Name: name})
			} else if !seen[a.ID] {
				seen[a.ID] = true
				targets = append(targets, a.OAuthRefreshTarget(name))
			}
		}
	}
	ctx := c.Request.Context()
	results := make([]refreshOutcome, len(targets))
	jobs := make(chan int)
	var workers sync.WaitGroup
	for range min(3, len(targets)) {
		workers.Go(func() {
			for i := range jobs {
				results[i] = refreshAuthTarget(ctx, manager, targets[i])
			}
		})
	}
	for i := range targets {
		if ctx.Err() != nil {
			break
		}
		jobs <- i
	}
	close(jobs)
	workers.Wait()
	if ctx.Err() != nil {
		return
	}
	ok := true
	for _, item := range results {
		ok = ok && item.OK
	}
	c.JSON(http.StatusOK, gin.H{"ok": ok, "results": results})
}

func refreshAuthTarget(ctx context.Context, manager *coreauth.Manager, target coreauth.OAuthRefreshTarget) refreshOutcome {
	result := refreshOutcome{Name: target.Name}
	a, ok := manager.GetByID(target.ID)
	if !ok || target.InstanceID == "" {
		result.Code = "not_found"
		return result
	}
	if a.RuntimeInstanceID() != target.InstanceID {
		result.Code = "changed"
		return result
	}
	err := manager.ForceRefreshOAuth(ctx, a)
	switch {
	case err == nil:
		result.OK = true
		result.Code = "refreshed"
	case errors.Is(err, coreauth.ErrOAuthRefreshUnsupported):
		result.Code = "unsupported"
	case errors.Is(err, coreauth.ErrOperatorCredentialDisabled):
		result.Code = "disabled"
	case errors.Is(err, coreauth.ErrVerificationConflict):
		result.Code = "changed"
	default:
		result.Code = "refresh_failed"
	}
	return result
}
