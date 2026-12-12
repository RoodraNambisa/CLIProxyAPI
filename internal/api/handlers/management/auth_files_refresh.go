package management

import (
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
	h.mu.Lock()
	manager := h.authManager
	h.mu.Unlock()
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
	if input.Name != "" {
		input.Names = []string{input.Name}
	}
	if input.AuthIndex != "" {
		info, ok := manager.UsageAuthInfoByIndex(input.AuthIndex)
		if !ok || input.Name != "" && input.Name != info.Name && input.Name != info.ID {
			c.JSON(404, gin.H{"error": "credential not found"})
			return
		}
		input.Names = []string{info.ID}
	}
	if !input.All && len(input.Names) == 0 {
		c.JSON(400, gin.H{"error": "missing refresh targets"})
		return
	}
	type target struct{ id, name, instance string }
	targets := make([]target, 0, len(input.Names))
	seen := map[string]bool{}
	add := func(name string, a *coreauth.Auth) {
		item := target{name: name}
		if a != nil {
			if seen[a.ID] {
				return
			}
			seen[a.ID] = true
			item.id, item.instance = a.ID, a.RuntimeInstanceID()
		}
		targets = append(targets, item)
	}
	if input.All {
		for _, info := range manager.ListUsageAuthInfos() {
			if info.AccountType == "api_key" || info.Provider == "chatgpt-web" {
				continue
			}
			a, _ := manager.GetByID(info.ID)
			add(info.Name, a)
		}
	} else {
		for _, name := range input.Names {
			name = strings.TrimSpace(name)
			if name == "" || len(name) > 512 {
				c.JSON(400, gin.H{"error": "invalid credential name"})
				return
			}
			add(name, h.findManagedAuthWithManager(name, manager))
		}
	}
	ctx := c.Request.Context()
	results := make([]refreshOutcome, len(targets))
	jobs := make(chan int)
	var workers sync.WaitGroup
	for range min(3, len(targets)) {
		workers.Go(func() {
			for i := range jobs {
				item := targets[i]
				result := refreshOutcome{Name: item.name, Code: "not_found"}
				if a, ok := manager.GetByID(item.id); ok && item.instance != "" {
					if a.RuntimeInstanceID() != item.instance {
						result.Code = "changed"
					} else {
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
					}
				}
				results[i] = result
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
