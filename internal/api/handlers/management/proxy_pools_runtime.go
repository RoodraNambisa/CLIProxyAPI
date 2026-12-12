package management

import (
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

const defaultProxyPoolCheckSample = 10

type checkProxyPoolRequest struct {
	Sample *int `json:"sample"`
}

type rebindProxyBindingsRequest struct {
	AuthIDs     []string `json:"auth_ids"`
	AuthIndexes []string `json:"auth_indexes"`
}

type proxyRebindTarget struct {
	authID    string
	authIndex string
	result    *proxypool.RebindResult
}

// GetProxyPoolStatus returns runtime health for one configured proxy pool.
func (h *Handler) GetProxyPoolStatus(c *gin.Context) {
	manager := h.proxyPoolRuntimeManager()
	if manager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "proxy pool manager unavailable"})
		return
	}

	name := strings.TrimSpace(c.Param("name"))
	for _, status := range manager.PoolStatuses() {
		if strings.EqualFold(status.Name, name) {
			c.JSON(http.StatusOK, status)
			return
		}
	}
	c.JSON(http.StatusNotFound, gin.H{"error": "proxy pool not found"})
}

// CheckProxyPool checks bound nodes and a bounded sample of unbound nodes.
func (h *Handler) CheckProxyPool(c *gin.Context) {
	manager := h.proxyPoolRuntimeManager()
	if manager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "proxy pool manager unavailable"})
		return
	}

	var body checkProxyPoolRequest
	if errBind := c.ShouldBindJSON(&body); errBind != nil && !errors.Is(errBind, io.EOF) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	sample := defaultProxyPoolCheckSample
	if body.Sample != nil {
		sample = *body.Sample
	}
	if sample < 1 || sample > 100 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "sample must be between 1 and 100"})
		return
	}

	name := strings.TrimSpace(c.Param("name"))
	if !proxyPoolExists(manager, name) {
		c.JSON(http.StatusNotFound, gin.H{"error": "proxy pool not found"})
		return
	}
	results, errCheck := manager.CheckPool(c.Request.Context(), name, sample)
	if errCheck != nil {
		if !proxyPoolExists(manager, name) {
			c.JSON(http.StatusNotFound, gin.H{"error": "proxy pool not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to check proxy pool"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"results": results})
}

// PostProxyPoolCheckTask creates an asynchronous management health check.
func (h *Handler) PostProxyPoolCheckTask(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	manager := h.proxyPoolRuntimeManager()
	if manager == nil {
		c.JSON(http.StatusServiceUnavailable, taskRequestError("proxy_pool_unavailable", "proxy pool manager unavailable"))
		return
	}
	var body checkProxyPoolRequest
	if errBind := c.ShouldBindJSON(&body); errBind != nil && !errors.Is(errBind, io.EOF) {
		c.JSON(http.StatusBadRequest, taskRequestError("proxy_check_invalid_request", "invalid request body"))
		return
	}
	sample := defaultProxyPoolCheckSample
	if body.Sample != nil {
		sample = *body.Sample
	}
	if sample < 1 || sample > 100 {
		c.JSON(http.StatusBadRequest, taskRequestError("proxy_check_invalid_sample", "sample must be between 1 and 100"))
		return
	}
	name := strings.TrimSpace(c.Param("name"))
	if !proxyPoolExists(manager, name) {
		c.JSON(http.StatusNotFound, taskRequestError("proxy_pool_not_found", "proxy pool not found"))
		return
	}
	task, errStart := manager.StartCheckTask(name, sample)
	if errStart != nil {
		var conflict *proxypool.CheckTaskConflictError
		switch {
		case errors.As(errStart, &conflict):
			writeActiveTaskConflict(c, "proxy_check_task_active", "proxy_check_task_active", task, proxyCheckTaskSummary(task))
		case errors.Is(errStart, proxypool.ErrCheckTaskCapacity):
			c.JSON(http.StatusServiceUnavailable, taskRequestError("proxy_check_task_capacity", "proxy_check_task_capacity"))
		default:
			c.JSON(http.StatusInternalServerError, taskRequestError("proxy_check_create_failed", "failed to create proxy check task"))
		}
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"task": task, "task_summary": proxyCheckTaskSummary(task)})
}

// GetProxyPoolCheckTasks returns active and recent tasks for one pool.
func (h *Handler) GetProxyPoolCheckTasks(c *gin.Context) {
	manager := h.proxyPoolRuntimeManager()
	if manager == nil {
		c.JSON(http.StatusServiceUnavailable, taskRequestError("proxy_pool_unavailable", "proxy pool manager unavailable"))
		return
	}
	name := strings.TrimSpace(c.Param("name"))
	if !proxyPoolExists(manager, name) {
		c.JSON(http.StatusNotFound, taskRequestError("proxy_pool_not_found", "proxy pool not found"))
		return
	}
	tasks := manager.CheckTasks(name)
	c.Header("Cache-Control", "no-store")
	items := make([]proxyCheckTaskListItem, len(tasks))
	for i, task := range tasks {
		items[i] = proxyCheckTaskListItem{task, proxyCheckTaskSummary(task)}
	}
	c.JSON(http.StatusOK, gin.H{"tasks": items})
}

// GetProxyPoolCheckTask returns one task by ID.
func (h *Handler) GetProxyPoolCheckTask(c *gin.Context) {
	manager := h.proxyPoolRuntimeManager()
	if manager == nil {
		c.JSON(http.StatusServiceUnavailable, taskRequestError("proxy_pool_unavailable", "proxy pool manager unavailable"))
		return
	}
	task, exists := manager.CheckTask(c.Param("name"), c.Param("task_id"))
	if !exists {
		c.JSON(http.StatusNotFound, taskRequestError("proxy_check_task_not_found", "proxy check task not found"))
		return
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, gin.H{"task": task, "task_summary": proxyCheckTaskSummary(task)})
}

// GetProxyBindings returns management-safe runtime binding details.
func (h *Handler) GetProxyBindings(c *gin.Context) {
	manager := h.proxyPoolRuntimeManager()
	if manager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "proxy pool manager unavailable"})
		return
	}
	if c.Query("paged") == "true" {
		h.proxyBindingRegions(c, manager)
		return
	}
	c.JSON(http.StatusOK, gin.H{"bindings": manager.BindingStatuses()})
}

// RebindProxyBindings resolves credential references and rebinds each unique credential.
func (h *Handler) RebindProxyBindings(c *gin.Context) {
	manager := h.proxyPoolRuntimeManager()
	if manager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "proxy pool manager unavailable"})
		return
	}

	var body rebindProxyBindingsRequest
	if errBind := c.ShouldBindJSON(&body); errBind != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	if len(body.AuthIDs) == 0 && len(body.AuthIndexes) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "auth_ids or auth_indexes is required"})
		return
	}

	authManager := h.coreAuthRuntimeManager()
	if len(body.AuthIndexes) > 0 && authManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}
	targets := resolveProxyRebindTargets(body, authManager)
	if len(targets) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "auth_ids or auth_indexes must contain a value"})
		return
	}

	authIDs := make([]string, 0, len(targets))
	for _, target := range targets {
		if target.result == nil {
			authIDs = append(authIDs, target.authID)
		}
	}
	rebound := manager.Rebind(c.Request.Context(), authIDs)
	byAuthID := make(map[string]proxypool.RebindResult, len(rebound))
	for _, result := range rebound {
		byAuthID[result.AuthID] = result
	}

	results := make([]proxypool.RebindResult, 0, len(targets))
	allSucceeded := true
	for _, target := range targets {
		if target.result != nil {
			results = append(results, *target.result)
			allSucceeded = false
			continue
		}
		result, exists := byAuthID[target.authID]
		if !exists {
			result = proxypool.RebindResult{
				AuthID:     target.authID,
				Error:      "rebind result unavailable",
				HTTPStatus: http.StatusInternalServerError,
			}
		}
		result.AuthIndex = target.authIndex
		if !result.Updated {
			allSucceeded = false
		}
		results = append(results, result)
	}

	status := http.StatusMultiStatus
	if allSucceeded {
		status = http.StatusOK
	}
	c.JSON(status, gin.H{"results": results})
}

func (h *Handler) proxyPoolRuntimeManager() *proxypool.Manager {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	manager := h.proxyPoolManager
	h.mu.Unlock()
	return manager
}

func (h *Handler) coreAuthRuntimeManager() *coreauth.Manager {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	manager := h.authManager
	h.mu.Unlock()
	return manager
}

func proxyPoolExists(manager *proxypool.Manager, name string) bool {
	name = strings.TrimSpace(name)
	for _, status := range manager.PoolStatuses() {
		if strings.EqualFold(status.Name, name) {
			return true
		}
	}
	return false
}

func resolveProxyRebindTargets(body rebindProxyBindingsRequest, authManager *coreauth.Manager) []proxyRebindTarget {
	targets := make([]proxyRebindTarget, 0, len(body.AuthIDs)+len(body.AuthIndexes))
	seenAuthIDs := make(map[string]struct{}, len(body.AuthIDs)+len(body.AuthIndexes))
	for _, rawID := range body.AuthIDs {
		authID := strings.TrimSpace(rawID)
		if authID == "" {
			continue
		}
		if _, duplicate := seenAuthIDs[authID]; duplicate {
			continue
		}
		seenAuthIDs[authID] = struct{}{}
		targets = append(targets, proxyRebindTarget{authID: authID})
	}

	authByIndex := make(map[string]*coreauth.Auth)
	if authManager != nil {
		authByIndex = authManager.GetByAuthIndexes(body.AuthIndexes)
	}
	seenMissingIndexes := make(map[string]struct{})
	for _, rawIndex := range body.AuthIndexes {
		index := strings.TrimSpace(rawIndex)
		if index == "" {
			continue
		}
		authID := ""
		if auth := authByIndex[index]; auth != nil {
			authID = strings.TrimSpace(auth.ID)
		}
		if authID == "" {
			if _, duplicate := seenMissingIndexes[index]; duplicate {
				continue
			}
			seenMissingIndexes[index] = struct{}{}
			result := proxypool.RebindResult{
				AuthIndex:  index,
				Error:      "auth index not found",
				HTTPStatus: http.StatusNotFound,
			}
			targets = append(targets, proxyRebindTarget{result: &result})
			continue
		}
		if _, duplicate := seenAuthIDs[authID]; duplicate {
			continue
		}
		seenAuthIDs[authID] = struct{}{}
		targets = append(targets, proxyRebindTarget{authID: authID, authIndex: index})
	}
	return targets
}
