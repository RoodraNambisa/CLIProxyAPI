package management

import (
	"errors"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

const (
	codexPlanTypeRefreshStateIdle                = "idle"
	codexPlanTypeRefreshStateRunning             = "running"
	codexPlanTypeRefreshStatePaused              = "paused"
	codexPlanTypeRefreshStateCompleted           = "completed"
	codexPlanTypeRefreshStateCompletedWithErrors = "completed_with_errors"
	codexPlanTypeRefreshStateFailed              = "failed"
	codexPlanTypeRefreshStatusUpdated            = "updated"
	codexPlanTypeRefreshStatusUnchanged          = "unchanged"
	codexPlanTypeRefreshStatusSkipped            = "skipped"
	codexPlanTypeRefreshStatusFailed             = "failed"
	codexPlanTypeRefreshModeAll                  = "all"
	codexPlanTypeRefreshModeFailed               = "failed"
	codexPlanTypeRefreshActionPause              = "pause"
	codexPlanTypeRefreshActionResume             = "resume"
)

var codexPlanTypeRefreshUsageURL = "https://chatgpt.com/backend-api/wham/usage"

var errCodexPlanTypeRefreshCredentialChanged = errors.New("credential changed while plan type refresh was running")

type codexPlanTypeRefreshSummary struct {
	Eligible  int `json:"eligible"`
	Processed int `json:"processed"`
	Updated   int `json:"updated"`
	Unchanged int `json:"unchanged"`
	Skipped   int `json:"skipped"`
	Failed    int `json:"failed"`
}

type codexPlanTypeRefreshResult struct {
	Name           string `json:"name"`
	AuthID         string `json:"auth_id"`
	Status         string `json:"status"`
	PlanTypeBefore string `json:"plan_type_before,omitempty"`
	PlanTypeAfter  string `json:"plan_type_after,omitempty"`
	HTTPStatus     int    `json:"http_status,omitempty"`
	Error          string `json:"error,omitempty"`
}

type codexPlanTypeRefreshTask struct {
	State       string                       `json:"state"`
	Running     bool                         `json:"running"`
	Paused      bool                         `json:"paused,omitempty"`
	PauseWanted bool                         `json:"pause_requested,omitempty"`
	Mode        string                       `json:"mode,omitempty"`
	StartedAt   time.Time                    `json:"started_at,omitempty"`
	FinishedAt  time.Time                    `json:"finished_at,omitempty"`
	CurrentName string                       `json:"current_name,omitempty"`
	Summary     codexPlanTypeRefreshSummary  `json:"summary"`
	Results     []codexPlanTypeRefreshResult `json:"results"`

	CanRetryFailed bool `json:"can_retry_failed"`

	resumeCh        chan struct{}
	cancelCh        chan struct{}
	doneCh          chan struct{}
	cancelRequested bool
	targetAuthIDs   []string
	targetNames     []string
}

type codexPlanTypeRefreshStartRequest struct {
	Mode string `json:"mode"`
}

type codexPlanTypeRefreshControlRequest struct {
	Action string `json:"action"`
}

func (h *Handler) StartCodexPlanTypeRefresh(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler not initialized"})
		return
	}
	manager := h.coreAuthRuntimeManager()
	if manager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}

	startedAt := time.Now().UTC()
	mode, ok := parseCodexPlanTypeRefreshMode(c)
	if !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid mode"})
		return
	}

	h.codexPlanRefreshMu.Lock()
	if h.codexPlanRefresh.Running {
		snapshot := h.codexPlanTypeRefreshSnapshotLocked()
		h.codexPlanRefreshMu.Unlock()
		c.JSON(http.StatusConflict, snapshot)
		return
	}
	targetAuthIDs := []string(nil)
	targetNames := []string(nil)
	if mode == codexPlanTypeRefreshModeFailed {
		targetAuthIDs, targetNames = codexPlanTypeRefreshFailedTargets(h.codexPlanRefresh.Results)
		if len(targetAuthIDs) == 0 && len(targetNames) == 0 {
			snapshot := h.codexPlanTypeRefreshSnapshotLocked()
			h.codexPlanRefreshMu.Unlock()
			c.JSON(http.StatusOK, snapshot)
			return
		}
	}
	doneCh := make(chan struct{})
	h.codexPlanRefresh = codexPlanTypeRefreshTask{
		State:         codexPlanTypeRefreshStateRunning,
		Running:       true,
		Mode:          mode,
		StartedAt:     startedAt,
		Results:       make([]codexPlanTypeRefreshResult, 0),
		cancelCh:      make(chan struct{}),
		doneCh:        doneCh,
		targetAuthIDs: append([]string(nil), targetAuthIDs...),
		targetNames:   append([]string(nil), targetNames...),
	}
	snapshot := h.codexPlanTypeRefreshSnapshotLocked()
	h.codexPlanRefreshMu.Unlock()

	go h.runCodexPlanTypeRefresh(manager, doneCh)

	c.JSON(http.StatusAccepted, snapshot)
}

func (h *Handler) ControlCodexPlanTypeRefresh(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler not initialized"})
		return
	}

	var req codexPlanTypeRefreshControlRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))

	h.codexPlanRefreshMu.Lock()
	if !h.codexPlanRefresh.Running {
		snapshot := h.codexPlanTypeRefreshSnapshotLocked()
		h.codexPlanRefreshMu.Unlock()
		c.JSON(http.StatusConflict, snapshot)
		return
	}
	if h.codexPlanRefresh.cancelRequested {
		snapshot := h.codexPlanTypeRefreshSnapshotLocked()
		h.codexPlanRefreshMu.Unlock()
		c.JSON(http.StatusConflict, snapshot)
		return
	}

	switch action {
	case codexPlanTypeRefreshActionPause:
		h.codexPlanRefresh.PauseWanted = true
		snapshot := h.codexPlanTypeRefreshSnapshotLocked()
		h.codexPlanRefreshMu.Unlock()
		c.JSON(http.StatusOK, snapshot)
	case codexPlanTypeRefreshActionResume:
		resumeCh := h.codexPlanRefresh.resumeCh
		h.codexPlanRefresh.resumeCh = nil
		h.codexPlanRefresh.PauseWanted = false
		h.codexPlanRefresh.Paused = false
		h.codexPlanRefresh.State = codexPlanTypeRefreshStateRunning
		snapshot := h.codexPlanTypeRefreshSnapshotLocked()
		h.codexPlanRefreshMu.Unlock()
		if resumeCh != nil {
			close(resumeCh)
		}
		c.JSON(http.StatusOK, snapshot)
	default:
		h.codexPlanRefreshMu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid action"})
	}
}

func (h *Handler) ClearCodexPlanTypeRefresh(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler not initialized"})
		return
	}

	h.codexPlanRefreshMu.Lock()
	if h.codexPlanRefresh.Running {
		if h.codexPlanRefresh.Paused && !h.codexPlanRefresh.PauseWanted {
			doneCh := h.codexPlanRefresh.doneCh
			if !h.codexPlanRefresh.cancelRequested {
				h.codexPlanRefresh.cancelRequested = true
				if h.codexPlanRefresh.cancelCh != nil {
					close(h.codexPlanRefresh.cancelCh)
				}
			}
			h.codexPlanRefreshMu.Unlock()

			if doneCh != nil {
				<-doneCh
			}

			h.codexPlanRefreshMu.Lock()
			if h.codexPlanRefresh.doneCh == doneCh && h.codexPlanRefresh.cancelRequested {
				h.codexPlanRefresh = codexPlanTypeRefreshTask{
					State:   codexPlanTypeRefreshStateIdle,
					Results: make([]codexPlanTypeRefreshResult, 0),
				}
			}
			snapshot := h.codexPlanTypeRefreshSnapshotLocked()
			h.codexPlanRefreshMu.Unlock()
			c.JSON(http.StatusOK, snapshot)
			return
		}
		snapshot := h.codexPlanTypeRefreshSnapshotLocked()
		h.codexPlanRefreshMu.Unlock()
		c.JSON(http.StatusConflict, snapshot)
		return
	}
	h.codexPlanRefresh = codexPlanTypeRefreshTask{
		State:   codexPlanTypeRefreshStateIdle,
		Results: make([]codexPlanTypeRefreshResult, 0),
	}
	snapshot := h.codexPlanTypeRefreshSnapshotLocked()
	h.codexPlanRefreshMu.Unlock()
	c.JSON(http.StatusOK, snapshot)
}

func (h *Handler) GetCodexPlanTypeRefreshStatus(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler not initialized"})
		return
	}
	c.JSON(http.StatusOK, h.codexPlanTypeRefreshSnapshot())
}

func (h *Handler) codexPlanTypeRefreshSnapshot() codexPlanTypeRefreshTask {
	h.codexPlanRefreshMu.Lock()
	defer h.codexPlanRefreshMu.Unlock()
	return h.codexPlanTypeRefreshSnapshotLocked()
}

func (h *Handler) codexPlanTypeRefreshSnapshotLocked() codexPlanTypeRefreshTask {
	snapshot := h.codexPlanRefresh
	if strings.TrimSpace(snapshot.State) == "" {
		snapshot.State = codexPlanTypeRefreshStateIdle
	}
	if len(snapshot.Results) == 0 {
		snapshot.Results = make([]codexPlanTypeRefreshResult, 0)
	} else {
		snapshot.Results = append([]codexPlanTypeRefreshResult(nil), snapshot.Results...)
	}
	snapshot.targetAuthIDs = nil
	snapshot.targetNames = nil
	snapshot.resumeCh = nil
	snapshot.cancelCh = nil
	snapshot.doneCh = nil
	snapshot.cancelRequested = false
	snapshot.CanRetryFailed = !snapshot.Running && codexPlanTypeRefreshHasFailedResult(snapshot.Results)
	return snapshot
}

func (h *Handler) runCodexPlanTypeRefresh(manager *coreauth.Manager, doneCh chan struct{}) {
	defer func() {
		if doneCh != nil {
			close(doneCh)
		}
	}()
	defer func() {
		if recovered := recover(); recovered != nil {
			log.Errorf("management codex plan type refresh panic: %v", recovered)
			h.finishCodexPlanTypeRefresh(codexPlanTypeRefreshStateFailed)
		}
	}()

	if manager == nil {
		h.finishCodexPlanTypeRefresh(codexPlanTypeRefreshStateFailed)
		return
	}

	for _, auth := range h.codexPlanTypeRefreshTargets(manager) {
		if !h.waitIfCodexPlanTypeRefreshPaused() {
			return
		}
		name := codexPlanTypeRefreshName(auth)
		h.beginCodexPlanTypeRefreshAuth(name)
		result := h.refreshSingleCodexPlanType(manager, auth)
		h.recordCodexPlanTypeRefreshResult(result)
	}

	state := codexPlanTypeRefreshStateCompleted
	snapshot := h.codexPlanTypeRefreshSnapshot()
	if snapshot.Summary.Failed > 0 {
		state = codexPlanTypeRefreshStateCompletedWithErrors
	}
	h.finishCodexPlanTypeRefresh(state)
}

func parseCodexPlanTypeRefreshMode(c *gin.Context) (string, bool) {
	mode := codexPlanTypeRefreshModeAll
	if c == nil || c.Request == nil || c.Request.Body == nil || c.Request.ContentLength == 0 {
		return mode, true
	}

	var req codexPlanTypeRefreshStartRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		return "", false
	}
	switch strings.ToLower(strings.TrimSpace(req.Mode)) {
	case "", codexPlanTypeRefreshModeAll:
		return codexPlanTypeRefreshModeAll, true
	case codexPlanTypeRefreshModeFailed:
		return codexPlanTypeRefreshModeFailed, true
	default:
		return "", false
	}
}

func codexPlanTypeRefreshFailedTargets(results []codexPlanTypeRefreshResult) ([]string, []string) {
	authIDs := make([]string, 0)
	names := make([]string, 0)
	seenAuthIDs := make(map[string]struct{})
	seenNames := make(map[string]struct{})
	for _, result := range results {
		if !strings.EqualFold(strings.TrimSpace(result.Status), codexPlanTypeRefreshStatusFailed) {
			continue
		}
		if authID := strings.TrimSpace(result.AuthID); authID != "" {
			if _, exists := seenAuthIDs[authID]; !exists {
				seenAuthIDs[authID] = struct{}{}
				authIDs = append(authIDs, authID)
			}
			continue
		}
		if name := strings.TrimSpace(result.Name); name != "" {
			if _, exists := seenNames[name]; !exists {
				seenNames[name] = struct{}{}
				names = append(names, name)
			}
		}
	}
	return authIDs, names
}

func codexPlanTypeRefreshHasFailedResult(results []codexPlanTypeRefreshResult) bool {
	for _, result := range results {
		if strings.EqualFold(strings.TrimSpace(result.Status), codexPlanTypeRefreshStatusFailed) {
			return true
		}
	}
	return false
}

func (h *Handler) codexPlanTypeRefreshTargets(manager *coreauth.Manager) []*coreauth.Auth {
	if manager == nil {
		return nil
	}

	h.codexPlanRefreshMu.Lock()
	targetAuthIDs := append([]string(nil), h.codexPlanRefresh.targetAuthIDs...)
	targetNames := append([]string(nil), h.codexPlanRefresh.targetNames...)
	h.codexPlanRefreshMu.Unlock()

	authIDSet := make(map[string]struct{}, len(targetAuthIDs))
	for _, id := range targetAuthIDs {
		if trimmed := strings.TrimSpace(id); trimmed != "" {
			authIDSet[trimmed] = struct{}{}
		}
	}
	nameSet := make(map[string]struct{}, len(targetNames))
	for _, name := range targetNames {
		if trimmed := strings.TrimSpace(name); trimmed != "" {
			nameSet[trimmed] = struct{}{}
		}
	}
	filtered := len(authIDSet) > 0 || len(nameSet) > 0

	candidates := make([]*coreauth.Auth, 0)
	if !filtered {
		candidates = manager.AuthsForProviders("codex")
	} else {
		candidates = append(candidates, manager.GetByIDs(targetAuthIDs)...)
		for _, name := range targetNames {
			candidates = append(candidates, manager.AuthsForManagedFileName(name)...)
		}
	}
	targets := make([]*coreauth.Auth, 0, len(candidates))
	seen := make(map[string]struct{}, len(candidates))
	for _, auth := range candidates {
		if !isCodexPlanTypeRefreshEligibleAuth(auth) {
			continue
		}
		if _, duplicate := seen[auth.ID]; duplicate {
			continue
		}
		if filtered {
			if _, ok := authIDSet[strings.TrimSpace(auth.ID)]; ok {
				seen[auth.ID] = struct{}{}
				targets = append(targets, auth)
				continue
			}
			if _, ok := nameSet[codexPlanTypeRefreshName(auth)]; !ok {
				continue
			}
		}
		seen[auth.ID] = struct{}{}
		targets = append(targets, auth)
	}
	return targets
}

func (h *Handler) waitIfCodexPlanTypeRefreshPaused() bool {
	for {
		h.codexPlanRefreshMu.Lock()
		if !h.codexPlanRefresh.Running {
			h.codexPlanRefreshMu.Unlock()
			return false
		}
		if h.codexPlanRefresh.cancelRequested {
			h.codexPlanRefreshMu.Unlock()
			return false
		}
		if !h.codexPlanRefresh.PauseWanted && !h.codexPlanRefresh.Paused {
			h.codexPlanRefreshMu.Unlock()
			return true
		}
		h.codexPlanRefresh.State = codexPlanTypeRefreshStatePaused
		h.codexPlanRefresh.Paused = true
		h.codexPlanRefresh.PauseWanted = false
		h.codexPlanRefresh.CurrentName = ""
		resumeCh := h.codexPlanRefresh.resumeCh
		if resumeCh == nil {
			resumeCh = make(chan struct{})
			h.codexPlanRefresh.resumeCh = resumeCh
		}
		cancelCh := h.codexPlanRefresh.cancelCh
		h.codexPlanRefreshMu.Unlock()
		if cancelCh == nil {
			<-resumeCh
			continue
		}
		select {
		case <-resumeCh:
		case <-cancelCh:
			return false
		}
	}
}

func isCodexPlanTypeRefreshEligibleAuth(auth *coreauth.Auth) bool {
	if auth == nil {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		return false
	}
	if auth.Disabled || auth.Status == coreauth.StatusDisabled || coreauth.ChatGPTWebAuthRetainedForDependents(auth) {
		return false
	}
	if isRuntimeOnlyAuth(auth) {
		return false
	}
	if auth.Metadata == nil {
		return false
	}
	if auth.Attributes != nil && strings.TrimSpace(auth.Attributes["api_key"]) != "" {
		return false
	}
	path := strings.TrimSpace(authAttribute(auth, "path"))
	if path == "" {
		return false
	}
	if _, err := os.Stat(path); err != nil {
		return false
	}
	return true
}

func codexPlanTypeRefreshName(auth *coreauth.Auth) string {
	if auth == nil {
		return ""
	}
	if name := strings.TrimSpace(auth.FileName); name != "" {
		return name
	}
	return strings.TrimSpace(auth.ID)
}

func (h *Handler) beginCodexPlanTypeRefreshAuth(name string) {
	h.codexPlanRefreshMu.Lock()
	defer h.codexPlanRefreshMu.Unlock()
	h.codexPlanRefresh.Summary.Eligible++
	h.codexPlanRefresh.CurrentName = strings.TrimSpace(name)
}

func (h *Handler) recordCodexPlanTypeRefreshResult(result codexPlanTypeRefreshResult) {
	h.codexPlanRefreshMu.Lock()
	defer h.codexPlanRefreshMu.Unlock()
	h.codexPlanRefresh.CurrentName = ""
	h.codexPlanRefresh.Summary.Processed++
	switch result.Status {
	case codexPlanTypeRefreshStatusUpdated:
		h.codexPlanRefresh.Summary.Updated++
	case codexPlanTypeRefreshStatusUnchanged:
		h.codexPlanRefresh.Summary.Unchanged++
	case codexPlanTypeRefreshStatusSkipped:
		h.codexPlanRefresh.Summary.Skipped++
	case codexPlanTypeRefreshStatusFailed:
		h.codexPlanRefresh.Summary.Failed++
	}
	h.codexPlanRefresh.Results = append(h.codexPlanRefresh.Results, result)
}

func (h *Handler) finishCodexPlanTypeRefresh(state string) {
	h.codexPlanRefreshMu.Lock()
	defer h.codexPlanRefreshMu.Unlock()
	if h.codexPlanRefresh.cancelRequested {
		return
	}
	if strings.TrimSpace(state) == "" {
		state = codexPlanTypeRefreshStateFailed
	}
	h.codexPlanRefresh.State = state
	h.codexPlanRefresh.Running = false
	h.codexPlanRefresh.FinishedAt = time.Now().UTC()
	h.codexPlanRefresh.CurrentName = ""
}
