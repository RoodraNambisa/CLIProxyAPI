package management

import (
	"context"
	"errors"
	"net/http"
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

	ctx, admitted := h.lifetime.begin()
	if !admitted {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "plan refresh unavailable"})
		return
	}
	snapshot, done, accepted := h.plans.start(mode, startedAt)
	if done == nil {
		h.lifetime.workers.Done()
		if !accepted {
			c.JSON(http.StatusConflict, snapshot)
		} else {
			c.JSON(http.StatusOK, snapshot)
		}
		return
	}
	go func() {
		defer h.lifetime.workers.Done()
		h.runCodexPlanTypeRefresh(ctx, manager, done)
	}()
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

	snapshot, accepted := h.plans.control(action)
	if !accepted {
		if snapshot.State == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid action"})
		} else {
			c.JSON(http.StatusConflict, snapshot)
		}
		return
	}
	c.JSON(http.StatusOK, snapshot)
}

func (h *Handler) ClearCodexPlanTypeRefresh(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler not initialized"})
		return
	}

	snapshot, accepted := h.plans.clear()
	if !accepted {
		c.JSON(http.StatusConflict, snapshot)
		return
	}
	c.JSON(http.StatusOK, snapshot)
}

func (h *Handler) GetCodexPlanTypeRefreshStatus(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler not initialized"})
		return
	}
	c.JSON(http.StatusOK, h.plans.snapshot())
}

func (h *Handler) runCodexPlanTypeRefresh(ctx context.Context, manager *coreauth.Manager, doneCh chan struct{}) {
	defer func() {
		if doneCh != nil {
			close(doneCh)
		}
	}()
	defer func() {
		if recovered := recover(); recovered != nil {
			log.Errorf("management codex plan type refresh panic: %v", recovered)
			h.plans.finish(codexPlanTypeRefreshStateFailed)
		}
	}()

	if manager == nil || ctx.Err() != nil {
		h.plans.finish(codexPlanTypeRefreshStateFailed)
		return
	}

	for _, auth := range h.plans.targets(manager) {
		if !h.plans.resumeOrStop(ctx) {
			if ctx.Err() != nil {
				h.plans.finish(codexPlanTypeRefreshStateFailed)
			}
			return
		}
		name := codexPlanTypeRefreshName(auth)
		h.plans.beginAuth(name)
		result := h.refreshSingleCodexPlanType(ctx, manager, auth)
		h.plans.record(result)
	}

	state := codexPlanTypeRefreshStateCompleted
	snapshot := h.plans.snapshot()
	if snapshot.Summary.Failed > 0 {
		state = codexPlanTypeRefreshStateCompletedWithErrors
	}
	h.plans.finish(state)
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
