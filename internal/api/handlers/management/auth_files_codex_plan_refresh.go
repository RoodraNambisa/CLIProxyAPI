package management

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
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

const codexPlanTypeRefreshUsageURL = "https://chatgpt.com/backend-api/wham/usage"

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
	revision       string
	Name           string `json:"name"`
	AuthID         string `json:"auth_id"`
	Status         string `json:"status"`
	PlanTypeBefore string `json:"plan_type_before,omitempty"`
	PlanTypeAfter  string `json:"plan_type_after,omitempty"`
	HTTPStatus     int    `json:"http_status,omitempty"`
	Error          string `json:"error,omitempty"`
	ErrorCategory  string `json:"error_category,omitempty"`
}

type codexPlanTypeRefreshTask struct {
	TaskID      string                       `json:"task_id,omitempty"`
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
	retryTargets    []planRefreshTarget
}

type codexPlanTypeRefreshStartRequest struct {
	Mode string `json:"mode"`
}

type codexPlanTypeRefreshControlRequest struct {
	Action string `json:"action"`
}

func requestedPlan(c *gin.Context) planCondition {
	query, err := url.ParseQuery(c.Request.URL.RawQuery)
	if err != nil {
		return planCondition{}
	}
	return query["task_id"]
}

func (h *Handler) StartCodexPlanTypeRefresh(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler not initialized"})
		return
	}
	d := h.diagnostics()
	if d.manager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}

	startedAt := time.Now().UTC()
	mode, ok := parseCodexPlanTypeRefreshMode(c)
	if !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid mode"})
		return
	}

	if !d.check(c) {
		return
	}
	ctx, admitted := h.lifetime.begin()
	if !admitted {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "plan refresh unavailable"})
		return
	}
	plans := &d.binding.plans
	snapshot, done, accepted := plans.start(mode, startedAt, requestedPlan(c))
	if done == nil {
		h.lifetime.workers.Done()
		if !accepted {
			c.JSON(http.StatusConflict, snapshot)
		} else {
			c.JSON(http.StatusOK, snapshot)
		}
		return
	}
	release := h.lifetime.workers.Done
	go func() {
		defer release()
		plans.run(ctx, d, done)
	}()
	c.JSON(http.StatusAccepted, snapshot)
}

func (h *Handler) ControlCodexPlanTypeRefresh(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler not initialized"})
		return
	}

	d := h.diagnostics()
	var req codexPlanTypeRefreshControlRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))

	if !d.check(c) {
		return
	}
	snapshot, accepted := d.binding.plans.control(action, requestedPlan(c))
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

	snapshot, accepted := h.credentialView().binding.plans.clear(requestedPlan(c))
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
	c.JSON(http.StatusOK, h.credentialView().binding.plans.snapshot())
}

func (plans *planRefreshController) run(parent context.Context, d credentialDiagnostics, done chan struct{}) {
	defer close(done)
	defer func() {
		if recovered := recover(); recovered != nil {
			log.Errorf("management codex plan type refresh panic: %v", recovered)
			plans.finish(codexPlanTypeRefreshStateFailed)
		}
	}()
	ctx, release := d.context(parent)
	defer release()
	if d.manager == nil || !d.bound() || ctx.Err() != nil {
		plans.finish(codexPlanTypeRefreshStateFailed)
		return
	}
	for _, target := range plans.targets(ctx, d.manager) {
		if !plans.resumeOrStop(ctx) || !d.bound() {
			plans.finish(codexPlanTypeRefreshStateFailed)
			return
		}
		plans.beginAuth(target.name)
		plans.record(d.refreshSingleCodexPlanType(ctx, target))
	}
	state := codexPlanTypeRefreshStateCompleted
	if ctx.Err() != nil || !d.bound() {
		state = codexPlanTypeRefreshStateFailed
	} else if plans.snapshot().Summary.Failed > 0 {
		state = codexPlanTypeRefreshStateCompletedWithErrors
	}
	plans.finish(state)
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
