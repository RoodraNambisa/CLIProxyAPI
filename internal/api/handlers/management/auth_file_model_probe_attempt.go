package management

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// A probe is scoped to one resolved credential and one upstream attempt.
// Verification uses the observation but never exposes the diagnostic payload.
type modelProbeAttempt struct {
	manager    *coreauth.Manager
	executor   coreauth.ProviderExecutor
	selected   *coreauth.Auth
	verify     bool
	stateValue string
	upstream   string

	result   *modelProbeResult
	observer modelProbeObserver
	trace    modelProbeTrace
}

func (a *modelProbeAttempt) execute(execCtx context.Context, selected *coreauth.Auth, req core.Request, options core.Options) error {
	result, trace := a.result, &a.trace
	provider := result.Provider
	defer func() {
		if record, active := options.ResponseGuard.Snapshot(); active {
			result.CodexResponseGuard = &record
		}
	}()
	selected = selected.Clone()
	if provider == "xai" && a.upstream != "" && a.upstream != "configured" {
		if selected.Metadata == nil {
			selected.Metadata = make(map[string]any)
		}
		selected.Metadata[helps.XAIModelRoutesKey] = []config.XAIModelRoute{{Models: []string{"*"}, Upstream: a.upstream}}
	}
	a.selected = selected
	result.UpstreamModel = thinking.ParseSuffix(req.Model).ModelName
	model := strings.ToLower(result.UpstreamModel)
	if strings.Contains(model, "image") || strings.Contains(model, "video") {
		return errors.New("this probe supports text models; image and video generation are not tested")
	}
	if a.verify {
		slot, errSlot := a.manager.ReserveVerificationAttempt(execCtx, selected, a.executor)
		if errSlot != nil {
			return errSlot
		}
		defer slot.AbandonReservation()
		options.AuthRequestSlot = slot
		execCtx = core.WithUpstreamAttemptSlot(execCtx, slot)
	}
	execCtx = helps.WithRequestTrace(execCtx, trace.request, trace.response)
	if provider == "xai" {
		execCtx = helps.WithXAIDiagnostics(execCtx, false, trace.xaiTransmission)
	}
	if provider == "codex" {
		var diagnostics *helps.TimeContextDiagnostics
		execCtx, diagnostics = helps.WithTimeContextDiagnostics(execCtx)
		defer func() { result.CodexTimeContext = diagnostics.Items() }()
		execCtx = helps.WithCodexStateDiagnostic(execCtx, trace.codexState.Mode, a.stateValue, trace.stateApplied)
		execCtx = helps.WithCodexCookieDiagnostic(execCtx, trace.codexCookie.Mode, trace.cookieApplied)
	}
	if err := a.observeResponse(execCtx, req, options); err != nil {
		return err
	}
	if !a.observer.finished || !a.observer.hasOutput {
		return errors.New("upstream did not return a completed response")
	}
	return nil
}

func (a *modelProbeAttempt) observeResponse(ctx context.Context, req core.Request, options core.Options) error {
	result := a.result
	if !result.Stream {
		response, err := a.executor.Execute(ctx, a.selected, req, options)
		if err != nil {
			return err
		}
		result.StatusCode = response.StatusCode
		if result.StatusCode == 0 {
			result.StatusCode = http.StatusOK
		}
		result.RequestID = probeRequestID(response.Headers)
		return a.observer.observe(response.Payload, false)
	}
	stream, err := a.executor.ExecuteStream(ctx, a.selected, req, options)
	if err != nil {
		return err
	}
	if stream == nil || stream.Chunks == nil {
		return errors.New("upstream returned no stream")
	}
	result.StatusCode, result.RequestID = http.StatusOK, probeRequestID(stream.Headers)
	return a.observer.consumeStream(ctx, stream.Chunks)
}

// A terminal marker can be followed by a delivery error. Wait for the
// producer to finish before treating this attempt as successful.
func (observer *modelProbeObserver) consumeStream(execCtx context.Context, chunks <-chan core.StreamChunk) error {
	for {
		select {
		case <-execCtx.Done():
			return execCtx.Err()
		case chunk, ok := <-chunks:
			if !ok {
				return observer.finishStream()
			}
			if core.IsBootstrapCommitStreamChunk(chunk) {
				continue
			}
			if core.IsSuccessfulStreamTerminalChunk(chunk) {
				if errObserve := observer.finishStream(); errObserve != nil {
					return errObserve
				}
				observer.finished = true
				continue
			}
			if chunk.Err != nil {
				return chunk.Err
			}
			if errObserve := observer.observe(chunk.Payload, true); errObserve != nil {
				return errObserve
			}
		}
	}
}

func (a *modelProbeAttempt) writeVerification(c *gin.Context, ctx context.Context, err error) {
	result, observer := a.result, &a.observer
	if err != nil && result.StatusCode == 0 {
		var status core.StatusError
		if errors.As(err, &status) {
			result.StatusCode = status.StatusCode()
		}
	}
	if err != nil || ctx.Err() != nil || result.StatusCode < 200 || result.StatusCode >= 300 || strings.TrimSpace(observer.text) == "" || !observer.finished {
		c.JSON(http.StatusOK, gin.H{"verified": false, "recovered": false, "status_code": result.StatusCode, "error": "inference_incomplete"})
		return
	}
	recovered, errApply := a.manager.CompleteInferenceVerification(ctx, a.selected, result.Model, result.UpstreamModel)
	if errApply != nil {
		c.JSON(http.StatusConflict, gin.H{"verified": false, "recovered": false, "error": "verification_not_applied"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"verified": true, "recovered": recovered, "model": result.Model})
}
