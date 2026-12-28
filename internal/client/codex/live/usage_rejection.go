package live

import (
	"context"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// Store bounded public codes, never an upstream error body, transcript,
// event ID, or provider-defined string in an accounting record.
func voiceErrorCode(code string) string {
	switch code {
	case "invalid_intent", "invalid_architecture", "invalid_value", "invalid_request_error", "invalid_model", "model_not_found", "rate_limit_exceeded", "server_error", "insufficient_quota":
		return code
	default:
		return "realtime_error"
	}
}

func rejectUsage(r *usage.Record, code string) {
	r.Failed = true
	r.ErrorCode = code
	r.FailureStage = "execution"
	r.Execution.Status = usage.StatusFailed
}

// A rejected handshake has no long-lived owner to publish a final record.
// Record it only on session creation, never during attach, grant renewal,
// hangup or a local permission check. Never infer usage from setup time.
func (h *Handler) rejectedSession(ctx context.Context, lease *auth.CodexLiveLease, target string, project bool, status int, start time.Time) {
	if status < 400 || status > 599 {
		return
	}
	wire := usage.TransportHTTP
	if strings.HasPrefix(target, "ws://") || strings.HasPrefix(target, "wss://") {
		wire = usage.TransportWebSocket
	}
	model := lease.Model()
	kind := "realtime"
	if cap := registry.ProjectMediaModel(model); cap.Realtime == registry.RealtimeTranslation || cap.Realtime == registry.RealtimeTranscription {
		kind = "speech"
	} else if strings.HasPrefix(model, "gpt-live-") && (project || wire == usage.TransportHTTP) {
		kind = "live"
	}
	meter := h.newSessionUsage(ctx, lease.CloneAuth(), model, wire, project)
	meter.target(target)
	r := meter.base
	r.RequestedAt = start
	r.Latency = time.Since(start)
	r.StatusCode, r.UpstreamStatusCode = status, status
	r.Media = &usage.MediaUsage{Kind: kind, Status: "unknown", Project: project}
	rejectUsage(&r, "realtime_setup_rejected")
	meter.manager.TryPublish(meter.ctx, r)
}
