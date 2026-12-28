package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

// Distinct formats separate wait queues and apply transport eligibility before
// priority, strict session binding and fill-first range selection.
const (
	codexWebRTC    translator.Format = "codex-live-webrtc"
	codexWebSocket translator.Format = "codex-live-websocket"
)

var (
	ErrRealtimeRequiresWebRTC = errors.New("This Codex Live model requires WebRTC. Send an SDP offer to POST /v1/live or /v1/realtime/calls. Use a Realtime model on this socket. Project key access to gpt-live-1.2 uses GET /v1/live/sessions with session.start.")
	ErrNotRealtimeModel       = errors.New("This model does not support native Codex Live or Realtime sessions.")
)

// AcquireCodexRealtime enforces the supported transports at the native HTTP
// boundary. A nil lifetime opens a direct socket. WebRTC leases outlive setup.
// The lower-level SDK lease APIs still allow custom models and transports.
func (m *Manager) AcquireCodexRealtime(ctx, lifetime context.Context, model string, headers http.Header) (*CodexLiveLease, error) {
	format := codexWebSocket
	if lifetime != nil {
		if err := context.Cause(lifetime); err != nil {
			return nil, err
		}
		format = codexWebRTC
	}
	model = strings.TrimSpace(model)
	_, rtc, ws := m.models.RealtimeRoute(model)
	if !rtc && (!ws || format == codexWebRTC) {
		return nil, ErrNotRealtimeModel
	}
	if format == codexWebSocket && !ws {
		return nil, ErrRealtimeRequiresWebRTC
	}
	return m.acquireLive(ctx, lifetime, model, core.Options{Headers: headers}, nil, format)
}

func nativeRealtimeModel(models protocolModels, client, model string, format translator.Format) (string, error) {
	entry := models.ClientRealtimeModel(client, model)
	if entry.ID == "" || format == codexWebRTC && !entry.WebRTC {
		return "", ErrNotRealtimeModel
	}
	if format == codexWebSocket && !entry.WebSocket {
		return "", ErrRealtimeRequiresWebRTC
	}
	return entry.ID, nil
}

// AllowsTranscriptionModel checks the first model selected in session.update
// against the credential already leased for a model-less WebSocket handshake.
func (m *Manager) AllowsTranscriptionModel(selected *Auth, id string) bool {
	if selected == nil || !m.models.ClientModelAvailable(selected.ID, id) {
		return false
	}
	entry := m.models.ClientRealtimeModel(selected.ID, id)
	return entry.ID == id && entry.Protocol == registry.RealtimeTranscription &&
		len(m.modelResolver().filterExecutionModels(selected, id, []string{id}, false)) == 1
}
