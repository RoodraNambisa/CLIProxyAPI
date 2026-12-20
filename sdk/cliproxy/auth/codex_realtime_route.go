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
	ErrRealtimeRequiresWebRTC = errors.New("This Codex Live model requires WebRTC. Send an SDP offer to POST /v1/live or /v1/realtime/calls. For a direct WebSocket use a Realtime model.")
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
	_, rtc, ws := registry.GetGlobalRegistry().RealtimeRoute(model)
	if !rtc && !ws {
		return nil, ErrNotRealtimeModel
	}
	if format == codexWebSocket && !ws {
		return nil, ErrRealtimeRequiresWebRTC
	}
	return m.acquireLive(ctx, lifetime, model, core.Options{Headers: headers}, nil, format)
}

func nativeRealtimeModel(client, model string, format translator.Format) (string, error) {
	entry := registry.GetGlobalRegistry().ClientRealtimeModel(client, model)
	if entry.ID == "" || format == codexWebRTC && !entry.WebRTC {
		return "", ErrNotRealtimeModel
	}
	if format == codexWebSocket && !entry.WebSocket {
		return "", ErrRealtimeRequiresWebRTC
	}
	return entry.ID, nil
}
