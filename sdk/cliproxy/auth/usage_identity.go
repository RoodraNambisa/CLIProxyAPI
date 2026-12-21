package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/session"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// SetUsageManager binds direct SDK execution to the same usage owner as HTTP.
// In-flight attempts keep the dispatcher captured before the first selection.
func (m *Manager) SetUsageManager(owner *usage.Manager) {
	if m != nil {
		m.usageManager.Store(owner)
	}
}

func (m *Manager) withUsageMetadata(ctx context.Context, req core.Request, opts core.Options) context.Context {
	if m != nil {
		ctx = usage.WithManager(ctx, m.usageManager.Load())
	}
	if turn := core.WebsocketTurnFromContext(ctx); turn != nil && len(turn.InitialSteer) > 0 {
		// The idle routing envelope has no client identifiers of its own.
		opts.OriginalRequest = turn.InitialSteer
	}
	payload := opts.OriginalRequest
	if len(payload) == 0 {
		payload = req.Payload
	}
	if tier := usage.PayloadServiceTier(payload); tier != "" && usage.ClientServiceTier(ctx) == "" {
		ctx = usage.WithServiceTier(ctx, tier)
	}
	return m.withUsageIdentity(ctx, req, opts)
}

// Capture once before selection, translation, identity projection or body release.
// A retry or auxiliary model must keep the same client-side identity.
func (m *Manager) withUsageIdentity(ctx context.Context, req core.Request, opts core.Options) context.Context {
	payload := opts.OriginalRequest
	if len(payload) == 0 {
		payload = req.Payload
	}
	return usage.WithCorrelation(ctx, m.usageIDs(ctx, payload, opts))
}

// WebsocketSteerUsageIDs evaluates the current policy for an active control
// that bypasses the normal request dispatcher.
func (m *Manager) WebsocketSteerUsageIDs(ctx context.Context, payload []byte) usage.CorrelationIDs {
	return m.usageIDs(ctx, payload, core.Options{})
}

func (m *Manager) usageIDs(ctx context.Context, payload []byte, opts core.Options) usage.CorrelationIDs {
	cfg := m.currentConfig()
	if cfg != nil && (!cfg.UsageStatisticsEnabled || cfg.UsageCorrelationIDMode == "off") {
		return usage.CorrelationIDs{}
	}
	headers := opts.Headers
	if headers == nil {
		if c, _ := ctx.Value("gin").(*gin.Context); c != nil && c.Request != nil {
			headers = c.Request.Header
		}
	}
	identity, request := session.ExtractUsageIdentity(headers, payload)
	ids := usage.CorrelationIDs{SessionID: identity.SessionID, ParentSessionID: identity.ParentSessionID, ClientRequestID: request}
	if ids == (usage.CorrelationIDs{}) {
		return ids
	}
	if cfg == nil || cfg.UsageCorrelationIDMode != "raw" {
		scope := util.AuthenticatedSessionScope(ctx)
		if scope == "" {
			scope, _ = opts.Metadata[core.CallerScopeMetadataKey].(string)
		}
		mask := func(kind, id string) string {
			if id == "" {
				return ""
			}
			sum := sha256.Sum256([]byte("cpa-usage-v1\x00" + kind + "\x00" + scope + "\x00" + id))
			return "sha256:" + hex.EncodeToString(sum[:16])
		}
		ids.SessionID = mask("session", ids.SessionID)
		ids.ParentSessionID = mask("session", ids.ParentSessionID)
		ids.ClientRequestID = mask("request", ids.ClientRequestID)
	}
	return ids
}
