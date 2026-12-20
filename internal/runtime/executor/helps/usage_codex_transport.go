package helps

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/gorilla/websocket"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// Both modes fit in the snapshot's existing third byte. The two effort
// codes keep their full range and can be copied without masking.
const (
	steerActivation uint8 = 1 << iota
	steerRenewal
	steerClock
)

// CodexSteerReasoning snapshots the prepared control synchronously. Steers
// bypass thinking and payload rules. Tool and tier edits preserve reasoning,
// so the same selections describe the client and the wire.
func CodexSteerReasoning(control []byte) core.SteerReasoning {
	settings := codexUsageEfforts(control)
	result := core.SteerReasoning{
		Effort: uint8(usage.ParseEffort(settings.top)),
		Update: uint8(usage.ParseEffort(settings.update)),
	}
	if settings.activated {
		result.Flags |= steerActivation
	}
	if settings.renewal {
		result.Flags |= steerRenewal
	}
	if settings.clock {
		result.Flags |= steerClock
	}
	return result
}

// SetCodexSteer applies only the snapshot selected for this successor. A
// zero snapshot also clears any synthetic routing envelope on an idle steer.
func (r *UsageReporter) SetCodexSteer(settings core.SteerReasoning) {
	r.upstreamTransport = usage.TransportWebSocket
	e := &r.execution
	e.ClientEffort, e.ClientUpdate = usage.Effort(settings.Effort), usage.Effort(settings.Update)
	e.OutboundEffort, e.OutboundUpdate = e.ClientEffort, e.ClientUpdate
	e.Transform, e.RenewalRequested = usage.TransformUnset, settings.Flags&steerRenewal != 0
	values := codexEfforts{
		top:       e.OutboundEffort.String(),
		update:    e.OutboundUpdate.String(),
		activated: settings.Flags&steerActivation != 0,
		renewal:   e.RenewalRequested,
		clock:     settings.Flags&steerClock != 0,
	}
	protocol := values.protocol(r.provider == "codex")
	r.persistent = usage.PersistentInfo{
		Client: protocol, Outbound: protocol, ClientRenewal: values.renewal, OutboundRenewal: values.renewal,
		ClientClock: values.clock, Clock: values.clock,
	}
	r.effort, r.effortUpdate = values.effective()
	r.setEffortSource()
}

// MarkCodexFrameSent marks a successful request write, independently of its reply.
func (r *UsageReporter) MarkCodexFrameSent() {
	if r.persistent.Outbound != usage.PersistentUnset || r.persistent.Client != usage.PersistentUnset {
		r.persistent.Sent = true
	}
}

// SetCodexSteerSuccessor keeps the previous tier fallback without borrowing
// any reasoning fields from the opening frame.
func (r *UsageReporter) SetCodexSteerSuccessor(opening []byte, settings core.SteerReasoning) {
	r.effectiveServiceTier = usage.PayloadServiceTier(opening)
	r.SetCodexSteer(settings)
}

// ObserveCodexReadError distinguishes a lost upstream connection from local
// cancellation, framing and size limits. A terminal response always wins.
func (r *UsageReporter) ObserveCodexReadError(ctx context.Context, err error) {
	if err == nil || ctx != nil && ctx.Err() != nil || IsWebsocketMessageTooBig(err) {
		return
	}
	var closed *websocket.CloseError
	var netErr *net.OpError
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) || errors.As(err, &closed) ||
		errors.As(err, &netErr) && netErr != nil && netErr.Op == "read" && !netErr.Timeout() {
		r.ObserveCodexResponse(nil, "disconnected")
	}
}

// The control request and the eventual reply belong to separate observations.
// A write, a receipt, or a successful handshake alone does not prove recovery.
func applyWSOutcome(record *usage.Record, turn *core.WebsocketTurn) {
	e := &record.Execution
	if turn.LocalInterrupt.Load() {
		e.WSInterrupt = core.WSInterruptLocalCancel
	}
	if e.WSRecoveryReason == core.WSRecoveryReasonInterrupted && e.WSTransfer == core.WSTransferIncremental &&
		e.WSConnection == core.WSConnectionReused && e.WSRecovery == 0 && !record.Failed && e.Status == usage.StatusCompleted {
		e.WSRecovery = usage.WSRecoveryResumed
	}
}
