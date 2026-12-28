package usage

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

const (
	ExecutionFilterWebsocket     = "websocket"
	ExecutionFilterWSRecovery    = "ws_recovery"
	ExecutionFilterWSFallback    = "ws_fallback"
	ExecutionFilterWSReconnect   = "ws_reconnect"
	ExecutionFilterChangedTarget = "target_switch"
	ExecutionFilterUpstreamHTTP  = "upstream_http"
	ExecutionFilterUpstreamSSE   = "upstream_sse"
	ExecutionFilterUpstreamWS    = "upstream_ws"
	ExecutionFilterPersistent    = "persistent"
	ExecutionFilterUpdates       = "updates"
	ExecutionFilterSwitched      = "switched"
	ExecutionFilterEchoed        = "echoed"
	ExecutionFilterNoReport      = "unreported"
	ExecutionFilterCompatible    = "compatibility"
	ExecutionFilterChanged       = "changed"
	ExecutionFilterRetried       = "retried"
	ExecutionFilterIssues        = "issues"
)

// ValidExecutionFilter reports whether the detail query supports this filter.
func ValidExecutionFilter(filter string) bool {
	switch filter {
	case "", "all", ExecutionFilterWSFallback, ExecutionFilterWSReconnect, ExecutionFilterChangedTarget,
		ExecutionFilterUpstreamHTTP, ExecutionFilterUpstreamSSE, ExecutionFilterUpstreamWS,
		ExecutionFilterWebsocket, ExecutionFilterWSRecovery, ExecutionFilterPersistent, ExecutionFilterUpdates,
		ExecutionFilterChanged, ExecutionFilterRetried, ExecutionFilterIssues,
		ExecutionFilterSwitched, ExecutionFilterEchoed, ExecutionFilterNoReport, ExecutionFilterCompatible:
		return true
	}
	return false
}

func (d *RequestDetail) hasWebsocketEvidence() bool {
	e := &d.Execution
	return d.UpstreamTransport == coreusage.TransportWebSocket ||
		e.ClientTransport == coreusage.WSTransportWebSocket || e.UpstreamTransport == coreusage.WSTransportWebSocket ||
		e.WSConnection != coreusage.WSConnectionUnset || e.WSTransfer != coreusage.WSTransferUnset ||
		e.WSRecovery != coreusage.WSRecoveryUnset || e.WSInterrupt != 0 || e.WSRecoveryReason != 0
}

func (d *RequestDetail) matchesExecutionFilter(filter string) bool {
	e := &d.Execution
	switch filter {
	case ExecutionFilterChangedTarget:
		return d.AttemptDetails.ChangedTarget()
	case ExecutionFilterWSFallback:
		return e.WSRecovery == coreusage.WSRecoveryFallback || d.AttemptDetails.HasProtocol("", coreusage.WSRecoveryFallback)
	case ExecutionFilterWSReconnect:
		return e.WSRecovery == coreusage.WSRecoveryReconnected || d.AttemptDetails.HasProtocol("", coreusage.WSRecoveryReconnected)
	case ExecutionFilterUpstreamHTTP:
		return d.UpstreamTransport == coreusage.TransportHTTP || d.AttemptDetails.HasProtocol("http", 0)
	case ExecutionFilterUpstreamSSE:
		return d.UpstreamTransport == coreusage.TransportSSE || d.AttemptDetails.HasProtocol("sse", 0)
	case ExecutionFilterUpstreamWS:
		return d.UpstreamTransport == coreusage.TransportWebSocket || e.UpstreamTransport == coreusage.WSTransportWebSocket || d.AttemptDetails.HasProtocol("websocket", 0)
	case ExecutionFilterWebsocket:
		return d.hasWebsocketEvidence() || d.AttemptDetails.HasProtocol("websocket", 0)
	case ExecutionFilterWSRecovery:
		// Show both the interrupt and any recovery. Older records can have an
		// explicit reason but no receipt. An HTTP interruption alone isn't WS.
		return d.AttemptDetails.HasWSRecovery() || e.WSInterrupt != 0 || e.WSRecovery != coreusage.WSRecoveryUnset || e.WSRecoveryReason != 0 ||
			e.WSTransfer == coreusage.WSTransferClientReplay || e.WSTransfer == coreusage.WSTransferReplay ||
			e.WSTransfer == coreusage.WSTransferReplayRequired ||
			(e.IncompleteReason == coreusage.IncompleteInterrupted && d.hasWebsocketEvidence())
	case ExecutionFilterPersistent:
		p := d.Persistent
		return d.WorkMode == "persistent" || d.ReasoningEffort == "persistent" ||
			p.Client != coreusage.PersistentUnset || p.Outbound != coreusage.PersistentUnset || p.Response != coreusage.PersistentUnset ||
			p.ClientRenewal || p.OutboundRenewal || e.RenewalRequested || e.ResponsePersistent || e.DeadlineAt > 0 ||
			e.IncompleteReason == coreusage.IncompleteDeadline || e.ResponseEffort == coreusage.EffortPersistent ||
			e.ClientEffort == coreusage.EffortPersistent || e.ClientUpdate == coreusage.EffortPersistent ||
			e.OutboundEffort == coreusage.EffortPersistent || e.OutboundUpdate == coreusage.EffortPersistent
	case ExecutionFilterUpdates:
		// A folded update still has ClientUpdate. Compatibility alone can
		// also mean a default baseline was supplied for another protocol.
		return e.EffortSource == coreusage.SourceUpdate || e.EffortSource == coreusage.SourcePreviousResponse ||
			e.ClientUpdate != coreusage.EffortUnset || e.OutboundUpdate != coreusage.EffortUnset
	case ExecutionFilterSwitched:
		// A new baseline is not a switch when a parent update still wins.
		current := e.OutboundEffort
		switch e.EffortSource {
		case coreusage.SourceUpdate:
			current = e.OutboundUpdate
		case coreusage.SourceTopLevel:
		default:
			return false
		}
		return isEffortLevel(d.PreviousEffort) && isEffortLevel(current) && d.PreviousEffort != current
	case ExecutionFilterEchoed:
		return isEffortLevel(e.OutboundEffort) && e.OutboundEffort == e.ResponseEffort &&
			e.OutboundUpdate != coreusage.EffortUnset && e.OutboundUpdate != coreusage.EffortUnknown && e.OutboundUpdate != e.OutboundEffort
	case ExecutionFilterNoReport:
		// Do not turn old records or failures before dispatch into missing
		// response evidence. Only consider attempts with a known setting.
		return e.Attempts > 0 && e.ResponseEffort == coreusage.EffortUnset && !e.ResponsePersistent &&
			(e.DeadlineAt == 0 || e.DeadlineReason == coreusage.DeadlineInherited) &&
			e.IncompleteReason != coreusage.IncompleteDeadline && e.EffortSource != coreusage.SourceUnset
	case ExecutionFilterCompatible:
		return e.Transform == coreusage.TransformCompatibility
	case ExecutionFilterChanged:
		p := d.Persistent
		return executionEffortChanged(e) || d.serviceTierChanged() ||
			p.Sent && (p.Client != p.Outbound || p.ClientRenewal != p.OutboundRenewal || p.ClientClock != p.Clock)
	case ExecutionFilterRetried:
		return e.Attempts > 1 || e.CredentialSwitches > 0
	case ExecutionFilterIssues:
		return d.Failed || e.Status == coreusage.StatusIncomplete || e.Status == coreusage.StatusFailed ||
			e.Status == coreusage.StatusDisconnected || e.Status == coreusage.StatusCancelled
	}
	return false
}

func executionEffortChanged(e *coreusage.ExecutionInfo) bool {
	// The baseline and the last configuration update are independent. Compare
	// like fields across the proxy, never an update against its own baseline.
	if e.Transform != coreusage.TransformUnset || effortDiffers(e.ClientEffort, e.OutboundEffort) ||
		effortDiffers(e.ClientUpdate, e.OutboundUpdate) {
		return true
	}
	// A response can echo either outbound field. An inherited setting may
	// also be absent from this turn's payload.
	if e.ResponseEffort == e.OutboundEffort || e.ResponseEffort == e.OutboundUpdate ||
		e.EffortSource == coreusage.SourcePreviousResponse {
		return false
	}
	expected := e.OutboundUpdate
	if expected == coreusage.EffortUnset {
		expected = e.OutboundEffort
	}
	// Work modes (including Codex's "disabled") and automatic selection
	// can coexist with a concrete level reported by the provider.
	return isEffortLevel(expected) && isEffortLevel(e.ResponseEffort)
}

func effortDiffers(a, b coreusage.Effort) bool {
	return a != b && a != coreusage.EffortUnset && b != coreusage.EffortUnset &&
		a != coreusage.EffortUnknown && b != coreusage.EffortUnknown
}

func isEffortLevel(e coreusage.Effort) bool {
	switch e {
	case coreusage.EffortNone, coreusage.EffortMinimal, coreusage.EffortLow, coreusage.EffortMedium,
		coreusage.EffortHigh, coreusage.EffortXHigh, coreusage.EffortMax:
		return true
	}
	return false
}

// Compare like-for-like tier declarations. A provider selecting an actual
// tier for "auto" is expected; missing columns in old snapshots prove nothing.
func (d *RequestDetail) serviceTierChanged() bool {
	if d.EffectiveServiceTier == "" && d.ServiceTierSource == "" {
		return false
	}
	client, outgoing := comparableTier(d.RequestServiceTier), comparableTier(d.EffectiveServiceTier)
	if client != outgoing && (client != "" && outgoing != "" ||
		d.ServiceTierSource != "" && (d.RequestServiceTier == "" || d.EffectiveServiceTier == "")) {
		return true
	}
	if outgoing == "" || outgoing == "auto" {
		return false
	}
	reply := comparableTier(d.ResponseServiceTier)
	return reply != "" && reply != "auto" && reply != outgoing
}

func comparableTier(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "priority", "fast":
		return "priority"
	case "default", "standard":
		return "default"
	case "flex":
		return "flex"
	case "ultrafast":
		return "ultrafast"
	case "auto":
		return "auto"
	}
	return ""
}

// Keep the evidence of a real deadline in the same UTC range as the client.
// An out-of-range timestamp from an imported snapshot is not evidence.
func (d *RequestDetail) normalizeImportedEvidence() {
	d.UpstreamTarget = executor.UpstreamTarget(d.UpstreamTarget)
	if d.AttemptDetails != nil {
		last := d.AttemptDetails.Len() - 1
		if last < 1 || d.AttemptDetails.At(last).Number != d.Execution.Attempts {
			d.AttemptDetails = nil
		}
	}
	if d.Execution.DeadlineAt < 0 || d.Execution.DeadlineAt > 253402300799 {
		d.Execution.DeadlineAt = 0
		d.Execution.DeadlineReason = coreusage.DeadlineUnset
	}
}
