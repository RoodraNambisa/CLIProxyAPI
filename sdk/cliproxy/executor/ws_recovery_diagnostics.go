package executor

import "context"

// These byte codes describe evidence on one attempt. They never store frame
// contents, peer-supplied messages or guesses about who triggered a stop.
type WSInterrupt uint8

const (
	WSInterruptUnset WSInterrupt = iota
	WSInterruptRequested
	WSInterruptAccepted
	WSInterruptRejected
	WSInterruptLocalCancel
)

var wsInterruptNames = [...]string{
	"",
	"requested",
	"accepted",
	"rejected",
	"local_cancel",
}

func (v WSInterrupt) String() string               { return wsName(wsInterruptNames[:], uint8(v)) }
func (v WSInterrupt) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *WSInterrupt) UnmarshalText(s []byte) error {
	*v = WSInterrupt(wsCode(wsInterruptNames[:], string(s)))
	return nil
}

type WSRecoveryReason uint8

const (
	WSRecoveryReasonUnset WSRecoveryReason = iota
	WSRecoveryReasonInterrupted
	WSRecoveryReasonParentMissing
	WSRecoveryReasonUpstreamDisconnected
	WSRecoveryReasonSendError
	WSRecoveryReasonUpgradeRejected
	WSRecoveryReasonAuthChanged
	WSRecoveryReasonRequestScopeChanged
	WSRecoveryReasonCacheSessionChanged
	WSRecoveryReasonSoftwareVersion
	WSRecoveryReasonManagedStateModelChanged
	WSRecoveryReasonUpstreamError
	WSRecoveryReasonOverload
	WSRecoveryReasonStaleInput
)

var wsRecoveryReasonNames = [...]string{
	"",
	"interrupted",
	"parent_missing",
	"upstream_disconnected",
	"send_error",
	"upgrade_rejected",
	"auth_changed",
	"request_scope_changed",
	"cache_session_changed",
	"software_version",
	"managed_state_model_changed",
	"upstream_error",
	"overload",
	"stale_input",
}

func (v WSRecoveryReason) String() string               { return wsName(wsRecoveryReasonNames[:], uint8(v)) }
func (v WSRecoveryReason) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *WSRecoveryReason) UnmarshalText(s []byte) error {
	*v = WSRecoveryReason(wsCode(wsRecoveryReasonNames[:], string(s)))
	return nil
}

// ParseWSRecoveryReason drops free-form disconnect details.
func ParseWSRecoveryReason(s string) WSRecoveryReason {
	return WSRecoveryReason(wsCode(wsRecoveryReasonNames[:], s))
}

// ObserveWSRecovery records facts only on the attempt bound to ctx.
func ObserveWSRecovery(ctx context.Context, reason WSRecoveryReason, interrupt WSInterrupt) {
	if reason == 0 && interrupt == 0 {
		return
	}
	d := RequestExecutionDiagnosticsFromContext(ctx)
	if d == nil {
		return
	}
	binding, _ := executionBinding(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()
	ws := &d.attemptLocked(binding).ws
	if reason != 0 && reason.String() != "" {
		ws.WSRecoveryReason = reason
	}
	if interrupt != 0 && interrupt.String() != "" && (interrupt != WSInterruptRequested || ws.WSInterrupt == 0) {
		ws.WSInterrupt = interrupt
	}
}
