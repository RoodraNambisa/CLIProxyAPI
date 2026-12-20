package usage

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// ExecutionInfo is a bounded summary of one execution. It stores neither
// protocol frames nor arbitrary input. A zero value means no observation.
// The legacy work_mode / reasoning_effort fields remain the inferred settings.
type ExecutionInfo struct {
	DeadlineAt         int64            `json:"deadline_at,omitempty"` // UTC Unix seconds, never calculated from 24h.
	Attempts           uint16           `json:"attempts,omitempty"`
	CredentialSwitches uint16           `json:"credential_switches,omitempty"`
	ClientEffort       Effort           `json:"client_effort,omitempty"`
	ClientUpdate       Effort           `json:"client_update,omitempty"`
	OutboundEffort     Effort           `json:"outbound_effort,omitempty"`
	OutboundUpdate     Effort           `json:"outbound_update,omitempty"`
	ResponseEffort     Effort           `json:"response_effort,omitempty"`
	EffortSource       EffortSource     `json:"effort_source,omitempty"`
	Transform          EffortTransform  `json:"transform,omitempty"`
	DeadlineReason     DeadlineReason   `json:"deadline_reason,omitempty"`
	ResponsePersistent bool             `json:"response_persistent,omitempty"`
	Status             ResponseStatus   `json:"status,omitempty"`
	IncompleteReason   IncompleteReason `json:"incomplete_reason,omitempty"`

	RenewalRequested bool `json:"renewal_requested,omitempty"`

	ClientTransport   WSTransport               `json:"client_transport,omitempty"`
	UpstreamTransport WSTransport               `json:"upstream_transport,omitempty"`
	WSTransfer        WSTransfer                `json:"ws_transfer,omitempty"`
	WSConnection      WSConnection              `json:"ws_connection,omitempty"`
	WSRecovery        WSRecovery                `json:"ws_recovery,omitempty"`
	WSRecoveryReason  executor.WSRecoveryReason `json:"ws_recovery_reason,omitempty"`
	WSInterrupt       executor.WSInterrupt      `json:"ws_interrupt,omitempty"`
}

// Share the executor's one-byte codes so the wire format and diagnostics
// accept exactly the same values, independently of the legacy Transport.
type WSTransport = executor.WSTransport
type WSTransfer = executor.WSTransfer
type WSConnection = executor.WSConnection
type WSRecovery = executor.WSRecovery

const (
	WSTransportUnset     = executor.WSTransportUnset
	WSTransportHTTP      = executor.WSTransportHTTP
	WSTransportWebSocket = executor.WSTransportWebSocket

	WSTransferUnset          = executor.WSTransferUnset
	WSTransferFull           = executor.WSTransferFull
	WSTransferIncremental    = executor.WSTransferIncremental
	WSTransferReplay         = executor.WSTransferReplay
	WSTransferReplayRequired = executor.WSTransferReplayRequired
	WSTransferClientReplay   = executor.WSTransferClientReplay

	WSConnectionUnset  = executor.WSConnectionUnset
	WSConnectionNew    = executor.WSConnectionNew
	WSConnectionReused = executor.WSConnectionReused

	WSRecoveryUnset           = executor.WSRecoveryUnset
	WSRecoverySwitched        = executor.WSRecoverySwitched
	WSRecoveryReconnected     = executor.WSRecoveryReconnected
	WSRecoveryFallback        = executor.WSRecoveryFallback
	WSRecoveryReplayRequested = executor.WSRecoveryReplayRequested
	WSRecoveryResumed         = executor.WSRecoveryResumed
)

// Execution fields use stable textual names in snapshots and on the management
// API. The ordinal is only an internal representation, never a wire value.
func codeName(names []string, code uint8) string {
	if int(code) >= len(names) {
		return ""
	}
	return names[code]
}

func lookupName(names []string, value string, fallback uint8) uint8 {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	for i := 1; i < len(names); i++ {
		if strings.EqualFold(names[i], value) {
			return uint8(i)
		}
	}
	return fallback
}

type Effort uint8

const (
	EffortUnset Effort = iota
	EffortNone
	EffortMinimal
	EffortLow
	EffortMedium
	EffortHigh
	EffortXHigh
	EffortMax
	EffortDisabled
	EffortPersistent
	EffortUltra
	EffortAuto
	EffortUnknown
)

var effortNames = [...]string{"", "none", "minimal", "low", "medium", "high", "xhigh", "max", "disabled", "persistent", "ultra", "auto", "unknown"}

func (v Effort) String() string               { return codeName(effortNames[:], uint8(v)) }
func (v Effort) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *Effort) UnmarshalText(s []byte) error {
	*v = ParseEffort(string(s))
	return nil
}
func ParseEffort(s string) Effort { return Effort(lookupName(effortNames[:], s, uint8(EffortUnknown))) }

type EffortSource uint8

const (
	SourceUnset EffortSource = iota
	SourceTopLevel
	SourceUpdate
	SourcePreviousResponse
)

var effortSourceNames = [...]string{"", "top_level", "update", "previous_response"}

func (v EffortSource) String() string               { return codeName(effortSourceNames[:], uint8(v)) }
func (v EffortSource) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *EffortSource) UnmarshalText(s []byte) error {
	*v = ParseEffortSource(string(s))
	return nil
}
func ParseEffortSource(s string) EffortSource {
	return EffortSource(lookupName(effortSourceNames[:], s, 0))
}

type EffortTransform uint8

const (
	TransformUnset EffortTransform = iota
	TransformCompatibility
	TransformSuffix
	TransformPayload
	TransformNormalized
	TransformRemoved
)

var effortTransformNames = [...]string{"", "compatibility", "suffix", "payload", "normalized", "removed"}

func (v EffortTransform) String() string               { return codeName(effortTransformNames[:], uint8(v)) }
func (v EffortTransform) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *EffortTransform) UnmarshalText(s []byte) error {
	*v = ParseEffortTransform(string(s))
	return nil
}
func ParseEffortTransform(s string) EffortTransform {
	return EffortTransform(lookupName(effortTransformNames[:], s, 0))
}

type DeadlineReason uint8

const (
	DeadlineUnset DeadlineReason = iota
	DeadlineActivated
	DeadlineTurnStart
	DeadlineUpdated
	DeadlineInherited
)

var deadlineReasonNames = [...]string{"", "activated", "turn_start", "updated", "inherited"}

func (v DeadlineReason) String() string               { return codeName(deadlineReasonNames[:], uint8(v)) }
func (v DeadlineReason) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *DeadlineReason) UnmarshalText(s []byte) error {
	*v = ParseDeadlineReason(string(s))
	return nil
}
func ParseDeadlineReason(s string) DeadlineReason {
	return DeadlineReason(lookupName(deadlineReasonNames[:], s, 0))
}

type ResponseStatus uint8

const (
	StatusUnset ResponseStatus = iota
	StatusCompleted
	StatusIncomplete
	StatusFailed
	StatusCancelled
	StatusDisconnected
)

var responseStatusNames = [...]string{"", "completed", "incomplete", "failed", "cancelled", "disconnected"}

func (v ResponseStatus) String() string               { return codeName(responseStatusNames[:], uint8(v)) }
func (v ResponseStatus) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *ResponseStatus) UnmarshalText(s []byte) error {
	*v = ParseResponseStatus(string(s))
	return nil
}
func ParseResponseStatus(s string) ResponseStatus {
	return ResponseStatus(lookupName(responseStatusNames[:], s, 0))
}

type IncompleteReason uint8

const (
	IncompleteUnset IncompleteReason = iota
	IncompleteDeadline
	IncompleteTokens
	IncompleteFilter
	IncompleteOther
	IncompleteSteered
	IncompleteInterrupted
	IncompleteMaxMessages
)

var incompleteReasonNames = [...]string{
	"", "reasoning_deadline_exceeded", "max_output_tokens", "content_filter", "other",
	"steered", "interrupted", "max_messages",
}

func (v IncompleteReason) String() string               { return codeName(incompleteReasonNames[:], uint8(v)) }
func (v IncompleteReason) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *IncompleteReason) UnmarshalText(s []byte) error {
	*v = ParseIncompleteReason(string(s))
	return nil
}
func ParseIncompleteReason(s string) IncompleteReason {
	return IncompleteReason(lookupName(incompleteReasonNames[:], s, uint8(IncompleteOther)))
}

type Transport uint8

const (
	TransportUnset Transport = iota
	TransportHTTP
	TransportSSE
	TransportWebSocket
)

var transportNames = [...]string{"", "http", "sse", "websocket"}

func (v Transport) String() string               { return codeName(transportNames[:], uint8(v)) }
func (v Transport) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *Transport) UnmarshalText(s []byte) error {
	*v = ParseTransport(string(s))
	return nil
}
func ParseTransport(s string) Transport { return Transport(lookupName(transportNames[:], s, 0)) }
