package executor

import (
	"context"
	"strings"
)

// WSTransportInfo contains only the observations for one execution attempt.
// A zero field means that no value was observed at that boundary.
type WSTransportInfo struct {
	ClientTransport   WSTransport
	UpstreamTransport WSTransport
	WSTransfer        WSTransfer
	WSConnection      WSConnection
	WSRecovery        WSRecovery
	WSRecoveryReason  WSRecoveryReason
	WSInterrupt       WSInterrupt
}

// ObserveWSTransport merges observations on the attempt that owns ctx. Call it
// before publishing usage. Missing request diagnostics, empty fields and
// unrecognized values have no effect.
func ObserveWSTransport(ctx context.Context, client, upstream, transfer, connection, recovery string) {
	d := RequestExecutionDiagnosticsFromContext(ctx)
	if d == nil {
		return
	}
	binding, _ := executionBinding(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()
	ws := &d.attemptLocked(binding).ws
	if v := parseWSTransport(client); v != 0 {
		ws.ClientTransport = v
	}
	if v := parseWSTransport(upstream); v != 0 {
		ws.UpstreamTransport = v
	}
	if v := parseWSTransfer(transfer); v != 0 {
		ws.WSTransfer = v
	}
	if v := parseWSConnection(connection); v != 0 {
		ws.WSConnection = v
	}
	if v := parseWSRecovery(recovery); v != 0 {
		ws.WSRecovery = v
	}
}

// HTTP alone is not evidence of WebSocket use. Keep it pending until a
// WebSocket boundary or an explicit WS event (including fallback) is observed.
func (ws WSTransportInfo) snapshot() WSTransportInfo {
	if ws.ClientTransport == WSTransportWebSocket || ws.UpstreamTransport == WSTransportWebSocket ||
		ws.WSTransfer != 0 || ws.WSConnection != 0 || ws.WSRecovery != 0 || ws.WSRecoveryReason != 0 || ws.WSInterrupt != 0 {
		return ws
	}
	return WSTransportInfo{}
}

// Use the same closed vocabulary for diagnostics and persisted usage.
func wsCode(names []string, value string) uint8 {
	value = strings.TrimSpace(value)
	if value != "" {
		for i := 1; i < len(names); i++ {
			if strings.EqualFold(value, names[i]) {
				return uint8(i)
			}
		}
	}
	return 0
}

func wsName(names []string, code uint8) string {
	if int(code) >= len(names) {
		return ""
	}
	return names[code]
}

// WSTransport describes the underlying protocol on one side of a WS request.
type WSTransport uint8

const (
	WSTransportUnset WSTransport = iota
	WSTransportHTTP
	WSTransportWebSocket
)

var wsTransportNames = [...]string{"", "http", "websocket"}

func parseWSTransport(s string) WSTransport        { return WSTransport(wsCode(wsTransportNames[:], s)) }
func (v WSTransport) String() string               { return wsName(wsTransportNames[:], uint8(v)) }
func (v WSTransport) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *WSTransport) UnmarshalText(s []byte) error {
	*v = parseWSTransport(string(s))
	return nil
}

type WSTransfer uint8

const (
	WSTransferUnset WSTransfer = iota
	WSTransferFull
	WSTransferIncremental
	WSTransferReplay         // The proxy restored history and resent the request.
	WSTransferReplayRequired // The client must resend the complete input.
	WSTransferClientReplay   // Full input supplied by the client after a replay boundary.
)

var wsTransferNames = [...]string{"", "full", "incremental", "replay", "replay_required", "client_replay"}

func parseWSTransfer(s string) WSTransfer         { return WSTransfer(wsCode(wsTransferNames[:], s)) }
func (v WSTransfer) String() string               { return wsName(wsTransferNames[:], uint8(v)) }
func (v WSTransfer) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *WSTransfer) UnmarshalText(s []byte) error {
	*v = parseWSTransfer(string(s))
	return nil
}

type WSConnection uint8

const (
	WSConnectionUnset WSConnection = iota
	WSConnectionNew
	WSConnectionReused
)

var wsConnectionNames = [...]string{"", "new", "reused"}

func parseWSConnection(s string) WSConnection       { return WSConnection(wsCode(wsConnectionNames[:], s)) }
func (v WSConnection) String() string               { return wsName(wsConnectionNames[:], uint8(v)) }
func (v WSConnection) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *WSConnection) UnmarshalText(s []byte) error {
	*v = parseWSConnection(string(s))
	return nil
}

type WSRecovery uint8

const (
	WSRecoveryUnset           WSRecovery = iota
	WSRecoverySwitched                   // Switched credentials.
	WSRecoveryReconnected                // Reconnected upstream.
	WSRecoveryFallback                   // Fell back to HTTP.
	WSRecoveryReplayRequested            // Waiting for a full resend from the client.
	WSRecoveryResumed                    // The interrupted parent continued and the successor completed.
)

var wsRecoveryNames = [...]string{"", "switched", "reconnected", "fallback", "replay_requested", "resumed"}

func parseWSRecovery(s string) WSRecovery         { return WSRecovery(wsCode(wsRecoveryNames[:], s)) }
func (v WSRecovery) String() string               { return wsName(wsRecoveryNames[:], uint8(v)) }
func (v WSRecovery) MarshalText() ([]byte, error) { return []byte(v.String()), nil }
func (v *WSRecovery) UnmarshalText(s []byte) error {
	*v = parseWSRecovery(string(s))
	return nil
}
