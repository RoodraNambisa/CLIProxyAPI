package live

import "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"

// All updates after setup use sessionUsage.mu. Only fixed diagnostic codes
// leave this package. No SDP, ICE address, headers or control payloads.
type webRTCUsage struct {
	mode, fallback                   string
	relay, automatic, joined, failed bool
	reconnects                       int
}

func (s *sessionUsage) clientJoined() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rtc.joined = true
}

func (s *sessionUsage) controlResult(recovered bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rtc.failed = !recovered
	if recovered {
		s.rtc.reconnects++
	}
}

func (r webRTCUsage) annotate(m *usage.MediaUsage, closed bool) {
	m.WebRTCMode = r.mode
	m.WebRTCTransport = "direct"
	if r.relay {
		m.WebRTCTransport = "relay"
	}
	m.WebRTCFallback = r.fallback
	m.WebRTCReconnects = r.reconnects
	switch {
	case r.joined && r.automatic:
		m.WebRTCControl = "shared"
	case r.automatic:
		m.WebRTCControl = "automatic"
	case r.joined:
		m.WebRTCControl = "client"
	default:
		m.WebRTCControl = "none"
	}
	if m.Status != "unknown" && m.Status != "partial" {
		return
	}
	switch {
	case r.failed && !closed:
		m.WebRTCGap = "disconnected"
	case !r.relay && !r.joined && !r.automatic:
		m.WebRTCGap = "no_control"
	case !closed:
		m.WebRTCGap = "no_final"
	case m.Status == "unknown":
		m.WebRTCGap = "no_usage"
	}
}
