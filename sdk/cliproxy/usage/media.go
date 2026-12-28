package usage

// MediaUsage describes the upstream metering evidence. Seconds are cumulative
// for the session. ActiveSeconds includes the time spent sharing video.
type MediaUsage struct {
	// WebRTC diagnostics are local observations, independent of monetary evidence.
	WebRTCMode       string  `json:"webrtc_mode,omitempty"`
	WebRTCTransport  string  `json:"webrtc_transport,omitempty"`
	WebRTCControl    string  `json:"webrtc_control,omitempty"`
	WebRTCFallback   string  `json:"webrtc_fallback,omitempty"`
	WebRTCReconnects int     `json:"webrtc_reconnects,omitempty"`
	WebRTCGap        string  `json:"webrtc_gap,omitempty"`
	InputCharacters  int64   `json:"input_characters,omitempty"`
	Kind             string  `json:"kind"`
	Status           string  `json:"status"`
	ActiveSeconds    float64 `json:"active_seconds,omitempty"`
	StandbySeconds   float64 `json:"standby_seconds,omitempty"`
	VideoSeconds     float64 `json:"video_seconds,omitempty"`
	Seconds          float64 `json:"seconds,omitempty"`
	Project          bool    `json:"project,omitempty"`
}
