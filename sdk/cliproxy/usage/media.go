package usage

// MediaUsage describes the upstream metering evidence. Seconds are cumulative
// for the session. ActiveSeconds includes the time spent sharing video.
type MediaUsage struct {
	Kind           string  `json:"kind"`
	Status         string  `json:"status"`
	ActiveSeconds  float64 `json:"active_seconds,omitempty"`
	StandbySeconds float64 `json:"standby_seconds,omitempty"`
	VideoSeconds   float64 `json:"video_seconds,omitempty"`
	Seconds        float64 `json:"seconds,omitempty"`
	Project        bool    `json:"project,omitempty"`
}
