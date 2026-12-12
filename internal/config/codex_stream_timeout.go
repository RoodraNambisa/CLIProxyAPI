package config

import (
	"fmt"
	"strings"
	"time"
)

// StreamBootstrapDuration controls only the pre-output buffer. It never sets
// a transport deadline and is evaluated once for the logical request.
func (c CodexConfig) StreamBootstrapDuration() (time.Duration, error) {
	value := strings.TrimSpace(c.StreamBootstrapTimeout)
	switch strings.ToLower(value) {
	case "", "0", "none", "off", "disabled", "never", "unlimited":
		return 0, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration < 0 {
		return 0, fmt.Errorf("codex.stream-bootstrap-timeout must be a non-negative duration such as 20s or 0")
	}
	return duration, nil
}
