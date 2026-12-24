package config

import (
	"fmt"
	"net"
	"strings"
	"time"
)

// TrustedProxyList is nil when omitted. An explicit empty list disables proxy trust.
type TrustedProxyList []string

// IsZero lets YAML omit only a missing list in clones and reload snapshots.
func (p TrustedProxyList) IsZero() bool { return p == nil }

type ResponseCompressionConfig struct {
	Enabled  bool `yaml:"enabled" json:"enabled"`
	MinBytes *int `yaml:"min-bytes,omitempty" json:"min-bytes,omitempty"`
}

func (r ResponseCompressionConfig) Threshold() int {
	if r.MinBytes != nil && *r.MinBytes >= 0 && *r.MinBytes <= 1<<20 {
		return *r.MinBytes
	}
	return 1024
}

func (c CodexConfig) RequestCompressionThreshold() int {
	if c.UpstreamRequestCompressionMinBytes != nil {
		return *c.UpstreamRequestCompressionMinBytes
	}
	return 1024
}

func (c *Config) TLSHandshakeTimeout() time.Duration {
	if c == nil || c.TLSHandshakeTimeoutSeconds <= 0 {
		return 0
	}
	return time.Duration(c.TLSHandshakeTimeoutSeconds) * time.Second
}

func (c *Config) HTTPShutdownTimeout() time.Duration {
	if c == nil || c.ShutdownTimeoutSeconds <= 0 {
		return 30 * time.Second
	}
	return time.Duration(c.ShutdownTimeoutSeconds) * time.Second
}

// ListenerDrainTimeout includes both sequential phases. Existing sessions
// still need the listener until the service starts draining HTTP requests.
func (c *Config) ListenerDrainTimeout() time.Duration {
	budget := c.HTTPShutdownTimeout()
	if c != nil && c.SentinelSolver.Enabled {
		budget += time.Duration(c.SentinelSolver.Limits().DrainTimeoutSeconds) * time.Second
	}
	return budget
}

func (c *Config) ValidateNetwork() error {
	if raw := strings.TrimSpace(c.VideoResultAuthCacheTTL); raw != "" {
		if ttl, err := time.ParseDuration(raw); err != nil || ttl <= 0 {
			return fmt.Errorf("video-result-auth-cache-ttl must be a positive duration")
		}
	}
	if c.MaxRequestBodyBytes < 0 {
		return fmt.Errorf("max-request-body-bytes must be non-negative")
	}
	if c.ShutdownTimeoutSeconds < 0 || c.ShutdownTimeoutSeconds > 3600 {
		return fmt.Errorf("shutdown-timeout must be between 0 and 3600")
	}
	if c.TLSHandshakeTimeoutSeconds < 0 || c.TLSHandshakeTimeoutSeconds > 3600 {
		return fmt.Errorf("tls-handshake-timeout-seconds must be between 0 and 3600")
	}
	if n := c.ResponseCompression.MinBytes; n != nil && (*n < 0 || *n > 1<<20) {
		return fmt.Errorf("response-compression.min-bytes must be between 0 and 1048576")
	}
	if n := c.Codex.RequestCompressionThreshold(); n < 0 || n > 1<<31-1 {
		return fmt.Errorf("codex.upstream-request-compression-min-bytes must be between 0 and 2147483647")
	}
	for i, value := range c.TrustedProxies {
		if net.ParseIP(value) != nil {
			continue
		}
		if _, _, err := net.ParseCIDR(value); err != nil {
			return fmt.Errorf("trusted-proxies[%d] must be an IP address or CIDR", i)
		}
	}
	return nil
}
