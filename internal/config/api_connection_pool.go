package config

import (
	"fmt"
	"time"
)

const APIConnectionPoolAttribute = "config_connection_pool"

type APIConnectionPool struct {
	Enabled             *bool  `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	IdleConnTimeout     string `yaml:"idle-conn-timeout,omitempty" json:"idle-conn-timeout,omitempty"`
	MaxIdleConnsPerHost *int   `yaml:"max-idle-conns-per-host,omitempty" json:"max-idle-conns-per-host,omitempty"`
}

func (p *APIConnectionPool) Settings() (time.Duration, int, error) {
	idle, count := 300*time.Second, 2
	if p.IdleConnTimeout != "" {
		parsed, err := time.ParseDuration(p.IdleConnTimeout)
		if err != nil || parsed < 0 || parsed > time.Hour {
			return 0, 0, fmt.Errorf("connection-pool.idle-conn-timeout must be a duration between 0s and 1h")
		}
		idle = parsed
	}
	if p.MaxIdleConnsPerHost != nil {
		count = *p.MaxIdleConnsPerHost
		if count < 0 || count > 100 {
			return 0, 0, fmt.Errorf("connection-pool.max-idle-conns-per-host must be between 0 and 100")
		}
	}
	if p.Enabled != nil && !*p.Enabled || count == 0 || idle == 0 {
		return 0, 0, nil
	}
	return idle, count, nil
}

func isCredentialPoolPath(path []string) bool {
	if len(path) < 2 || path[len(path)-1] != "connection-pool" {
		return false
	}
	if len(path) == 3 {
		return path[0] == "openai-compatibility" && path[1] == "api-key-entries"
	}
	if len(path) != 2 {
		return false
	}
	switch path[0] {
	case "claude-api-key", "gemini-api-key", "interactions-api-key", "codex-api-key", "xai-api-key", "vertex-api-key", "openai-compatibility":
		return true
	}
	return false
}
