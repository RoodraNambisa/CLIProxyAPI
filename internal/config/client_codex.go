package config

import (
	"fmt"
	"time"
)

type ClientConfig struct {
	Codex CodexClientConfig `yaml:"codex" json:"codex"`
}

type CodexClientConfig struct {
	DisableSessionInstructions bool                       `yaml:"disable-session-instructions" json:"disable-session-instructions"`
	EnableApplyPatch           bool                       `yaml:"enable-apply-patch" json:"enable-apply-patch"`
	EnableToolSearch           bool                       `yaml:"enable-tool-search" json:"enable-tool-search"`
	WebSearchResultCache       WebSearchResultCacheConfig `yaml:"web-search-result-cache" json:"web-search-result-cache"`
}

type WebSearchResultCacheConfig struct {
	Enabled bool   `yaml:"enabled" json:"enabled"`
	TTL     string `yaml:"ttl" json:"ttl"`
	Limit   int    `yaml:"limit" json:"limit"`
}

func (c WebSearchResultCacheConfig) Policy() (time.Duration, int, error) {
	ttl := 24 * time.Hour
	if c.TTL != "" {
		value, err := time.ParseDuration(c.TTL)
		if err != nil || value <= 0 {
			return 0, 0, fmt.Errorf("client.codex.web-search-result-cache.ttl must be a positive duration")
		}
		ttl = value
	}
	limit := c.Limit
	if limit == 0 {
		limit = 1024
	}
	if limit < 1 || limit > 65536 {
		return 0, 0, fmt.Errorf("client.codex.web-search-result-cache.limit must be between 1 and 65536")
	}
	return ttl, limit, nil
}
