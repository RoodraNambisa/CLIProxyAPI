package config

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// ValidateCooldownPolicy also protects SDK callers from duration overflow.
func (cfg *Config) ValidateCooldownPolicy() error {
	if cfg == nil {
		return nil
	}
	if n := cfg.TransientErrorCooldownSeconds; n < -1 || int64(n) > math.MaxInt64/int64(time.Second) {
		return fmt.Errorf("transient-error-cooldown-seconds must be -1, zero or a positive duration in seconds")
	}
	for provider := range cfg.ModelLevelCooling {
		if provider == "" || strings.ToLower(strings.TrimSpace(provider)) != provider {
			return fmt.Errorf("model-level-cooling requires nonempty lowercase provider keys without surrounding whitespace")
		}
	}
	return nil
}
