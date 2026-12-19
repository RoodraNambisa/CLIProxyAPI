package config

import (
	"fmt"
	"net/http"
)

// ValidateCooldownStatusCode accepts zero for the default or an HTTP error status.
func ValidateCooldownStatusCode(code int) error {
	if code != 0 && (code < http.StatusBadRequest || code > 599) {
		return fmt.Errorf("routing.cooldown.status-code must be 0 or between 400 and 599")
	}
	return nil
}

// EffectiveCooldownStatusCode also handles SDK callers that skip config validation.
func (c *SDKConfig) EffectiveCooldownStatusCode() int {
	if c == nil || c.CooldownStatusCode == 0 || ValidateCooldownStatusCode(c.CooldownStatusCode) != nil {
		return http.StatusTooManyRequests
	}
	return c.CooldownStatusCode
}
