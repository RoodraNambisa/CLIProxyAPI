package config

import (
	"fmt"
	"net/http"

	"gopkg.in/yaml.v3"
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

// Reject fractions rather than letting yaml.v3 truncate a floating-point code.
func (c *RoutingCooldown) UnmarshalYAML(node *yaml.Node) error {
	v, err := credentialYAMLField(node, "status-code", make(map[*yaml.Node]bool))
	if err != nil {
		return err
	}
	if v != nil && v.Tag != "!!null" && (v.Kind != yaml.ScalarNode || v.Tag != "!!int") {
		return fmt.Errorf("routing.cooldown.status-code must be an integer")
	}
	type plain RoutingCooldown
	if err = node.Decode((*plain)(c)); err != nil {
		return err
	}
	return ValidateCooldownStatusCode(c.StatusCode)
}
