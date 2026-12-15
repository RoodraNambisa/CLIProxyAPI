package config

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Each dimension inherits separately. A non-nil false is an explicit opt-out.
type UsageBillingRule struct {
	LongContext *bool `yaml:"long-context,omitempty" json:"long-context,omitempty"`
	Accelerated *bool `yaml:"accelerated,omitempty" json:"accelerated,omitempty"`
}

type UsageBillingConfig struct {
	UsageBillingRule `yaml:",inline"`
	Priorities       map[string]UsageBillingRule `yaml:"priorities,omitempty" json:"priorities,omitempty"`
	Credentials      map[string]UsageBillingRule `yaml:"credentials,omitempty" json:"credentials,omitempty"`
}

// Only stable public references are accepted here, never API key material.
var billingReference = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,128}$`)

func (c UsageBillingConfig) Validate() error {
	for priority, r := range c.Priorities {
		n, err := strconv.ParseInt(priority, 10, 32)
		if err != nil || strconv.FormatInt(n, 10) != priority || r == (UsageBillingRule{}) {
			return fmt.Errorf("usage-billing.priorities must map integer priorities to nonempty overrides")
		}
	}
	for id, r := range c.Credentials {
		lower := strings.ToLower(id)
		if !billingReference.MatchString(id) || strings.HasPrefix(lower, "sk-") || strings.HasPrefix(lower, "rk-") || strings.HasPrefix(lower, "bearer") || strings.HasPrefix(lower, "eyj") || strings.HasPrefix(lower, "aiza") || r == (UsageBillingRule{}) {
			return fmt.Errorf("usage-billing.credentials must map valid credential references to nonempty overrides")
		}
	}
	return nil
}

func (r UsageBillingRule) apply(long, accelerated bool) (bool, bool) {
	if r.LongContext != nil {
		long = *r.LongContext
	}
	if r.Accelerated != nil {
		accelerated = *r.Accelerated
	}
	return long, accelerated
}

// EffectiveDefaults makes both global switches explicit for the editor.
// Override maps are shared read-only with the immutable runtime snapshot.
func (c UsageBillingConfig) EffectiveDefaults() UsageBillingConfig {
	long, accelerated := c.UsageBillingRule.apply(true, false)
	c.LongContext = &long
	c.Accelerated = &accelerated
	return c
}

// Resolve applies today's policy to historical usage. An unavailable priority
// cannot be interpreted as priority zero.
func (c UsageBillingConfig) Resolve(index string, priority int, known bool) (bool, bool) {
	long, accelerated := c.UsageBillingRule.apply(true, false)
	if known && len(c.Priorities) > 0 {
		long, accelerated = c.Priorities[strconv.Itoa(priority)].apply(long, accelerated)
	}
	return c.Credentials[index].apply(long, accelerated)
}
