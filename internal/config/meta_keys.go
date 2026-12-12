package config

import (
	"fmt"
	"net/url"
	"strings"
)

// MetaKey shares the native key routing and model fields used by v6.
type MetaKey = CodexKey

const MetaDefaultBaseURL = "https://api.meta.ai/v1"

func (c *Config) ValidateMetaKeys() error {
	for i, k := range c.MetaKey {
		if strings.HasPrefix(strings.TrimSpace(k.APIKey), "dca:") {
			return fmt.Errorf("meta-api-key[%d] requires an API key, use OAuth for a device token", i)
		}
		if base := strings.TrimSpace(k.BaseURL); base != "" {
			u, err := url.Parse(base)
			if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
				return fmt.Errorf("meta-api-key[%d] has an invalid base-url", i)
			}
		}
	}
	return nil
}
func (c *Config) SanitizeMetaKeys() {
	if len(c.MetaKey) == 0 {
		return
	}
	for i := range c.MetaKey {
		k := &c.MetaKey[i]
		k.APIKey = strings.TrimSpace(k.APIKey)
		k.BaseURL = strings.TrimRight(strings.TrimSpace(k.BaseURL), "/")
		if k.BaseURL == "" {
			k.BaseURL = MetaDefaultBaseURL
		}
		k.AlphaSearch, k.Websockets = false, false
		k.TimeContext = nil
		k.ServiceTierSettings = ServiceTierSettings{}
	}
	tmp := Config{CodexKey: c.MetaKey}
	tmp.SanitizeCodexKeys()
	c.MetaKey = tmp.CodexKey
}
