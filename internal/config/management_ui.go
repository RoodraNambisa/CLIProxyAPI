package config

import "fmt"

// MaxUsageDetailColumns includes identifiers reserved by newer panels.
const MaxUsageDetailColumns = 128

// ManagementUIConfig controls shared presentation preferences without changing admission policies.
// Live traffic panels default to visible. Cumulative credential costs default to hidden.
type ManagementUIConfig struct {
	// Empty means the built-in selection. IDs are owned by the UI so newer
	// panels can add columns without a coordinated server upgrade.
	UsageDetailColumns  []string `yaml:"usage-detail-columns,omitempty" json:"usage-detail-columns,omitempty"`
	APIKeyTraffic       *bool    `yaml:"api-key-traffic,omitempty" json:"api-key-traffic,omitempty"`
	CredentialTraffic   *bool    `yaml:"credential-traffic,omitempty" json:"credential-traffic,omitempty"`
	CredentialUsageCost *bool    `yaml:"credential-usage-cost,omitempty" json:"credential-usage-cost,omitempty"`
}

func (ui ManagementUIConfig) validateDetailColumns() error {
	const path = "management-ui.usage-detail-columns"
	if len(ui.UsageDetailColumns) > MaxUsageDetailColumns {
		return fmt.Errorf("%s accepts up to %d columns", path, MaxUsageDetailColumns)
	}
	if len(ui.UsageDetailColumns) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(ui.UsageDetailColumns))
	for i, id := range ui.UsageDetailColumns {
		if len(id) == 0 || len(id) > 64 || seen[id] {
			return fmt.Errorf("%s[%d] must be a unique identifier of 1 to 64 bytes", path, i)
		}
		for j, c := range id {
			if c >= 'a' && c <= 'z' || j > 0 && (c == '_' || c >= '0' && c <= '9') {
				continue
			}
			return fmt.Errorf("%s[%d] must use lower snake case", path, i)
		}
		seen[id] = true
	}
	return nil
}
