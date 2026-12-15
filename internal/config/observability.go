package config

// ObservabilitySettings contains the disk policies exposed by GET /config.
// Snapshot retention is independent of in-memory usage collection and limits.
type ObservabilitySettings struct {
	RequestLog                         bool                `json:"request-log"`
	RequestErrorLog                    bool                `json:"request-error-log"`
	RequestLogRetention                RequestLogRetention `json:"request-log-retention"`
	LogsMaxTotalSizeMB                 int                 `json:"logs-max-total-size-mb"`
	LogsRetentionDays                  int                 `json:"logs-retention-days"`
	UsageStatisticsPersistenceEnabled  bool                `json:"usage-statistics-persistence-enabled"`
	UsageStatisticsDetailRetentionDays int                 `json:"usage-statistics-detail-retention-days"`
	UsageStatisticsMaxStorageMB        int                 `json:"usage-statistics-max-storage-megabytes"`
}

// DefaultObservability returns the policy for omitted YAML fields.
func DefaultObservability() ObservabilitySettings {
	return ObservabilitySettings{
		RequestLog:                         false,
		RequestErrorLog:                    false,
		RequestLogRetention:                RequestLogRetention{MaxTotalSizeMB: 1024, Days: 3},
		LogsMaxTotalSizeMB:                 2048,
		LogsRetentionDays:                  7,
		UsageStatisticsPersistenceEnabled:  false,
		UsageStatisticsDetailRetentionDays: 30,
		UsageStatisticsMaxStorageMB:        512,
	}
}

// Seed numeric limits before decoding so each omitted child inherits its own
// default. Keep optional booleans nil until explicitly set in the source.
func (c *Config) setObservabilityDefaults() {
	d := DefaultObservability()
	c.RequestLog = d.RequestLog
	c.RequestLogRetention = d.RequestLogRetention
	c.LogsMaxTotalSizeMB = d.LogsMaxTotalSizeMB
	c.LogsRetentionDays = d.LogsRetentionDays
	c.UsageStatisticsDetailRetentionDays = d.UsageStatisticsDetailRetentionDays
	c.UsageStatisticsMaxStorageMB = d.UsageStatisticsMaxStorageMB
}

// UsageStatisticsPersistence reports whether automatic snapshot restore and
// writes have been enabled independently of in-memory usage collection.
func (c *Config) UsageStatisticsPersistence() bool {
	if c == nil || c.UsageStatisticsPersistenceEnabled == nil {
		return DefaultObservability().UsageStatisticsPersistenceEnabled
	}
	return *c.UsageStatisticsPersistenceEnabled
}
