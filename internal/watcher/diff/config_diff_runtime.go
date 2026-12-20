package diff

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func appendServerChanges(dst []string, old, next *config.Config) []string {
	if !reflect.DeepEqual(old.ManagementUI, next.ManagementUI) {
		dst = append(dst, "management-ui: display preferences updated")
	}
	dst = appendScalar(dst, "port: %d -> %d", old.Port, next.Port)
	dst = appendScalar(dst, "auth-dir: %s -> %s", old.AuthDir, next.AuthDir)
	dst = appendScalar(dst, "debug: %t -> %t", old.Debug, next.Debug)
	dst = appendScalar(dst, "pprof.enable: %t -> %t", old.Pprof.Enable, next.Pprof.Enable)
	dst = appendScalar(dst, "pprof.addr: %s -> %s", strings.TrimSpace(old.Pprof.Addr), strings.TrimSpace(next.Pprof.Addr))
	dst = appendScalar(dst, "logging-to-file: %t -> %t", old.LoggingToFile, next.LoggingToFile)
	return dst
}

func appendUsageChanges(dst []string, old, next *config.Config) []string {
	dst = appendScalar(dst, "usage-correlation-id-mode: %s -> %s", old.UsageCorrelationIDMode, next.UsageCorrelationIDMode)
	dst = appendScalar(dst, "usage-statistics-enabled: %t -> %t", old.UsageStatisticsEnabled, next.UsageStatisticsEnabled)
	oldMaxDetails, oldRetentionDays := old.UsageMemoryLimits()
	newMaxDetails, newRetentionDays := next.UsageMemoryLimits()
	dst = appendScalar(dst, "usage-statistics-memory-max-details: %d -> %d", oldMaxDetails, newMaxDetails)
	dst = appendScalar(dst, "usage-statistics-memory-retention-days: %d -> %d", oldRetentionDays, newRetentionDays)
	dst = appendScalar(dst, "usage-statistics-persistence-enabled: %t -> %t",
		old.UsageStatisticsPersistence(), next.UsageStatisticsPersistence())
	dst = appendScalar(dst, "usage-statistics-persist-interval-seconds: %d -> %d",
		old.UsageStatisticsPersistIntervalSeconds, next.UsageStatisticsPersistIntervalSeconds)
	dst = appendScalar(dst, "usage-statistics-detail-retention-days: %d -> %d",
		old.UsageStatisticsDetailRetentionDays, next.UsageStatisticsDetailRetentionDays)
	dst = appendScalar(dst, "usage-statistics-max-storage-megabytes: %d -> %d",
		old.UsageStatisticsMaxStorageMB, next.UsageStatisticsMaxStorageMB)
	return dst
}

func appendCooldownChanges(dst []string, old, next *config.Config) []string {
	dst = appendScalar(dst, "disable-cooling: %t -> %t", old.DisableCooling, next.DisableCooling)
	if !reflect.DeepEqual(old.NoCooldownStatusCodes, next.NoCooldownStatusCodes) {
		dst = append(dst, "no-cooldown-status-codes: updated")
	}
	if !reflect.DeepEqual(old.FixedErrorCooldowns, next.FixedErrorCooldowns) {
		dst = append(dst, "fixed-error-cooldowns: updated")
	}
	if !reflect.DeepEqual(old.ErrorResponseRewrites, next.ErrorResponseRewrites) {
		dst = append(dst, "error-response-rewrites: updated")
	}
	return dst
}

func appendRequestLogChanges(dst []string, old, next *config.Config) []string {
	dst = appendScalar(dst, "request-error-log: %t -> %t", old.RequestErrorLogEnabled(), next.RequestErrorLogEnabled())
	if old.RequestLogRetention != next.RequestLogRetention {
		dst = append(dst, "request-log-retention: cleanup limits updated")
	}
	if !reflect.DeepEqual(old.RemoteManagement.RequestCapture.Resolved(), next.RemoteManagement.RequestCapture.Resolved()) {
		dst = append(dst, "remote-management.request-capture: capture policy updated")
	}
	dst = appendScalar(dst, "request-log: %t -> %t", old.RequestLog, next.RequestLog)
	dst = appendScalar(dst, "logs-max-total-size-mb: %d -> %d", old.LogsMaxTotalSizeMB, next.LogsMaxTotalSizeMB)
	dst = appendScalar(dst, "logs-retention-days: %d -> %d", old.LogsRetentionDays, next.LogsRetentionDays)
	dst = appendScalar(dst, "error-logs-max-files: %d -> %d", old.ErrorLogsMaxFiles, next.ErrorLogsMaxFiles)
	return dst
}

func appendRequestChanges(dst []string, old, next *config.Config) []string {
	dst = appendScalar(dst, "request-retry: %d -> %d", old.RequestRetry, next.RequestRetry)
	if !reflect.DeepEqual(old.OAuthRequestScopedErrors, next.OAuthRequestScopedErrors) {
		dst = append(dst, "oauth-request-scoped-errors: updated")
	}
	dst = appendScalar(dst, "max-retry-credentials: %d -> %d", old.MaxRetryCredentials, next.MaxRetryCredentials)
	dst = appendScalar(dst, "max-retry-interval: %d -> %d", old.MaxRetryInterval, next.MaxRetryInterval)
	if old.ProxyURL != next.ProxyURL {
		dst = append(dst, fmt.Sprintf("proxy-url: %s -> %s", formatProxyURL(old.ProxyURL), formatProxyURL(next.ProxyURL)))
	}
	dst = appendScalar(dst, "ws-auth: %t -> %t", old.WebsocketAuth, next.WebsocketAuth)
	dst = appendScalar(dst, "force-model-prefix: %t -> %t", old.ForceModelPrefix, next.ForceModelPrefix)
	dst = appendScalar(dst, "nonstream-keepalive-interval: %d -> %d", old.NonStreamKeepAliveInterval, next.NonStreamKeepAliveInterval)

	// Quota-exceeded behavior
	dst = appendScalar(dst, "quota-exceeded.switch-project: %t -> %t", old.QuotaExceeded.SwitchProject, next.QuotaExceeded.SwitchProject)
	dst = appendScalar(dst, "quota-exceeded.switch-preview-model: %t -> %t",
		old.QuotaExceeded.SwitchPreviewModel, next.QuotaExceeded.SwitchPreviewModel)
	dst = appendScalar(dst, "quota-exceeded.antigravity-credits: %t -> %t",
		old.QuotaExceeded.AntigravityCredits, next.QuotaExceeded.AntigravityCredits)
	return dst
}

func appendAuthMaintenanceChanges(dst []string, old, next *config.AuthMaintenanceConfig) []string {
	dst = appendScalar(dst, "auth-maintenance.enable: %t -> %t", old.Enable, next.Enable)
	dst = appendScalar(dst, "auth-maintenance.scan-interval-seconds: %d -> %d", old.ScanIntervalSeconds, next.ScanIntervalSeconds)
	dst = appendScalar(dst, "auth-maintenance.delete-interval-seconds: %d -> %d", old.DeleteIntervalSeconds, next.DeleteIntervalSeconds)
	if !reflect.DeepEqual(old.DeleteStatusCodes, next.DeleteStatusCodes) {
		dst = append(dst, "auth-maintenance.delete-status-codes: updated")
	}
	if !reflect.DeepEqual(old.DisableStatusCodes, next.DisableStatusCodes) {
		dst = append(dst, "auth-maintenance.disable-status-codes: updated")
	}
	dst = appendScalar(dst, "auth-maintenance.delete-quota-exceeded: %t -> %t", old.DeleteQuotaExceeded, next.DeleteQuotaExceeded)
	dst = appendScalar(dst, "auth-maintenance.quota-strike-threshold: %d -> %d", old.QuotaStrikeThreshold, next.QuotaStrikeThreshold)
	dst = appendScalar(dst, "auth-maintenance.disable-quota-exceeded: %t -> %t", old.DisableQuotaExceeded, next.DisableQuotaExceeded)
	dst = appendScalar(dst, "auth-maintenance.disable-quota-strike-threshold: %d -> %d",
		old.DisableQuotaStrikeThreshold, next.DisableQuotaStrikeThreshold)
	return dst
}

func appendRoutingChanges(dst []string, old, next *config.RoutingConfig) []string {
	dst = appendScalar(dst, "routing.strategy: %s -> %s", old.Strategy, next.Strategy)
	dst = appendScalar(dst, "routing.cooldown.status-code: %d -> %d", old.Cooldown.StatusCode, next.Cooldown.StatusCode)
	if old.ServiceTierPolicy != next.ServiceTierPolicy {
		dst = append(dst, "routing.service-tier-policy changed")
	}
	if !reflect.DeepEqual(old.PriorityOverrides, next.PriorityOverrides) {
		dst = append(dst, "routing.priority-overrides: updated")
	}
	dst = appendScalar(dst, "routing.session-affinity-failover: %t -> %t",
		routingSessionAffinityFailoverEnabled(old), routingSessionAffinityFailoverEnabled(next))
	dst = appendScalar(dst, "routing.session-affinity-capacity-spillover: %t -> %t",
		old.SessionAffinityCapacitySpillover, next.SessionAffinityCapacitySpillover)
	dst = appendScalar(dst, "routing.session-affinity-across-priorities: %t -> %t",
		old.SessionAffinityAcrossPriorities, next.SessionAffinityAcrossPriorities)
	dst = appendScalar(dst, "routing.session-affinity-subagents: %t -> %t", old.SessionAffinitySubagents, next.SessionAffinitySubagents)
	dst = appendScalar(dst, "routing.session-affinity-lcp: %t -> %t", old.SessionAffinityLCP, next.SessionAffinityLCP)
	dst = appendScalar(dst, "routing.session-affinity-use-history: %t -> %t",
		old.SessionAffinityHistoryEnabled(), next.SessionAffinityHistoryEnabled())
	return dst
}

func routingSessionAffinityFailoverEnabled(cfg *config.RoutingConfig) bool {
	if cfg == nil || cfg.SessionAffinityFailover == nil {
		return true
	}
	return *cfg.SessionAffinityFailover
}
