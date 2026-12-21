package management

import (
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

// usageManagement owns the reporting dependencies. The catalog and pagination
// caches synchronize their own snapshots. Neither callbacks nor statistics
// queries run under mu.
type usageManagement struct {
	mu            sync.RWMutex
	stats         *usage.RequestStatistics
	restoreStatus func() usage.RestoreRuntimeSnapshot
	pruneRunner   usagePruneRunner
	catalog       usageAuthCatalogCache
	pagination    usageAuthPaginationCache
}

// SetUsageStatistics allows replacing the usage statistics reference.
func (h *Handler) SetUsageStatistics(stats *usage.RequestStatistics) {
	if h == nil {
		return
	}
	h.usage.mu.Lock()
	h.usage.stats = stats
	h.usage.mu.Unlock()
}

func (h *Handler) usageStatisticsFilePath() string {
	if h == nil {
		return usage.StatisticsFilePath(nil)
	}
	authDir := ""
	if cfg := h.currentConfig(); cfg != nil {
		authDir = cfg.AuthDir
	}
	return usage.StatisticsFilePath(&config.Config{AuthDir: authDir})
}

// SetUsageRestoreStatusProvider registers the service-owned restore snapshot provider.
func (h *Handler) SetUsageRestoreStatusProvider(provider func() usage.RestoreRuntimeSnapshot) {
	h.usage.mu.Lock()
	defer h.usage.mu.Unlock()
	h.usage.restoreStatus = provider
}

func (h *Handler) usageRestoreStatusSnapshot() usage.RestoreRuntimeSnapshot {
	if h == nil {
		return usage.RestoreRuntimeSnapshot{Status: "unavailable"}
	}
	h.usage.mu.RLock()
	provider := h.usage.restoreStatus
	h.usage.mu.RUnlock()
	if provider == nil {
		return usage.RestoreRuntimeSnapshot{Status: "unavailable"}
	}
	return provider()
}

func (h *Handler) usageStatisticsSnapshot() *usage.RequestStatistics {
	if h == nil {
		return nil
	}
	h.usage.mu.RLock()
	stats := h.usage.stats
	h.usage.mu.RUnlock()
	return stats
}
