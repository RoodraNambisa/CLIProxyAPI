package management

import (
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// usageManagement owns the reporting dependencies. The catalog and pagination
// caches synchronize their own snapshots. Neither callbacks nor statistics
// queries run under mu.
type usageManagement struct {
	owner         *usage.Runtime
	mu            sync.RWMutex
	stats         *usage.RequestStatistics
	restoreStatus func() usage.RestoreRuntimeSnapshot
	pruneRunner   usagePruneRunner
	catalog       usageAuthCatalogCache
	pagination    usageAuthPaginationCache
}

// SetUsageRuntime atomically binds a statistics store and its input queue.
func (h *Handler) SetUsageRuntime(owner *usage.Runtime) {
	if h == nil {
		return
	}
	h.usage.mu.Lock()
	h.usage.stats = owner.Statistics()
	h.usage.owner = owner
	h.usage.mu.Unlock()
}

// SetUsageStatistics installs a store in the shared compatibility scope.
// Service-owned stores must be paired with their dispatcher via SetUsageRuntime.
func (h *Handler) SetUsageStatistics(stats *usage.RequestStatistics) {
	if h == nil {
		return
	}
	h.usage.mu.Lock()
	h.usage.stats = stats
	h.usage.owner = nil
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
	h.usage.mu.RLock()
	owner := h.usage.owner
	h.usage.mu.RUnlock()
	return owner.FilePath(&config.Config{AuthDir: authDir})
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
	stats, _ := h.usageSnapshot()
	return stats
}

func (h *Handler) usageSnapshot() (*usage.RequestStatistics, *coreusage.Manager) {
	if h == nil {
		return nil, nil
	}
	h.usage.mu.RLock()
	stats, owner := h.usage.stats, h.usage.owner
	h.usage.mu.RUnlock()
	return stats, owner.Dispatcher()
}
