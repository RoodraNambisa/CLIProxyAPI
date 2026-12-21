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

// SetUsageRestoreStatusProvider registers the service-owned restore snapshot provider.
func (h *Handler) SetUsageRestoreStatusProvider(provider func() usage.RestoreRuntimeSnapshot) {
	h.usage.mu.Lock()
	defer h.usage.mu.Unlock()
	h.usage.restoreStatus = provider
}

func (h *Handler) usageStatisticsSnapshot() *usage.RequestStatistics {
	if h == nil {
		return nil
	}
	h.usage.mu.RLock()
	defer h.usage.mu.RUnlock()
	return h.usage.stats
}

// A clear or prune can outlive the request or run through an external
// callback. Resolve its dependencies once, never from a replacement handler.
type usageHistoryOperation struct {
	stats         *usage.RequestStatistics
	dispatcher    *coreusage.Manager
	path          string
	restoreStatus func() usage.RestoreRuntimeSnapshot
	pruneRunner   usagePruneRunner
}

func (h *Handler) usageHistory(cfg *config.Config) usageHistoryOperation {
	if h == nil {
		return usageHistoryOperation{}
	}
	h.usage.mu.RLock()
	owner := h.usage.owner
	history := usageHistoryOperation{
		stats:         h.usage.stats,
		restoreStatus: h.usage.restoreStatus,
		pruneRunner:   h.usage.pruneRunner,
	}
	h.usage.mu.RUnlock()
	history.dispatcher = owner.Dispatcher()
	history.path = owner.FilePath(cfg)
	return history
}

func (op usageHistoryOperation) restore() usage.RestoreRuntimeSnapshot {
	if op.restoreStatus == nil {
		return usage.RestoreRuntimeSnapshot{Status: "unavailable"}
	}
	return op.restoreStatus()
}
