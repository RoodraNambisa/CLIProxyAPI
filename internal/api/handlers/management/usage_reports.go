package management

import (
	"context"
	"weak"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// UsageReports exposes only reads. The server binds routes once, but each
// HTTP request captures its own dependencies before it starts work.
type UsageReports struct {
	open func() usageReport
}

func (h *Handler) UsageReports() UsageReports {
	return UsageReports{open: h.usageReport}
}

type usageDirectory interface {
	ManagementAuthCatalogRevision() uint64
	UsageAuthCatalogSnapshot() (uint64, []coreauth.UsageAuthInfo)
	UsageAuthInfoByIndex(string) (coreauth.UsageAuthInfo, bool)
	CredentialPriorityByIndex(string) (int, bool)
}

// Each store, credential directory or configuration change gets fresh caches. A late result can update only the
// cache of the query that started it, never the replacement's cache.
type usageQueryCaches struct {
	// Even a key-only configuration publication changes the set of
	// searchable labels. Do not pin credentials from the old snapshot.
	config     weak.Pointer[config.Config]
	catalog    usageAuthCatalogCache
	pagination usageAuthPaginationCache
}

type usageReport struct {
	config           *config.Config
	stats            *usage.RequestStatistics
	directory        usageDirectory
	caches           *usageQueryCaches
	protectedSources func(context.Context) (func(string) bool, error)
}

func (h *Handler) usageReport() usageReport {
	if h == nil {
		return usageReport{}
	}
	// Lazy publication for direct embedders takes the settings lock. Do it
	// before the handler lock, then read the published pointer under usage.mu.
	_ = h.currentConfig()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.usage.mu.Lock()
	defer h.usage.mu.Unlock()
	cfg := h.settings.published.Load()
	key := weak.Make(cfg)
	if h.usage.views == nil || h.usage.views.config != key {
		h.usage.views = &usageQueryCaches{config: key}
	}
	manager := h.authManager
	caches := h.usage.views
	result := usageReport{config: cfg, stats: h.usage.stats, caches: caches}
	if manager != nil {
		result.directory = manager
		result.protectedSources = func(ctx context.Context) (func(string) bool, error) {
			return caches.catalog.sources.Matcher(ctx, manager)
		}
	}
	return result
}

func (report usageReport) sourceMatcher(ctx context.Context) (func(string) bool, error) {
	if report.protectedSources == nil {
		return nil, ctx.Err()
	}
	return report.protectedSources(ctx)
}
