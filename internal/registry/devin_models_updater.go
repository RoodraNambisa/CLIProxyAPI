package registry

import (
	"context"
	"sync"
	"time"
)

var devinUpdaterOnce sync.Once
var devinNeededOnce sync.Once
var devinNeeded = make(chan struct{})

// EnableDevinDiscovery avoids extra background requests without a Devin account.
func EnableDevinDiscovery() { devinNeededOnce.Do(func() { close(devinNeeded) }) }

func devinDiscoveryEnabled() bool {
	select {
	case <-devinNeeded:
		return true
	default:
		return false
	}
}

var devinModelsURLs = []string{
	"https://raw.githubusercontent.com/router-for-me/models/refs/heads/main/devin_models.json",
	"https://models.router-for.me/devin_models.json",
}

// StartDevinModelsUpdater starts a background updater that fetches the
// Devin model catalog immediately and refreshes it every 3 hours.
// Safe to call multiple times; only one updater runs.
func StartDevinModelsUpdater(ctx context.Context) {
	devinUpdaterOnce.Do(func() {
		modelCatalogs.Lock()
		if modelCatalogs.sources.Devin != "" {
			EnableDevinDiscovery()
		}
		modelCatalogs.Unlock()
		go func() {
			select {
			case <-ctx.Done():
				return
			case <-devinNeeded:
			}
			ticker := time.NewTicker(3 * time.Hour)
			defer ticker.Stop()
			for {
				tryRefreshDevinModels(ctx, "Devin models")
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	})
}

func tryRefreshDevinModels(ctx context.Context, label string) {
	modelCatalogs.refresh(ctx, devinCatalog, label)
}
