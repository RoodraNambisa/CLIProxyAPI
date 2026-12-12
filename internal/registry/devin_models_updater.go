package registry

import (
	"context"
	"io"
	"net/http"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

var devinUpdaterOnce sync.Once
var devinNeededOnce sync.Once
var devinNeeded = make(chan struct{})

// EnableDevinDiscovery avoids extra background requests without a Devin account.
func EnableDevinDiscovery() { devinNeededOnce.Do(func() { close(devinNeeded) }) }

const maxDevinModelsSize = 8 << 20

var devinModelsURLs = []string{
	"https://raw.githubusercontent.com/router-for-me/models/refs/heads/main/devin_models.json",
	"https://models.router-for.me/devin_models.json",
}

// StartDevinModelsUpdater starts a background updater that fetches the
// Devin model catalog immediately and refreshes it every 3 hours.
// Safe to call multiple times; only one updater runs.
func StartDevinModelsUpdater(ctx context.Context) {
	devinUpdaterOnce.Do(func() {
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
	data, sourceURL := fetchDevinModelsFromRemote(ctx)
	if data == nil {
		log.Warnf("%s: fetch failed from all URLs, keeping current data (embedded or cached fallback)", label)
		return
	}

	changed, err := loadDevinModelsFromBytes(data, sourceURL)
	if err != nil {
		log.Warnf("%s: fetched catalog rejected, keeping current data: %v", label, err)
		return
	}
	if !changed {
		log.Infof("%s completed from %s, no changes detected", label, sourceURL)
		return
	}
	notifyModelRefresh([]string{"devin"})
}

func fetchDevinModelsFromRemote(ctx context.Context) ([]byte, string) {
	for _, source := range devinModelsURLs {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, source, nil)
		if err != nil {
			continue
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			continue
		}
		data, errRead := io.ReadAll(io.LimitReader(resp.Body, maxDevinModelsSize+1))
		if errClose := resp.Body.Close(); errClose != nil {
			log.Debug("failed to close Devin catalog")
		}
		if resp.StatusCode != 200 || errRead != nil || len(data) > maxDevinModelsSize {
			continue
		}
		if _, errValidate := ValidateDevinModelsJSON(data); errValidate == nil {
			return data, source
		}
		if ctx.Err() != nil {
			break
		}
	}
	return nil, ""
}
