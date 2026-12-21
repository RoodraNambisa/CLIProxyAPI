package configaccess

import (
	"sync/atomic"
	"time"

	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
)

func noteAPIKeyUse(counter *atomic.Int64, now time.Time) {
	if counter == nil {
		return
	}
	stamp := now.UnixNano()
	for previous := counter.Load(); previous < stamp; previous = counter.Load() {
		if counter.CompareAndSwap(previous, stamp) {
			return
		}
	}
}

// APIKeyLastUsed queries only the manager currently serving this instance.
// An earlier provider may still serve an in-flight request after removal.
func APIKeyLastUsed(manager *sdkaccess.Manager, keys []string) map[string]string {
	result := make(map[string]string, len(keys))
	p := configured(manager.Providers())
	if p == nil {
		return result
	}
	for _, key := range keys {
		if policy, ok := p.keys[key]; ok {
			if stamp := policy.used.Load(); stamp > 0 {
				result[key] = time.Unix(0, stamp).UTC().Format(time.RFC3339Nano)
			}
		}
	}
	return result
}
