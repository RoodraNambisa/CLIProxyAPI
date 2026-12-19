package helps

import (
	"context"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/googleultra"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// MonthlyRetryAfter only runs for a confirmed monthly limit without a retry hint.
// Snapshot the proxy and static headers here so a shared lookup never retains
// the original request context or reads a caller's mutable credential.
func (c *GoogleUltraUsageCache) MonthlyRetryAfter(ctx context.Context, cfg *config.Config, a *auth.Auth, usageURL, accessToken string) *time.Duration {
	if ctx == nil || ctx.Err() != nil || a == nil || cfg == nil || accessToken == "" {
		return nil
	}
	credential, _ := a.Metadata["refresh_token"].(string)
	if strings.TrimSpace(credential) == "" {
		credential = accessToken
	}
	key := GoogleUltraUsageCacheKey(a.ID, usageURL, credential)
	client := NewProxyAwareHTTPClient(ctx, cfg, a, 0)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	headers := googleUltraUsageHeaders(a.Attributes, accessToken, strings.TrimSpace(cfg.GoogleUltra.ClientVersion))
	quota, ok := c.Lookup(ctx, key, func(flightCtx context.Context) (GoogleUltraUsageQuota, bool, bool) {
		return fetchGoogleUltraUsage(flightCtx, client, usageURL, headers)
	})
	if ctx.Err() != nil {
		return nil
	}
	if ok {
		if !quota.Exhausted() {
			return nil
		}
		if quota.HasResetTime {
			return GoogleUltraQuotaRetryAfter(quota.ResetAt, time.Now())
		}
	}
	// Older credentials can carry quota signals in their serialized metadata.
	return GoogleUltraQuotaSignalRetryAfter(googleUltraSignals(a.Metadata["quota_signals"]), time.Now())
}

func googleUltraSignals(raw any) map[string]string {
	switch values := raw.(type) {
	case map[string]string:
		return values
	case map[string]any:
		signals := make(map[string]string)
		for _, key := range []string{"monthly_quota_remaining_percent", "monthly_quota_reset_at", "reset_time"} {
			if value, exists := values[key]; exists {
				s, ok := value.(string)
				if !ok {
					return nil
				}
				signals[key] = s
			}
		}
		return signals
	}
	return nil
}

func googleUltraUsageHeaders(attrs map[string]string, token, version string) http.Header {
	req := &http.Request{Header: make(http.Header)}
	util.ApplyCustomHeadersFromAttrs(req, attrs)
	h := req.Header
	for k := range h {
		if strings.HasPrefix(h.Get(k), "$") {
			h.Del(k)
		}
	}
	for _, k := range []string{"X-Goog-Api-Key", "X-Goog-User-Project", "DPoP", "Host", "Api-Revision", "Content-Type"} {
		h.Del(k)
	}
	h.Set("Authorization", "Bearer "+token)
	h.Set("Accept", "application/json")
	h.Set("User-Agent", version)
	h.Set("X-Goog-Api-Client", version)
	return h
}

func fetchGoogleUltraUsage(ctx context.Context, client *http.Client, url string, headers http.Header) (GoogleUltraUsageQuota, bool, bool) {
	req, errReq := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if errReq != nil {
		return GoogleUltraUsageQuota{}, false, false
	}
	req.Header = headers
	resp, errDo := client.Do(req)
	if errDo != nil {
		return GoogleUltraUsageQuota{}, false, false
	}
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			log.Debug("google-ultra: could not close monthly usage response")
		}
	}()
	switch resp.StatusCode {
	case http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound:
		return GoogleUltraUsageQuota{}, false, true
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return GoogleUltraUsageQuota{}, false, false
	}
	data, errRead := io.ReadAll(io.LimitReader(resp.Body, googleultra.MaxTokenResponseBytes+1))
	if errRead != nil || len(data) > googleultra.MaxTokenResponseBytes {
		return GoogleUltraUsageQuota{}, false, false
	}
	quota, ok := ParseGoogleUltraUsageQuota(data)
	return quota, ok, !ok
}
