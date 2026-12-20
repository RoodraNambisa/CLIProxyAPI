package management

import (
	"context"
	"io"
	"math"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

// A request owns one matcher for all of its display fields. Never put the
// caller keys into the credential catalog or return them as search labels.
type usageIdentityRedactor struct {
	keys     *strings.Replacer
	shortest int
	ellipsis bool
	upstream func(string) bool
}

// Build before taking a statistics read lock. Archive-only and auxiliary
// callers protect text even when they have no selectable requests.
func (h *Handler) usageIdentityRedactor(ctx context.Context, stats *usage.RequestStatistics) (*usageIdentityRedactor, error) {
	retained, keys, err := stats.RetainedCallerKeysContext(ctx, math.MaxInt)
	if err != nil {
		return nil, err
	}
	if keys == nil {
		keys = make(map[string]struct{}, len(retained))
	}
	shortest := math.MaxInt
	for api := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, path := usage.LegacyRequestRoute(api); path != "" || api == "" {
			delete(keys, api)
			continue
		}
		shortest = min(shortest, len(api))
	}
	add := func(api string) {
		if api != "" {
			keys[api] = struct{}{}
			shortest = min(shortest, len(api))
		}
	}
	for api := range retained {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, path := usage.LegacyRequestRoute(api); path == "" {
			add(api)
		}
	}
	// A configured key wins over a route-shaped historical API dimension.
	if cfg := h.currentConfig(); cfg != nil {
		for _, key := range cfg.APIKeys {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			add(strings.TrimSpace(key))
		}
		for i := range cfg.APIKeyGroups {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			add(strings.TrimSpace(cfg.APIKeyGroups[i].APIKey))
		}
	}
	upstream, err := h.usageAuthCatalog.sources.Matcher(ctx, h.routingSnapshot().manager)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 && upstream == nil {
		return nil, ctx.Err()
	}
	r := &usageIdentityRedactor{shortest: shortest, upstream: upstream}
	if len(keys) == 0 {
		return r, ctx.Err()
	}
	matcher, err := usageCallerNoteRedactor(ctx, nil, keys, math.MaxInt)
	if err != nil {
		return nil, err
	}
	// strings.Replacer builds its trie lazily. Compile it here, outside
	// any read lock held by the caller of contains.
	_, _ = matcher.WriteString(io.Discard, "")
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	_, r.ellipsis = keys["…"]
	r.keys = matcher
	return r, nil
}

func (r *usageIdentityRedactor) contains(value string) bool {
	if r == nil || value == "" {
		return false
	}
	if r.upstream != nil && r.upstream(value) {
		return true
	}
	if r.keys == nil || len(value) < r.shortest {
		return false
	}
	// The note matcher replaces every key with one ellipsis. For normal
	// keys any replacement shortens the text, so no output copy is needed.
	if r.shortest > len("…") {
		n, _ := r.keys.WriteString(io.Discard, value)
		return n < len(value)
	}
	return r.ellipsis && strings.Contains(value, "…") || r.keys.Replace(value) != value
}

// Only edit a private projection. A withheld account must not be recovered
// from the historical source on a retry or a later search.
func (r *usageIdentityRedactor) redact(info *usageAuthInfo) {
	if r == nil {
		return
	}
	for _, field := range [...]*string{
		&info.ID, &info.Name, &info.Provider, &info.Label, &info.Status,
		&info.ConfigID, &info.ParentID, &info.ParentName, &info.Account, &info.Email,
	} {
		if r.contains(*field) {
			if field == &info.Account || field == &info.Email {
				info.SourceWithheld = true
			}
			*field = ""
		}
	}
}

func (h *Handler) usageAuthForResponse(ctx context.Context, stats *usage.RequestStatistics, index string) (usageAuthInfo, bool, error) {
	info, current := h.usageAuthInfoByAuthIndex(index)
	if !current {
		return usageAuthInfo{}, false, nil
	}
	r, err := h.usageIdentityRedactor(ctx, stats)
	if err != nil {
		return usageAuthInfo{}, false, err
	}
	r.redact(&info)
	return info, true, nil
}
