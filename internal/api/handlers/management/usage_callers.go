package management

import (
	"cmp"
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

type usageCallerFacet struct {
	Value         string `json:"value"`
	Label         string `json:"label"`
	TotalRequests int64  `json:"total_requests"`
}

// A caller label never includes a key prefix or the entire key. Count
// characters so a multibyte suffix cannot reveal a short key.
func usageCallerLabel(api, name string) string {
	name = strings.TrimSpace(name)
	if name != "" && api != "" {
		name = strings.ReplaceAll(name, api, "…")
	}
	key := []rune(api)
	mask := "••••"
	switch {
	case len(key) >= 8:
		mask += string(key[len(key)-4:])
	case len(key) > 4:
		mask += string(key[len(key)-2:])
	}
	if name == "" || name == "…" {
		return mask
	}
	return name + " · " + mask
}

// Use the same statistics store as the detail query, even during a reload.
func (h *Handler) usageCallerLabelsContext(ctx context.Context, stats *usage.RequestStatistics) (map[string]string, error) {
	_, labels, err := h.usageCallers(ctx, stats, usage.TimeRange{})
	return labels, err
}

func (h *Handler) usageCallers(ctx context.Context, stats *usage.RequestStatistics, r usage.TimeRange) (map[string]int64, map[string]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	labels := make(map[string]string)
	maxNameBytes := 0
	if cfg := h.currentConfig(); cfg != nil {
		for _, key := range cfg.APIKeys {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			if api := strings.TrimSpace(key); api != "" {
				labels[api] = ""
			}
		}
		for i := range cfg.APIKeyGroups {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			group := &cfg.APIKeyGroups[i]
			if api := strings.TrimSpace(group.APIKey); api != "" {
				labels[api] = group.Name
				maxNameBytes = max(maxNameBytes, len(group.Name))
			}
		}
	}

	var counts map[string]int64
	var redactOnly map[string]struct{}
	var err error
	if r.IsZero() {
		counts, redactOnly, err = stats.RetainedCallerKeysContext(ctx, maxNameBytes)
	} else {
		counts, redactOnly, err = stats.CallerCountsContext(ctx, r, maxNameBytes)
	}
	if err != nil {
		return nil, nil, err
	}
	for api, count := range counts {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		// Keep a masked label for details without admitting zero-request
		// callers to the picker or counting them as label collisions.
		if count == 0 {
			delete(counts, api)
		}
		if _, configured := labels[api]; configured {
			continue
		}
		// Some older records use an HTTP route as the API dimension.
		// An explicitly configured key always takes precedence.
		if _, path := usage.LegacyRequestRoute(api); path != "" {
			delete(counts, api)
			continue
		}
		labels[api] = ""
	}
	redact, err := usageCallerNoteRedactor(ctx, labels, redactOnly, maxNameBytes)
	if err != nil {
		return nil, nil, err
	}
	var upstream func(string) bool
	if maxNameBytes > 0 {
		upstream, err = h.usageAuthCatalog.sources.Matcher(ctx, h.routingSnapshot().manager)
		if err != nil {
			return nil, nil, err
		}
	}
	seen := make(map[string]int, len(counts))
	for api, name := range labels {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		// Check the original note before a caller replacement can split a key.
		if name != "" && upstream != nil && protectedCallerNote(name, upstream) {
			name = ""
		} else if name != "" && redact != nil {
			name = redact.Replace(name)
		}
		label := usageCallerLabel(api, name)
		labels[api] = label
		if counts[api] > 0 {
			seen[label]++
		}
	}
	// Disambiguate before applying the search term or the suggestion limit.
	for api := range counts {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if label := labels[api]; seen[label] > 1 {
			labels[api] = label + " · #" + admission.KeyID(api)[:8]
		}
	}
	return counts, labels, nil
}

// Only caller notes need substring matching. Their 100-rune limit bounds the
// number of exact fingerprint lookups independently of the credential count.
func protectedCallerNote(name string, match func(string) bool) bool {
	name, err := config.NormalizeAPIKeyName(name)
	if err != nil {
		return true
	}
	for start := range name {
		suffix := name[start:]
		if match(suffix) {
			return true
		}
		for end := range suffix {
			if end != 0 && match(suffix[:end]) {
				return true
			}
		}
	}
	return false
}

// Keep archived and out-of-range keys in the matcher only. Build the
// matcher after releasing the statistics lock, once for all caller notes.
func usageCallerNoteRedactor(ctx context.Context, labels map[string]string, redactOnly map[string]struct{}, maxNameBytes int) (*strings.Replacer, error) {
	if maxNameBytes == 0 {
		return nil, nil
	}
	var keys []string
	for api := range labels {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if api != "" && len(api) <= maxNameBytes {
			keys = append(keys, api)
		}
	}
	for api := range redactOnly {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, known := labels[api]; !known {
			keys = append(keys, api)
		}
	}
	if len(keys) == 0 {
		return nil, nil
	}
	// NewReplacer gives the first matching prefix priority.
	slices.SortFunc(keys, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	replacements := make([]string, 0, len(keys)*2)
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		replacements = append(replacements, key, "…")
	}
	return strings.NewReplacer(replacements...), nil
}

func compareUsageCallers(a, b usageCallerFacet) int {
	if order := cmp.Compare(b.TotalRequests, a.TotalRequests); order != 0 {
		return order
	}
	if order := strings.Compare(a.Label, b.Label); order != 0 {
		return order
	}
	return strings.Compare(a.Value, b.Value)
}

func (h *Handler) usageCallerFacets(c *gin.Context, r usage.TimeRange, query string, limit int) {
	ctx := c.Request.Context()
	if ctx.Err() != nil {
		c.Status(http.StatusRequestTimeout)
		return
	}
	counts, labels, err := h.usageCallers(ctx, h.usageStatisticsSnapshot(), r)
	if err != nil {
		c.Status(http.StatusRequestTimeout)
		return
	}
	search := usage.NewDetailSearch(query)
	items := make([]usageCallerFacet, 0, min(limit, len(counts)))
	total := 0
	for api, count := range counts {
		if ctx.Err() != nil {
			c.Status(http.StatusRequestTimeout)
			return
		}
		id := admission.KeyID(api)
		label := labels[api]
		if search != nil && !search.Match(id) && !search.Match(label) {
			continue
		}
		total++
		// Count every match but retain only the best limit suggestions.
		item := usageCallerFacet{Value: id, Label: label, TotalRequests: count}
		at, _ := slices.BinarySearchFunc(items, item, compareUsageCallers)
		if at >= limit {
			continue
		}
		if len(items) == limit {
			items = items[:limit-1]
		}
		items = slices.Insert(items, at, item)
	}
	if ctx.Err() != nil {
		c.Status(http.StatusRequestTimeout)
		return
	}
	c.Header("Cache-Control", "no-store")
	writeUsageCandidates(c, gin.H{"kind": "caller", "items": items, "total": total}, search != nil)
}
