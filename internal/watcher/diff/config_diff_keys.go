package diff

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// A provider count change replaces the entire per-index comparison. For equal
// counts, keep the original field order of each provider in the reload log.
func appendGeminiKeyChanges(dst []string, provider string, old, next []config.GeminiKey) []string {
	if len(old) != len(next) {
		return append(dst, provider+"-api-key count: "+strconv.Itoa(len(old))+" -> "+strconv.Itoa(len(next)))
	}
	for i := range old {
		o, n := &old[i], &next[i]
		key := keyLabel{provider, i}
		dst = key.appendPolicy(dst,
			keyPolicy{o.Weight, o.RequestRetry, o.RequestScopedErrors},
			keyPolicy{n.Weight, n.RequestRetry, n.RequestScopedErrors})
		dst = key.appendEndpoints(dst,
			keyEndpoints{o.BaseURL, o.ProxyURL, o.Prefix},
			keyEndpoints{n.BaseURL, n.ProxyURL, n.Prefix})
		dst = key.appendAPIKey(dst, o.APIKey, n.APIKey)
		dst = key.appendHeaders(dst, o.Headers, n.Headers)
		dst = key.appendModels(dst,
			modelListSummary(SummarizeGeminiModels(o.Models)),
			modelListSummary(SummarizeGeminiModels(n.Models)),
			o.ExcludedModels, n.ExcludedModels)
	}
	return dst
}

func appendClaudeKeyChanges(dst []string, old, next []config.ClaudeKey) []string {
	if len(old) != len(next) {
		return append(dst, fmt.Sprintf("claude-api-key count: %d -> %d", len(old), len(next)))
	}
	for i := range old {
		o, n := &old[i], &next[i]
		key := keyLabel{"claude", i}
		dst = key.appendPolicy(dst,
			keyPolicy{o.Weight, o.RequestRetry, o.RequestScopedErrors},
			keyPolicy{n.Weight, n.RequestRetry, n.RequestScopedErrors})
		dst = key.appendEndpoints(dst,
			keyEndpoints{o.BaseURL, o.ProxyURL, o.Prefix},
			keyEndpoints{n.BaseURL, n.ProxyURL, n.Prefix})
		dst = key.appendAPIKey(dst, o.APIKey, n.APIKey)
		dst = key.appendHeaders(dst, o.Headers, n.Headers)
		dst = key.appendModels(dst,
			modelListSummary(SummarizeClaudeModels(o.Models)),
			modelListSummary(SummarizeClaudeModels(n.Models)),
			o.ExcludedModels, n.ExcludedModels)
		if o.Cloak == nil || n.Cloak == nil {
			continue
		}
		if strings.TrimSpace(o.Cloak.Mode) != strings.TrimSpace(n.Cloak.Mode) {
			dst = append(dst, fmt.Sprintf("claude[%d].cloak.mode: %s -> %s", i, o.Cloak.Mode, n.Cloak.Mode))
		}
		if o.Cloak.StrictMode != n.Cloak.StrictMode {
			dst = append(dst, fmt.Sprintf("claude[%d].cloak.strict-mode: %t -> %t", i, o.Cloak.StrictMode, n.Cloak.StrictMode))
		}
		if len(o.Cloak.SensitiveWords) != len(n.Cloak.SensitiveWords) {
			dst = append(dst, fmt.Sprintf("claude[%d].cloak.sensitive-words: %d -> %d", i, len(o.Cloak.SensitiveWords), len(n.Cloak.SensitiveWords)))
		}
	}
	return dst
}

func appendCodexKeyChanges(dst []string, old, next []config.CodexKey) []string {
	if len(old) != len(next) {
		return append(dst, fmt.Sprintf("codex-api-key count: %d -> %d", len(old), len(next)))
	}
	for i := range old {
		o, n := &old[i], &next[i]
		key := keyLabel{"codex", i}
		dst = key.appendPolicy(dst,
			keyPolicy{o.Weight, o.RequestRetry, o.RequestScopedErrors},
			keyPolicy{n.Weight, n.RequestRetry, n.RequestScopedErrors})
		dst = key.appendEndpoints(dst,
			keyEndpoints{o.BaseURL, o.ProxyURL, o.Prefix},
			keyEndpoints{n.BaseURL, n.ProxyURL, n.Prefix})
		if o.Websockets != n.Websockets {
			dst = append(dst, fmt.Sprintf("codex[%d].websockets: %t -> %t", i, o.Websockets, n.Websockets))
		}
		if !reflect.DeepEqual(o.DisableImageGeneration, n.DisableImageGeneration) {
			dst = append(dst, fmt.Sprintf("codex[%d].disable-image-generation changed", i))
		}
		if o.AlphaSearch != n.AlphaSearch {
			dst = append(dst, fmt.Sprintf("codex[%d].alpha-search: %t -> %t", i, o.AlphaSearch, n.AlphaSearch))
		}
		dst = key.appendAPIKey(dst, o.APIKey, n.APIKey)
		dst = key.appendHeaders(dst, o.Headers, n.Headers)
		dst = key.appendModels(dst,
			modelListSummary(SummarizeCodexModels(o.Models)),
			modelListSummary(SummarizeCodexModels(n.Models)),
			o.ExcludedModels, n.ExcludedModels)
	}
	return dst
}

func appendVertexKeyChanges(dst []string, old, next []config.VertexCompatKey) []string {
	if len(old) != len(next) {
		return append(dst, fmt.Sprintf("vertex-api-key count: %d -> %d", len(old), len(next)))
	}
	for i := range old {
		o, n := &old[i], &next[i]
		key := keyLabel{"vertex", i}
		dst = key.appendPolicy(dst,
			keyPolicy{o.Weight, o.RequestRetry, o.RequestScopedErrors},
			keyPolicy{n.Weight, n.RequestRetry, n.RequestScopedErrors})
		dst = key.appendEndpoints(dst,
			keyEndpoints{o.BaseURL, o.ProxyURL, o.Prefix},
			keyEndpoints{n.BaseURL, n.ProxyURL, n.Prefix})
		dst = key.appendAPIKey(dst, o.APIKey, n.APIKey)
		dst = key.appendModels(dst,
			modelListSummary(SummarizeVertexModels(o.Models)),
			modelListSummary(SummarizeVertexModels(n.Models)),
			o.ExcludedModels, n.ExcludedModels)
		dst = key.appendHeaders(dst, o.Headers, n.Headers)
	}
	return dst
}

// Avoid building a formatted label for every unchanged key.
type keyLabel struct {
	provider string
	index    int
}

func (key keyLabel) updated(field string) string {
	return key.provider + "[" + strconv.Itoa(key.index) + "]." + field + ": updated"
}

func (key keyLabel) changed(field, old, next string) string {
	return key.provider + "[" + strconv.Itoa(key.index) + "]." + field + ": " + old + " -> " + next
}

type keyPolicy struct {
	weight, requestRetry *int
	requestScopedErrors  []config.RequestScopedErrorRule
}

func (key keyLabel) appendPolicy(dst []string, old, next keyPolicy) []string {
	if !reflect.DeepEqual(old.weight, next.weight) {
		dst = append(dst, key.updated("weight"))
	}
	if !reflect.DeepEqual(old.requestRetry, next.requestRetry) {
		dst = append(dst, key.updated("request-retry"))
	}
	if !reflect.DeepEqual(old.requestScopedErrors, next.requestScopedErrors) {
		dst = append(dst, key.updated("request-scoped-errors"))
	}
	return dst
}

type keyEndpoints struct {
	baseURL, proxyURL, prefix string
}

func (key keyLabel) appendEndpoints(dst []string, old, next keyEndpoints) []string {
	// Paths and user info affect change detection, but never appear in the log.
	if strings.TrimSpace(old.baseURL) != strings.TrimSpace(next.baseURL) {
		dst = append(dst, key.changed("base-url", formatURL(old.baseURL), formatURL(next.baseURL)))
	}
	if strings.TrimSpace(old.proxyURL) != strings.TrimSpace(next.proxyURL) {
		dst = append(dst, key.changed("proxy-url", formatProxyURL(old.proxyURL), formatProxyURL(next.proxyURL)))
	}
	oldPrefix, newPrefix := strings.TrimSpace(old.prefix), strings.TrimSpace(next.prefix)
	if oldPrefix != newPrefix {
		dst = append(dst, key.changed("prefix", oldPrefix, newPrefix))
	}
	return dst
}

func (key keyLabel) appendAPIKey(dst []string, old, next string) []string {
	if strings.TrimSpace(old) != strings.TrimSpace(next) {
		dst = append(dst, key.updated("api-key"))
	}
	return dst
}

func (key keyLabel) appendHeaders(dst []string, old, next map[string]string) []string {
	if !equalStringMap(old, next) {
		dst = append(dst, key.updated("headers"))
	}
	return dst
}

// Each provider keeps its own model normalization and hashing rules.
type modelListSummary struct {
	hash  string
	count int
}

func (key keyLabel) appendModels(dst []string, old, next modelListSummary, oldExcluded, newExcluded []string) []string {
	if old.hash != next.hash {
		dst = append(dst, key.modelUpdate("models", old.count, next.count))
	}
	before, after := SummarizeExcludedModels(oldExcluded), SummarizeExcludedModels(newExcluded)
	if before.hash != after.hash {
		dst = append(dst, key.modelUpdate("excluded-models", before.count, after.count))
	}
	return dst
}

func (key keyLabel) modelUpdate(field string, before, after int) string {
	return key.provider + "[" + strconv.Itoa(key.index) + "]." + field +
		": updated (" + strconv.Itoa(before) + " -> " + strconv.Itoa(after) + " entries)"
}
