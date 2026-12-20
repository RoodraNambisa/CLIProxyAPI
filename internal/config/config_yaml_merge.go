package config

import (
	"strings"

	"gopkg.in/yaml.v3"
)

// mergeMappingPreserve merges keys from src into dst mapping node while preserving
// key order and comments of existing keys in dst. New keys are only added if their
// value is non-zero and not a known default to avoid polluting the config with defaults.
func mergeMappingPreserve(dst, src *yaml.Node, path ...[]string) {
	var currentPath []string
	if len(path) > 0 {
		currentPath = path[0]
	}

	if dst == nil || src == nil {
		return
	}
	if dst.Kind != yaml.MappingNode || src.Kind != yaml.MappingNode {
		// If kinds do not match, prefer replacing dst with src semantics in-place
		// but keep dst node object to preserve any attached comments at the parent level.
		copyNodeShallow(dst, src)
		return
	}
	for i := 0; i+1 < len(src.Content); i += 2 {
		sk := src.Content[i]
		sv := src.Content[i+1]
		idx := findMapKeyIndex(dst, sk.Value)
		childPath := appendPath(currentPath, sk.Value)
		if idx >= 0 {
			// Merge into existing value node (always update, even to zero values)
			dv := dst.Content[idx+1]
			mergeNodePreserve(dv, sv, childPath)
		} else {
			// New key: only add if value is non-zero and not a known default
			candidate := deepCopyNode(sv)
			pruneKnownDefaultsInNewNode(childPath, candidate)
			if isKnownDefaultValue(childPath, candidate) {
				continue
			}
			dst.Content = append(dst.Content, deepCopyNode(sk), candidate)
		}
	}
	pruneReplacementFields(dst, src, currentPath)
	if len(currentPath) > 0 && currentPath[0] == "usage-billing" {
		if len(currentPath) == 1 {
			for _, k := range []string{"priorities", "credentials"} {
				pruneMappingToGeneratedKeys(dst, src, k)
			}
		}
		if len(currentPath) == 1 || len(currentPath) == 3 {
			for _, k := range []string{"long-context", "accelerated"} {
				if findMapKeyIndex(src, k) < 0 {
					removeMapKey(dst, k)
				}
			}
		}
	}
	if len(currentPath) == 1 && currentPath[0] == "routing" && findMapKeyIndex(src, "service-tier-policy") < 0 {
		removeMapKey(dst, "service-tier-policy")
	}
	if (len(currentPath) == 1 && (currentPath[0] == "codex-api-key" || currentPath[0] == "openai-compatibility")) ||
		(len(currentPath) == 2 && currentPath[0] == "openai-compatibility" && currentPath[1] == "api-key-entries") {
		pruneMappingToGeneratedKeys(dst, src, "service-tier-models")
	}
	if isCredentialPoolPath(currentPath) {
		for _, key := range []string{"enabled", "idle-conn-timeout", "max-idle-conns-per-host"} {
			if findMapKeyIndex(src, key) < 0 {
				removeMapKey(dst, key)
			}
		}
	}
	if len(currentPath) == 1 && currentPath[0] == "response-compression" && findMapKeyIndex(src, "min-bytes") < 0 {
		removeMapKey(dst, "min-bytes")
	}
	if len(currentPath) == 1 && currentPath[0] == "codex" {
		for _, key := range []string{"websocket-compression", "upstream-request-compression-min-bytes"} {
			if findMapKeyIndex(src, key) < 0 {
				removeMapKey(dst, key)
			}
		}
	}
	if strings.Join(currentPath, ".") == "images.chatgpt-web" {
		pruneMappingToGeneratedKeys(dst, src, "model-output-formats")
		if findMapKeyIndex(src, "gif-aspect-ratio-max-error-percent") < 0 {
			removeMapKey(dst, "gif-aspect-ratio-max-error-percent")
		}
	} else if strings.Join(currentPath, ".") == "chatgpt-web.image-usage" {
		pruneMappingToGeneratedKeys(dst, src, "model-profiles")
	} else if strings.Join(currentPath, ".") == "routing.priority-overrides.codex" {
		pruneMissingCredentialYAMLKeys(dst, src, currentPath)
	} else if isCodexResponseGuardYAMLPath(currentPath) {
		pruneMissingResponseGuardKeys(dst, src)
	} else if isCodexStateRuleYAMLPath(currentPath) {
		// Clearing an override must restore inheritance while retaining unknown extensions.
		pruneMissingCredentialYAMLKeys(dst, src, currentPath)
	} else if len(currentPath) == 2 && currentPath[0] == "codex" && currentPath[1] == "state-override" {
		if findMapKeyIndex(src, "rules") < 0 {
			removeMapKey(dst, "rules")
		}
		pruneMissingCodexStateStrategy(dst, src)
	} else if len(currentPath) >= 3 && currentPath[0] == "codex" && currentPath[1] == "state-override" && currentPath[2] == "model-overrides" {
		pruneMissingCredentialYAMLKeys(dst, src, currentPath)
	}
}

// mergeNodePreserve merges src into dst for scalars, mappings and sequences while
// reusing destination nodes to keep comments and anchors. For sequences, it updates
// in-place by index.
func mergeNodePreserve(dst, src *yaml.Node, path ...[]string) {
	var currentPath []string
	if len(path) > 0 {
		currentPath = path[0]
	}

	if dst == nil || src == nil {
		return
	}
	switch src.Kind {
	case yaml.MappingNode:
		if dst.Kind != yaml.MappingNode {
			copyNodeShallow(dst, src)
		}
		mergeMappingPreserve(dst, src, currentPath)
	case yaml.SequenceNode:
		// Preserve explicit null style if dst was null and src is empty sequence
		if dst.Kind == yaml.ScalarNode && dst.Tag == "!!null" && len(src.Content) == 0 && !isCodexStateRuleYAMLPath(currentPath) {
			// Keep as null to preserve original style
			return
		}
		if dst.Kind != yaml.SequenceNode {
			dst.Kind = yaml.SequenceNode
			dst.Tag = "!!seq"
			dst.Content = nil
		}
		reorderSequenceForMerge(dst, src, currentPath)
		// Update elements in place
		minContent := len(dst.Content)
		if len(src.Content) < minContent {
			minContent = len(src.Content)
		}
		for i := 0; i < minContent; i++ {
			if dst.Content[i] == nil {
				dst.Content[i] = deepCopyNode(src.Content[i])
				continue
			}
			mergeNodePreserve(dst.Content[i], src.Content[i], currentPath)
			if dst.Content[i] != nil && src.Content[i] != nil &&
				dst.Content[i].Kind == yaml.MappingNode && src.Content[i].Kind == yaml.MappingNode {
				pruneMissingCredentialYAMLKeys(dst.Content[i], src.Content[i], currentPath)
			}
		}
		// Append any extra items from src
		for i := len(dst.Content); i < len(src.Content); i++ {
			dst.Content = append(dst.Content, deepCopyNode(src.Content[i]))
		}
		// Truncate if dst has extra items not in src
		if len(src.Content) < len(dst.Content) {
			dst.Content = dst.Content[:len(src.Content)]
		}
	case yaml.ScalarNode, yaml.AliasNode:
		// For scalars, update Tag and Value but keep Style from dst to preserve quoting
		dst.Kind = src.Kind
		dst.Tag = src.Tag
		dst.Value = src.Value
		// Keep dst.Style as-is intentionally
	case 0:
		// Unknown/empty kind; do nothing
	default:
		// Fallback: replace shallowly
		copyNodeShallow(dst, src)
	}
}

// findMapKeyIndex returns the index of key node in dst mapping (index of key, not value).
// Returns -1 when not found.
func findMapKeyIndex(mapNode *yaml.Node, key string) int {
	if mapNode == nil || mapNode.Kind != yaml.MappingNode {
		return -1
	}
	for i := 0; i+1 < len(mapNode.Content); i += 2 {
		if mapNode.Content[i] != nil && mapNode.Content[i].Value == key {
			return i
		}
	}
	return -1
}

// appendPath appends a key to the path, returning a new slice to avoid modifying the original.
func appendPath(path []string, key string) []string {
	if len(path) == 0 {
		return []string{key}
	}
	newPath := make([]string, len(path)+1)
	copy(newPath, path)
	newPath[len(path)] = key
	return newPath
}

// isKnownDefaultValue returns true if the given node at the specified path
// represents a known default value that should not be written to the config file.
// This prevents non-zero defaults from polluting the config.
func isKnownDefaultValue(path []string, node *yaml.Node) bool {
	if len(path) >= 3 && path[0] == "payload" && path[1] == "replace" && path[2] == "replacements" {
		return false
	}
	if isCredentialPoolPath(path) || len(path) > 1 && isCredentialPoolPath(path[:len(path)-1]) {
		return false
	}
	if preservesCodexStateRuleYAMLValue(path, node) {
		return false
	}
	fullPath := strings.Join(path, ".")
	if strings.HasPrefix(fullPath, "model-level-cooling.") || fullPath == "model-level-cooling" && node != nil && len(node.Content) > 0 {
		return false
	}
	if fullPath == "response-compression.min-bytes" || fullPath == "codex.websocket-compression" || fullPath == "codex.upstream-request-compression-min-bytes" ||
		fullPath == "response-compression" && findMapKeyIndex(node, "min-bytes") >= 0 ||
		fullPath == "codex" && (findMapKeyIndex(node, "websocket-compression") >= 0 || findMapKeyIndex(node, "upstream-request-compression-min-bytes") >= 0) {
		return false
	}
	if preservesBillingOverride(path, node) {
		return false
	}
	if fullPath == "management-ui" || strings.HasPrefix(fullPath, "management-ui.") {
		// Explicit false hides a panel; omission keeps it visible.
		return false
	}
	if preservesRoutingOverride(path, fullPath, node) {
		return false
	}
	if fullPath == "codex.identity-confuse-require-session-affinity" || fullPath == "codex.identity-confuse-restore-response" {
		return false
	}
	if fullPath == "codex" && (findMapKeyIndex(node, "identity-confuse-require-session-affinity") >= 0 || findMapKeyIndex(node, "identity-confuse-restore-response") >= 0) {
		return false
	}
	if fullPath == "images.chatgpt-web.gif-aspect-ratio-max-error-percent" && node != nil && (node.Tag == "!!float" || node.Tag == "!!int") {
		return false
	}
	if preservesExplicitChatGPTWebValue(fullPath, node) {
		return false
	}
	if (fullPath == "routing.session-affinity-use-history" || fullPath == "routing.session-affinity-failover") && node != nil && node.Tag == "!!bool" {
		// Both settings are enabled when omitted.
		return node.Value == "true"
	}
	if node != nil && node.Kind == yaml.ScalarNode && node.Tag == "!!int" {
		switch fullPath {
		case "openai-compatibility.api-key-entries.priority":
			// A nil priority follows the channel. Zero selects priority zero.
			return false
		case "gemini-api-key.weight", "interactions-api-key.weight", "claude-api-key.weight",
			"codex-api-key.weight", "meta-api-key.weight", "xai-api-key.weight", "vertex-api-key.weight", "openai-compatibility.api-key-entries.weight":
			// An explicit zero excludes this credential only in weighted routing.
			return false
		case "gemini-api-key.request-retry", "interactions-api-key.request-retry", "claude-api-key.request-retry",
			"codex-api-key.request-retry", "meta-api-key.request-retry", "xai-api-key.request-retry", "vertex-api-key.request-retry", "openai-compatibility.request-retry":
			// An explicit zero disables extra rounds instead of inheriting the global limit.
			return false
		}
	}
	// First check if it's a zero value
	if isZeroValueNode(node) {
		return true
	}

	// Match known non-zero defaults by exact dotted path.
	if len(path) == 0 {
		return false
	}

	// Check string defaults
	if node.Kind == yaml.ScalarNode && node.Tag == "!!str" {
		switch fullPath {
		case "chatgpt-web.image-usage.estimation-profile":
			return node.Value == ChatGPTWebImageUsageByModel
		case "pprof.addr":
			return node.Value == DefaultPprofAddr
		case "remote-management.panel-github-repository":
			return node.Value == DefaultPanelGitHubRepository
		case "routing.strategy":
			return node.Value == "round-robin"
		}
	}

	// Check integer defaults
	if node.Kind == yaml.ScalarNode && node.Tag == "!!int" {
		switch fullPath {
		case "error-logs-max-files":
			return node.Value == "10"
		case "routing.per-auth-request-window-minutes":
			return node.Value == "1"
		}
	}

	return false
}

func preservesBillingOverride(path []string, node *yaml.Node) bool {
	// An explicit false can override an inherited true, even on a first save.
	if len(path) > 0 && path[0] == "usage-billing" && node != nil && (len(path) > 1 || len(node.Content) > 0) {
		return true
	}
	// The presence of a model, even with three zero prices, overrides the
	// catalog. Keep its enclosing maps only if there are actual custom entries.
	if len(path) > 0 && path[0] == "usage-pricing" && node != nil {
		if len(path) == 1 {
			idx := findMapKeyIndex(node, "models")
			if idx >= 0 && len(node.Content[idx+1].Content) > 0 {
				return true
			}
		} else if path[1] == "models" && (len(path) > 2 || len(node.Content) > 0) {
			return true
		}
	}
	return false
}

func preservesRoutingOverride(path []string, fullPath string, node *yaml.Node) bool {
	// Overrides are sparse in the typed representation. A present scalar
	// (including false or zero) overrides the parent. Preserve the queue
	// object as well: its zero value explicitly turns off inherited waiting.
	if len(path) > 2 && path[0] == "routing" && path[1] == "priority-overrides" {
		if path[2] == "codex" || path[2] == "queue" || node != nil && node.Kind == yaml.ScalarNode {
			return true
		}
	}
	if fullPath == "routing.priority-overrides" && node != nil && node.Kind == yaml.SequenceNode && len(node.Content) > 0 {
		return true
	}
	if node != nil && node.Kind == yaml.SequenceNode && len(node.Content) > 0 {
		switch fullPath {
		case "api-key-groups.allowed-priorities", "api-key-groups.excluded-priorities":
			// A list containing only priority zero is still an access restriction.
			return true
		}
	}
	if fullPath == "routing" && node != nil && node.Kind == yaml.MappingNode {
		for _, key := range []string{"session-affinity-use-history", "session-affinity-failover"} {
			if index := findMapKeyIndex(node, key); index >= 0 {
				value := node.Content[index+1]
				if value != nil && value.Tag == "!!bool" && value.Value == "false" {
					return true
				}
			}
		}
		if index := findMapKeyIndex(node, "priority-overrides"); index >= 0 {
			value := node.Content[index+1]
			if value != nil && value.Kind == yaml.SequenceNode && len(value.Content) > 0 {
				return true
			}
		}
	}
	return false
}

func preservesExplicitChatGPTWebValue(fullPath string, node *yaml.Node) bool {
	if fullPath == "chatgpt-web.sentinel.go-vm-compatibility" || strings.HasPrefix(fullPath, "chatgpt-web.sentinel.go-vm-compatibility.") {
		return true
	}
	if node == nil {
		return false
	}
	switch fullPath {
	case "chatgpt-web":
		for _, key := range []string{
			"api798-auto-login-enabled",
			"auto-relogin-max-retries",
			"auto-relogin-jitter-percent",
			"force-session-refresh-on-import",
			"import",
			"timezone",
			"timezone-offset-minutes",
			"estimate-token-usage",
			"tls-trust-anchors-enabled",
			"usage-cache",
			"image-usage",
			"login-proxy",
			"account-info",
			"sentinel",
		} {
			if index := findMapKeyIndex(node, key); index >= 0 && index+1 < len(node.Content) &&
				preservesExplicitChatGPTWebValue("chatgpt-web."+key, node.Content[index+1]) {
				return true
			}
		}
		return false
	case "chatgpt-web.auto-relogin-max-retries",
		"chatgpt-web.auto-relogin-jitter-percent",
		"chatgpt-web.force-session-refresh-on-import",
		"chatgpt-web.api798-auto-login-enabled",
		"chatgpt-web.timezone",
		"chatgpt-web.timezone-offset-minutes":
		return true
	case "chatgpt-web.estimate-token-usage", "chatgpt-web.tls-trust-anchors-enabled":
		return node.Kind == yaml.ScalarNode && node.Tag == "!!bool"
	case "chatgpt-web.import":
		return node.Kind == yaml.MappingNode && len(node.Content) > 0
	case "chatgpt-web.import.workers",
		"chatgpt-web.import.validate-models-after-upload",
		"chatgpt-web.import.refresh-account-info-after-upload":
		return true
	case "chatgpt-web.image-usage":
		return node.Kind == yaml.MappingNode && len(node.Content) > 0
	case "chatgpt-web.image-usage.auto-output-quality":
		return true
	case "chatgpt-web.image-usage.fallback-usage":
		return node.Kind == yaml.MappingNode && len(node.Content) > 0
	case "chatgpt-web.image-usage.fallback-usage.enabled",
		"chatgpt-web.image-usage.fallback-usage.input-text-tokens",
		"chatgpt-web.image-usage.fallback-usage.input-image-tokens",
		"chatgpt-web.image-usage.fallback-usage.output-text-tokens",
		"chatgpt-web.image-usage.fallback-usage.output-image-tokens":
		return true
	case "chatgpt-web.login-proxy":
		return node.Kind == yaml.MappingNode && len(node.Content) > 0
	case "chatgpt-web.login-proxy.enabled",
		"chatgpt-web.login-proxy.url-template",
		"chatgpt-web.login-proxy.placeholder-charset",
		"chatgpt-web.login-proxy.rotate-on-retry",
		"chatgpt-web.login-proxy.request-attempts",
		"chatgpt-web.login-proxy.flow-attempts",
		"chatgpt-web.login-proxy.retry-delay-milliseconds",
		"chatgpt-web.login-proxy.acquisition-timeout-seconds":
		return true
	case "chatgpt-web.usage-cache.enabled",
		"chatgpt-web.usage-cache.disk-threshold-mb",
		"chatgpt-web.usage-cache.max-disk-size-mb",
		"chatgpt-web.usage-cache.resource-guard-enabled",
		"chatgpt-web.usage-cache.min-available-disk-mb",
		"chatgpt-web.usage-cache.max-filesystem-used-percent":
		return true
	case "chatgpt-web.account-info":
		return node.Kind == yaml.MappingNode && len(node.Content) > 0
	case "chatgpt-web.account-info.auto-refresh-enabled",
		"chatgpt-web.account-info.diagnostics-enabled",
		"chatgpt-web.account-info.refresh-workers",
		"chatgpt-web.account-info.refresh-queue-size",
		"chatgpt-web.account-info.refresh-ttl-minutes",
		"chatgpt-web.account-info.periodic-refresh-minutes",
		"chatgpt-web.account-info.recovery-jitter-seconds",
		"chatgpt-web.account-info.max-retries":
		return true
	case "chatgpt-web.sentinel":
		return node.Kind == yaml.MappingNode && len(node.Content) > 0
	case "chatgpt-web.sentinel.sdk-runtime-enabled",
		"chatgpt-web.sentinel.sdk-workers",
		"chatgpt-web.sentinel.sdk-queue-size",
		"chatgpt-web.sentinel.sdk-cache-versions":
		return true
	default:
		return false
	}
}
