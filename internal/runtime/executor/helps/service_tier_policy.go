package helps

import (
	"bytes"
	"context"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

func isServiceTierKey(raw []byte) bool {
	return string(raw) == `"service_tier"` || (bytes.IndexByte(raw, '\\') >= 0 && gjson.ParseBytes(raw).String() == "service_tier")
}

// Read the original client object, including duplicate and escaped keys. A
// malformed selection counts as present, so it cannot opt into default Fast.
func clientTierSelection(input []byte, rule *config.CodexServiceTierRule) (string, bool) {
	if !bytes.Contains(input, []byte("service_tier")) && !bytes.Contains(input, []byte(`\u`)) {
		return "", false
	}
	var value string
	seen := false
	err := visitCodexTopLevelFieldsUntil(bytes.TrimSpace(input), func(key, raw []byte) bool {
		if !isServiceTierKey(key) {
			return true
		}
		if seen {
			value = ""
			return false
		}
		seen = true
		if len(raw) > 128 || len(raw) < 2 || raw[0] != '"' {
			return false
		}
		tier := config.NormalizeCodexServiceTier(gjson.ParseBytes(raw).String())
		switch tier {
		case "priority", "ultrafast", "flex", "auto", "default":
			if rule.AllowsClientTier(tier) {
				value = tier
			}
		}
		return true
	})
	if err != nil {
		return "", true
	}
	return value, seen
}

// SelectServiceTier returns the outbound value and its reason for an explicit
// policy. An empty value means the field is omitted. Inheritance is handled
// by the caller because the legacy pipeline can still rewrite the payload.
func SelectServiceTier(policy string, original, translated []byte, rule *config.CodexServiceTierRule) (string, string) {
	switch policy {
	case config.TierForceFast:
		return "priority", "forced"
	case config.TierForceStandard:
		return "default", "forced"
	}
	tier, present := clientTierSelection(original, rule)
	// A source protocol can express the same preference with another
	// field (for example Claude speed). Never consult the admin payload.
	if !present && len(translated) > 0 && (len(original) == 0 || &original[0] != &translated[0]) {
		tier, present = clientTierSelection(translated, rule)
	}
	switch {
	case tier != "":
		return tier, "client"
	case present:
		return "", "client-filtered"
	case policy == config.TierDefaultFast:
		return "priority", "default-fast"
	default:
		return "", "client-omitted"
	}
}

// ApplyServiceTierPolicy owns only the final outbound tier. An inherited
// policy returns the legacy payload untouched, including admin overrides.
func ApplyServiceTierPolicy(ctx context.Context, cfg *config.Config, a *auth.Auth, model string, original, translated, body []byte, rule *config.CodexServiceTierRule, reporter *UsageReporter) []byte {
	policy, source := auth.ResolveServiceTierPolicy(ctx, cfg, a, model)
	if policy == "" {
		return body
	}
	tier, _ := SelectServiceTier(policy, original, translated, rule)
	if reporter != nil {
		reporter.serviceTierSource = source
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return body
	}
	// Skip rebuilding requests with no tier field. Escaped names and
	// duplicate keys must still be handled as a single logical field.
	if !bytes.Contains(trimmed, []byte("service_tier")) && !bytes.Contains(trimmed, []byte(`\u`)) {
		if tier == "" {
			return body
		}
		out := make([]byte, 0, len(trimmed)+32)
		out = append(out, trimmed[:len(trimmed)-1]...)
		if len(bytes.TrimSpace(trimmed[1:len(trimmed)-1])) > 0 {
			out = append(out, ',')
		}
		out = append(out, `"service_tier":"`...)
		out = append(out, tier...)
		return append(out, '"', '}')
	}
	out := make([]byte, 1, len(trimmed)+32)
	out[0] = '{'
	fields := 0
	err := visitCodexTopLevelFields(trimmed, func(k, v []byte) {
		if !isServiceTierKey(k) {
			out = appendCodexRawJSONField(out, &fields, k, v)
		}
	})
	if err != nil {
		return body
	}
	if tier != "" {
		out = appendCodexRawJSONField(out, &fields, []byte(`"service_tier"`), []byte(`"`+tier+`"`))
	}
	return append(out, '}')
}
