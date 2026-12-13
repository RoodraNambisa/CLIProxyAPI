package helps

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ApplyCodexPayloadConfig gates client tier selection before administrator rules.
// A rejected client tier must not suppress an administrator's configured default.
func ApplyCodexPayloadConfig(cfg *config.Config, allowClientServiceTier bool, model, protocol string, payload, original []byte, requestedModel string, rules ...*config.CodexServiceTierRule) []byte {
	return ApplyCodexPayloadConfigForSource(cfg, allowClientServiceTier, model, protocol, "", payload, original, requestedModel, rules...)
}

func ApplyCodexPayloadConfigForSource(cfg *config.Config, allowClientServiceTier bool, model, protocol, fromProtocol string, payload, original []byte, requestedModel string, rules ...*config.CodexServiceTierRule) []byte {
	// Most clients send a single translated body. Resolve the tier once if
	// both views refer to exactly the same bytes; payload rules may still
	// require a distinct original when the caller has already edited it.
	if !allowClientServiceTier || len(rules) > 0 && rules[0] != nil {
		apply := func(raw []byte) []byte {
			if len(raw) >= 16<<10 && !util.JSONMayContainAnyField(raw, "service_tier") {
				return raw
			}
			if !allowClientServiceTier {
				return stripCodexClientServiceTier(raw)
			}
			return filterCodexClientServiceTier(raw, rules[0])
		}
		same := len(payload) > 0 && len(payload) == len(original) && &payload[0] == &original[0]
		payload = apply(payload)
		if same {
			original = payload
		} else {
			original = apply(original)
		}
	}
	if cfg == nil || !thinking.MayContainCodexUpdate(payload) {
		return ApplyPayloadConfigWithRoot(cfg, model, protocol, "", payload, original, requestedModel, fromProtocol)
	}
	out, authority := ApplyPayloadConfigWithThinkingAuthority(cfg, model, protocol, "", payload, original, requestedModel, fromProtocol)
	if authority.Effort {
		out = thinking.StripOverriddenCodexEffort(out)
	}
	return out
}

func stripCodexClientServiceTier(payload []byte) []byte {
	// Remove every occurrence so duplicate JSON keys cannot bypass the policy.
	for gjson.GetBytes(payload, "service_tier").Exists() {
		next, err := sjson.DeleteBytes(payload, "service_tier")
		if err != nil || len(next) >= len(payload) {
			break
		}
		payload = next
	}
	return payload
}

// Duplicate selections are treated as invalid rather than allowing parser disagreement.
func filterCodexClientServiceTier(payload []byte, rule *config.CodexServiceTierRule) []byte {
	count := 0
	var tier gjson.Result
	gjson.ParseBytes(payload).ForEach(func(key, value gjson.Result) bool {
		if key.String() == "service_tier" {
			count++
			tier = value
		}
		return true
	})
	if count == 0 {
		return payload
	}
	if count != 1 || tier.Type != gjson.String || !rule.AllowsClientTier(tier.String()) {
		return stripCodexClientServiceTier(payload)
	}
	normalized := config.NormalizeCodexServiceTier(tier.String())
	if normalized != tier.String() {
		payload, _ = sjson.SetBytes(payload, "service_tier", normalized)
	}
	return payload
}
