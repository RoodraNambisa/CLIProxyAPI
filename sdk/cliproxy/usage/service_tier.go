package usage

import (
	"context"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
)

// PayloadServiceTier is shared by the original client and final upstream snapshots.
// An omitted tier is not evidence that the provider applied a particular default.
func PayloadServiceTier(payload []byte) string {
	if !util.JSONMayContainAnyField(payload, "service_tier") {
		return ""
	}
	for _, path := range []string{"service_tier", "request.service_tier", "interaction.service_tier"} {
		node := gjson.GetBytes(payload, path)
		if node.Type == gjson.String {
			if tier := strings.TrimSpace(node.Str); tier != "" && len(tier) <= 128 {
				return strings.Clone(tier)
			}
		}
	}
	return ""
}

// ClientServiceTier distinguishes an absent selection from an explicit "default".
// ServiceTierFromContext retains the original fallback for direct SDK consumers.
func ClientServiceTier(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	tier, _ := ctx.Value(serviceTierContextKey{}).(string)
	return tier
}
