package auth

import "context"

// CodexMultiAgentV2RequestSetting exposes the scalar policy captured at logical
// request entry. Executors still validate the original client identity.
func CodexMultiAgentV2RequestSetting(ctx context.Context) (bool, bool) {
	if policy := routingPolicyFromContext(ctx); policy != nil {
		return policy.codexOptimizeMultiAgentV2, true
	}
	return false, false
}
