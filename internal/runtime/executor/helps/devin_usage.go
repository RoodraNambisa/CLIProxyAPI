package helps

import "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"

// TotalInputTokens counts the three disjoint prompt, cache read and cache
// write fields from the Connect response.
func (u *DevinUsage) TotalInputTokens() int64 {
	if u == nil {
		return 0
	}
	return sumUsageTokens(u.PromptTokens, u.CachedTokens, u.CacheWriteTokens)
}

// UsageDetail reads the reported model from the wire. The compatibility
// envelope echoes the requested model even if the provider gave no name.
func (u *DevinUsage) UsageDetail() usage.Detail {
	if u == nil {
		return usage.Detail{}
	}
	input := u.TotalInputTokens()
	return usage.Detail{
		ResponseModel:       cleanUsageString(u.ModelName, 512),
		InputTokens:         input,
		OutputTokens:        u.CompletionTokens,
		CachedTokens:        u.CachedTokens,
		CacheCreationTokens: u.CacheWriteTokens,
		TotalTokens:         sumUsageTokens(input, u.CompletionTokens),
	}
}
