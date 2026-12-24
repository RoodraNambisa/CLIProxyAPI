package session

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/tidwall/gjson"
)

// PromptCacheIdentity reads only the explicit request-envelope cache key.
// A digest preserves exact string equality without retaining or logging the key.
func PromptCacheIdentity(payload []byte) string {
	return Resolver{}.PromptCacheIdentity(payload)
}

// PromptCacheIdentity hashes the exact key after resolving known aliases.
func (r Resolver) PromptCacheIdentity(payload []byte) string {
	return r.promptCacheIdentity(gjson.GetBytes(payload, "prompt_cache_key"))
}

func (r Resolver) promptCacheIdentity(value gjson.Result) string {
	if value.Type != gjson.String || value.Str == "" {
		return ""
	}
	digest := sha256.Sum256([]byte(r.Canonical(value.Str)))
	return "cache:" + hex.EncodeToString(digest[:])
}
