package claude

import (
	"context"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
)

// SignaturePolicy is a snapshot for one translation. Only the caller's opaque
// namespace and the conversation store need to survive between stream events.
type SignaturePolicy struct {
	Enabled bool
	Strict  bool
	caller  string
	store   *cache.Conversations
}

type signaturePolicyKey struct{}

// WithSignaturePolicy binds the service's configuration for the entire attempt.
func WithSignaturePolicy(ctx context.Context, caller string, enabled, strict bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, signaturePolicyKey{}, SignaturePolicy{Enabled: enabled, Strict: strict, caller: caller, store: cache.FromContext(ctx)})
}

// PolicyFromContext preserves the existing standalone translator defaults.
func PolicyFromContext(ctx context.Context) SignaturePolicy {
	if ctx != nil {
		if policy, ok := ctx.Value(signaturePolicyKey{}).(SignaturePolicy); ok {
			return policy
		}
	}
	return SignaturePolicy{Enabled: cache.SignatureCacheEnabled(), Strict: cache.SignatureBypassStrictMode(), store: cache.FromContext(ctx)}
}
