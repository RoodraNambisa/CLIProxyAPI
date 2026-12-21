package cache

import (
	"context"
	"crypto/sha256"
	"strings"
)

// Conversations belongs to one embedded service and survives executor reloads.
// Standalone calls without an owner use an independent compatibility cache.
type Conversations struct {
	antigravity *replayWindow[[][]byte]
	xai         *replayWindow[[][]byte]
	signatures  *replayWindow[string]
}

func NewConversations() *Conversations {
	return &Conversations{
		antigravity: newReplayWindow[[][]byte](AntigravityReasoningReplayCacheTTL, AntigravityReasoningReplayCacheMaxEntries, AntigravityReasoningReplayCacheMaxTotalBytes),
		xai:         newReplayWindow[[][]byte](XAIReasoningReplayCacheTTL, XAIReasoningReplayCacheMaxEntries, XAIReasoningReplayCacheMaxTotalBytes),
		signatures:  newReplayWindow[string](SignatureCacheTTL, 10240, 64<<20),
	}
}

func (c *Conversations) Close() {
	if c == nil {
		return
	}
	c.antigravity.reset(true)
	c.xai.reset(true)
	c.signatures.reset(true)
}

var standalone = NewConversations()

type conversationsKey struct{}

func WithConversations(ctx context.Context, c *Conversations) context.Context {
	if c == nil || FromContext(ctx) == c {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, conversationsKey{}, c)
}

// FromContext is safe to capture in a deferred completion. It retains only
// cache state and never a request, credential, manager or HTTP connection.
func FromContext(ctx context.Context) *Conversations {
	if ctx != nil {
		if c, ok := ctx.Value(conversationsKey{}).(*Conversations); ok && c != nil {
			return c
		}
	}
	return standalone
}

func sessionKeyFor(model, session string) replayKey {
	return replayKey{cacheKeyPart(strings.TrimSpace(model)), cacheKeyPart(strings.TrimSpace(session))}
}

// Session IDs may be supplied by a client. Bound stored key sizes without
// conflating a literal ID with a digest.
func cacheKeyPart(value string) string {
	if len(value) <= 512 && !strings.HasPrefix(value, "\x00") {
		return value
	}
	digest := sha256.Sum256([]byte(value))
	return "\x00" + string(digest[:])
}
