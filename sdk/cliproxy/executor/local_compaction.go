package executor

import (
	"context"
	"strings"

	"github.com/tidwall/gjson"
)

const (
	LocalCompactionPrefix         = "cpa-compact-v1:"
	LocalCompactionResponsePrefix = "resp_ag_compact_"
	LocalCompactionItemPrefix     = "cmp_ag_compact_"
)

func IsLocalCompaction(item gjson.Result) bool {
	return item.Get("type").Str == "compaction" && (strings.HasPrefix(item.Get("id").Str, LocalCompactionItemPrefix) || strings.HasPrefix(item.Get("encrypted_content").Str, LocalCompactionPrefix))
}

// WithoutDownstreamWebsocket keeps cancellation, credential and accounting
// metadata while separating a summary request from the live conversation.
func WithoutDownstreamWebsocket(ctx context.Context) context.Context {
	return context.WithValue(ctx, downstreamWebsocketContextKey{}, false)
}
