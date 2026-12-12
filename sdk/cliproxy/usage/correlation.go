package usage

import (
	"context"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// CorrelationIDs contains only the values permitted by the collection policy.
// ClientRequestID is independent of the local CPA log ID and upstream failure ID.
type CorrelationIDs = executor.CorrelationIDs

type correlationKey struct{}

func WithCorrelation(ctx context.Context, ids CorrelationIDs) context.Context {
	// A new request may reuse its caller's context. Hide any previous IDs even
	// when collection is off, without allocating for an already empty context.
	if ids == (CorrelationIDs{}) && CorrelationFromContext(ctx) == ids {
		return ctx
	}
	return context.WithValue(ctx, correlationKey{}, ids)
}

func CorrelationFromContext(ctx context.Context) CorrelationIDs {
	if ctx == nil {
		return CorrelationIDs{}
	}
	ids, _ := ctx.Value(correlationKey{}).(CorrelationIDs)
	return ids
}
