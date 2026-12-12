package usage

import "context"

// CorrelationIDs contains only the values permitted by the collection policy.
// ClientRequestID is independent of the local CPA log ID and upstream failure ID.
type CorrelationIDs struct {
	SessionID       string `json:"session_id,omitempty"`
	ParentSessionID string `json:"parent_session_id,omitempty"`
	ClientRequestID string `json:"client_request_id,omitempty"`
}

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
