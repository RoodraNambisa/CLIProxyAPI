package usage

import (
	"context"
	"strings"
	"sync"
)

type streamDeliveryKey struct{}

// StreamDelivery matches successful terminal writes and winning usage reports
// in stream order. Either side may arrive first.
type StreamDelivery struct {
	mu         sync.Mutex
	finished   bool
	status     int
	confirmed  int
	publishing bool
	pending    []func(int)
}

// WithStreamDelivery starts a fresh scope for one Responses SSE request or
// WebSocket execution. The consumer must call Finish on every exit.
func WithStreamDelivery(ctx context.Context) (context.Context, *StreamDelivery) {
	if ctx == nil {
		ctx = context.Background()
	}
	d := &StreamDelivery{}
	return context.WithValue(ctx, streamDeliveryKey{}, d), d
}

func streamDeliveryFromContext(ctx context.Context) *StreamDelivery {
	if ctx == nil {
		return nil
	}
	d, _ := ctx.Value(streamDeliveryKey{}).(*StreamDelivery)
	return d
}

// ConfirmTerminal acknowledges one successful terminal write without closing
// the execution. A later steering failure cannot change this turn's result.
func (d *StreamDelivery) ConfirmTerminal() {
	if d == nil {
		return
	}
	d.mu.Lock()
	if !d.finished {
		d.confirmed++
	}
	d.drainLocked()
}

// Finish records the first delivery result for unconfirmed reports. Zero means
// success, a positive value is the HTTP error status before client-side rewrites.
func (d *StreamDelivery) Finish(status int) {
	if d == nil {
		return
	}
	d.mu.Lock()
	if !d.finished {
		d.finished, d.status = true, status
	}
	d.drainLocked()
}

func (d *StreamDelivery) report(publish func(int)) {
	d.mu.Lock()
	d.pending = append(d.pending, publish)
	d.drainLocked()
}

// drainLocked releases the lock. One caller publishes in order while other
// callers can register or confirm without waiting for a callback.
func (d *StreamDelivery) drainLocked() {
	if d.publishing {
		d.mu.Unlock()
		return
	}
	for len(d.pending) > 0 && (d.confirmed > 0 || d.finished) {
		status := d.status
		if d.confirmed > 0 {
			d.confirmed--
			status = 0
		}
		publish := d.pending[0]
		d.pending[0] = nil
		d.pending = d.pending[1:]
		if len(d.pending) == 0 {
			d.pending = nil
		}
		d.publishing = true
		d.mu.Unlock()
		publish(status)
		d.mu.Lock()
		d.publishing = false
	}
	d.mu.Unlock()
}

// StreamSuccessPublisher takes ownership of an upstream success and its allocations.
// Only invoking the winning callback registers it for delivery confirmation.
func StreamSuccessPublisher(ctx context.Context, primary Record, auxiliary []Record, upstreamStatus int) func() {
	delivery := streamDeliveryFromContext(ctx)
	if delivery == nil {
		return func() { publishRecords(ctx, primary, auxiliary) }
	}

	// Never retain the request, Gin writer or cancellation tree while waiting.
	snapshot := InheritManager(context.Background(), ctx)
	if meta, ok := RequestMetadataFromContext(ctx); ok {
		snapshot = WithRequestMetadata(snapshot, RequestMetadata{
			APIIdentifier: strings.Clone(meta.APIIdentifier), ClientIP: strings.Clone(meta.ClientIP),
			Method: strings.Clone(meta.Method), Path: strings.Clone(meta.Path),
		})
	}
	// Optional counters can point into a producer's reusable usage buffer.
	if counts := primary.Detail.ModalityTokens.Clone(); counts != nil {
		primary.Detail.ModalityTokens = *counts
	}
	for i := range auxiliary {
		if counts := auxiliary[i].Detail.ModalityTokens.Clone(); counts != nil {
			auxiliary[i].Detail.ModalityTokens = *counts
		}
	}
	publish := func(status int) {
		if status > 0 {
			primary.Failed = true
			if primary.Execution.WSRecovery == WSRecoveryResumed {
				primary.Execution.WSRecovery = WSRecoveryUnset
			}
			primary.StatusCode = status
			primary.UpstreamStatusCode = upstreamStatus
			primary.FailureStage = "delivery"
			primary.ErrorCode = "stream_delivery_failed"
			primary.ErrorMessage = "Response stream delivery failed."
		}
		publishRecords(snapshot, primary, auxiliary)
	}
	return func() { delivery.report(publish) }
}

func publishRecords(ctx context.Context, primary Record, auxiliary []Record) {
	PublishRecord(ctx, primary)
	for i := range auxiliary {
		PublishRecord(ctx, auxiliary[i])
	}
}
