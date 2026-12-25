package auth

import (
	"context"
	"net/http"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type streamEnd uint8

const (
	streamInterrupted streamEnd = iota
	streamExhausted
	streamConfirmed
	streamFailed
)

// A single goroutine owns the delivery state. Upstream termination and lease
// release are separate events: cleanup must never append a second outcome.
type streamDelivery struct {
	attempt        *streamAttempt
	feedback       streamFeedback
	output         chan core.StreamChunk
	runtimeDone    <-chan struct{}
	hasImageBudget bool
	rewriter       *StreamRewriter
	observer       *StreamRewriter
	end            streamEnd
	failure        core.StreamChunk
}

func (m *Manager) wrapStreamResult(
	a *streamAttempt, headers http.Header, buffered []core.StreamChunk, remaining <-chan core.StreamChunk,
	alias OAuthModelAliasResult, onDone func() bool,
) *core.StreamResult {
	if a.resultCtx == nil {
		a.resultCtx = context.Background()
	}
	resultCtx := a.resultCtx
	finishReservation := a.opts.AuthRequestSlot.TransferReservation()
	releaseLogical := retainLogicalStream(resultCtx)
	out := make(chan core.StreamChunk, core.StreamBufferSize)
	releaseProducer := claimResultPersistenceProducer(resultCtx)
	go func() {
		defer releaseLogical()
		defer finishManagedLogical(resultCtx)
		finishAdmission := finishReservation
		defer func() {
			if finishAdmission != nil {
				finishAdmission()
			}
		}()
		defer releaseProducer()
		defer close(out)
		d := streamDelivery{attempt: a, feedback: m, output: out}
		if a.ctx != nil {
			d.runtimeDone = a.ctx.Done()
			d.hasImageBudget = core.ImageRequestBudgetFromContext(a.ctx) != nil
		}
		if a.bodies != nil {
			defer a.bodies.close()
		}
		d.rewriter = m.streamRewriter(a, alias)
		if guard := a.opts.ResponseGuard; guard != nil {
			if _, active := guard.Snapshot(); active {
				d.observer = NewStreamRewriter(StreamRewriteOptions{StrictModelFields: true, OnModel: func(model string) { guard.SetClientModel(model, false, 0) }})
			}
		}
		d.forward(buffered, remaining)
		if a.bodies != nil {
			a.opts.OriginalRequest = a.bodies.feedbackBody()
		}
		terminal := d.finish(onDone)
		a.opts.OriginalRequest = nil
		if terminal.Err == nil {
			return
		}
		publishErrorResponseSourceMetadata(a.opts.Metadata, errorResponseSourceForAuth(a.auth, a.provider))
		if core.IsImageRequestTimeout(terminal.Err) || isRuntimeAuthInstanceRetiredError(terminal.Err) {
			// Free this attempt's concurrency reservation even if all buffered
			// payloads are still waiting for a slow consumer.
			finishAdmission()
			finishAdmission = nil
			sendStreamInterruption(resultCtx, out, terminal)
			return
		}
		enqueueTerminalStreamChunk(resultCtx, out, terminal)
	}()
	return &core.StreamResult{Headers: headers, Chunks: out}
}

func (d *streamDelivery) forward(buffered []core.StreamChunk, remaining <-chan core.StreamChunk) {
	for _, chunk := range buffered {
		if !d.emit(chunk) {
			discardStreamChunks(d.attempt.resultCtx, remaining)
			return
		}
	}
	for {
		chunk, ok, interrupted := d.receive(remaining)
		if interrupted {
			discardStreamChunks(d.attempt.resultCtx, remaining)
			return
		}
		if !ok {
			if d.flush() {
				d.end = streamExhausted
			}
			return
		}
		if !d.emit(chunk) {
			discardStreamChunks(d.attempt.resultCtx, remaining)
			return
		}
	}
}

// Prefer a ready frame, including a terminal queued before retirement.
func (d *streamDelivery) receive(in <-chan core.StreamChunk) (chunk core.StreamChunk, ok, interrupted bool) {
	select {
	case chunk, ok = <-in:
		return chunk, ok, false
	default:
	}
	select {
	case <-d.attempt.resultCtx.Done():
		return chunk, false, true
	case <-d.runtimeDone:
		select {
		case chunk, ok = <-in:
			return chunk, ok, false
		default:
			return chunk, false, true
		}
	case chunk, ok = <-in:
		return chunk, ok, false
	}
}

func (d *streamDelivery) emit(chunk core.StreamChunk) bool {
	// The budget binding is immutable for this attempt. A text stream
	// only needs the cancellation cause once the runtime context is done.
	if d.hasImageBudget || (d.attempt.ctx != nil && d.attempt.ctx.Err() != nil) {
		chunk.Err = core.ImageRequestContextError(d.attempt.ctx, chunk.Err)
	}
	if chunk.Err != nil {
		d.end, d.failure = streamFailed, chunk
		return false
	}
	if core.IsSuccessfulStreamTerminalChunk(chunk) {
		if d.flush() {
			d.end = streamConfirmed
		}
		return false
	}
	if len(chunk.Payload) > 0 {
		chunk.Payload = rewriteForceMappedStreamChunk(d.rewriter, chunk.Payload)
		if len(chunk.Payload) == 0 {
			return true
		}
	}
	return d.send(chunk)
}

func (d *streamDelivery) flush() bool {
	tail := finishForceMappedStreamChunks(d.rewriter)
	return len(tail) == 0 || d.send(core.StreamChunk{Payload: tail})
}

func (d *streamDelivery) send(chunk core.StreamChunk) bool {
	done := d.attempt.resultCtx.Done()
	select {
	case <-done:
		return false
	case d.output <- chunk:
	default:
		// A producer may be canceled independently of the caller. In particular,
		// a configured image deadline must interrupt a full downstream buffer.
		select {
		case <-done:
			return false
		case <-d.runtimeDone:
			if runtimeAuthInstanceRetiredContext(d.attempt.ctx) || core.ImageRequestContextError(d.attempt.ctx, nil) != nil {
				return false
			}
			// A producer may finish before its buffered payloads are consumed.
			// Unrelated cancellation cannot turn those bytes into a truncated reply.
			select {
			case <-done:
				return false
			case d.output <- chunk:
			}
		case d.output <- chunk:
		}
	}
	if d.observer != nil {
		_ = d.observer.RewriteChunk(chunk.Payload)
	}
	return true
}

// Capture the first terminal state before releasing the runtime lease. A
// deadline observed only while releasing an already finished stream is late.
func (d *streamDelivery) finish(release func() bool) core.StreamChunk {
	a := d.attempt
	canceled := a.ctx != nil && a.ctx.Err() != nil
	if d.end != streamConfirmed && d.end != streamFailed {
		if timeout := core.ImageRequestContextError(a.ctx, nil); timeout != nil {
			d.end = streamFailed
			d.failure = core.StreamChunk{Err: timeout}
		}
	}
	if d.end == streamFailed {
		d.failure.Err = d.feedback.recordStreamFailure(a, d.failure.Err)
		if core.IsImageRequestTimeout(d.failure.Err) {
			d.failure.Payload = nil
			d.failure.Err = withAuthErrorResponseSource(d.failure.Err, a.auth, a.provider)
			a.opts.UsageOutcome.FinalizeFailure()
		}
	}
	retired := release != nil && release()
	if d.end == streamFailed {
		return d.failure
	}
	if retired || runtimeAuthInstanceRetiredContext(a.ctx) {
		if d.end != streamConfirmed {
			return core.StreamChunk{Err: runtimeAuthInstanceRetiredError()}
		}
	} else if d.end != streamInterrupted && !canceled && a.resultCtx.Err() == nil {
		d.feedback.recordStreamSuccess(a)
	}
	return core.StreamChunk{}
}

// Give a connected reader a bounded opportunity to observe a local error after
// already queued bytes. A missing reader cannot keep the producer alive.
func sendStreamInterruption(ctx context.Context, out chan core.StreamChunk, chunk core.StreamChunk) {
	select {
	case out <- chunk:
		return
	default:
	}
	timer := time.NewTimer(streamDiscardDrainTimeout)
	defer timer.Stop()
	select {
	case out <- chunk:
	case <-ctx.Done():
	case <-timer.C:
	}
}
