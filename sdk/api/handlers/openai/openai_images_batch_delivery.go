package openai

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
)

// All delivery state spans rounds. Each child retains a separate SSE parser.
type webImageBatchDelivery struct {
	stopKeepAlive          func()
	operation              imageOperation
	format                 string
	flusher                http.Flusher
	ticker                 *time.Ticker
	heartbeat              <-chan time.Time
	flushInterval          time.Duration
	minBytes, pendingBytes int
	timer                  *time.Timer
	flushC                 <-chan time.Time
	inputUsageSent         bool
}

func (b *webImageBatch) startDelivery(ctx context.Context, op imageOperation, format string) bool {
	d := &b.delivery
	c, h := b.c, b.h
	d.operation, d.format = op, format
	if !b.req.Stream {
		c.Header("Content-Type", "application/json")
		d.stopKeepAlive = sync.OnceFunc(h.StartNonStreamingKeepAlive(c, ctx))
		return true
	}
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		h.writeImagesError(c, http.StatusInternalServerError, errors.New("streaming not supported"))
		return false
	}
	d.flusher = flusher
	d.stopKeepAlive = func() {}
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Header("Access-Control-Allow-Origin", "*")
	if interval := handlers.StreamingKeepAliveInterval(h.Cfg); interval > 0 {
		d.ticker = time.NewTicker(interval)
		d.heartbeat = d.ticker.C
	}
	if interval := imageStreamFlushInterval(h.Cfg); interval != nil {
		d.flushInterval = *interval
	}
	d.minBytes = imageStreamFlushMinBytes(h.Cfg)
	return true
}

func (d *webImageBatchDelivery) close() {
	if d.ticker != nil {
		d.ticker.Stop()
	}
	if d.timer != nil {
		d.timer.Stop()
	}
	d.stopKeepAlive()
}

func (b *webImageBatch) writeError(msg *interfaces.ErrorMessage) {
	b.delivery.stopKeepAlive()
	if !b.req.Stream {
		b.h.WriteErrorResponse(b.c, msg)
		return
	}
	body, _ := b.h.BuildPublicErrorResponseBody(b.c, msg)
	observeImageResponseWrite(b.c, func() {
		_, _ = fmt.Fprintf(b.c.Writer, "\nevent: error\ndata: %s\n\n", body)
		b.delivery.flusher.Flush()
	})
}

func (d *webImageBatchDelivery) flushPending() {
	if d.pendingBytes > 0 {
		d.flusher.Flush()
		d.pendingBytes = 0
	}
	if d.timer != nil {
		d.timer.Stop()
		d.flushC = nil
	}
}

func (d *webImageBatchDelivery) noteWrite(n int, force bool) {
	d.pendingBytes += max(n, 0)
	if d.pendingBytes == 0 {
		return
	}
	if force || d.flushInterval <= 0 && d.minBytes <= 0 || d.minBytes > 0 && d.pendingBytes >= d.minBytes {
		d.flushPending()
		return
	}
	if d.flushInterval > 0 && d.flushC == nil {
		if d.timer == nil {
			d.timer = time.NewTimer(d.flushInterval)
		} else {
			d.timer.Reset(d.flushInterval)
		}
		d.flushC = d.timer.C
	}
}

func (b *webImageBatch) writeStreamEvent(writer *webImageDeliveryWriter, item *webImageRoundItem, slot *webImageAggregationSlot, event parallelWebImageEvent) {
	d := &b.delivery
	if item.mapper == nil {
		item.mapper = &imageStreamMapper{
			requestContext: event.ctx, operation: d.operation, responseFormat: d.format,
			maxResults: 1, maxBinaryBytes: imageResponseByteLimit(b.snapshot),
			imageIndex: &item.index, attemptIndex: &slot.attempt, projectWebImageErrors: true,
			parser:             imageSSEParser{maxPendingBytes: imageSSEPendingByteLimit(b.snapshot)},
			reserveResultBytes: b.reserve,
			onCompleted:        func() { slot.generated = true; slot.delivered = true; d.inputUsageSent = true },
		}
	}
	m := item.mapper
	m.omitInputUsage = d.inputUsageSent
	before := max(b.c.Writer.Size(), 0)
	observeImageResponseWrite(b.c, func() {
		if event.done {
			m.flush(writer)
		} else {
			m.writeChunk(writer, event.chunk)
		}
	})
	d.noteWrite(b.c.Writer.Size()-before, m.consumeForceFlush() || event.done || slot.delivered)
	if writer.err != nil {
		return
	}
	if err := m.fatalError(); err != nil {
		slot.err = b.processingError(event.ctx, err)
		item.stop()
	}
}

func (b *webImageBatch) finishDelivery(batchCtx context.Context) {
	h, c, slots := b.h, b.c, b.slots
	b.delivery.stopKeepAlive()
	summary := webImageBatchSummary(slots, int(b.retryStarts.Load()))
	if b.req.Stream {
		b.delivery.flushPending()
		if summary.Generated < len(slots) {
			b.writeError(h.RewriteExecutionErrorResponseForContext(batchCtx, handlers.ExecutionErrorMessage(&webImageAggregationError{summary: summary})))
		}
		return
	}
	if summary.Generated == 0 || summary.Generated < len(slots) && !b.snapshot.NAggregationReturnPartial {
		b.writeError(h.RewriteExecutionErrorResponseForContext(batchCtx, handlers.ExecutionErrorMessage(&webImageAggregationError{summary: summary})))
		return
	}
	successful := make([]parallelWebImageResult, 0, summary.Generated)
	for _, slot := range slots {
		if slot.generated {
			successful = append(successful, slot.result)
		}
	}
	summary.Delivered = summary.Generated
	if h.writeWebImageBatch(c, batchCtx, successful, summary, b.writeError) {
		for i := range slots {
			slots[i].delivered = slots[i].generated
		}
	}
}
