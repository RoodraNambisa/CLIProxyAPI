package openai

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// One request owns the canonical input, recording and spool files through
// every retry. Only the coordinator mutates slots and writes downstream.
type webImageBatch struct {
	h                      *OpenAIImagesAPIHandler
	c                      *gin.Context
	req                    openAIImageRequest
	raw                    []byte
	imageModel, codexModel string
	ignoreUnsupported      bool
	snapshot               core.ChatGPTWebImageConfigSnapshot
	concurrency            int
	slots                  []webImageAggregationSlot
	accounting             *webImageBatchAccounting
	retryStarts            atomic.Int32
	retained               atomic.Int64
	delivery               webImageBatchDelivery
}

func (b *webImageBatch) cleanup(ctx context.Context) {
	for i := range b.slots {
		r := &b.slots[i].result
		removeWebImageSpool(r.path, r.spoolTracker)
	}
	b.accounting.publish(ctx, b.slots, int(b.retryStarts.Load()))
}

// reserve is called only by the coordinator. Workers can read the retained
// byte count but cannot claim an allocation until their event is accepted.
func (b *webImageBatch) reserve(n int) bool {
	used := int(b.retained.Load())
	if n < 0 || n > imageResponseByteLimit(b.snapshot)-used {
		return false
	}
	b.retained.Store(int64(used + n))
	return true
}

func (b *webImageBatch) processingError(ctx context.Context, err error) *interfaces.ErrorMessage {
	return b.h.RewriteExecutionErrorResponseForContext(ctx, imageConversionErrorMessage(markChatGPTWebImageProcessingError(err, true)))
}

type webImageRoundItem struct {
	index  int
	child  *gin.Context
	stop   context.CancelFunc
	mapper *imageStreamMapper
}

func (b *webImageBatch) runRound(ctx context.Context, cancel context.CancelFunc, pending []int, attempt int) *interfaces.ErrorMessage {
	// Copy Gin contexts before starting workers so the response writer stays
	// exclusively with this goroutine.
	items := make([]webImageRoundItem, len(b.slots))
	for _, index := range pending {
		meta := core.ImageAggregationAttempt{BatchID: b.accounting.batchID, ImageIndex: index, AttemptIndex: attempt, Requested: len(b.slots)}
		childCtx, stop := context.WithCancel(core.WithImageAggregationAttempt(ctx, meta))
		child := b.c.Copy()
		child.Request = b.c.Request.Clone(childCtx)
		items[index] = webImageRoundItem{index: index, child: child, stop: stop}
		b.slots[index].err = nil
		b.slots[index].attempt = attempt
	}
	events := make(chan parallelWebImageEvent)
	var wg sync.WaitGroup
	var next atomic.Int32
	for range min(b.concurrency, len(pending)) {
		wg.Go(func() {
			for ctx.Err() == nil {
				position := int(next.Add(1) - 1)
				if position >= len(pending) {
					return
				}
				index := pending[position]
				b.runItem(ctx, events, &items[index], attempt)
			}
		})
	}
	go func() { wg.Wait(); close(events) }()
	stopErr := b.drainRound(ctx, cancel, events, items)
	for _, index := range pending {
		item := &items[index]
		b.accounting.ensureAttempt(item.child.Request.Context(), index, attempt, b.slots[index].generated, b.slots[index].err)
		item.stop()
	}
	if timeout := b.h.ImageRequestTimeoutResponseForGin(b.c); timeout != nil {
		return timeout
	}
	return stopErr
}

func (b *webImageBatch) runItem(ctx context.Context, events chan<- parallelWebImageEvent, item *webImageRoundItem, attempt int) {
	if attempt > 0 {
		b.retryStarts.Add(1)
	}
	b.accounting.start(item.index, attempt)
	limit := imageResponseByteLimit(b.snapshot)
	remaining := limit - int(b.retained.Load())
	childCtx := item.child.Request.Context()
	if remaining <= 0 {
		sendParallelWebImageEvent(ctx, events, parallelWebImageEvent{index: item.index, ctx: childCtx, err: b.processingError(childCtx, imageResponseBudgetError(limit))})
		return
	}
	snapshot := b.snapshot.Clone()
	snapshot.MaxImageResponseBytes = remaining
	b.executeItem(item, events, snapshot)
}

func (b *webImageBatch) drainRound(ctx context.Context, cancel context.CancelFunc, events <-chan parallelWebImageEvent, items []webImageRoundItem) *interfaces.ErrorMessage {
	var stopErr *interfaces.ErrorMessage
	writer := &webImageDeliveryWriter{ctx: ctx, writer: b.c.Writer}
	// Always drain through channel close. An acknowledged event transfers
	// spool ownership even when the client disconnects at the same time.
	for {
		select {
		case event, ok := <-events:
			if !ok {
				return stopErr
			}
			if err := b.acceptEvent(ctx, writer, &items[event.index], event); err != nil {
				stopErr = err
				cancel()
			}
			if writer.err != nil {
				cancel()
			}
			close(event.ack)
		case <-b.delivery.flushC:
			b.delivery.flushPending()
		case <-b.delivery.heartbeat:
			if ctx.Err() == nil {
				if _, err := writer.Write([]byte(": keep-alive\n\n")); err != nil {
					cancel()
				} else {
					b.delivery.flusher.Flush()
				}
			}
		}
	}
}

func (b *webImageBatch) acceptEvent(ctx context.Context, writer *webImageDeliveryWriter, item *webImageRoundItem, event parallelWebImageEvent) *interfaces.ErrorMessage {
	slot := &b.slots[event.index]
	if event.path != "" {
		if slot.err != nil || slot.generated {
			if slot.result.path != event.path {
				removeWebImageSpool(event.path, event.spoolTracker)
			}
			return nil
		}
		slot.result = parallelWebImageResult{path: event.path, size: event.size, headers: event.headers, metadata: event.metadata, spoolTracker: event.spoolTracker}
	}
	if timeout := b.h.ImageRequestTimeoutResponseForGin(b.c); timeout != nil {
		return timeout
	}
	if ctx.Err() != nil || slot.err != nil || slot.generated {
		return nil
	}
	if event.err != nil {
		slot.err = event.err
		item.stop()
		if webImageBatchStopped(event.err) {
			return event.err
		}
		return nil
	}
	if b.req.Stream {
		b.writeStreamEvent(writer, item, slot, event)
		return nil
	}
	if !b.reserve(event.binaryBytes) {
		slot.err = b.processingError(event.ctx, imageResponseBudgetError(imageResponseByteLimit(b.snapshot)))
		removeWebImageSpool(slot.result.path, slot.result.spoolTracker)
		slot.result = parallelWebImageResult{}
		return nil
	}
	slot.generated = true
	return nil
}
