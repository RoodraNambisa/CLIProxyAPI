package openai

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	helps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

type imageMeterKey struct {
	model, authID, authIndex string
	attempt                  int
}

func imageUsageKey(r usage.Record) imageMeterKey {
	return imageMeterKey{r.Model, r.AuthID, r.AuthIndex, r.ImageAggregation.AttemptIndex}
}

// Retain only the last primary record per bounded slot, never image bytes.
type webImageBatchAccounting struct {
	startedAttempts []uint8
	seenAttempts    []uint8

	mu             sync.Mutex
	last           []usage.Record
	metered        []imageMeterKey
	seen           []bool
	started        []bool
	startedAt      time.Time
	batchID, model string
}

func newWebImageBatchAccounting(n int, id, model string) *webImageBatchAccounting {
	return &webImageBatchAccounting{last: make([]usage.Record, n), metered: make([]imageMeterKey, n), startedAttempts: make([]uint8, n), seenAttempts: make([]uint8, n), seen: make([]bool, n), started: make([]bool, n), startedAt: time.Now(), batchID: id, model: model}
}
func (a *webImageBatchAccounting) observe(r usage.Record) {
	i := r.ImageAggregation.ImageIndex
	a.mu.Lock()
	defer a.mu.Unlock()
	if i < 0 || i >= len(a.last) || r.ImageAggregation.BatchID != a.batchID {
		return
	}
	// A Web image tool may publish output as auxiliary usage. It counts
	// towards coverage but must never replace the slot's primary outcome.
	if r.Model != "" && (r.Detail.InputTokens > 0 || r.Detail.OutputTokens > 0) && r.ImageAggregation.AttemptIndex >= a.metered[i].attempt {
		key := imageUsageKey(r)
		if !r.Auxiliary || !a.seen[i] || r.ImageAggregation.AttemptIndex > a.last[i].ImageAggregation.AttemptIndex || key == imageUsageKey(a.last[i]) {
			a.metered[i] = key
		}
	}
	if r.Auxiliary {
		return
	}
	if !a.seen[i] || r.ImageAggregation.AttemptIndex >= a.last[i].ImageAggregation.AttemptIndex {
		a.seenAttempts[i] |= 1 << r.ImageAggregation.AttemptIndex
		a.last[i] = r
		a.seen[i] = true
	}
}
func (a *webImageBatchAccounting) start(i, attempt int) {
	a.mu.Lock()
	a.started[i] = true
	a.startedAttempts[i] |= 1 << attempt
	a.mu.Unlock()
}
func (a *webImageBatchAccounting) publish(ctx context.Context, slots []webImageAggregationSlot, retries int) {
	summary := webImageBatchSummary(slots, retries)
	a.mu.Lock()
	last := append([]usage.Record(nil), a.last...)
	for i := range last {
		last[i].ImageAggregation.Metered = a.seen[i] && a.metered[i].model != "" && a.metered[i] == imageUsageKey(last[i])
	}
	started := append([]bool(nil), a.started...)
	a.mu.Unlock()
	for i, slot := range slots {
		record := last[i]
		if record.Provider == "" {
			record = usage.Record{Provider: "chatgpt-web", Model: a.model, APIKey: helps.APIKeyFromContext(ctx), Stream: usage.StreamFromContext(ctx)}
		}
		record.RequestedAt = a.startedAt
		record.Latency = time.Since(a.startedAt)
		record.TTFT = 0
		record.FirstPacketLatency = 0
		originalCode, originalStage := record.ErrorCode, record.FailureStage
		if slot.err != nil {
			originalCode = webImageErrorCode(slot.err)
			var staged interface{ ChatGPTWebFailureStage() string }
			if errors.As(slot.err.Error, &staged) {
				originalStage = staged.ChatGPTWebFailureStage()
			}
		}
		record.ImageAggregation = usage.ImageAggregation{Role: "delivery", BatchID: a.batchID, ImageIndex: i, AttemptIndex: slot.attempt, Requested: len(slots), Generated: summary.Generated, Delivered: summary.Delivered, RetryAttempts: retries, Executed: started[i], Metered: record.ImageAggregation.Metered && record.ImageAggregation.AttemptIndex == slot.attempt, OriginalCode: originalCode, OriginalStage: originalStage}
		record.Detail = usage.Detail{}
		record.Auxiliary = false
		record.Failed = !slot.delivered
		record.RequestID = logging.GetRequestID(ctx)
		record.ErrorMessage = ""
		record.ErrorResponse = ""
		record.ErrorCode = ""
		record.ErrorType = ""
		record.FailureStage = ""
		record.StatusCode = 200
		record.UpstreamStatusCode = 0
		record.UpstreamRequestID = ""
		if record.Failed {
			record.StatusCode = 502
			record.FailureStage = "aggregation"
			record.ErrorType = "server_error"
			record.ErrorCode = "image_aggregation_incomplete"
			record.ErrorMessage = "The requested image was not delivered."
			if slot.generated {
				record.ErrorCode = "image_aggregation_discarded"
				record.ErrorMessage = "The image was generated but the batch could not be delivered."
			} else if !started[i] {
				record.ErrorCode = "image_aggregation_not_executed"
			}
			if ctx.Err() != nil {
				record.StatusCode = 499
			}
			if core.IsImageRequestTimeout(core.ImageRequestContextError(ctx, nil)) {
				record.ErrorCode = "image_request_timeout"
			}
		}
		usage.PublishRecord(ctx, record)
	}
}

// Selection and local conversion errors may never instantiate an executor usage
// reporter. Preserve a zero-token attempt without inventing upstream consumption.
func (a *webImageBatchAccounting) ensureAttempt(ctx context.Context, index, attempt int, generated bool, msg *interfaces.ErrorMessage) {
	a.mu.Lock()
	missing := a.startedAttempts[index]&(1<<attempt) != 0 && a.seenAttempts[index]&(1<<attempt) == 0
	a.mu.Unlock()
	if !missing {
		return
	}
	record := usage.Record{Provider: "chatgpt-web", Model: a.model, APIKey: helps.APIKeyFromContext(ctx), RequestedAt: a.startedAt, Latency: time.Since(a.startedAt), Stream: usage.StreamFromContext(ctx), Failed: !generated, RequestID: logging.GetRequestID(ctx)}
	if record.Failed {
		record.ErrorCode = webImageErrorCode(msg)
		record.FailureStage = "aggregation"
		record.StatusCode = 502
		if msg != nil {
			record.StatusCode = msg.StatusCode
			var staged interface{ ChatGPTWebFailureStage() string }
			if errors.As(msg.Error, &staged) {
				record.FailureStage = staged.ChatGPTWebFailureStage()
			}
		}
	}
	usage.PublishRecord(ctx, record)
}
