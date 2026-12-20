package executor

import (
	"context"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Keep partial delivery separate from a successful completion. All transport
// adapters end the current turn on either, but only completions may populate
// a reasoning cache or become the parent of another incremental request.
type xaiResponseEvents struct {
	byIndex  map[int64][]byte
	fallback [][]byte
}

type xaiResponseEvent struct {
	kind string
	data []byte
}

func (event xaiResponseEvent) terminal() bool {
	return event.kind == "response.completed" || event.kind == "response.incomplete"
}

func (events *xaiResponseEvents) observe(ctx context.Context, prepared *xaiPreparedRequest, reporter *helps.UsageReporter, data []byte) (xaiResponseEvent, error) {
	kind := gjson.GetBytes(data, "type").String()
	if failure, ok := xaiTerminalStreamError(data); ok {
		reporter.ObserveResponsesTerminal(data, kind)
		clearXAIReasoningReplayOnInvalidSignature(ctx, prepared.replayScope, failure.code, data)
		return xaiResponseEvent{}, failure
	}
	switch kind {
	case "response.done", "response.completed", "response.incomplete":
		// xaiTerminalStreamError has already rejected unknown incomplete
		// reasons and embedded errors. Normalize the wire type as well.
		if strings.EqualFold(strings.TrimSpace(gjson.GetBytes(data, "response.status").String()), "incomplete") {
			if kind != "response.incomplete" {
				data, _ = sjson.SetBytes(data, "type", "response.incomplete")
			}
			kind = "response.incomplete"
		} else if kind == "response.done" {
			data, _ = sjson.SetBytes(data, "type", "response.completed")
			kind = "response.completed"
		}
		reporter.ObserveResponsesTerminal(data, kind)
		data = xaiPatchCompletedOutput(data, events.byIndex, events.fallback)
		data = xaiNormalizeReasoningSummaryData(data)
		if kind == "response.completed" {
			cacheXAIReasoningReplayFromCompleted(ctx, prepared.replayScope, data)
		}
	default:
		reporter.ObserveResponseMetadata(data)
		if kind == "response.output_item.done" {
			if events.byIndex == nil {
				events.byIndex = make(map[int64][]byte)
			}
			xaiCollectOutputItemDone(data, events.byIndex, &events.fallback)
		}
	}
	return xaiResponseEvent{kind: kind, data: data}, nil
}
