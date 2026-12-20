package executor

import (
	"bytes"
	"context"
	"fmt"
	"net/http"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/client/grokbuild"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
)

const codexSSEMaxFrameBytes = 52_428_800

var dataTag = []byte("data:")

// A trusted frame owns the bytes it delivers. Preserve line endings and
// the original event label, even when the terminal type is response.done.
func (s *codexHTTPStream) readTrustedLine(ctx context.Context, frame *[]byte, line []byte) codexStreamStep {
	if s.rejectTerminalLine(ctx, line, line) {
		return codexStreamStopped
	}
	helps.AppendAPIResponseChunk(ctx, s.cfg, line)
	next, err := appendBoundedCodexTrustedSSEFrame(*frame, line, codexSSEMaxFrameBytes)
	if err != nil {
		failure := codexStreamStatusErr(http.StatusBadGateway, err.Error(), "stream_frame_too_large", "server_error", nil)
		failure.skipAuthResult = true
		helps.RecordAPIResponseError(ctx, s.cfg, failure)
		return s.fail(ctx, failure)
	}
	if len(bytes.TrimSpace(line)) != 0 {
		*frame = next
		return codexStreamNext
	}
	*frame = nil
	return s.flushTrustedFrame(ctx, next)
}

func (s *codexHTTPStream) flushTrustedFrame(ctx context.Context, frame []byte) codexStreamStep {
	if len(bytes.TrimSpace(frame)) == 0 {
		return codexStreamNext
	}
	if data, ok := codexSSEFrameDataPayload(frame); ok && !s.observe(ctx, data) {
		return codexStreamStopped
	}
	if transformed, ok := grokbuild.TransformKeepaliveSSEFrame(frame, s.grok); ok {
		return s.emit(ctx, transformed, false)
	}
	x := s.exchange
	frame = applyCodexIdentityExposeResponsePayload(frame, x.output.identity)
	frame = x.output.multiAgent.RewriteSSEFrame(frame)
	terminal := false
	if !x.reporter.IsTTFTSet() || codexTrustedSSEFrameNeedsInspection(frame) {
		if data, ok := codexSSEFrameDataPayload(frame); ok {
			helps.ObserveResponsesTokenEvent(x.reporter, data)
			if failure, terminalError := codexTerminalStreamError(data, x.response.Header); terminalError {
				helps.ClearCodexReasoningReplayOnInvalidSignature(x.replayScope, failure.code, data)
				return s.fail(ctx, failure)
			}
			publishCodexStreamUsage(x.reporter, x.output.body.Bytes(), data)
			terminal = isCodexSuccessfulCompletion(data) || helps.IsCodexPartialResponse(data)
		}
	}
	return s.emit(ctx, frame, terminal)
}

func splitCodexSSELinesPreserveEndings(data []byte, atEOF bool) (advance int, token []byte, err error) {
	return helps.NewCodexSSESplitter(true)(data, atEOF)
}

func appendBoundedCodexTrustedSSEFrame(frame, line []byte, maxBytes int) ([]byte, error) {
	if maxBytes < 1 || len(frame) > maxBytes || len(line) > maxBytes-len(frame) {
		return frame, fmt.Errorf("codex trusted SSE frame exceeds %d bytes", maxBytes)
	}
	return append(frame, line...), nil
}

func codexSSEFrameDataPayload(frame []byte) ([]byte, bool) {
	var payload []byte
	found := false
	forEachCodexSSELine(frame, func(line []byte) {
		line = bytes.TrimSpace(line)
		if !bytes.HasPrefix(line, dataTag) {
			return
		}
		if found {
			payload = append(payload, '\n')
		}
		payload = append(payload, bytes.TrimSpace(line[len(dataTag):])...)
		found = true
	})
	return payload, found
}

func forEachCodexSSELine(data []byte, visit func([]byte)) {
	if visit == nil {
		return
	}
	lineStart := 0
	for index := 0; index < len(data); {
		if data[index] != '\r' && data[index] != '\n' {
			index++
			continue
		}
		visit(data[lineStart:index])
		index++
		if data[index-1] == '\r' && index < len(data) && data[index] == '\n' {
			index++
		}
		lineStart = index
	}
	visit(data[lineStart:])
}

func codexTrustedSSEFrameNeedsInspection(frame []byte) bool {
	for _, marker := range [][]byte{
		[]byte("response.completed"),
		[]byte("response.done"),
		[]byte("response.failed"),
		[]byte("response.cancel"),
		[]byte("response.incomplete"),
		[]byte(`"error"`),
	} {
		if bytes.Contains(frame, marker) {
			return true
		}
	}
	return false
}

func codexStreamDataPayload(line []byte) ([]byte, bool) {
	line = bytes.TrimSpace(line)
	if !bytes.HasPrefix(line, dataTag) {
		return nil, false
	}
	return bytes.TrimSpace(line[len(dataTag):]), true
}
