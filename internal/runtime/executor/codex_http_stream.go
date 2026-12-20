package executor

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"strings"

	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/client/grokbuild"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

// The bootstrap probe either hands an exact replay to the scanner or
// rejects the attempt while its original request can still be retried.
func (x *codexHTTPExchange) bootstrap(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, opts cliproxyexecutor.Options, probe *helps.CodexBootstrapProbe, enabled bool) error {
	replayable := func() bool { return enabled && helps.RequestBodyReplayable(ctx, opts) }
	if !replayable() && !x.guard.Enforces() {
		return nil
	}
	body, failure, err := probe.ProbeSSE(ctx, x.response.Body, replayable, x.guard)
	if err == nil && failure == nil {
		x.response.Body = body
		return nil
	}
	x.output.release()
	if errClose := x.response.Body.Close(); errClose != nil {
		log.Errorf("codex executor: close bootstrap response body error: %v", errClose)
	}
	if err != nil {
		x.guard.Finish(err)
		helps.RecordAPIResponseError(ctx, cfg, err)
		return err
	}
	_ = x.guard.Observe(failure.Payload, false)
	failure.ObserveUsage(x.reporter)
	upstream := codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), failure.Payload)
	helps.AppendAPIResponseChunk(ctx, cfg, x.output.bridge.SanitizeError(upstream))
	client := applyCodexIdentityExposeResponsePayload(upstream, x.output.identity)
	bootstrapErr := newCodexBootstrapStatusErr(failure.Status, client, x.response.Header)
	helps.SanitizeCodexVideoFailure(x.output.bridge, &bootstrapErr.msg, &bootstrapErr.responseBody)
	return bootstrapErr
}

// Only the stream reader owns the exchange once ExecuteStream returns.
type codexHTTPStream struct {
	exchange                   *codexHTTPExchange
	cfg                        *config.Config
	auth                       *cliproxyauth.Auth
	baseModel                  string
	out                        chan<- cliproxyexecutor.StreamChunk
	trusted, image, frameVideo bool
	grok, terminalMarker       bool
}

type codexStreamStep uint8

const (
	codexStreamNext codexStreamStep = iota
	codexStreamComplete
	codexStreamStopped
)

func (s *codexHTTPStream) run(ctx context.Context, inputEstimate int64) {
	x := s.exchange
	defer close(s.out)
	defer func() { x.guard.Finish(ctx.Err()) }()
	defer x.close()

	scanner := bufio.NewScanner(x.response.Body)
	scanner.Buffer(nil, codexSSEMaxFrameBytes)
	scanner.Split(helps.NewCodexSSESplitter(s.trusted))
	var frame []byte
	var decoder codexStreamDecoder
	decoder.claude.Estimate = inputEstimate
	for scanner.Scan() {
		var step codexStreamStep
		if s.trusted {
			step = s.readTrustedLine(ctx, &frame, scanner.Bytes())
		} else {
			step = s.readLine(ctx, &decoder, scanner.Bytes())
		}
		if step == codexStreamStopped {
			return
		}
		// An error returned with the last bytes wins over terminal success.
		if step == codexStreamComplete && scanner.Err() == nil {
			s.finish(ctx, decoder.completedReplay)
			return
		}
	}
	if s.trusted && scanner.Err() == nil {
		switch s.flushTrustedFrame(ctx, frame) {
		case codexStreamStopped:
			return
		case codexStreamComplete:
			s.finish(ctx, nil)
			return
		}
	}
	err := scanner.Err()
	if err == nil {
		x.reporter.ObserveCodexReadError(ctx, io.EOF)
		err = helps.IncompleteStreamError("codex")
	} else {
		x.reporter.ObserveCodexReadError(ctx, err)
	}
	helps.RecordAPIResponseError(ctx, s.cfg, err)
	s.fail(ctx, err)
}

// Observe upstream evidence before identity projection and translation.
func (s *codexHTTPStream) observe(ctx context.Context, data []byte) bool {
	x := s.exchange
	x.searchReplay.Observe(ctx, data)
	x.reporter.ObserveCodexResponse(data, "")
	if err := x.guard.Observe(data, false); err != nil {
		s.fail(ctx, err)
		return false
	}
	if x.state.Version > 0 && isCodexSuccessfulCompletion(normalizeCodexCompletion(data)) {
		x.state.Observe(nil, data)
	}
	return true
}

func (s *codexHTTPStream) readLine(ctx context.Context, decoder *codexStreamDecoder, line []byte) codexStreamStep {
	if raw, ok := bytes.CutPrefix(line, dataTag); ok && !s.observe(ctx, bytes.TrimSpace(raw)) {
		return codexStreamStopped
	}
	output := &s.exchange.output
	line = output.multiAgent.RewriteSSEFrame(line)
	clientLine := applyCodexIdentityExposeResponsePayload(line, output.identity)
	if s.rejectTerminalLine(ctx, line, clientLine) {
		return codexStreamStopped
	}
	helps.AppendAPIResponseChunk(ctx, s.cfg, line)
	if transformed, ok := grokbuild.TransformKeepaliveSSELine(clientLine, s.grok); ok {
		return s.emit(ctx, transformed, false)
	}
	if output.bridge != nil && bytes.HasPrefix(clientLine, []byte("event:")) {
		// Suppressed private video tool fragments must not relabel the next item.
		return codexStreamNext
	}
	if codexSSEEventCompletion(clientLine) {
		// Only the data field determines the terminal kind. Do not retain a
		// scanner slice or emit an optimistic completion label.
		decoder.pendingCompletion = true
		return codexStreamNext
	}
	if s.image {
		return s.imageLine(ctx, decoder, clientLine)
	}
	return s.translateLine(ctx, decoder, line, clientLine)
}

// Trusted frames may span multiple data lines. Only a complete JSON error
// can be rejected before the frame is assembled.
func (s *codexHTTPStream) rejectTerminalLine(ctx context.Context, line, clientLine []byte) bool {
	raw, ok := bytes.CutPrefix(clientLine, dataTag)
	if !ok {
		return false
	}
	data := bytes.TrimSpace(raw)
	x := s.exchange
	if !s.trusted {
		helps.ObserveResponsesTokenEvent(x.reporter, data)
	}
	original, terminal := codexTerminalStreamError(data, x.response.Header)
	if !terminal || (s.trusted && !gjson.ValidBytes(data)) {
		return false
	}
	if s.trusted {
		x.reporter.ObserveCodexResponse(data, "")
	}
	helps.ObserveResponsesTokenEvent(x.reporter, data)
	line = codexauth.SanitizeAgentIdentityErrorBody(authMetadata(s.auth), line)
	clientLine = applyCodexIdentityExposeResponsePayload(line, x.output.identity)
	data = bytes.TrimSpace(clientLine[len(dataTag):])
	failure := x.sanitizedTerminalError(original, data, line)
	helps.AppendAPIResponseChunk(ctx, s.cfg, x.output.bridge.SanitizeError(line))
	helps.ClearCodexReasoningReplayOnInvalidSignature(x.replayScope, failure.code, data)
	s.fail(ctx, failure)
	return true
}

func (s *codexHTTPStream) send(ctx context.Context, chunk cliproxyexecutor.StreamChunk) bool {
	x := s.exchange
	x.guard.Finish(chunk.Err)
	if ctx == nil {
		s.out <- chunk
	} else {
		select {
		case <-ctx.Done():
			x.reporter.PublishDeliveryFailure(ctx, ctx.Err())
			return false
		case s.out <- chunk:
		}
	}
	if chunk.Err == nil && len(chunk.Payload) > 0 {
		x.guard.Commit()
		x.output.identity.transform.ObserveReturned(chunk.Payload)
	}
	return true
}

func (s *codexHTTPStream) emit(ctx context.Context, payload []byte, terminal bool) codexStreamStep {
	if !s.send(ctx, cliproxyexecutor.StreamChunk{Payload: payload}) {
		return codexStreamStopped
	}
	if terminal {
		return codexStreamComplete
	}
	return codexStreamNext
}

func (s *codexHTTPStream) fail(ctx context.Context, err error) codexStreamStep {
	s.exchange.reporter.PublishFailure(ctx, err)
	s.send(ctx, cliproxyexecutor.StreamChunk{Err: err})
	return codexStreamStopped
}

func (s *codexHTTPStream) finish(ctx context.Context, replay []byte) {
	s.exchange.reporter.EnsurePublished(ctx)
	if s.terminalMarker && !s.send(ctx, cliproxyexecutor.SuccessfulStreamTerminalChunk()) {
		return
	}
	if len(replay) > 0 {
		helps.CacheCodexReasoningReplayFromCompleted(s.exchange.replayScope, replay, ctx)
	}
}

func metadataBool(meta map[string]any, key string) bool {
	if len(meta) == 0 {
		return false
	}
	switch v := meta[key].(type) {
	case bool:
		return v
	case string:
		return strings.EqualFold(strings.TrimSpace(v), "true")
	default:
		return false
	}
}
