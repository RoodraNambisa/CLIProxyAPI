package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/wsrelay"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// aiStudioStream belongs to a single relay invocation. Retain the releasable
// translation inputs, never a Request or Options carrying the full body.
type aiStudioStream struct {
	executor             *AIStudioExecutor
	reporter             *helps.UsageReporter
	policy               helps.CodexMultiAgentResponsePolicy
	model                string
	upstream, client     translator.Format
	original, translated *core.ReleasableBytes
	candidates           *helps.NanoCandidates
	out                  chan<- core.StreamChunk
	markerRequested      bool

	param          any
	pending        []byte
	metadataLogged bool
	emitted        bool
	terminalSeen   bool
	terminalReady  bool
}

// A non-200 response is returned before a stream is handed to the caller.
func (e *AIStudioExecutor) streamStatusError(ctx context.Context, first wsrelay.StreamEvent, events <-chan wsrelay.StreamEvent) error {
	helps.RecordAPIResponseMetadata(ctx, e.cfg, first.Status, first.Headers.Clone())
	var body bytes.Buffer
	for event := first; ; {
		if len(event.Payload) > 0 {
			helps.AppendAPIResponseChunk(ctx, e.cfg, event.Payload)
			body.Write(event.Payload)
		}
		if event.Type == wsrelay.MessageTypeStreamEnd {
			break
		}
		next, ok := <-events
		if !ok {
			break
		}
		if next.Err != nil {
			helps.RecordAPIResponseError(ctx, e.cfg, next.Err)
			if body.Len() == 0 {
				body.WriteString(next.Err.Error())
			}
			break
		}
		event = next
	}
	return statusErr{code: first.Status, msg: body.String()}
}

func (s *aiStudioStream) run(ctx context.Context, first wsrelay.StreamEvent, events <-chan wsrelay.StreamEvent) {
	err := s.forward(ctx, first, events)
	if err == nil {
		return
	}
	if ctx.Err() != nil {
		s.reporter.PublishDeliveryFailure(ctx, ctx.Err())
		return
	}
	helps.RecordAPIResponseError(ctx, s.executor.cfg, err)
	s.reporter.PublishFailure(ctx, err)
	_ = s.send(ctx, core.StreamChunk{Err: err})
}

func (s *aiStudioStream) forward(ctx context.Context, event wsrelay.StreamEvent, events <-chan wsrelay.StreamEvent) error {
	for {
		if event.Err != nil {
			return fmt.Errorf("wsrelay: %w", event.Err)
		}
		switch event.Type {
		case wsrelay.MessageTypeStreamStart:
			s.recordMetadata(ctx, event)
		case wsrelay.MessageTypeStreamChunk:
			if len(event.Payload) > 0 {
				helps.AppendAPIResponseChunk(ctx, s.executor.cfg, event.Payload)
				if err := s.observe(ctx, event.Payload, false); err != nil {
					return err
				}
				if s.markerRequested && s.terminalReady {
					return s.finish(ctx)
				}
			}
		case wsrelay.MessageTypeStreamEnd:
			if err := s.observe(ctx, nil, true); err != nil {
				return err
			}
			if !s.terminalSeen || helps.AwaitingImageCandidates(s.param) {
				return helps.IncompleteStreamError(s.executor.Identifier())
			}
			return s.finish(ctx)
		case wsrelay.MessageTypeHTTPResp:
			return s.singleResponse(ctx, event)
		case wsrelay.MessageTypeError:
			return errors.New("wsrelay: upstream relay error")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case next, ok := <-events:
			if !ok {
				return helps.IncompleteStreamError(s.executor.Identifier())
			}
			event = next
		}
	}
}

func (s *aiStudioStream) recordMetadata(ctx context.Context, event wsrelay.StreamEvent) {
	if s.metadataLogged || event.Status <= 0 {
		return
	}
	helps.RecordAPIResponseMetadata(ctx, s.executor.cfg, event.Status, event.Headers.Clone())
	s.metadataLogged = true
}

func (s *aiStudioStream) send(ctx context.Context, chunk core.StreamChunk) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case s.out <- chunk:
		return nil
	}
}

func (s *aiStudioStream) emit(ctx context.Context, data []byte) error {
	lines := s.policy.TranslateStream(ctx, s.upstream, s.client, s.model, s.original.Bytes(), s.translated.Bytes(), data, &s.param)
	for _, line := range lines {
		if len(line) == 0 {
			continue
		}
		if err := s.send(ctx, core.StreamChunk{Payload: ensureColonSpacedJSON(line)}); err != nil {
			return err
		}
		s.emitted = true
	}
	return nil
}

func (s *aiStudioStream) observe(ctx context.Context, chunk []byte, flush bool) error {
	var failure error
	err := helps.ObserveSSELines(&s.pending, chunk, flush, streamScannerBuffer, func(line []byte) {
		if failure == nil {
			failure = s.observeLine(ctx, line)
		}
	})
	if err != nil {
		return fmt.Errorf("wsrelay: %w", err)
	}
	return failure
}

func (s *aiStudioStream) observeLine(ctx context.Context, line []byte) error {
	payload := helps.JSONPayload(line)
	if len(payload) == 0 {
		return nil
	}
	if helps.IsJSONStreamProtocolError(payload) {
		return helps.JSONStreamProtocolError(s.executor.Identifier(), payload)
	}
	// The SSE buffer reuses its line storage. A translator can return a view
	// of the supplied bytes, which must remain valid after the next line.
	if err := s.emit(ctx, bytes.Clone(helps.FilterGeminiStreamUsage(payload, s.terminalSeen))); err != nil {
		return err
	}
	terminal := s.candidates.Terminal(payload) && !helps.AwaitingImageCandidates(s.param)
	detail, present, unfiltered := helps.ParseGeminiStreamUsageFrame(payload)
	if present || detail.ResponseModel != "" || detail.ResponseServiceTier != "" {
		s.reporter.ObserveGeminiUsage(detail, terminal || s.terminalSeen)
	}
	s.terminalSeen = s.terminalSeen || terminal
	// Some providers send cumulative usage in a separate frame after STOP.
	s.terminalReady = s.terminalReady || (terminal && !helps.GeminiTerminalAwaitsUsage(payload)) || (s.terminalSeen && unfiltered)
	return nil
}

func (s *aiStudioStream) singleResponse(ctx context.Context, event wsrelay.StreamEvent) error {
	pendingErr := s.observe(ctx, nil, true)
	s.recordMetadata(ctx, event)
	if len(event.Payload) > 0 {
		helps.AppendAPIResponseChunk(ctx, s.executor.cfg, event.Payload)
	}
	if event.Status < http.StatusOK || event.Status >= http.StatusMultipleChoices {
		return statusErr{code: event.Status, msg: string(event.Payload)}
	}
	if pendingErr != nil {
		return pendingErr
	}
	if helps.IsJSONStreamProtocolError(event.Payload) {
		return helps.JSONStreamProtocolError(s.executor.Identifier(), event.Payload)
	}
	if !gjson.ValidBytes(event.Payload) {
		return helps.IncompleteStreamError(s.executor.Identifier())
	}
	if err := s.emit(ctx, event.Payload); err != nil {
		return err
	}
	if helps.AwaitingImageCandidates(s.param) || (s.candidates != nil && !s.candidates.Terminal(event.Payload)) {
		return helps.IncompleteStreamError(s.executor.Identifier())
	}
	detail, _, _ := helps.ParseGeminiStreamUsageFrame(event.Payload)
	s.reporter.ObserveGeminiUsage(detail, true)
	return s.finish(ctx)
}

func (s *aiStudioStream) finish(ctx context.Context) error {
	if err := s.emit(ctx, []byte("[DONE]")); err != nil {
		return err
	}
	if s.markerRequested && s.emitted {
		if err := s.send(ctx, core.SuccessfulStreamTerminalChunk()); err != nil {
			return err
		}
	}
	s.reporter.EnsurePublished(ctx)
	return nil
}
