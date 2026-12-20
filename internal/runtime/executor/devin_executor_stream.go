package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

// streamDevinFramesForAuth streams Devin frames for auth; auth may be nil in tests,
// in which case quota errors carry credential scope without a reset-based delay.
func (e *DevinExecutor) streamDevinFramesForAuth(
	ctx context.Context,
	body io.Reader,
	req cliproxyexecutor.Request,
	opts cliproxyexecutor.Options,
	chatModelUID string,
	responseFormat sdktranslator.Format,
	reporter *helps.UsageReporter,
	out chan<- cliproxyexecutor.StreamChunk,
	auth *cliproxyauth.Auth,
) {
	if reporter != nil {
		defer reporter.EnsurePublished(ctx)
	}
	var translateParam any
	writer := devinStreamWriter{
		ctx:      ctx,
		cfg:      e.cfg,
		out:      out,
		format:   responseFormat,
		id:       fmt.Sprintf("interaction_%s", uuid.New().String()[:12]),
		model:    req.Model,
		original: devinOriginal(req, opts),
		payload:  req.Payload,
		param:    &translateParam,
	}
	frames := devinFrameReader{body: body}
	steps := devinStreamSteps{
		writer:    &writer,
		thought:   devinThoughtStep{index: -1},
		earlyText: responseFormat == sdktranslator.FormatOpenAI || responseFormat == sdktranslator.FormatOpenAIResponse,
	}
	steps.tools.diagnostics = helps.NewDevinApplyPatchDiagnostics(writer.original)
	completed := false
	defer func() {
		if !completed && ctx.Err() != nil {
			publishDevinUsageFailure(ctx, reporter, frames.usage, ctx.Err())
			steps.writeSummary(&frames, fmt.Sprintf("read_error: %v", ctx.Err()))
		}
	}()

	for {
		data, ok := frames.next()
		if !ok {
			break
		}
		if !steps.accept(&data, frames.signatureType) {
			return
		}
	}

	if frames.trailerErr != nil {
		if !steps.closeOpenSteps(false) && ctx.Err() != nil {
			return
		}
		code, message := frames.trailerStatus, frames.trailerErr.Error()
		trailerErr := devinTrailerStatusError(code, message, auth)
		publishDevinUsageFailure(ctx, reporter, frames.usage, trailerErr)
		log.Warnf("devin executor: trailer error (%d): %v", code, frames.trailerErr)
		helps.RecordAPIResponseError(ctx, e.cfg, trailerErr)
		steps.writeSummary(&frames, fmt.Sprintf("trailer_error(%d): %s", code, message))
		writer.fail(trailerErr, strconv.Itoa(code), message)
		return
	}
	// A closed connection is treated as a missing trailer only in streaming
	// mode. A disconnect before EOS must not synthesize completion events.
	if frames.readErr != nil {
		if ctx.Err() != nil {
			return
		}
		if errors.Is(frames.readErr, net.ErrClosed) {
			frames.readErr = io.EOF
		} else if !errors.Is(frames.readErr, io.EOF) {
			log.Warnf("devin executor: stream read error: %v", frames.readErr)
		}
	}
	generated := steps.hasOutput() || frames.signature.Len() > 0
	if !steps.closeOpenSteps(frames.readErr == nil) || ctx.Err() != nil {
		return
	}
	if frames.readErr != nil {
		const missingTrailer = "devin stream terminated prematurely before EOS trailer"
		err := frames.readFailure(writer.created || generated, missingTrailer)
		publishDevinUsageFailure(ctx, reporter, frames.usage, err)
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		if errors.Is(frames.readErr, io.EOF) {
			steps.writeSummary(&frames, "premature_eof_before_eos")
			writer.fail(err, "stream_truncated", missingTrailer)
		} else {
			steps.writeSummary(&frames, fmt.Sprintf("read_error: %v", frames.readErr))
			writer.fail(err, "stream_read_error", frames.readErr.Error())
		}
		return
	}
	if isDevinEmptyCompletion(generated, frames.stopReason, frames.usage) {
		err := newDevinEmptyCompletionError()
		publishDevinUsageFailure(ctx, reporter, frames.usage, err)
		if ctx.Err() == nil {
			helps.RecordAPIResponseError(ctx, e.cfg, err)
		}
		steps.writeSummary(&frames, "empty_completion")
		writer.fail(err, "empty_completion", err.Error())
		return
	}
	if ctx.Err() != nil || !writer.complete(&frames) {
		return
	}
	completed = true
	if reporter != nil {
		reporter.Publish(ctx, frames.usage.UsageDetail())
	}
	if frames.usage != nil || frames.signature.Len() > 0 {
		steps.writeSummary(&frames, "completed")
	}
	writer.done()
}

// One writer owns the translation state for all events, including the final
// [DONE]. Only the first real output commits the downstream stream.
type devinStreamWriter struct {
	ctx               context.Context
	cfg               *config.Config
	out               chan<- cliproxyexecutor.StreamChunk
	format            sdktranslator.Format
	id, model         string
	original, payload []byte
	param             *any
	created           bool
}

func (w *devinStreamWriter) send(chunk cliproxyexecutor.StreamChunk) bool {
	select {
	case w.out <- chunk:
		return true
	case <-w.ctx.Done():
		return false
	}
}

// Only normal steps and completion come through emit. A failure bypasses
// creation so the caller can still return a bootstrap error before output.
func (w *devinStreamWriter) emit(event []byte) bool {
	if len(event) == 0 {
		return true
	}
	if w.ctx.Err() != nil {
		return false
	}
	if !w.created {
		w.created = true
		created := jsondoc.NewDocString(`{"event_type":"interaction.created","interaction":{"id":"","model":""}}`)
		_ = created.Set("interaction.id", w.id)
		_ = created.Set("interaction.model", w.model)
		if w.ctx.Err() != nil {
			return false
		}
		helps.AppendAPIResponseChunk(w.ctx, w.cfg, []byte("=== INTERMEDIATE INTERACTIONS STREAM ===\n"))
		if !w.writeEvent(created.Bytes(), false) {
			return false
		}
	}
	return w.writeEvent(event, false)
}

func (w *devinStreamWriter) writeEvent(event []byte, failed bool) bool {
	// The log sink owns newline framing and copies the data synchronously.
	helps.AppendAPIResponseChunk(w.ctx, w.cfg, event)
	if w.format == sdktranslator.FormatInteractions {
		frame := make([]byte, 0, len(event)+8)
		frame = append(frame, "data: "...)
		frame = append(frame, event...)
		frame = append(frame, '\n', '\n')
		return w.send(cliproxyexecutor.StreamChunk{Payload: frame})
	}
	lines := sdktranslator.TranslateStream(w.ctx, sdktranslator.FormatInteractions, w.format, w.model, w.original, w.payload, event, w.param)
	if failed && w.format == sdktranslator.FormatOpenAIResponse && len(lines) == 0 {
		failure := jsondoc.NewDocString("{}")
		_ = failure.Set("type", "response.failed")
		_ = failure.Set("response.id", w.id)
		_ = failure.Set("response.status", "failed")
		_ = failure.SetRaw("response.error", gjson.GetBytes(event, "error").Raw)
		lines = [][]byte{translatorcommon.SSEEventData("response.failed", failure.Bytes())}
	}
	for _, line := range lines {
		if !w.send(cliproxyexecutor.StreamChunk{Payload: line}) {
			return false
		}
	}
	return true
}

func (w *devinStreamWriter) fail(err error, code, message string) {
	if w.created {
		failed := jsondoc.NewDocString(`{"event_type":"response.failed","error":{"message":"","code":""}}`)
		_ = failed.Set("error.message", message)
		_ = failed.Set("error.code", code)
		_ = w.writeEvent(failed.Bytes(), true)
	}
	w.send(cliproxyexecutor.StreamChunk{Err: err})
}

func (w *devinStreamWriter) complete(frames *devinFrameReader) bool {
	doc := jsondoc.NewDocString(`{"event_type":"interaction.completed","interaction":{"id":"","model":"","status":"completed","usage":{"total_input_tokens":0,"total_output_tokens":0,"total_cached_tokens":0}}}`)
	_ = doc.Set("interaction.id", w.id)
	_ = doc.Set("interaction.model", w.model)
	frames.writeCompletion(doc, "interaction.")
	return w.emit(doc.Bytes())
}

func (w *devinStreamWriter) done() {
	if w.format == sdktranslator.FormatInteractions {
		w.send(cliproxyexecutor.StreamChunk{Payload: []byte("data: [DONE]\n\n")})
		return
	}
	lines := sdktranslator.TranslateStream(w.ctx, sdktranslator.FormatInteractions, w.format, w.model, w.original, w.payload, []byte("[DONE]"), w.param)
	for _, line := range lines {
		w.send(cliproxyexecutor.StreamChunk{Payload: line})
	}
}

func (s *devinStreamSteps) writeSummary(frames *devinFrameReader, status string) {
	if s.summaryWritten {
		return
	}
	s.summaryWritten = true
	summary := frames.summary(status, s.content.all.String(), s.thinking.all.String())
	if data, err := json.MarshalIndent(summary, "", "  "); err == nil {
		helps.AppendAPIResponseChunk(s.writer.ctx, s.writer.cfg, []byte("\n=== DEVIN UPSTREAM RESPONSE SUMMARY ===\n"+string(data)+"\n"))
	}
}
