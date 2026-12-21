package executor

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/sjson"
)

// ExecuteStream performs a streaming request to the Antigravity API.
func (e *AntigravityExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	ctx = e.translationContext(ctx)
	if opts.Alt == "responses/compact" {
		return nil, statusErr{code: http.StatusNotImplemented, msg: "/responses/compact not supported"}
	}
	baseModel := thinking.ParseSuffix(req.Model).ModelName

	ctx = context.WithValue(ctx, "alt", "")
	if inCooldown, remaining := antigravityIsInShortCooldown(auth, baseModel, time.Now()); inCooldown {
		log.Debugf("antigravity executor: auth %s in short cooldown for model %s (%s remaining), returning 429 to switch auth", auth.ID, baseModel, remaining)
		d := remaining
		return nil, statusErr{code: http.StatusTooManyRequests, msg: fmt.Sprintf("auth in short cooldown, %s remaining", remaining), retryAfter: &d}
	}

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)

	from := opts.SourceFormat
	to := sdktranslator.FromString("antigravity")
	multiAgentResponse := helps.CodexPlaintextResponsePolicy(ctx, opts.Headers, e.cfg, from)

	token, auth, originalPayload, translated, err := e.prepareAntigravityPayload(ctx, auth, baseModel, req, opts, from, to, true)
	if err != nil {
		return nil, err
	}
	reporter.SetRequestServiceTierFromPayload(translated)
	translated, _ = sjson.DeleteBytes(translated, "request.stream")
	originalRef, translatedRef, unregisterBodies := helps.RequestBodyRefs(ctx, opts, originalPayload, translated)
	cleanupBodies := func() {
		unregisterBodies()
		originalRef.Release()
		translatedRef.Release()
	}
	cleanupInStream := false
	defer func() {
		if !cleanupInStream {
			cleanupBodies()
		}
	}()
	originalPayload = nil
	translated = nil
	req.Payload = nil
	opts.OriginalRequest = nil

	attempt, errOpen := e.openAntigravityResponse(ctx, &antigravityRequest{
		auth: auth, model: baseModel, token: token, mode: antigravityStreaming, req: req, opts: opts, translated: translatedRef,
	})
	if errOpen != nil {
		return nil, errOpen
	}
	httpResp := attempt.response
	if attempt.directCredits {
		markAntigravityCreditsAvailable(auth, time.Now())
	}
	replayAccumulator := helps.NewAntigravityReasoningReplayAccumulator(attempt.replay, attempt.payload)
	helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts)
	out := make(chan cliproxyexecutor.StreamChunk)
	go e.forwardAntigravityStream(ctx, httpResp, out, &antigravityStreamTurn{
		cleanupBodies: cleanupBodies, originalRef: originalRef, translatedRef: translatedRef,
		multiAgentResponse: multiAgentResponse, replayAccumulator: replayAccumulator, reporter: reporter,
		auth: auth, from: from, to: to, metadata: opts.Metadata, model: req.Model,
	})
	cleanupInStream = true
	return &cliproxyexecutor.StreamResult{Headers: httpResp.Header.Clone(), Chunks: out}, nil
}

// Keep only the release-aware body references for the lifetime of the upstream stream.
type antigravityStreamTurn struct {
	cleanupBodies              func()
	originalRef, translatedRef *cliproxyexecutor.ReleasableBytes
	multiAgentResponse         helps.CodexMultiAgentResponsePolicy
	replayAccumulator          *helps.AntigravityReasoningReplayAccumulator
	reporter                   *helps.UsageReporter
	auth                       *cliproxyauth.Auth
	from, to                   sdktranslator.Format
	metadata                   map[string]any
	model                      string
}

func (e *AntigravityExecutor) forwardAntigravityStream(ctx context.Context, resp *http.Response, out chan cliproxyexecutor.StreamChunk, stream *antigravityStreamTurn) {
	defer close(out)
	defer stream.cleanupBodies()
	replayComplete := false
	defer func() {
		if replayComplete && stream.replayAccumulator != nil {
			stream.replayAccumulator.Flush(ctx)
		}
		if errClose := resp.Body.Close(); errClose != nil {
			log.Errorf("antigravity executor: close response body error: %v", errClose)
		}
	}()
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(nil, streamScannerBuffer)
	send := func(chunk cliproxyexecutor.StreamChunk) bool {
		select {
		case out <- chunk:
			return true
		case <-ctx.Done():
			return false
		}
	}
	var param any
	markerRequested := metadataBool(stream.metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey)
	protocolFailed := false
	var protocolErr error
	terminalSeen := false
	for scanner.Scan() {
		line := scanner.Bytes()
		helps.AppendAPIResponseChunk(ctx, e.cfg, line)
		if stream.replayAccumulator != nil {
			stream.replayAccumulator.ObserveSSELine(line)
		}
		rawPayload := helps.JSONPayload(line)
		if rawPayload == nil {
			continue
		}
		if helps.IsJSONStreamProtocolError(rawPayload) {
			protocolFailed = true
			if protocolErr == nil {
				protocolErr = helps.JSONStreamProtocolError("antigravity", rawPayload)
			}
		}
		terminal := helps.IsGeminiStreamTerminal(rawPayload)
		detail, usagePresent := helps.ParseAntigravityStreamUsage(rawPayload)
		if usagePresent || detail.ResponseModel != "" || detail.ResponseServiceTier != "" {
			stream.reporter.Observe(detail)
		}

		// Filter usage metadata for all models
		// Only retain usage statistics in the terminal chunk
		line = helps.FilterSSEUsageMetadata(line)

		payload := helps.JSONPayload(line)
		if payload == nil {
			continue
		}

		payload = e.resolveWebSearchGroundingURLs(ctx, stream.auth, stream.from, stream.originalRef.Bytes(), stream.translatedRef.Bytes(), payload)
		chunks := stream.multiAgentResponse.TranslateStream(ctx, stream.to, stream.from, stream.model, stream.originalRef.Bytes(), stream.translatedRef.Bytes(), bytes.Clone(payload), &param)
		for i := range chunks {
			if !send(cliproxyexecutor.StreamChunk{Payload: chunks[i]}) {
				return
			}
		}
		terminalSeen = terminalSeen || terminal
		terminalReady := terminal && !helps.GeminiTerminalAwaitsUsage(rawPayload) || terminalSeen && usagePresent
		if markerRequested && terminalReady && !protocolFailed && scanner.Err() == nil {
			tail := stream.multiAgentResponse.TranslateStream(ctx, stream.to, stream.from, stream.model, stream.originalRef.Bytes(), stream.translatedRef.Bytes(), []byte("[DONE]"), &param)
			for i := range tail {
				if !send(cliproxyexecutor.StreamChunk{Payload: tail[i]}) {
					return
				}
			}
			stream.reporter.EnsurePublished(ctx)
			if !send(cliproxyexecutor.SuccessfulStreamTerminalChunk()) {
				return
			}
			replayComplete = true
			return
		}
	}
	if errScan := scanner.Err(); errScan != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, errScan)
		stream.reporter.PublishFailure(ctx, errScan)
		send(cliproxyexecutor.StreamChunk{Err: errScan})
	} else if terminalSeen && !protocolFailed {
		tail := stream.multiAgentResponse.TranslateStream(ctx, stream.to, stream.from, stream.model, stream.originalRef.Bytes(), stream.translatedRef.Bytes(), []byte("[DONE]"), &param)
		for i := range tail {
			if !send(cliproxyexecutor.StreamChunk{Payload: tail[i]}) {
				return
			}
		}
		stream.reporter.EnsurePublished(ctx)
		if markerRequested {
			if !send(cliproxyexecutor.SuccessfulStreamTerminalChunk()) {
				return
			}
		}
		replayComplete = true
	} else {
		streamErr := protocolErr
		if streamErr == nil {
			streamErr = helps.IncompleteStreamError("antigravity")
		}
		helps.RecordAPIResponseError(ctx, e.cfg, streamErr)
		stream.reporter.PublishFailure(ctx, streamErr)
		send(cliproxyexecutor.StreamChunk{Err: streamErr})
	}
}
