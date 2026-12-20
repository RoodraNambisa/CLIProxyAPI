package handlers

import (
	"bytes"
	"net/http"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"golang.org/x/net/context"
)

const (
	defaultStreamingKeepAliveSeconds = 0
	defaultStreamingBootstrapRetries = 0
	maxStreamingBootstrapBufferBytes = 64 << 10
)

// StreamingKeepAliveInterval returns the SSE heartbeat and WebSocket Ping interval.
// Returning 0 disables keep-alives (default when unset).
func StreamingKeepAliveInterval(cfg *config.SDKConfig) time.Duration {
	seconds := defaultStreamingKeepAliveSeconds
	if cfg != nil {
		seconds = cfg.Streaming.KeepAliveSeconds
	}
	if seconds <= 0 || int64(seconds) > int64((1<<63-1)/time.Second) {
		return 0
	}
	return time.Duration(seconds) * time.Second
}

// NonStreamingKeepAliveInterval returns the keep-alive interval for non-streaming responses.
// Returning 0 disables keep-alives (default when unset).
func NonStreamingKeepAliveInterval(cfg *config.SDKConfig) time.Duration {
	seconds := 0
	if cfg != nil {
		seconds = cfg.NonStreamKeepAliveInterval
	}
	if seconds <= 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}

// StreamingBootstrapRetries returns how many times a streaming request may be retried before any bytes are sent.
func StreamingBootstrapRetries(cfg *config.SDKConfig) int {
	retries := defaultStreamingBootstrapRetries
	if cfg != nil {
		retries = cfg.Streaming.BootstrapRetries
	}
	if retries < 0 {
		retries = 0
	}
	return retries
}

// StreamingFlushEnabled returns whether regular streaming responses should batch flushes.
func StreamingFlushEnabled(cfg *config.SDKConfig) bool {
	return cfg != nil && cfg.Streaming.EnableStreamFlush
}

// StreamingFlushInterval returns the regular streaming flush batching interval.
func StreamingFlushInterval(cfg *config.SDKConfig) time.Duration {
	if !StreamingFlushEnabled(cfg) {
		return 0
	}
	ms := 0
	if cfg != nil {
		ms = cfg.Streaming.StreamFlushIntervalMS
	}
	if ms <= 0 {
		return 0
	}
	return time.Duration(ms) * time.Millisecond
}

// StreamingFlushMinBytes returns the regular streaming byte threshold for flush batching.
func StreamingFlushMinBytes(cfg *config.SDKConfig) int {
	if !StreamingFlushEnabled(cfg) || cfg == nil || cfg.Streaming.StreamFlushMinBytes <= 0 {
		return 0
	}
	return cfg.Streaming.StreamFlushMinBytes
}

// StreamingTrustUpstreamSSE returns whether OpenAI Responses SSE should bypass repair/validation.
func StreamingTrustUpstreamSSE(cfg *config.SDKConfig) bool {
	return cfg != nil && cfg.Streaming.TrustUpstreamSSE
}

func (h *BaseAPIHandler) executeStreamWithResolvedProviders(ctx context.Context, providers []string, handlerType, normalizedRouteModel, executionModelName string, rawJSON []byte, alt string) (<-chan []byte, http.Header, <-chan *interfaces.ErrorMessage) {
	ctx = h.AuthManager.WithRoutingPolicySnapshot(ctx)
	ctx, _ = ensureErrorResponseSourceTracker(ctx, nil)
	var errRestricted *interfaces.ErrorMessage
	providers, errRestricted = restrictExecutionProviders(ctx, providers)
	if errRestricted != nil {
		return rejectedStream(errRestricted)
	}
	ctx, providers, errRestricted = h.filterChatGPTWebStrictImageSize(ctx, providers, handlerType, rawJSON)
	if errRestricted != nil {
		return rejectedStream(errRestricted)
	}
	maxBootstrapRetries := StreamingBootstrapRetries(h.Cfg)
	if h != nil && h.AuthManager != nil {
		ctx = h.AuthManager.WithRequestRetryBudgetForProviders(ctx, providers, maxBootstrapRetries)
	}

	input := handlerRequest{protocol: handlerType, model: normalizedRouteModel, executionModel: executionModelName, body: rawJSON, alt: alt}
	ctx, req, opts := h.prepareExecution(ctx, providers, input, handlerStream)
	protocol := streamProtocol{handlerType: handlerType}
	protocol.imageRequested, _ = opts.Metadata[coreexecutor.ImageGenerationStreamPassthroughMetadataKey].(bool)
	protocol.trustedSSE, _ = opts.Metadata[coreexecutor.TrustUpstreamSSEMetadataKey].(bool)

	ctx, releaseAdmission, admissionErr := h.AuthManager.BeginClientRequest(ctx, rawJSON)
	if admissionErr != nil {
		return rejectedStream(executionErrorMessage(admissionErr, providers, normalizedRouteModel))
	}
	allowRequestErrorRetry := h.AuthManager.SnapshotRequestErrorRetryPolicy(ctx)
	if coreexecutor.SingleAttempt(ctx) {
		maxBootstrapRetries = 0
	}
	if maxBootstrapRetries > 0 {
		// Parent contexts may share retry capacity across independent streams.
		// Keep this stream's dispatch history on its own handler invocation.
		opts.ExecutionDiagnostics = &coreexecutor.RequestExecutionDiagnostics{}
		opts.UsageOutcome = coreexecutor.NewBootstrapUsageOutcome()
	}
	streamResult, err := h.AuthManager.ExecuteStream(ctx, providers, req, opts)
	err = coreexecutor.ImageRequestContextError(ctx, err)
	if err != nil {
		opts.UsageOutcome.CommitBootstrap()
		releaseAdmission()
		return rejectedStream(h.initialExecutionFailure(ctx, err, providers, normalizedRouteModel))
	}

	passthrough := PassthroughHeadersEnabled(h.Cfg)
	headers := cloneHeader(ClientUpstreamHeaders(streamResult.Headers, passthrough))
	if headers == nil && (passthrough || handlerType == "openai-response") {
		headers = make(http.Header)
	}
	stream := executionStream{
		bootstrap: streamBootstrap{
			providers: providers, req: req, opts: opts,
			remaining: maxBootstrapRetries, allowRetry: allowRequestErrorRetry,
			headers: headers, passthrough: passthrough, ready: make(chan struct{}),
		},
		data: make(chan []byte), failures: make(chan *interfaces.ErrorMessage, 1),
		done: ctx.Done(),
	}
	go stream.run(ctx, h, protocol, streamResult.Chunks, releaseAdmission)
	// Only the bootstrap owner may replace headers. Once ready, the map is
	// stable even if the caller reads it before draining either channel.
	<-stream.bootstrap.ready
	return stream.data, headers, stream.failures
}

// One logical stream owns the retry budget, diagnostics and selected usage
// record across all attempts. Only the forwarding goroutine mutates them.
type streamBootstrap struct {
	providers   []string
	req         coreexecutor.Request
	opts        coreexecutor.Options
	remaining   int
	allowRetry  func(error) bool
	headers     http.Header
	passthrough bool
	ready       chan struct{}
	committed   bool
}

func (b *streamBootstrap) commit() {
	if b.committed {
		return
	}
	b.committed = true
	// No further replay is possible. Drop only these local slice references,
	// leaving the executor's release policy and retained metadata intact.
	b.req.Payload, b.opts.OriginalRequest = nil, nil
	b.opts.UsageOutcome.CommitBootstrap()
	close(b.ready)
}

func (b *streamBootstrap) retry(ctx context.Context, h *BaseAPIHandler, streamErr error) (*coreexecutor.StreamResult, error) {
	if b.committed || coreexecutor.IsResponseGuardError(streamErr) || b.remaining <= 0 ||
		!b.allowRetry(streamErr) || !streamBootstrapEligible(ctx, streamErr) || !coreauth.ConsumeRequestRetryBudget(ctx) {
		return nil, streamErr
	}
	b.remaining--
	previous := b.opts.UsageOutcome
	b.opts.ExecutionDiagnostics = b.opts.ExecutionDiagnostics.ForBootstrapRetry()
	b.opts.UsageOutcome = coreexecutor.NewBootstrapUsageOutcome()
	result, err := h.AuthManager.ExecuteStream(ctx, b.providers, b.req, b.opts)
	b.opts.UsageOutcome = previous.ReplaceBootstrap(b.opts.UsageOutcome)
	if err != nil {
		return nil, coreexecutor.PreferUpstreamError(streamErr, enrichAuthSelectionError(err, b.providers, b.req.Model))
	}
	if b.headers != nil {
		replaceHeader(b.headers, ClientUpstreamHeaders(result.Headers, b.passthrough))
	}
	return result, nil
}

func streamBootstrapEligible(ctx context.Context, err error) bool {
	if coreexecutor.IsImageRequestTimeout(err) || coreexecutor.ImageRequestContextError(ctx, nil) != nil {
		return false
	}
	status := statusFromError(err)
	if status == 0 {
		return true
	}
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusPaymentRequired,
		http.StatusRequestTimeout, http.StatusTooManyRequests:
		return true
	default:
		return status >= http.StatusInternalServerError
	}
}

type executionStream struct {
	bootstrap streamBootstrap
	data      chan []byte
	failures  chan *interfaces.ErrorMessage
	done      <-chan struct{}
	errorSent bool
}

func (s *executionStream) run(ctx context.Context, h *BaseAPIHandler, protocol streamProtocol, chunks <-chan coreexecutor.StreamChunk, releaseAdmission func()) {
	defer releaseAdmission()
	defer close(s.data)
	defer close(s.failures)
	defer s.bootstrap.commit()
	defer func() {
		if failure := h.ImageRequestTimeoutResponse(ctx); failure != nil && !s.errorSent {
			s.bootstrap.commit()
			s.failures <- failure
		}
	}()

	attempt := streamAttempt{stream: s, protocol: protocol}
	for {
		select {
		case <-s.done:
			return
		case chunk, ok := <-chunks:
			if !ok {
				attempt.finish(ctx, h)
				return
			}
			if chunk.Err != nil {
				streamErr := chunk.Err
				if attempt.projection == nil {
					retry, err := s.bootstrap.retry(ctx, h, streamErr)
					if retry != nil {
						// Fragments and provisional control frames belong to one
						// upstream only. Never join them to a replacement stream.
						chunks = retry.Chunks
						attempt = streamAttempt{stream: s, protocol: protocol}
						continue
					}
					streamErr = err
				}
				failure := h.RewriteExecutionErrorResponseForContext(ctx, executionErrorMessage(streamErr, s.bootstrap.providers, s.bootstrap.req.Model))
				if attempt.projection != nil && !IsErrorResponseRewritten(failure) {
					failure = attempt.projection
				}
				s.sendError(ctx, h, failure)
				return
			}
			if coreexecutor.IsBootstrapCommitStreamChunk(chunk) {
				s.bootstrap.commit()
				if !attempt.flush() {
					return
				}
				continue
			}
			if len(chunk.Payload) != 0 && !attempt.feed(ctx, h, chunk.Payload) {
				return
			}
		}
	}
}

func (s *executionStream) sendError(ctx context.Context, h *BaseAPIHandler, failure *interfaces.ErrorMessage) {
	s.bootstrap.commit()
	if timeout := h.ImageRequestTimeoutResponse(ctx); timeout != nil {
		s.failures <- timeout
		s.errorSent = true
		return
	}
	select {
	case <-s.done:
	case s.failures <- failure:
		s.errorSent = true
	}
}

func (s *executionStream) sendData(payload []byte) bool {
	s.bootstrap.commit()
	select {
	case <-s.done:
		return false
	case s.data <- payload:
		return true
	}
}

type streamProtocol struct {
	handlerType    string
	imageRequested bool
	trustedSSE     bool
}

// A provider can remove the image tool while preparing an attempt. Consult
// its effective decision when processing frames, including the final tail.
func (p streamProtocol) imagePassthrough(ctx context.Context) bool {
	if !p.imageRequested {
		return false
	}
	state := imageGenerationStreamPassthroughState(ctx)
	return state == nil || state.Enabled()
}

// Parser state and uncommitted bytes never cross an upstream retry.
type streamAttempt struct {
	stream     *executionStream
	protocol   streamProtocol
	detector   SSEBootstrapDetector
	framer     sseDataJSONFramer
	boundary   trustedSSEBoundary
	buffer     bytes.Buffer
	projection *interfaces.ErrorMessage
}

func (a *streamAttempt) feed(ctx context.Context, h *BaseAPIHandler, payload []byte) bool {
	if a.projection != nil {
		return true
	}
	image := a.protocol.imagePassthrough(ctx)
	if a.protocol.handlerType != "openai-response" {
		if projected := a.projectProtocolError(ctx, h, payload); projected != nil {
			// Hold a rewritten protocol failure until EOF or a more specific
			// rewritten stream error. Do not expose subsequent upstream bytes.
			a.projection = projected
			return true
		}
	} else if !image && !a.protocol.trustedSSE {
		frames, err := a.framer.Feed(payload)
		return a.forwardFrames(ctx, h, frames, err)
	}
	if a.protocol.trustedSSE {
		return a.boundary.forward(payload, a.forwardPayload)
	}
	semantic := sseDataJSONCanEmitWithoutDelimiter(payload) && sseDataJSONFrameHasSemanticData(payload)
	return a.forwardPayload(payload, !image, semantic)
}

func (a *streamAttempt) projectProtocolError(ctx context.Context, h *BaseAPIHandler, payload []byte) *interfaces.ErrorMessage {
	raw := executorhelps.JSONPayload(payload)
	if len(raw) == 0 || !executorhelps.IsJSONStreamProtocolError(raw) {
		return nil
	}
	provider := "upstream"
	switch a.protocol.handlerType {
	case constant.Claude:
		provider = "claude"
	case constant.Gemini:
		provider = "gemini"
	}
	original := executionErrorMessage(executorhelps.JSONStreamProtocolError(provider, raw), a.stream.bootstrap.providers, a.stream.bootstrap.req.Model)
	projected := h.RewriteExecutionErrorResponseForContext(ctx, original)
	if projected != original {
		return projected
	}
	return nil
}

func (a *streamAttempt) finish(ctx context.Context, h *BaseAPIHandler) {
	if a.projection != nil {
		a.stream.sendError(ctx, h, a.projection)
		return
	}
	if a.protocol.handlerType != "openai-response" {
		return
	}
	if !a.protocol.imagePassthrough(ctx) && !a.protocol.trustedSSE {
		frames, err := a.framer.Finish()
		if a.forwardFrames(ctx, h, frames, err) {
			a.flush()
		}
		return
	}
	if a.protocol.trustedSSE || (!a.stream.bootstrap.committed && sseDataJSONCanEmitWithoutDelimiter(a.buffer.Bytes())) {
		a.flush()
	}
}

func (a *streamAttempt) forwardFrames(ctx context.Context, h *BaseAPIHandler, frames [][]byte, err error) bool {
	if err != nil {
		failure := &interfaces.ErrorMessage{StatusCode: http.StatusBadGateway, Error: err}
		a.stream.sendError(ctx, h, h.RewriteExecutionErrorResponseForContext(ctx, failure))
		return false
	}
	for _, frame := range frames {
		if !a.forwardPayload(frame, false, sseDataJSONFrameHasSemanticData(frame)) {
			return false
		}
	}
	return true
}

func (a *streamAttempt) forwardPayload(payload []byte, clone, semantic bool) bool {
	if !a.stream.bootstrap.committed && !semantic && !a.detector.Feed(payload) &&
		a.buffer.Len()+len(payload) <= maxStreamingBootstrapBufferBytes {
		// Write copies borrowed bytes. No additional clone is needed here.
		_, _ = a.buffer.Write(payload)
		return true
	}
	if clone {
		payload = cloneBytes(payload)
	}
	if a.buffer.Len() > 0 && !a.flush() {
		return false
	}
	return a.stream.sendData(payload)
}

func (a *streamAttempt) flush() bool {
	if a.buffer.Len() == 0 {
		return true
	}
	payload := cloneBytes(a.buffer.Bytes())
	a.buffer = bytes.Buffer{}
	return a.stream.sendData(payload)
}

func cloneBytes(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

func cloneHeader(src http.Header) http.Header {
	if src == nil {
		return nil
	}
	dst := make(http.Header, len(src))
	for key, values := range src {
		dst[key] = append([]string(nil), values...)
	}
	return dst
}

func replaceHeader(dst http.Header, src http.Header) {
	for key := range dst {
		delete(dst, key)
	}
	for key, values := range src {
		dst[key] = append([]string(nil), values...)
	}
}
