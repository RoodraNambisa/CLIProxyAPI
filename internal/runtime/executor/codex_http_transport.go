package executor

import (
	"context"
	"io"
	"net/http"
	"strings"

	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

// codexHTTPOutput owns the two request views needed by the response
// translators. A release callback can replace either with just tool metadata.
type codexHTTPOutput struct {
	from           sdktranslator.Format
	model          string
	original, body *cliproxyexecutor.ReleasableBytes
	unregister     func()
	identity       codexIdentityConfuseState
	multiAgent     helps.CodexMultiAgentResponsePolicy
	bridge         *codexvideo.ClientBridge
}

func (o *codexHTTPOutput) release() {
	o.unregister()
	o.original.Release()
	o.body.Release()
}

// A successful send transfers the response body and translation references
// to the reader. The stream never holds the original executor Request or Options.
type codexHTTPExchange struct {
	response       *http.Response
	requestHeaders http.Header
	output         codexHTTPOutput
	reporter       *helps.UsageReporter
	searchReplay   *helps.WebSearchReplay
	replayScope    helps.CodexReasoningReplayScope
	state          helps.CodexManagedStateUse
	guard          *helps.CodexResponseGuard
	guardModel     string
	imageRequest   bool
}

func (e *CodexExecutor) sendCodexHTTP(
	ctx context.Context, auth *cliproxyauth.Auth, req *cliproxyexecutor.Request, opts *cliproxyexecutor.Options,
	reporter *helps.UsageReporter, route codexHTTPRoute,
) (codexHTTPExchange, error) {
	var bridge *codexvideo.ClientBridge
	var err error
	if route.mode != codexHTTPCompact && route.video == nil {
		bridge, err = helps.PrepareCodexVideo(ctx, e.cfg, auth, req, opts)
		if err != nil {
			return codexHTTPExchange{}, err
		}
	}
	apiKey, baseURL := codexCreds(auth, e.cfg)
	payload, err := e.prepareCodexHTTPPayload(ctx, auth, *req, *opts, reporter, route, baseURL)
	if err != nil {
		return codexHTTPExchange{}, err
	}
	imageRequest := cliproxyauth.PayloadHasImageGenerationTool(payload.body)
	endpoint := "/responses"
	if route.mode == codexHTTPCompact {
		endpoint = "/responses/compact"
	}
	url := strings.TrimSuffix(baseURL, "/") + endpoint
	from := opts.SourceFormat
	httpReq, upstream, identity, err := e.cacheHelper(ctx, from, url, auth, *req, *opts, payload.original, payload.body, true)
	if err != nil {
		return codexHTTPExchange{}, err
	}
	policy := e.codexPreparedSessionIdentity(ctx, *req, *opts).forAuth(auth).Policy
	if err = applyCodexHeaders(httpReq, auth, apiKey, route.mode != codexHTTPCompact, e.cfg, policy); err != nil {
		closeCodexRequestBody(httpReq)
		return codexHTTPExchange{}, err
	}
	applyCodexIdentityConfuseHeaders(httpReq.Header, &identity)
	upstream, err = e.applyCodexHTTPSessionIdentity(ctx, auth, *req, *opts, httpReq, upstream, &identity)
	if err != nil {
		return codexHTTPExchange{}, err
	}
	if route.mode != codexHTTPCompact {
		if err = helps.ValidateCodexVideo(ctx, auth, *req, *opts, httpReq, upstream, route.video, bridge); err != nil {
			closeCodexRequestBody(httpReq)
			return codexHTTPExchange{}, err
		}
	}
	reporter.SetCodexOutbound(upstream, from.String())
	reporter.BindResponseDeadlines(httpReq, &e.deadlines)

	output := codexHTTPOutput{from: from, model: req.Model, identity: identity, multiAgent: payload.multiAgent, bridge: bridge}
	output.original, output.body, output.unregister = codexStreamBodyRefs(ctx, *opts, payload.original, payload.body,
		slimCodexOriginalPayloadForTranslation(from, payload.original), slimCodexBodyForStreamUsage(payload.body))
	payload.original, payload.body = nil, nil
	dropCodexRawRequestCopies(req, opts)

	var logBody []byte
	if route.video == nil {
		logBody = payload.instructions.LogBody(upstream)
	}
	e.recordCodexHTTPRequest(ctx, auth, url, httpReq.Header, logBody)
	guardModel := route.baseModel
	if route.mode != codexHTTPCompact {
		if model := gjson.GetBytes(upstream, "model").String(); model != "" {
			guardModel = model
		}
	}
	client := reporter.TrackHTTPClient(e.newCodexHTTPClient(ctx, auth, imageRequest))
	if route.video != nil {
		client = helps.VideoHTTPClient(client)
	}
	response, err := reporter.DoCodexHTTPRequest(client, httpReq, upstream, auth, e.cfg)
	if err != nil {
		output.release()
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return codexHTTPExchange{}, err
	}
	return codexHTTPExchange{
		response: response, requestHeaders: httpReq.Header, output: output, reporter: reporter,
		searchReplay: payload.searchReplay, replayScope: payload.replayScope,
		guardModel: guardModel, imageRequest: imageRequest,
	}, nil
}

func (e *CodexExecutor) recordCodexHTTPRequest(ctx context.Context, auth *cliproxyauth.Auth, url string, headers http.Header, body []byte) {
	request := helps.UpstreamRequestLog{
		URL: url, Method: http.MethodPost, Headers: headers.Clone(), Body: body, Provider: e.Identifier(),
	}
	if auth != nil {
		request.AuthID, request.AuthLabel = auth.ID, auth.Label
		request.AuthType, request.AuthValue = auth.AccountInfo()
	}
	helps.RecordAPIRequest(ctx, e.cfg, request)
}

// Admission inspects the original status and headers before any client
// projection. Compaction observes state even on non-2xx responses.
// Rejected exchanges are closed here. The caller owns accepted exchanges.
func (x *codexHTTPExchange) admit(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, opts cliproxyexecutor.Options, mode codexHTTPMode) error {
	resp := x.response
	helps.ObserveCodexHTTPQuota(ctx, auth, resp.Header)
	x.reporter.ObserveHTTPResponse(resp.StatusCode, resp.Header)
	helps.CaptureStateHeaders(ctx, resp)
	helps.RecordAPIResponseMetadata(ctx, cfg, resp.StatusCode, resp.Header.Clone())
	x.state = helps.ManagedStateUse(ctx, auth, x.output.model, x.requestHeaders)
	if mode == codexHTTPCompact {
		x.state.Observe(resp.Header, nil)
	} else {
		transport := "http"
		if mode == codexHTTPStreaming {
			transport = "sse"
		}
		var onReject func(config.CodexResponseEvidence)
		if x.state.Version > 0 {
			// Only applied managed state can be invalidated. Keep the callback
			// independent of the response body and the rest of the exchange.
			state, headers := x.state, resp.Header
			onReject = func(evidence config.CodexResponseEvidence) {
				state.RejectGuardEvidence(headers, evidence)
			}
		}
		x.guard = helps.NewCodexResponseGuard(ctx, cfg, auth, x.guardModel, opts, mode == codexHTTPStreaming, transport,
			resp.StatusCode, resp.Header, onReject)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		x.guard.UpstreamFailure(resp.StatusCode)
		return x.reject(ctx, cfg, auth, mode)
	}
	if mode != codexHTTPCompact {
		x.state.Observe(resp.Header, nil)
	}
	return nil
}

func (x *codexHTTPExchange) reject(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, mode codexHTTPMode) error {
	defer x.output.release()
	resp := x.response
	data, err := io.ReadAll(resp.Body)
	if mode == codexHTTPStreaming {
		// Streaming reports a broken error body as a transport failure.
		// Buffered and compact calls classify the bytes read so far.
		x.closeResponse()
		if err != nil {
			helps.RecordAPIResponseError(ctx, cfg, err)
			return err
		}
	} else {
		defer x.closeResponse()
	}
	x.reporter.ObserveCodexResponse(data, "json")
	upstream := codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), data)
	logged := x.output.bridge.SanitizeError(upstream)
	helps.AppendAPIResponseChunk(ctx, cfg, logged)
	helps.DebugCodexResponseError(ctx, resp.StatusCode, resp.Header.Get("Content-Type"), logged)
	client := applyCodexIdentityExposeResponsePayload(upstream, x.output.identity)
	if mode != codexHTTPCompact {
		helps.ClearCodexReasoningReplayOnInvalidSignature(x.replayScope, resp.StatusCode, client)
	}
	failure := newCodexStatusErr(resp.StatusCode, client, resp.Header)
	helps.SanitizeCodexVideoFailure(x.output.bridge, &failure.msg, &failure.responseBody)
	return failure
}

func (x *codexHTTPExchange) close() {
	defer x.output.release()
	x.closeResponse()
}

func (x *codexHTTPExchange) closeResponse() {
	if errClose := x.response.Body.Close(); errClose != nil {
		log.Errorf("codex executor: close response body error: %v", errClose)
	}
}
