package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

const copilotRouteKey = "copilot_attempt_route"

type CopilotExecutor struct {
	cfg   *config.Config
	turns *helps.CopilotTurnLinks
	auto  *helps.CopilotAutoRouter
	now   func() time.Time
}

func NewCopilotExecutor(cfg *config.Config) *CopilotExecutor {
	turns := helps.NewCopilotTurnLinks()
	return &CopilotExecutor{cfg: cfg, turns: turns, auto: helps.NewCopilotAutoRouter(turns), now: time.Now}
}

// WithClock changes the clock used to check Auto inference-token expiry.
func (e CopilotExecutor) WithClock(now func() time.Time) *CopilotExecutor {
	if now != nil {
		e.now = now
	}
	return &e
}

// WithConfig preserves pending tool turns across auth reconciliation and config reload.
func (e CopilotExecutor) WithConfig(cfg *config.Config) *CopilotExecutor {
	e.cfg = cfg
	return &e
}

func (*CopilotExecutor) Identifier() string { return copilot.Provider }

type copilotAttemptRoute struct {
	catalog    *copilot.Catalog
	route      copilot.Route
	expiresAt  time.Time
	auto       *helps.CopilotAutoPlan
	credential string
	toolResult bool
}

func (e *CopilotExecutor) PlanRequestRoute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, countOnly bool) (cliproxyexecutor.Options, error) {
	if auth == nil {
		return opts, nil
	}
	plan, err := e.planRoute(ctx, auth, req, opts, countOnly, nil)
	if err != nil {
		return opts, err
	}
	opts.Metadata = maps.Clone(opts.Metadata)
	if opts.Metadata == nil {
		opts.Metadata = make(map[string]any, 1)
	}
	opts.Metadata[copilotRouteKey] = plan
	return opts, nil
}

func (e *CopilotExecutor) planRoute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, countOnly bool, prepare func(copilotAttemptRoute) error) (copilotAttemptRoute, error) {
	tier := copilot.ModelTier(thinking.ParseSuffix(req.Model).ModelName)
	if tier == "" {
		return e.resolveRoute(auth, req, time.Now()), nil
	}
	if err, ok := opts.Metadata[copilot.ContinuationErrorMetadataKey].(error); ok {
		return copilotAttemptRoute{}, err
	}
	if opts.Alt == "responses/compact" {
		return copilotAttemptRoute{}, statusErr{code: http.StatusBadRequest, msg: "copilot: unsupported Fusion request protocol"}
	}
	catalog := auth.ActiveCopilotCatalog(time.Now())
	if !catalog.HasTier(tier) {
		return copilotAttemptRoute{}, statusErr{code: http.StatusNotFound, msg: "copilot: Fusion tier is unavailable for this account"}
	}
	credential := copilotAutoCredential(auth)
	base, _ := auth.Metadata["base_url"].(string)
	token, _ := auth.Metadata["access_token"].(string)
	if ctx == nil {
		ctx = context.Background()
	}
	sessionID, _ := opts.Metadata["canonical_session_id"].(string)
	preview, _ := opts.Metadata[copilotRouteKey].(copilotAttemptRoute)
	var resolved copilotAttemptRoute
	err := e.auto.Plan(ctx, auth.ID, credential, sessionID, catalog, req, opts, countOnly, preview.auto, prepare != nil, e.now, func(input copilot.AutoRequest, lookup *copilot.PlanLookup) (copilot.AutoSelection, error) {
		client := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 0)
		finalize := func(doc *jsondoc.Doc) {
			helps.ApplyCopilotPayloadConfig(e.cfg, thinking.ParseSuffix(req.Model).ModelName, copilot.Provider, doc, nil, helps.PayloadRequestedModel(opts, req.Model))
		}
		var selection copilot.AutoSelection
		var errSelect error
		if tier == copilot.Balance {
			selection, errSelect = copilot.SelectAuto(ctx, client, base, token, catalog, input, e.now, finalize, lookup)
		} else {
			selection, errSelect = copilot.SelectFusion(ctx, client, base, token, catalog, input, e.now, finalize, lookup)
		}
		return selection, errSelect
	}, func(auto *helps.CopilotAutoPlan, toolResult bool) error {
		resolved = copilotAttemptRoute{auto: auto, credential: credential, toolResult: toolResult}
		if auto != nil {
			resolved.route = auto.Route()
		} else {
			// Cold token counts are estimates and do not create an Auto session.
			model, endpoint := "gpt-4.1", copilot.Chat
			switch opts.SourceFormat {
			case sdktranslator.FormatClaude:
				model, endpoint = "claude-sonnet-5", copilot.Messages
			case sdktranslator.FormatOpenAIResponse, sdktranslator.FormatCodex:
				model, endpoint = "gpt-5.1-codex", copilot.Responses
			}
			resolved.route, _ = (copilot.Model{ID: model, Endpoints: []string{endpoint}}).AutoRoute(nil)
		}
		if prepare != nil {
			return prepare(resolved)
		}
		return nil
	})
	return resolved, err
}

func copilotAutoCredential(auth *cliproxyauth.Auth) string {
	base, _ := auth.Metadata["base_url"].(string)
	token, _ := auth.Metadata["access_token"].(string)
	return fmt.Sprintf("%s\x00%s\x00%s\x00%x", auth.ID, auth.RuntimeInstanceID(), base, sha256.Sum256([]byte(token)))
}

func (e *CopilotExecutor) resolveRoute(auth *cliproxyauth.Auth, req cliproxyexecutor.Request, now time.Time) copilotAttemptRoute {
	model := strings.TrimPrefix(thinking.ParseSuffix(req.Model).ModelName, copilot.ModelPrefix)
	catalog := auth.ActiveCopilotCatalog(now)
	route, _ := catalog.Route(model)
	return copilotAttemptRoute{catalog: catalog, route: route, expiresAt: catalog.ExpiresAt()}
}

func (*CopilotExecutor) RequestToFormat(_ cliproxyexecutor.Request, opts cliproxyexecutor.Options) sdktranslator.Format {
	plan, _ := opts.Metadata[copilotRouteKey].(copilotAttemptRoute)
	return plan.route.Format
}

func (e *CopilotExecutor) Refresh(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	if auth == nil {
		return nil, statusErr{code: http.StatusUnauthorized, msg: "copilot: missing auth record"}
	}
	githubToken, _ := auth.Metadata["refresh_token"].(string)
	if githubToken == "" {
		return nil, statusErr{code: http.StatusUnauthorized, msg: "copilot: missing GitHub credential; sign in again"}
	}
	client := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 30*time.Second)
	token, err := copilot.Exchange(ctx, client, githubToken)
	if err != nil {
		return nil, err
	}
	base, err := token.API()
	if err != nil {
		return nil, err
	}
	updated := auth.Clone()
	previousBase, _ := updated.Metadata["base_url"].(string)
	updated.Metadata["access_token"] = token.Value
	updated.Metadata["base_url"] = base
	updated.Metadata["last_refresh"] = time.Now().UTC().Format(time.RFC3339)
	updated.Metadata["expired"] = time.Unix(token.ExpiresAt, 0).UTC().Format(time.RFC3339)
	// Directory discovery runs in the service-owned Copilot queue, never in
	// the shared credential refresh workers. An origin change revokes old routes.
	if previousBase != base && updated.CopilotCatalog != nil {
		updated.CopilotCatalog = copilot.UnavailableCatalog
	}
	return updated, nil
}

// HttpRequest only sends the inference credential to the account's trusted origin.
func (e *CopilotExecutor) HttpRequest(ctx context.Context, auth *cliproxyauth.Auth, req *http.Request) (*http.Response, error) {
	authorizedReq, errPrepare := e.prepareAuthorizedRequest(ctx, auth, req)
	if errPrepare != nil {
		return nil, errPrepare
	}
	return e.doHTTPRequest(authorizedReq.Context(), auth, authorizedReq, nil)
}

func (e *CopilotExecutor) prepareAuthorizedRequest(ctx context.Context, auth *cliproxyauth.Auth, req *http.Request) (*http.Request, error) {
	if req == nil || req.URL == nil || auth == nil {
		return nil, fmt.Errorf("copilot: missing request or auth record")
	}
	if ctx == nil {
		ctx = req.Context()
	}
	base, _ := auth.Metadata["base_url"].(string)
	base = strings.TrimRight(base, "/")
	token, _ := auth.Metadata["access_token"].(string)
	if token == "" || !copilot.TrustedAPI(base) {
		return nil, statusErr{code: http.StatusUnauthorized, msg: "copilot: missing usable credentials"}
	}
	if req.URL.Scheme+"://"+req.URL.Host != base || req.URL.User != nil {
		return nil, fmt.Errorf("copilot: refusing to send a credential to a different origin")
	}
	req = req.Clone(ctx)
	req.Host = ""
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	return req, nil
}

func (e *CopilotExecutor) doHTTPRequest(ctx context.Context, auth *cliproxyauth.Auth, req *http.Request, reporter *helps.UsageReporter) (*http.Response, error) {
	client := *helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 0)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if reporter != nil {
		return requestcapture.TrackHTTP(reporter.TrackHTTPClient(&client), req, nil).Do(req)
	}
	return requestcapture.TrackHTTP(&client, req, nil).Do(req)
}

type copilotPreparedRequest struct {
	grok                *helps.CopilotGrokResponses
	cachedToolReply     *helps.CopilotToolReply
	finishToolRetry     helps.CopilotToolFinish
	responseTranslators *sdktranslator.Registry
	route               copilot.Route
	turn                helps.CopilotTurn
	input               helps.CopilotTurnInput
	capture             *helps.CopilotChatCapture
	responsesCapture    *helps.CopilotResponsesCapture
	messagesCapture     *helps.CopilotMessagesCapture
	responsesInput      gjson.Result
	fusionInput         []byte // The publicly replayable input used for this draft.
	auto                *helps.CopilotAutoPlan
	replayLinks         *helps.CopilotTurnLinks
	replayAuth          string
	replayOpts          cliproxyexecutor.Options
	original, body      []byte
}

// Fusion Responses clients get function_call item IDs rebuilt from call_id.
// Grok restores its own tool items, so their IDs are left as restored.
func (p copilotPreparedRequest) rebuildsFunctionItemIDs(client sdktranslator.Format) bool {
	return p.auto != nil && p.grok == nil && p.route.Format == sdktranslator.FormatOpenAIResponse && client == sdktranslator.FormatOpenAIResponse
}

func (e *CopilotExecutor) prepare(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, stream, countOnly bool) (copilotPreparedRequest, error) {
	if auth == nil {
		return copilotPreparedRequest{}, statusErr{code: http.StatusUnauthorized, msg: "copilot: missing auth record"}
	}
	if copilot.ModelTier(thinking.ParseSuffix(req.Model).ModelName) != "" {
		var prepared copilotPreparedRequest
		_, errPlan := e.planRoute(ctx, auth, req, opts, countOnly, func(resolved copilotAttemptRoute) error {
			var err error
			var finish helps.CopilotToolFinish
			if resolved.toolResult {
				prepared.cachedToolReply, finish, err = e.auto.BeginToolRetry(ctx, resolved.auto, req, opts, stream)
				if prepared.cachedToolReply != nil || err != nil {
					return err
				}
			}
			prepared, err = e.prepareRoute(ctx, auth, req, opts, stream, countOnly, resolved)
			if err != nil && finish != nil {
				_ = finish(nil, false)
			} else {
				prepared.finishToolRetry = finish
			}
			return err
		})
		return prepared, errPlan
	}
	now := time.Now()
	// Re-resolve concrete routes against the current account allowlist.
	resolved := e.resolveRoute(auth, req, now)
	if plan, planned := opts.Metadata[copilotRouteKey].(copilotAttemptRoute); planned {
		if plan.route.Endpoint != resolved.route.Endpoint {
			return copilotPreparedRequest{}, statusErr{code: http.StatusNotFound, msg: "copilot: model route changed after refresh"}
		}
		if plan.catalog == resolved.catalog && !plan.expiresAt.IsZero() && !now.Before(plan.expiresAt) {
			return copilotPreparedRequest{}, statusErr{code: http.StatusNotFound, msg: "copilot: expired model route"}
		}
	}
	return e.prepareRoute(ctx, auth, req, opts, stream, countOnly, resolved)
}

func (e *CopilotExecutor) prepareRoute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, stream, countOnly bool, resolved copilotAttemptRoute) (copilotPreparedRequest, error) {
	route := resolved.route
	if route.Format == "" {
		return copilotPreparedRequest{}, statusErr{code: http.StatusNotFound, msg: "copilot: no supported endpoint for this model and account"}
	}
	baseModel := route.Info.ID
	from, to := opts.SourceFormat, route.Format
	responseFormat := cliproxyexecutor.ResponseFormatOrSource(opts)
	if from == sdktranslator.FormatOpenAIDecisions || to == sdktranslator.FormatOpenAIDecisions {
		return e.prepareDecisions(req, &opts, stream, countOnly, route, responseFormat)
	}
	requestTranslators := helps.CopilotTranslationRegistry(from, to)
	responseTranslators := helps.CopilotTranslationRegistry(responseFormat, to)
	hasResponse := responseTranslators.HasResponseTransformer
	if opts.Alt == "responses/compact" || (from != to && !requestTranslators.HasRequestTransformer(from, to)) || (!countOnly && to != responseFormat && !hasResponse(responseFormat, to)) {
		return copilotPreparedRequest{}, statusErr{code: http.StatusBadRequest, msg: "copilot: unsupported request or response protocol for this model"}
	}
	original := opts.OriginalRequest
	if len(original) == 0 {
		original = req.Payload
	}
	turnMode := helps.CopilotFixedModel
	if resolved.credential != "" {
		turnMode = helps.CopilotAutoInference
	}
	input := helps.ParseCopilotTurnInput(req.Payload, from, turnMode)
	history := copilotRouteHistory{replayAuth: auth.ID, replayOpts: opts}
	if err := e.prepareRouteHistory(ctx, &history, req.Payload, original, resolved.auto, to, countOnly); err != nil {
		return copilotPreparedRequest{}, err
	}
	working, translationOriginal := history.working, history.translationOriginal
	step, publicInput := history.step, history.publicInput
	replayAuth, replayOpts := history.replayAuth, history.replayOpts
	originalTo, body, err := helps.TranslateCopilotRequestPair(requestTranslators, from, to, baseModel, translationOriginal, working, stream)
	if err != nil {
		return copilotPreparedRequest{}, statusErr{code: http.StatusBadRequest, msg: err.Error()}
	}
	doc := jsondoc.NewDoc(body)
	if errSet := doc.Set("model", baseModel); errSet != nil {
		return copilotPreparedRequest{}, statusErr{code: http.StatusBadRequest, msg: "copilot: invalid request payload"}
	}
	thinkingReq := req
	if step.Role != "" {
		thinkingReq.Model = route.Info.ID
		if step.Effort != "" {
			thinkingReq.Model += "(" + step.Effort + ")"
		} else {
			doc.Reset(thinking.StripThinkingConfig(doc.Bytes(), to.String()))
			thinkingReq.Payload = thinking.StripThinkingConfig(req.Payload, from.String())
		}
	}
	if errThinking := helps.ApplyCopilotThinking(requestTranslators, doc, route, thinkingReq, opts, stream, false); errThinking != nil {
		return copilotPreparedRequest{}, errThinking
	}
	source := gjson.ParseBytes(working)
	helps.NormalizeCopilotRequest(doc, route, from, source, stream)
	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	var sourceModelIDs []string
	if (resolved.catalog != nil || resolved.credential != "") && strings.HasPrefix(req.Model, copilot.ModelPrefix) {
		sourceModelIDs = []string{thinking.ParseSuffix(req.Model).ModelName}
	}
	draft := step.Role == "draft"
	canReplay := draft || to == sdktranslator.FormatOpenAI && from != to || to == sdktranslator.FormatOpenAIResponse && from == sdktranslator.FormatOpenAI
	modelMayChange := (canReplay || route.GrokResponses) && helps.CopilotPayloadMayWrite(e.cfg, baseModel, requestedModel, from.String(), to.String(), opts.Headers, sourceModelIDs, "model")
	canReplay = canReplay && !modelMayChange
	replayLinks := e.turns
	var restored bool
	var grok *helps.CopilotGrokResponses
	var responsesCapture *helps.CopilotResponsesCapture
	if to == sdktranslator.FormatOpenAI {
		input.RelayChatToolMedia(doc)
		input.UniqueChatToolIDs(doc, from == sdktranslator.FormatClaude && baseModel == "kimi-k3")
		if canReplay {
			restored = replayLinks.RestoreChatReplay(doc, replayAuth, replayOpts, input)
		}
	}
	if to == sdktranslator.FormatOpenAIResponse {
		helps.NormalizeCopilotSystemPrompt(doc, route, from, source)
		if (draft || route.GrokResponses) && resolved.auto != nil && !publicInput.Exists() {
			// previous_response_id must expand to the public transcript on the next turn.
			publicInput = doc.Get("input")
		}
		if route.GrokResponses {
			authScope := replayAuth
			if modelMayChange {
				authScope = ""
			}
			// Private replay matches the same function names that appeared on the wire.
			grok = replayLinks.PrepareGrokResponses(doc, authScope, replayOpts)
		}
		if canReplay && from != sdktranslator.FormatClaude {
			_, restored = replayLinks.RestoreResponsesReplay(doc, replayAuth, replayOpts, gjson.Result{})
		} else if from == sdktranslator.FormatClaude && !helps.CopilotPayloadMayWrite(e.cfg, baseModel, requestedModel, from.String(), to.String(), opts.Headers, sourceModelIDs, "model", "input", "instructions", "conversation", "previous_response_id") {
			// No later payload rule can retarget this history. Bind the capture
			// to both the client transcript and the restored upstream input.
			responsesCapture, restored = replayLinks.RestoreResponsesReplay(doc, replayAuth, replayOpts, source)
			if countOnly || responseFormat != sdktranslator.FormatClaude {
				responsesCapture = nil
			}
		}
	}
	var messagesCapture *helps.CopilotMessagesCapture
	if to == sdktranslator.FormatClaude {
		if (from == sdktranslator.FormatOpenAI || draft) && !helps.CopilotPayloadMayWrite(e.cfg, baseModel, requestedModel, from.String(), to.String(), opts.Headers, sourceModelIDs, "model", "messages", "system") {
			// Derive the prefix before rolling cache breakpoints. No matching payload rule can rewrite this history.
			var chat gjson.Result
			if from == sdktranslator.FormatOpenAI {
				chat = source
			}
			messagesCapture, restored = replayLinks.PrepareMessagesReplay(doc, chat, replayAuth, replayOpts, draft)
			if countOnly || (!draft && responseFormat != sdktranslator.FormatOpenAI) {
				messagesCapture = nil
			}
		}
		if countCacheControls(doc.Bytes()) == 0 {
			doc.Reset(injectMessagesCacheControl(injectSystemCacheControl(injectToolsCacheControl(doc.Bytes()))))
			if doc.Get("messages.#").Int() == 1 && doc.Get("messages.0.role").String() == "user" {
				content := doc.Get("messages.0.content")
				if content.Type == gjson.String {
					_ = doc.Set("messages.0.content", []map[string]string{{"type": "text", "text": content.String()}})
				}
				if n := doc.Get("messages.0.content.#").Int(); n > 0 {
					_ = doc.Set(fmt.Sprintf("messages.0.content.%d.cache_control.type", n-1), "ephemeral")
				}
			}
		}
	}
	// Rebuild each continuation from the input before user rules. Otherwise a
	// replacement or positional filter on the stored prefix would run again.
	var responsesInput gjson.Result
	if resolved.auto != nil && !countOnly && (responseFormat == sdktranslator.FormatOpenAIResponse || responseFormat == sdktranslator.FormatCodex) {
		switch {
		case publicInput.Exists() || step.Role == "revision" || step.Role == "repair" || (draft || route.GrokResponses) && to == sdktranslator.FormatOpenAIResponse:
			responsesInput = publicInput
		case to == sdktranslator.FormatOpenAIResponse:
			responsesInput = doc.Get("input")
		case from == sdktranslator.FormatOpenAIResponse || from == sdktranslator.FormatCodex:
			responsesInput = source.Get("input")
		}
	}
	if resolved.auto != nil {
		// Fusion can select models that reject explicit sampling controls.
		_ = doc.Delete("temperature")
		_ = doc.Delete("top_p")
		_ = doc.Delete("top_k")
	}
	helps.ApplyCopilotPayloadConfig(e.cfg, baseModel, to.String(), doc, originalTo, requestedModel, sourceModelIDs...)
	prepared := copilotPreparedRequest{grok: grok, responseTranslators: responseTranslators, route: route, input: input, original: original, body: doc.Bytes(), messagesCapture: messagesCapture, responsesCapture: responsesCapture, responsesInput: responsesInput, fusionInput: history.fusionInput, auto: resolved.auto, replayLinks: replayLinks, replayAuth: replayAuth, replayOpts: replayOpts}
	if err := prepared.validateTranslatedPayload(doc, step.Role, restored, stream, countOnly); err != nil {
		return copilotPreparedRequest{}, err
	}
	return prepared, nil
}

func (e *CopilotExecutor) prepareDecisions(req cliproxyexecutor.Request, opts *cliproxyexecutor.Options, stream, countOnly bool, route copilot.Route, responseFormat sdktranslator.Format) (copilotPreparedRequest, error) {
	baseModel := route.Info.ID
	from, to := opts.SourceFormat, route.Format
	if from != to || responseFormat != to || stream || countOnly || opts.Stream {
		return copilotPreparedRequest{}, statusErr{code: http.StatusBadRequest, msg: "copilot: Decisions requires the non-streaming Decisions protocol"}
	}
	doc := jsondoc.NewDoc(req.Payload)
	if errSet := doc.Set("model", baseModel); errSet != nil {
		return copilotPreparedRequest{}, statusErr{code: http.StatusBadRequest, msg: "copilot: invalid Decisions payload"}
	}
	original := opts.OriginalRequest
	if len(original) == 0 {
		original = req.Payload
	}
	helps.ApplyCopilotPayloadConfig(e.cfg, baseModel, to.String(), doc, original, helps.PayloadRequestedModel(*opts, req.Model), copilot.ModelPrefix+baseModel)
	if mode := doc.Get("stream"); mode.Exists() && mode.Type != gjson.False {
		return copilotPreparedRequest{}, statusErr{code: http.StatusBadRequest, msg: "copilot: Decisions does not support streaming"}
	}
	return copilotPreparedRequest{route: route, body: doc.Bytes(), input: helps.CopilotTurnInput{Initiator: "user"}}, nil
}

type copilotRouteHistory struct {
	working, translationOriginal, fusionInput []byte
	publicInput                               gjson.Result
	step                                      copilot.FusionStep
	replayAuth                                string
	replayOpts                                cliproxyexecutor.Options
}

// Keep the public history separate from model-specific phase instructions.
func (e *CopilotExecutor) prepareRouteHistory(ctx context.Context, h *copilotRouteHistory, payload, original []byte, plan *helps.CopilotAutoPlan, to sdktranslator.Format, countOnly bool) error {
	from := h.replayOpts.SourceFormat
	working, translationOriginal := payload, original
	if plan != nil {
		h.replayAuth, h.replayOpts = plan.ReplayOptions(h.replayOpts)
		var err error
		working, err = e.auto.PrepareHistory(ctx, plan, payload, from)
		if err != nil {
			return err
		}
		if bytes.Equal(original, payload) {
			translationOriginal = working
		} else if translationOriginal, err = e.auto.PrepareHistory(ctx, plan, original, from); err != nil {
			return err
		}
	} else if (from == sdktranslator.FormatOpenAIResponse || from == sdktranslator.FormatCodex) && to != sdktranslator.FormatOpenAIResponse && gjson.GetBytes(working, "previous_response_id").String() != "" {
		return statusErr{code: http.StatusBadRequest, msg: "copilot: this model cannot resolve previous_response_id; resend the full conversation history without previous_response_id"}
	}

	h.step = plan.Step()
	if plan != nil && !countOnly && (from == sdktranslator.FormatOpenAIResponse || from == sdktranslator.FormatCodex) {
		// Record the client's Responses input before phase prompts or model-specific
		// tool schema normalization so cross-model continuations replay original schemas.
		h.publicInput = gjson.GetBytes(working, "input")
	}
	if h.step.Role == "draft" && !countOnly {
		h.fusionInput = working
	}
	if h.step.Role == "revision" || h.step.Role == "repair" {
		if !h.publicInput.Exists() {
			h.publicInput = gjson.GetBytes(working, "input")
		}
		var err error
		if bytes.Equal(working, translationOriginal) {
			working, err = plan.PhaseHistory(working, from)
			translationOriginal = working
		} else {
			working, err = plan.PhaseHistory(working, from)
			if err == nil {
				translationOriginal, err = plan.PhaseHistory(translationOriginal, from)
			}
		}
		if err != nil {
			return err
		}
	}
	h.working, h.translationOriginal = working, translationOriginal
	return nil
}

func (p *copilotPreparedRequest) validateTranslatedPayload(doc *jsondoc.Doc, role string, restored, stream, countOnly bool) error {
	route, grok := p.route, p.grok
	baseModel, to := route.Info.ID, route.Format
	if grok != nil && grok.MissingRequiredTool(doc) {
		return statusErr{code: http.StatusBadRequest, msg: "copilot: Grok tool_choice requires a tool that is unavailable on this route"}
	}
	if p.auto != nil && !countOnly && (doc.Get("model").Type != gjson.String || doc.Get("model").String() != baseModel) {
		return statusErr{code: http.StatusBadRequest, msg: "copilot: payload rules cannot change the selected Fusion model"}
	}
	if (role == "critic" || role == "escalation") && doc.Get("tools.0").Exists() {
		return statusErr{code: http.StatusBadRequest, msg: "copilot: the Fusion reviewer has no workspace tool executor"}
	}
	if restored && (doc.Get("model").Type != gjson.String || doc.Get("model").String() != baseModel) {
		return statusErr{code: http.StatusBadRequest, msg: "copilot: private replay cannot be sent to a different model"}
	}
	if !countOnly && doc.Get("stream").Bool() != stream {
		return statusErr{code: http.StatusBadRequest, msg: "copilot: payload stream mode does not match the requested response mode"}
	}
	if !countOnly && !stream && to == sdktranslator.FormatClaude && route.NonStreamingOutput > 0 && doc.Get("max_tokens").Int() > int64(route.NonStreamingOutput) {
		return statusErr{code: http.StatusBadRequest, msg: fmt.Sprintf("copilot: max_tokens exceeds this model's non-streaming limit of %d; lower max_tokens or enable streaming", route.NonStreamingOutput)}
	}
	return nil
}

func (e *CopilotExecutor) send(ctx context.Context, auth *cliproxyauth.Auth, opts cliproxyexecutor.Options, prepared *copilotPreparedRequest, reporter *helps.UsageReporter) (*http.Response, error) {
	base, _ := auth.Metadata["base_url"].(string)
	if !copilot.TrustedAPI(base) {
		return nil, statusErr{code: http.StatusUnauthorized, msg: "copilot: missing trusted API endpoint"}
	}
	upstreamURL := strings.TrimRight(base, "/") + prepared.route.Endpoint
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, upstreamURL, bytes.NewReader(prepared.body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	input := prepared.input
	wire := gjson.ParseBytes(prepared.body)
	responseFormat := cliproxyexecutor.ResponseFormatOrSource(opts)
	draft := prepared.auto.Step().Role == "draft"
	if prepared.route.Format == sdktranslator.FormatOpenAI && (draft || responseFormat != sdktranslator.FormatOpenAI) {
		prepared.capture = prepared.replayLinks.NewChatCapture(prepared.replayAuth, prepared.replayOpts, wire)
	}
	if prepared.route.Format == sdktranslator.FormatOpenAIResponse && (responseFormat == sdktranslator.FormatOpenAI || draft && responseFormat != sdktranslator.FormatClaude) {
		prepared.responsesCapture = prepared.replayLinks.NewResponsesCapture(prepared.replayAuth, prepared.replayOpts, wire)
	}
	if prepared.auto != nil {
		if !prepared.auto.ValidAt(e.now()) {
			return nil, copilot.AutoSelectionError{Status: http.StatusBadRequest, Detail: "turn token expired; submit a new user turn"}
		}
		prepared.turn = prepared.auto.Turn()
		if token := prepared.auto.SessionToken(); token != "" {
			httpReq.Header.Set("Copilot-Session-Token", token)
		}
	} else {
		prepared.turn = e.turns.Resolve(auth.ID, input, opts, prepared.route.Format, wire)
	}
	helps.SetCopilotInferenceHeaders(httpReq.Header, prepared.route, wire, input.Initiator, prepared.turn)
	if role := prepared.auto.Step().Role; role == "critic" || role == "escalation" {
		httpReq.Header.Set("X-Interaction-Type", "conversation-agent")
		httpReq.Header.Set("X-Interaction-Id", httpReq.Header.Get("X-Client-Session-Id"))
	}
	reporter.SetRequestServiceTierFromPayload(prepared.body)
	authorizedReq, errPrepare := e.prepareAuthorizedRequest(ctx, auth, httpReq)
	if errPrepare != nil {
		return nil, errPrepare
	}
	authType, authValue := auth.AccountInfo()
	loggedHeaders := authorizedReq.Header.Clone()
	loggedHeaders.Del("Authorization")
	loggedHeaders.Del("Copilot-Session-Token")
	helps.RecordAPIRequest(ctx, e.cfg, helps.UpstreamRequestLog{
		URL:       upstreamURL,
		Method:    http.MethodPost,
		Headers:   loggedHeaders,
		Body:      prepared.auto.Redact(prepared.body),
		Provider:  e.Identifier(),
		AuthID:    auth.ID,
		AuthLabel: auth.Label,
		AuthType:  authType,
		AuthValue: authValue,
	})
	resp, errDo := e.doHTTPRequest(authorizedReq.Context(), auth, authorizedReq, reporter)
	if errDo != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, errDo)
		return nil, errDo
	}
	resp.Header.Del("Copilot-Session-Token")
	helps.RecordAPIResponseMetadata(ctx, e.cfg, resp.StatusCode, resp.Header.Clone())
	body, errDecode := decodeResponseBody(resp.Body, resp.Header.Get("Content-Encoding"))
	if errDecode != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, errDecode)
		return nil, statusErr{code: http.StatusBadGateway, msg: "copilot: invalid upstream content encoding"}
	}
	resp.Body = body
	resp.Header.Del("Copilot-Session-Token")
	resp.Header.Del("Content-Encoding")
	resp.Header.Del("Content-Length")
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer closeCopilotResponse(resp.Body)
		payload, errRead := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		payload = prepared.auto.Redact(payload)
		helps.AppendAPIResponseChunk(ctx, e.cfg, payload)
		if errRead != nil {
			helps.RecordAPIResponseError(ctx, e.cfg, errRead)
		}
		return nil, statusErr{code: resp.StatusCode, msg: string(payload), retryAfter: parseXAIRetryAfterHeader(resp.Header.Get("Retry-After"), time.Now())}
	}
	return resp, nil
}

func closeCopilotResponse(body io.Closer) {
	if err := body.Close(); err != nil {
		log.Debug("copilot: failed to close upstream response")
	}
}

func (e *CopilotExecutor) CountTokens(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	prepared, err := e.prepare(ctx, auth, req, opts, false, true)
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}
	var count int64
	if prepared.route.Format == sdktranslator.FormatClaude {
		enc, errTok := helps.TokenizerForModel(prepared.route.Info.ID)
		if errTok != nil {
			return cliproxyexecutor.Response{}, errTok
		}
		n, errCount := enc.Count(string(prepared.body))
		count, err = int64(n), errCount
	} else {
		enc, errTokenizer := helps.TokenizerForModel(prepared.route.Info.ID)
		if errTokenizer != nil {
			return cliproxyexecutor.Response{}, errTokenizer
		}
		if prepared.route.Format == sdktranslator.FormatOpenAIResponse {
			count, err = countCodexInputTokens(enc, prepared.body)
		} else {
			count, err = helps.CountOpenAIChatTokens(enc, prepared.body)
		}
	}
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}
	var payload []byte
	switch cliproxyexecutor.ResponseFormatOrSource(opts) {
	case sdktranslator.FormatGemini:
		payload = common.GeminiTokenCountJSON(count)
	case sdktranslator.FormatClaude, sdktranslator.FormatOpenAIResponse:
		payload = common.ClaudeInputTokensJSON(count)
	default:
		payload = helps.BuildOpenAIUsageJSON(count)
	}
	return cliproxyexecutor.Response{Payload: payload, Headers: http.Header{"X-Cpa-Token-Count": {"estimated"}}}, nil
}
