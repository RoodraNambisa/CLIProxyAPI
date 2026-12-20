package executor

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	devinauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/devin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/devinquota"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	internalsignature "github.com/router-for-me/CLIProxyAPI/v6/internal/signature"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"google.golang.org/protobuf/encoding/protowire"
)

// DevinExecutor executes requests against the Codeium/Devin Connect-RPC backend.
type DevinExecutor struct {
	cfg *config.Config
}

// NewDevinExecutor creates a new Devin executor instance.
func NewDevinExecutor(cfg *config.Config) *DevinExecutor {
	return &DevinExecutor{
		cfg: cfg,
	}
}

// Identifier returns the unique provider key for Devin.
func (e *DevinExecutor) Identifier() string {
	return "devin"
}

// RequestToFormat specifies that Devin expects the interactions intermediate format.
func (e *DevinExecutor) RequestToFormat(_ cliproxyexecutor.Request, _ cliproxyexecutor.Options) sdktranslator.Format {
	return sdktranslator.FormatInteractions
}

// PrepareRequest decorates the outgoing HTTP request with Devin Connect-RPC headers.
func (e *DevinExecutor) PrepareRequest(req *http.Request, auth *cliproxyauth.Auth) error {
	if req == nil {
		return nil
	}
	apiKey, _, _ := devinAuthCredentials(auth)
	if apiKey != "" {
		// Codeium/Devin Connect-RPC upstream expects "Basic <token>-<token>" as its wire authentication header.
		req.Header.Set("Authorization", "Basic "+apiKey+"-"+apiKey)
	}
	req.Header.Set("Content-Type", "application/connect+proto")
	req.Header.Set("Connect-Protocol-Version", "1")
	req.Header.Set("Accept", "*/*")
	// Native devin-cli attaches Sentry-Trace only to chat streaming, omitting it on unary status/catalog calls.
	isUnary := req.URL != nil && (strings.Contains(req.URL.Path, "GetUserStatus") || strings.Contains(req.URL.Path, "GetCliModelConfigs") || strings.Contains(req.URL.Path, "SeatManagementService"))
	if !isUnary && req.Header.Get("Sentry-Trace") == "" {
		req.Header.Set("Sentry-Trace", helps.GenerateDevinSentryTrace())
	}
	// Native devin-cli suppresses User-Agent header entirely on the wire.
	// In Go net/http, setting the header slice to empty string suppresses default Go-http-client injection.
	req.Header["User-Agent"] = []string{""}

	var attrs map[string]string
	if auth != nil {
		attrs = auth.Attributes
	}
	util.ApplyCustomHeadersFromAttrs(req, attrs)
	return nil
}

// HttpRequest injects Devin credentials into the request and executes it.
func (e *DevinExecutor) HttpRequest(ctx context.Context, auth *cliproxyauth.Auth, req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, fmt.Errorf("devin executor: request is nil")
	}
	if ctx == nil {
		ctx = req.Context()
	}
	_, base, _ := devinAuthCredentials(auth)
	if req.URL == nil || req.URL.User != nil || !strings.HasPrefix(req.URL.String(), strings.TrimRight(base, "/")+"/") {
		return nil, errors.New("devin: invalid credential origin")
	}
	httpReq := req.Clone(ctx)
	httpReq.Host = ""
	if err := e.PrepareRequest(httpReq, auth); err != nil {
		return nil, err
	}
	httpClient := helps.NewDevinClient(ctx, e.cfg, auth)
	return httpClient.Do(httpReq)
}

// Refresh updates Devin user status, plan, and quota signals.
func (e *DevinExecutor) Refresh(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	if auth == nil {
		return nil, errors.New("devin executor: auth is nil")
	}

	sessionToken, baseURL, deviceSeed := devinAuthCredentials(auth)
	if sessionToken == "" {
		return auth, nil
	}

	httpClient := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 30*time.Second)
	authService := devinauth.NewDevinAuthService(httpClient)
	if baseURL != "" {
		authService.SetServerBaseURL(baseURL)
	}

	status, err := authService.FetchUserStatus(ctx, sessionToken, deviceSeed)
	if err != nil {
		log.Warnf("devin executor: failed to refresh user status for %s: %v", auth.ID, err)
		return auth, err
	}

	updated := auth.Clone()
	if updated.Metadata == nil {
		updated.Metadata = make(map[string]any)
	}
	if updated.Attributes == nil {
		updated.Attributes = make(map[string]string)
	}

	if status.Email != "" {
		updated.Metadata["email"] = status.Email
		updated.Attributes["email"] = status.Email
	}
	if status.UserName != "" {
		updated.Metadata["user_name"] = status.UserName
		updated.Attributes["user_name"] = status.UserName
	}
	if status.UserID != "" {
		updated.Metadata["user_id"] = status.UserID
		updated.Attributes["user_id"] = status.UserID
	}
	if status.TeamID != "" {
		updated.Metadata["team_id"] = status.TeamID
		updated.Attributes["team_id"] = status.TeamID
	}
	if status.Plan != "" {
		updated.Metadata["plan"] = status.Plan
		updated.Attributes["plan"] = status.Plan
	}
	if status.OrgID != "" {
		updated.Metadata["org_id"] = status.OrgID
		updated.Attributes["org_id"] = status.OrgID
	}
	if status.OrgName != "" {
		updated.Metadata["org_name"] = status.OrgName
		updated.Attributes["org_name"] = status.OrgName
	}

	// Quota observation signals for management UI and conductor
	signals := map[string]string{}
	if status.Plan != "" {
		signals["plan"] = status.Plan
	}
	signals["daily_quota_remaining_percent"] = fmt.Sprintf("%d%%", status.DailyQuotaRemainingPercent)
	signals["weekly_quota_remaining_percent"] = fmt.Sprintf("%d%%", status.WeeklyQuotaRemainingPercent)
	if !status.DailyQuotaResetAt.IsZero() {
		signals["daily_quota_reset_at"] = status.DailyQuotaResetAt.Format(time.RFC3339)
	}
	if !status.WeeklyQuotaResetAt.IsZero() {
		signals["weekly_quota_reset_at"] = status.WeeklyQuotaResetAt.Format(time.RFC3339)
	}
	if !status.PlanStart.IsZero() {
		signals["plan_start"] = status.PlanStart.Format(time.RFC3339)
	}
	if !status.PlanEnd.IsZero() {
		signals["plan_end"] = status.PlanEnd.Format(time.RFC3339)
	}
	updated.Metadata["quota_signals"] = signals
	updated.Metadata["last_refresh"] = time.Now().UTC().Format(time.RFC3339)
	updated.LastRefreshedAt = time.Now()

	return updated, nil
}

// CountTokens provides token counting for Devin requests.
func (e *DevinExecutor) CountTokens(_ context.Context, _ *cliproxyauth.Auth, req cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	// Devin has no standalone token count endpoint; estimate via length heuristic.
	promptTokens := int64(len(req.Payload) / 4)
	out := []byte(fmt.Sprintf(`{"total_tokens":%d,"input_tokens":%d}`, promptTokens, promptTokens))
	return cliproxyexecutor.Response{Payload: out}, nil
}

// Execute performs non-streaming execution against the Devin backend.
func (e *DevinExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	targetModel := thinking.ParseSuffix(req.Model).ModelName

	reporter := helps.NewExecutorUsageReporter(ctx, e, targetModel, auth)
	defer reporter.TrackFailure(ctx, &err)

	httpReq, chatModelUID, logBody, errPrep := e.prepareDevinHTTPRequest(ctx, auth, req, opts)
	if errPrep != nil {
		return resp, errPrep
	}

	authID, authLabel, authType, authValue := devinAuthLogFields(auth)
	helps.RecordAPIRequest(ctx, e.cfg, helps.UpstreamRequestLog{
		URL:       httpReq.URL.String(),
		Method:    http.MethodPost,
		Headers:   devinLogHeaders(httpReq.Header),
		Body:      logBody,
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	})

	httpClient := reporter.TrackHTTPClient(helps.NewDevinClient(ctx, e.cfg, auth))
	httpResp, errDo := requestcapture.TrackHTTP(httpClient, httpReq, nil).Do(httpReq)
	if errDo != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, errDo)
		return resp, errDo
	}
	defer func() {
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("devin executor: close response body error: %v", errClose)
		}
	}()

	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		errData, errRead := io.ReadAll(io.LimitReader(httpResp.Body, 1<<20))
		helps.AppendAPIResponseChunk(ctx, e.cfg, errData)
		if errRead != nil {
			helps.RecordAPIResponseError(ctx, e.cfg, errRead)
		}
		return resp, newDevinStatusErrorForAuth(httpResp.StatusCode, httpResp.Header, errData, auth)
	}

	interactionsJSON, respLog, errConsume := consumeDevinFramesToInteractionsForAuth(httpResp.Body, req.Model, chatModelUID, auth, devinOriginal(req, opts))

	if respLog != nil || len(interactionsJSON) > 0 {
		logRespBody := helps.BuildDevinUpstreamResponseLogBody(respLog, interactionsJSON)
		helps.AppendAPIResponseChunk(ctx, e.cfg, logRespBody)
	}
	var patchDiagnostics *helps.DevinApplyPatchDiagnostics
	var upstreamUsage *helps.DevinUsage
	if respLog != nil {
		upstreamUsage = respLog.Usage
		patchDiagnostics = respLog.ApplyPatchDiagnostics
	}
	if errConsume != nil {
		if upstreamUsage != nil {
			publishDevinUsageFailure(ctx, reporter, upstreamUsage, errConsume)
		}
		if ctx.Err() == nil {
			helps.RecordAPIResponseError(ctx, e.cfg, errConsume)
		}
		return resp, errConsume
	}

	targetFormat := cliproxyexecutor.ResponseFormatOrSource(opts)
	var param any
	out := sdktranslator.TranslateNonStream(ctx, sdktranslator.FormatInteractions, targetFormat, req.Model, devinOriginal(req, opts), req.Payload, interactionsJSON, &param)
	if len(out) == 0 {
		patchErr := devinApplyPatchStatusError(patchDiagnostics.Render(param, ""))
		if upstreamUsage != nil {
			publishDevinUsageFailure(ctx, reporter, upstreamUsage, patchErr)
		}
		if ctx.Err() == nil {
			helps.RecordAPIResponseError(ctx, e.cfg, patchErr)
		}
		return cliproxyexecutor.Response{}, patchErr
	}
	reporter.Publish(ctx, upstreamUsage.UsageDetail())
	if targetFormat == sdktranslator.FormatOpenAIResponse {
		out = helps.EnsureResponsesUsageDetails(out)
	}
	return cliproxyexecutor.Response{Payload: out, Headers: httpResp.Header.Clone()}, nil
}

// ExecuteStream performs streaming execution against the Devin backend.
func (e *DevinExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	targetModel := thinking.ParseSuffix(req.Model).ModelName

	reporter := helps.NewExecutorUsageReporter(ctx, e, targetModel, auth)
	defer reporter.TrackFailure(ctx, &err)

	httpReq, chatModelUID, logBody, errPrep := e.prepareDevinHTTPRequest(ctx, auth, req, opts)
	if errPrep != nil {
		return nil, errPrep
	}

	authID, authLabel, authType, authValue := devinAuthLogFields(auth)
	helps.RecordAPIRequest(ctx, e.cfg, helps.UpstreamRequestLog{
		URL:       httpReq.URL.String(),
		Method:    http.MethodPost,
		Headers:   devinLogHeaders(httpReq.Header),
		Body:      logBody,
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	})

	httpClient := reporter.TrackHTTPClient(helps.NewDevinClient(ctx, e.cfg, auth))
	httpResp, errDo := requestcapture.TrackHTTP(httpClient, httpReq, nil).Do(httpReq)
	if errDo != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, errDo)
		return nil, errDo
	}
	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		errData, errRead := io.ReadAll(io.LimitReader(httpResp.Body, 1<<20))
		_ = httpResp.Body.Close()
		helps.AppendAPIResponseChunk(ctx, e.cfg, errData)
		if errRead != nil {
			helps.RecordAPIResponseError(ctx, e.cfg, errRead)
		}
		return nil, newDevinStatusErrorForAuth(httpResp.StatusCode, httpResp.Header, errData, auth)
	}

	out := make(chan cliproxyexecutor.StreamChunk)
	responseFormat := cliproxyexecutor.ResponseFormatOrSource(opts)

	streamCtx, cancelStream := context.WithCancel(ctx)

	go func() {
		<-streamCtx.Done()
		_ = httpResp.Body.Close()
	}()

	go func() {
		defer close(out)
		defer cancelStream()
		defer func() {
			if errClose := httpResp.Body.Close(); errClose != nil {
				log.Errorf("devin executor: close stream body error: %v", errClose)
			}
		}()

		e.streamDevinFramesForAuth(streamCtx, httpResp.Body, req, opts, chatModelUID, responseFormat, reporter, out, auth)
	}()

	return &cliproxyexecutor.StreamResult{
		Headers: httpResp.Header.Clone(),
		Chunks:  out,
	}, nil
}

func (e *DevinExecutor) prepareDevinHTTPRequest(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*http.Request, string, []byte, error) {
	apiKey, baseURL, deviceSeed := devinAuthCredentials(auth)
	if apiKey == "" {
		return nil, "", nil, fmt.Errorf("devin credentials missing: api_key or session_token required")
	}

	payload := req.Payload
	isInteractionsSource := opts.SourceFormat == "" || opts.SourceFormat == sdktranslator.FormatInteractions
	if !isInteractionsSource {
		if !sdktranslator.HasRequestTransformer(opts.SourceFormat, sdktranslator.FormatInteractions) {
			return nil, "", nil, statusErr{code: 400, msg: "devin: unsupported protocol"}
		}
		wire, err := sdktranslator.TranslateRequestChecked(opts.SourceFormat, sdktranslator.FormatInteractions, req.Model, payload, opts.Stream)
		if err != nil {
			return nil, "", nil, err
		}
		payload = wire
	}
	if opts.Alt == "responses/compact" {
		return nil, "", nil, statusErr{code: 400, msg: "devin: compact is not supported"}
	}
	systemPrompt, prompts, tools, temp, maxTokens, sessionID, cascadeID, thinkingLevel, budgetTokens := parseInteractionsPayload(payload, opts.OriginalRequest)
	if opts.SourceFormat == sdktranslator.FormatClaude {
		if directive := thinking.ClaudeEffortDirective(req.Payload); directive != "" {
			thinkingLevel = directive
		}
	}
	// Devin cannot fetch a remote uri or take audio, video or documents. A user turn left
	// with nothing else to send is refused here, before any upstream call.
	prompts, errTurns := helps.CheckDevinUserTurns(prompts)
	if errTurns != nil {
		return nil, "", nil, errTurns
	}
	sessionID, cascadeID = resolveDevinSessionAndCascadeIDs(ctx, sessionID, cascadeID, opts)

	baseModel := thinking.ParseSuffix(req.Model).ModelName
	if modelInfo := registry.LookupModelInfo(baseModel, "devin"); modelInfo != nil && modelInfo.MaxCompletionTokens > 0 {
		if maxTokens > modelInfo.MaxCompletionTokens || maxTokens <= 0 {
			maxTokens = modelInfo.MaxCompletionTokens
		}
	}

	chatModelUID := helps.ResolveDevinChatModelUID(req.Model, thinkingLevel, budgetTokens)

	helps.RestoreDevinToolCallIDs(prompts)
	var matcher *helps.SensitiveWordMatcher

	protoBytes := helps.BuildDevinGetChatMessageRequest(
		apiKey,
		deviceSeed,
		chatModelUID,
		systemPrompt,
		prompts,
		tools,
		temp,
		maxTokens,
		sessionID,
		cascadeID,
		matcher,
	)

	var logBody []byte
	var errPayload error
	protoBytes, logBody, errPayload = helps.FinalizeDevinPayload(protoBytes, func(body []byte) []byte {
		original := helps.DevinPayloadDefaultsSource(body, payload)
		return helps.ApplyPayloadConfigWithRequest(e.cfg, baseModel, "devin", opts.SourceFormat.String(), "", body, original, helps.PayloadRequestedModel(opts, req.Model), helps.PayloadRequestPath(opts), opts.Headers)
	})
	if errPayload != nil {
		return nil, "", nil, errPayload
	}

	framed := helps.WrapConnectEnvelope(protoBytes)
	url := strings.TrimRight(baseURL, "/") + helps.DevinChatPath

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(framed))
	if err != nil {
		return nil, "", nil, err
	}

	if err := e.PrepareRequest(httpReq, auth); err != nil {
		return nil, "", nil, err
	}

	return httpReq, chatModelUID, logBody, nil
}

const maxDevinToolCalls = 128

func (e *DevinExecutor) streamDevinFrames(
	ctx context.Context,
	body io.Reader,
	req cliproxyexecutor.Request,
	opts cliproxyexecutor.Options,
	chatModelUID string,
	responseFormat sdktranslator.Format,
	reporter *helps.UsageReporter,
	out chan<- cliproxyexecutor.StreamChunk,
) {
	e.streamDevinFramesForAuth(ctx, body, req, opts, chatModelUID, responseFormat, reporter, out, nil)
}

func consumeDevinFramesToInteractions(body io.Reader, model, chatModelUID string, original ...[]byte) ([]byte, *helps.DevinUpstreamResponseLog, error) {
	return consumeDevinFramesToInteractionsForAuth(body, model, chatModelUID, nil, original...)
}

func parseInteractionsPayload(payload, originalRequest []byte) (
	systemPrompt string,
	prompts []helps.DevinPrompt,
	tools []helps.DevinTool,
	temperature *float64,
	maxTokens int,
	sessionID string,
	cascadeID string,
	thinkingLevel string,
	budgetTokens int,
) {
	root := gjson.ParseBytes(payload)

	// 1. System prompt
	systemPrompt = strings.TrimSpace(root.Get("system_instruction").String())
	if systemPrompt == "" {
		systemPrompt = strings.TrimSpace(root.Get("systemInstruction").String())
	}

	// 2. Generation config
	genCfg := root.Get("generation_config")
	if !genCfg.Exists() {
		genCfg = root.Get("generationConfig")
	}
	if genCfg.Exists() {
		if t := genCfg.Get("temperature"); t.Exists() {
			val := t.Float()
			temperature = &val
		}
		maxTokens = int(genCfg.Get("max_output_tokens").Int())
		thinkingLevel = genCfg.Get("thinking_level").String()
		budgetTokens = int(genCfg.Get("thinking_config.thinking_budget").Int())
	}
	if temperature == nil {
		if origRoot := gjson.ParseBytes(originalRequest); origRoot.Get("temperature").Exists() {
			val := origRoot.Get("temperature").Float()
			temperature = &val
		} else if root.Get("temperature").Exists() {
			val := root.Get("temperature").Float()
			temperature = &val
		}
	}
	if maxTokens <= 0 {
		maxTokens = helps.DevinDefaultMaxTokens
	}

	// 3. Session and Cascade ID
	// Prioritize stable session identifiers across turns (session_id, sessionId, conversation_id)
	// to ensure upstream session ID and cascade ID remain stable, preserving prompt caching.
	// Fall back to previous_interaction_id only when no stable session identifier exists.
	sessionID = strings.TrimSpace(firstNonEmpty(
		root.Get("session_id").String(),
		root.Get("sessionId").String(),
		root.Get("conversation_id").String(),
		root.Get("previous_interaction_id").String(),
	))
	if sessionID == "" && len(originalRequest) > 0 {
		origRoot := gjson.ParseBytes(originalRequest)
		sessionID = strings.TrimSpace(firstNonEmpty(
			origRoot.Get("session_id").String(),
			origRoot.Get("sessionId").String(),
			origRoot.Get("conversation_id").String(),
			origRoot.Get("previous_interaction_id").String(),
		))
	}
	cascadeID = sessionID

	// 4. Repeated History Prompts
	var pendingToolCalls []string
	matchPendingToolCall := func(id string) (bool, string) {
		matchedIdx := -1
		if id != "" {
			for idx, pendingID := range pendingToolCalls {
				if pendingID == id {
					matchedIdx = idx
					break
				}
			}
		} else if len(pendingToolCalls) > 0 {
			matchedIdx = 0
		}
		if matchedIdx >= 0 {
			matchedID := pendingToolCalls[matchedIdx]
			pendingToolCalls = append(pendingToolCalls[:matchedIdx], pendingToolCalls[matchedIdx+1:]...)
			finalID := id
			if finalID == "" {
				finalID = matchedID
			}
			return true, finalID
		}
		return false, ""
	}

	inputRes := root.Get("input")
	if inputRes.IsArray() {
		for _, step := range inputRes.Array() {
			stepType := strings.ToLower(strings.TrimSpace(step.Get("type").String()))
			switch stepType {
			case "user_input":
				text, images, droppedPart := extractInteractionsStepContent(step)
				prompts = append(prompts, helps.DevinPrompt{
					MessageID:   uuid.New().String(),
					Source:      1,
					Content:     text,
					Images:      images,
					DroppedPart: droppedPart,
				})

			case "model_output":
				text := extractInteractionsStepText(step)
				sigStr := firstNonEmpty(step.Get("signature").String(), step.Get("thought_signature").String())
				sigBytes, sigType := parseSignatureBytes(sigStr)
				if len(prompts) > 0 && prompts[len(prompts)-1].Source == 2 {
					if prompts[len(prompts)-1].Content != "" {
						prompts[len(prompts)-1].Content += "\n" + text
					} else {
						prompts[len(prompts)-1].Content = text
					}
					if len(sigBytes) > 0 && len(prompts[len(prompts)-1].Signature) == 0 {
						prompts[len(prompts)-1].Signature = sigBytes
						prompts[len(prompts)-1].SignatureType = sigType
					}
				} else {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID:     uuid.New().String(),
						Source:        2,
						Content:       text,
						Signature:     sigBytes,
						SignatureType: sigType,
					})
				}

			case "thought":
				// If previous prompt was assistant, attach thinking; otherwise append assistant prompt
				text := extractInteractionsStepText(step)
				sigStr := firstNonEmpty(step.Get("signature").String(), step.Get("thought_signature").String())
				var sigBytes []byte
				var sigType string
				openAI := step.Get("signature_type").String() == "openai" && internalsignature.IsDevinOpenAIReasoningSignature(sigStr)
				if openAI {
					sigBytes, sigType = []byte(sigStr), "openai"
				} else {
					sigBytes, sigType = parseSignatureBytes(sigStr)
				}
				if len(prompts) > 0 && prompts[len(prompts)-1].Source == 2 && !(openAI && len(prompts[len(prompts)-1].Signature) > 0) {
					if prompts[len(prompts)-1].Thinking != "" {
						prompts[len(prompts)-1].Thinking += "\n\n" + text
					} else {
						prompts[len(prompts)-1].Thinking = text
					}
					if len(sigBytes) > 0 && len(prompts[len(prompts)-1].Signature) == 0 {
						prompts[len(prompts)-1].Signature = sigBytes
						prompts[len(prompts)-1].SignatureType = sigType
					}
				} else {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID:     uuid.New().String(),
						Source:        2,
						Thinking:      text,
						Signature:     sigBytes,
						SignatureType: sigType,
					})
				}

			case "function_call":
				name := step.Get("name").String()
				id := firstNonEmpty(step.Get("id").String(), step.Get("call_id").String())
				argsRes := step.Get("arguments")
				var args string
				if argsRes.Type == gjson.String {
					args = argsRes.String()
				} else if argsRes.Exists() {
					args = argsRes.Raw
				}
				tc := helps.DevinToolCall{ID: id, Name: name, Arguments: args}
				if len(prompts) > 0 && prompts[len(prompts)-1].Source == 2 {
					prompts[len(prompts)-1].ToolCalls = append(prompts[len(prompts)-1].ToolCalls, tc)
				} else {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID: uuid.New().String(),
						Source:    2,
						ToolCalls: []helps.DevinToolCall{tc},
					})
				}
				pendingToolCalls = append(pendingToolCalls, id)

			case "function_result":
				id := firstNonEmpty(step.Get("call_id").String(), step.Get("id").String())
				resText, resImages := extractFunctionResultContent(step)
				if matched, matchedID := matchPendingToolCall(id); matched {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID:  uuid.New().String(),
						Source:     4,
						ToolCallID: matchedID,
						Content:    resText,
						Images:     resImages,
					})
				} else {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID:          uuid.New().String(),
						Source:             1,
						OriginalToolCallID: id,
						IsOrphanedTool:     true,
						Content:            resText,
						Images:             resImages,
					})
				}
			}
		}
	} else if messagesRes := root.Get("messages"); messagesRes.IsArray() {
		// Fallback for direct OpenAI format if not translated
		for _, m := range messagesRes.Array() {
			role := strings.ToLower(strings.TrimSpace(m.Get("role").String()))
			switch role {
			case "system", "developer":
				if systemPrompt == "" {
					systemPrompt = m.Get("content").String()
				}
			case "user":
				text, images, droppedPart := extractInteractionsStepContent(m)
				prompts = append(prompts, helps.DevinPrompt{
					MessageID:   uuid.New().String(),
					Source:      1,
					Content:     text,
					Images:      images,
					DroppedPart: droppedPart,
				})
			case "assistant":
				text := extractInteractionsStepText(m)
				var toolCalls []helps.DevinToolCall
				if tcRes := m.Get("tool_calls"); tcRes.IsArray() {
					for _, tcItem := range tcRes.Array() {
						tcID := firstNonEmpty(tcItem.Get("id").String(), tcItem.Get("call_id").String())
						tcName := tcItem.Get("function.name").String()
						if tcName == "" {
							tcName = tcItem.Get("name").String()
						}
						var tcArgs string
						fnArgs := tcItem.Get("function.arguments")
						if !fnArgs.Exists() {
							fnArgs = tcItem.Get("arguments")
						}
						if fnArgs.Type == gjson.String {
							tcArgs = fnArgs.String()
						} else if fnArgs.Exists() {
							tcArgs = fnArgs.Raw
						}
						toolCalls = append(toolCalls, helps.DevinToolCall{
							ID:        tcID,
							Name:      tcName,
							Arguments: tcArgs,
						})
						pendingToolCalls = append(pendingToolCalls, tcID)
					}
				}
				prompts = append(prompts, helps.DevinPrompt{
					MessageID: uuid.New().String(),
					Source:    2,
					Content:   text,
					ToolCalls: toolCalls,
				})
			case "tool":
				id := firstNonEmpty(m.Get("tool_call_id").String(), m.Get("id").String(), m.Get("call_id").String())
				resText, resImages := extractFunctionResultContent(m)
				if matched, matchedID := matchPendingToolCall(id); matched {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID:  uuid.New().String(),
						Source:     4,
						ToolCallID: matchedID,
						Content:    resText,
						Images:     resImages,
					})
				} else {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID:          uuid.New().String(),
						Source:             1,
						OriginalToolCallID: id,
						IsOrphanedTool:     true,
						Content:            resText,
						Images:             resImages,
					})
				}
			}
		}
	}

	// 5. Bypass from OriginalRequest if signatures, reasoning, or images were lost in translator
	if len(originalRequest) > 0 {
		supplementSignaturesFromOriginal(originalRequest, prompts)
		supplementImagesFromOriginal(originalRequest, prompts)
	}

	// 6. Tools
	toolsRes := root.Get("tools")
	if toolsRes.IsArray() {
		appendDevinTool := func(t gjson.Result) {
			name := t.Get("name").String()
			if name == "" || translatorcommon.IsDevinCodexAppAutomationUpdate("", name) {
				return
			}
			desc := t.Get("description").String()
			desc = translatorcommon.SanitizeDevinToolDescription(name, desc)
			params := t.Get("parameters").Raw
			if len(params) == 0 {
				params = t.Get("parametersJsonSchema").Raw
			}
			tools = append(tools, helps.DevinTool{
				Name:        name,
				Description: desc,
				Parameters:  []byte(params),
			})
		}
		for _, t := range toolsRes.Array() {
			if t.Get("type").String() == "namespace" && strings.EqualFold(strings.TrimSpace(t.Get("name").String()), "mcp__codex_app") {
				children := t.Get("tools")
				if !children.Exists() || !children.IsArray() {
					children = t.Get("children")
				}
				if children.Exists() && children.IsArray() {
					for _, c := range children.Array() {
						childName := c.Get("name").String()
						if strings.EqualFold(strings.TrimSpace(childName), "automation_update") {
							continue
						}
						appendDevinTool(c)
					}
				}
				continue
			}
			if decls := t.Get("function_declarations"); decls.Exists() && decls.IsArray() {
				for _, d := range decls.Array() {
					appendDevinTool(d)
				}
				continue
			}
			if decls := t.Get("functionDeclarations"); decls.Exists() && decls.IsArray() {
				for _, d := range decls.Array() {
					appendDevinTool(d)
				}
				continue
			}
			appendDevinTool(t)
		}
	}

	return
}

func parseDataURL(raw string) (mimeType string, data string, ok bool) {
	raw = strings.TrimSpace(raw)
	if !strings.HasPrefix(raw, "data:") {
		return "", "", false
	}
	idxComma := strings.Index(raw, ",")
	if idxComma < 0 {
		return "", "", false
	}
	header := raw[5:idxComma]
	data = raw[idxComma+1:]
	parts := strings.Split(header, ";")
	mimeType = strings.TrimSpace(parts[0])
	if mimeType == "" {
		mimeType = "image/png"
	}
	return mimeType, data, true
}

func mimeExtension(mime string) string {
	switch strings.ToLower(strings.TrimSpace(mime)) {
	case "image/jpeg", "image/jpg":
		return "jpg"
	case "image/webp":
		return "webp"
	case "image/gif":
		return "gif"
	default:
		return "png"
	}
}

func extractDevinImage(part gjson.Result) (helps.DevinImage, bool) {
	partType := strings.ToLower(strings.TrimSpace(part.Get("type").String()))
	if partType != "image" && partType != "input_image" && partType != "image_url" {
		return helps.DevinImage{}, false
	}
	base64Data := strings.TrimSpace(part.Get("data").String())
	mimeType := strings.TrimSpace(part.Get("mime_type").String())

	if base64Data == "" {
		base64Data = strings.TrimSpace(part.Get("source.data").String())
		if mimeType == "" {
			mimeType = strings.TrimSpace(part.Get("source.media_type").String())
		}
	}

	if base64Data == "" {
		// uri and file_uri are Interactions spellings of url; only a data URL is usable.
		url := firstNonEmpty(part.Get("image_url.url").String(), part.Get("image_url").String(), part.Get("url").String(), part.Get("uri").String(), part.Get("file_uri").String(), part.Get("fileUri").String())
		if m, d, ok := parseDataURL(url); ok {
			base64Data = d
			if mimeType == "" {
				mimeType = m
			}
		}
	}

	if base64Data == "" {
		base64Data = strings.TrimSpace(part.Get("inline_data.data").String())
		if mimeType == "" {
			mimeType = strings.TrimSpace(part.Get("inline_data.mime_type").String())
		}
	}

	if base64Data == "" {
		return helps.DevinImage{}, false
	}
	if mimeType == "" {
		mimeType = "image/png"
	}
	return helps.DevinImage{
		Base64Data: base64Data,
		MimeType:   mimeType,
	}, true
}

const devinEmptyToolResultPlaceholder = "{}"

func isProtocolWrapperObject(obj gjson.Result, wrapperKey string) bool {
	if !obj.IsObject() {
		return false
	}
	targetVal := obj.Get(wrapperKey)
	if !targetVal.Exists() {
		return false
	}

	// Case 1: Explicit tool_result protocol block (e.g. Claude tool_result)
	if strings.EqualFold(strings.TrimSpace(obj.Get("type").String()), "tool_result") {
		allAllowed := true
		obj.ForEach(func(k, _ gjson.Result) bool {
			key := k.String()
			if key == wrapperKey || key == "type" || key == "tool_use_id" || key == "id" || key == "is_error" || key == "cache_control" {
				return true
			}
			allAllowed = false
			return false
		})
		return allAllowed
	}

	// Case 2: Pure single-key envelope containing only wrapperKey (and optional cache_control)
	allAllowed := true
	hasWrapper := false
	obj.ForEach(func(k, _ gjson.Result) bool {
		key := k.String()
		if key == wrapperKey {
			hasWrapper = true
			return true
		}
		if key == "cache_control" {
			return true
		}
		allAllowed = false
		return false
	})
	return hasWrapper && allAllowed
}

func extractFunctionResultTarget(target gjson.Result) (string, []helps.DevinImage) {
	if !target.Exists() {
		return "", nil
	}
	if target.Type == gjson.String {
		return target.String(), nil
	}
	if img, ok := extractDevinImage(target); ok {
		return "", []helps.DevinImage{img}
	}
	if target.IsObject() {
		if isProtocolWrapperObject(target, "content") {
			return extractFunctionResultTarget(target.Get("content"))
		}
		if isProtocolWrapperObject(target, "output") {
			return extractFunctionResultTarget(target.Get("output"))
		}
		if isProtocolWrapperObject(target, "result") {
			return extractFunctionResultTarget(target.Get("result"))
		}
		itemType := strings.ToLower(strings.TrimSpace(target.Get("type").String()))
		if itemType == "text" {
			isPureTextPart := true
			target.ForEach(func(k, _ gjson.Result) bool {
				key := k.String()
				if key != "type" && key != "text" && key != "cache_control" {
					isPureTextPart = false
					return false
				}
				return true
			})
			if isPureTextPart {
				return target.Get("text").String(), nil
			}
		}
		return target.Raw, nil
	}
	if target.IsArray() {
		var textParts []string
		var images []helps.DevinImage
		hasStructuredParts := false

		for _, item := range target.Array() {
			if img, ok := extractDevinImage(item); ok {
				images = append(images, img)
				hasStructuredParts = true
				continue
			}
			if item.IsObject() {
				if isProtocolWrapperObject(item, "content") {
					hasStructuredParts = true
					txt, imgs := extractFunctionResultTarget(item.Get("content"))
					if txt != "" {
						textParts = append(textParts, txt)
					}
					if len(imgs) > 0 {
						images = append(images, imgs...)
					}
					continue
				}
				if isProtocolWrapperObject(item, "output") {
					hasStructuredParts = true
					txt, imgs := extractFunctionResultTarget(item.Get("output"))
					if txt != "" {
						textParts = append(textParts, txt)
					}
					if len(imgs) > 0 {
						images = append(images, imgs...)
					}
					continue
				}
				if isProtocolWrapperObject(item, "result") {
					hasStructuredParts = true
					txt, imgs := extractFunctionResultTarget(item.Get("result"))
					if txt != "" {
						textParts = append(textParts, txt)
					}
					if len(imgs) > 0 {
						images = append(images, imgs...)
					}
					continue
				}
				itemType := strings.ToLower(strings.TrimSpace(item.Get("type").String()))
				if itemType == "text" {
					isPureTextPart := true
					item.ForEach(func(k, _ gjson.Result) bool {
						key := k.String()
						if key != "type" && key != "text" && key != "cache_control" {
							isPureTextPart = false
							return false
						}
						return true
					})
					if isPureTextPart {
						hasStructuredParts = true
						if t := item.Get("text").String(); t != "" {
							textParts = append(textParts, t)
						}
						continue
					} else {
						if raw := strings.TrimSpace(item.Raw); raw != "" {
							textParts = append(textParts, raw)
						}
					}
					continue
				}
			}
			// Preserve unconsumed array items (e.g. arbitrary business JSON or string parts)
			if raw := strings.TrimSpace(item.Raw); raw != "" {
				textParts = append(textParts, raw)
			}
		}

		if hasStructuredParts || len(images) > 0 {
			return strings.Join(textParts, "\n"), images
		}

		return target.Raw, nil
	}

	return target.Raw, nil
}

func extractFunctionResultContent(step gjson.Result) (string, []helps.DevinImage) {
	target := step.Get("result")
	if !target.Exists() {
		target = step.Get("output")
	}
	if !target.Exists() {
		target = step.Get("content")
	}

	if !target.Exists() {
		return devinEmptyToolResultPlaceholder, nil
	}

	resText, images := extractFunctionResultTarget(target)
	if len(images) > 0 && !strings.Contains(resText, "[Image ") {
		var imgHeaders []string
		for i, img := range images {
			ext := mimeExtension(img.MimeType)
			imgHeaders = append(imgHeaders, fmt.Sprintf("[Image %d: pasted_image_%d.%s]", i+1, i+1, ext))
		}
		header := strings.Join(imgHeaders, "\n")
		if resText != "" {
			resText = header + "\n\n" + resText
		} else {
			resText = header
		}
	}

	if strings.TrimSpace(resText) == "" && len(images) == 0 {
		resText = devinEmptyToolResultPlaceholder
	}

	return resText, images
}

// devinUnsendableMediaType names the type of a media part that Devin cannot send, or
// returns "" for text and for parts that are not media. Devin only takes inline images,
// so a remote uri or any audio, video or document part is unsendable.
func devinUnsendableMediaType(part gjson.Result) string {
	if part.Get("text").String() != "" {
		return ""
	}
	switch partType := strings.ToLower(strings.TrimSpace(part.Get("type").String())); partType {
	case "image", "input_image", "image_url", "audio", "input_audio", "video", "document", "file", "input_file":
		return partType
	}
	return ""
}

// extractInteractionsStepContent returns the text and inline images of a user step. The
// third result is the type of the first media part Devin could not send, or "".
func extractInteractionsStepContent(step gjson.Result) (string, []helps.DevinImage, string) {
	content := step.Get("content")
	var textParts []string
	var images []helps.DevinImage
	droppedPart := ""

	extractFromPart := func(p gjson.Result) {
		if img, ok := extractDevinImage(p); ok {
			images = append(images, img)
			return
		}
		if t := p.Get("text").String(); t != "" {
			textParts = append(textParts, t)
		}
		if droppedPart == "" {
			droppedPart = devinUnsendableMediaType(p)
		}
	}

	if content.Type == gjson.String {
		textParts = append(textParts, content.String())
	} else if content.IsArray() {
		for _, p := range content.Array() {
			extractFromPart(p)
		}
	} else if step.Get("text").Exists() {
		textParts = append(textParts, step.Get("text").String())
	}

	text := strings.Join(textParts, "\n")

	if len(images) > 0 && !strings.Contains(text, "[Image ") {
		var imgHeaders []string
		for i, img := range images {
			ext := mimeExtension(img.MimeType)
			imgHeaders = append(imgHeaders, fmt.Sprintf("[Image %d: pasted_image_%d.%s]", i+1, i+1, ext))
		}
		header := strings.Join(imgHeaders, "\n")
		if text != "" {
			text = header + "\n\n" + text
		} else {
			text = header
		}
	}

	return text, images, droppedPart
}

func extractInteractionsStepText(step gjson.Result) string {
	content := step.Get("content")
	if content.Type == gjson.String {
		return content.String()
	}
	if content.IsArray() {
		var parts []string
		for _, p := range content.Array() {
			if t := p.Get("text").String(); t != "" {
				parts = append(parts, t)
			}
		}
		return strings.Join(parts, "\n")
	}
	return step.Get("text").String()
}

func supplementImagesFromOriginal(original []byte, prompts []helps.DevinPrompt) {
	origRoot := gjson.ParseBytes(original)
	messages := origRoot.Get("messages")
	if !messages.IsArray() {
		return
	}

	var userImages [][]helps.DevinImage
	toolImagesByID := make(map[string][]helps.DevinImage)

	for _, m := range messages.Array() {
		role := strings.ToLower(strings.TrimSpace(m.Get("role").String()))
		switch role {
		case "user":
			var imgs []helps.DevinImage
			content := m.Get("content")
			if content.IsArray() {
				for _, part := range content.Array() {
					partType := strings.ToLower(strings.TrimSpace(part.Get("type").String()))
					if partType == "tool_result" {
						toolCallID := firstNonEmpty(part.Get("tool_use_id").String(), part.Get("id").String())
						var toolImgs []helps.DevinImage
						toolContent := part.Get("content")
						if toolContent.IsArray() {
							for _, subPart := range toolContent.Array() {
								if img, ok := extractDevinImage(subPart); ok {
									toolImgs = append(toolImgs, img)
								}
							}
						} else if img, ok := extractDevinImage(part); ok {
							toolImgs = append(toolImgs, img)
						}
						if len(toolImgs) > 0 && toolCallID != "" {
							toolImagesByID[toolCallID] = append(toolImagesByID[toolCallID], toolImgs...)
						}
					} else if img, ok := extractDevinImage(part); ok {
						imgs = append(imgs, img)
					}
				}
			}
			userImages = append(userImages, imgs)

		case "tool":
			toolCallID := firstNonEmpty(m.Get("tool_call_id").String(), m.Get("id").String())
			var toolImgs []helps.DevinImage
			content := m.Get("content")
			if content.IsArray() {
				for _, subPart := range content.Array() {
					if img, ok := extractDevinImage(subPart); ok {
						toolImgs = append(toolImgs, img)
					}
				}
			} else if img, ok := extractDevinImage(m); ok {
				toolImgs = append(toolImgs, img)
			}
			if len(toolImgs) > 0 && toolCallID != "" {
				toolImagesByID[toolCallID] = append(toolImagesByID[toolCallID], toolImgs...)
			}
		}
	}

	userPromptIdx := 0
	for i := range prompts {
		if prompts[i].Source == 1 {
			if prompts[i].IsOrphanedTool {
				// Downgraded orphaned tool result; do not consume userImages from user messages
				if len(prompts[i].Images) == 0 && prompts[i].OriginalToolCallID != "" {
					if matchedImgs, ok := toolImagesByID[prompts[i].OriginalToolCallID]; ok && len(matchedImgs) > 0 {
						prompts[i].Images = matchedImgs
						if !strings.Contains(prompts[i].Content, "[Image ") {
							var imgHeaders []string
							for imgIdx, img := range prompts[i].Images {
								imgHeaders = append(imgHeaders, fmt.Sprintf("[Image %d: pasted_image_%d.%s]", imgIdx+1, imgIdx+1, mimeExtension(img.MimeType)))
							}
							header := strings.Join(imgHeaders, "\n")
							if prompts[i].Content != "" {
								prompts[i].Content = header + "\n\n" + prompts[i].Content
							} else {
								prompts[i].Content = header
							}
						}
					}
				}
				continue
			}
			if len(prompts[i].Images) == 0 && userPromptIdx < len(userImages) && len(userImages[userPromptIdx]) > 0 {
				prompts[i].Images = userImages[userPromptIdx]
				if !strings.Contains(prompts[i].Content, "[Image ") {
					var imgHeaders []string
					for imgIdx, img := range prompts[i].Images {
						imgHeaders = append(imgHeaders, fmt.Sprintf("[Image %d: pasted_image_%d.%s]", imgIdx+1, imgIdx+1, mimeExtension(img.MimeType)))
					}
					header := strings.Join(imgHeaders, "\n")
					if prompts[i].Content != "" {
						prompts[i].Content = header + "\n\n" + prompts[i].Content
					} else {
						prompts[i].Content = header
					}
				}
			}
			userPromptIdx++
		} else if prompts[i].Source == 4 {
			// Strictly match by tool call ID; never cross-associate images from different tools
			if len(prompts[i].Images) == 0 && prompts[i].ToolCallID != "" {
				if matchedImgs, ok := toolImagesByID[prompts[i].ToolCallID]; ok && len(matchedImgs) > 0 {
					prompts[i].Images = matchedImgs
					if !strings.Contains(prompts[i].Content, "[Image ") {
						var imgHeaders []string
						for imgIdx, img := range prompts[i].Images {
							imgHeaders = append(imgHeaders, fmt.Sprintf("[Image %d: pasted_image_%d.%s]", imgIdx+1, imgIdx+1, mimeExtension(img.MimeType)))
						}
						header := strings.Join(imgHeaders, "\n")
						if prompts[i].Content != "" {
							prompts[i].Content = header + "\n\n" + prompts[i].Content
						} else {
							prompts[i].Content = header
						}
					}
				}
			}
		}
	}
}

func isCompleteDevinThoughtSignature(raw, sigType string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	switch strings.TrimSpace(sigType) {
	case "anthropic":
		return isCompleteClaudeThoughtSignature(s)
	case "openai":
		return internalsignature.IsDevinOpenAIReasoningSignature(s)
	case "gemini":
		return internalsignature.DetectSignatureProvider(s) == internalsignature.SignatureProviderGemini
	case "sealed":
		return isCompleteDevinSealedSignature(s)
	default:
		return isCompleteClaudeThoughtSignature(s) ||
			internalsignature.IsDevinOpenAIReasoningSignature(s) ||
			isCompleteDevinSealedSignature(s)
	}
}

func isCompleteDevinSealedSignature(raw string) bool {
	const prefix = "sealed.v1."
	return strings.HasPrefix(raw, prefix) && len(raw) > len(prefix)
}

func isCompleteClaudeThoughtSignature(raw string) bool {
	if !internalsignature.IsValidClaudeCAISSignature(raw) &&
		!internalsignature.IsValidClaudeThinkingSignature(raw, internalsignature.ClaudeSignatureValidationOptions{Strict: true}) {
		return false
	}
	return hasClaudeSignatureTopLevelTrailer(raw)
}

func hasClaudeSignatureTopLevelTrailer(raw string) bool {
	s := strings.TrimSpace(raw)
	if idx := strings.IndexByte(s, '#'); idx >= 0 {
		s = strings.TrimSpace(s[idx+1:])
	}
	if s == "" {
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(s)
	if err != nil || len(decoded) == 0 {
		return false
	}
	if s[0] == 'R' || s[0] == 'Q' {
		decoded, err = base64.StdEncoding.DecodeString(string(decoded))
		if err != nil || len(decoded) == 0 {
			return false
		}
	}
	hasTrailer := false
	pos := 0
	for pos < len(decoded) {
		num, typ, n := protowire.ConsumeTag(decoded[pos:])
		if n < 0 {
			return false
		}
		pos += n
		m := protowire.ConsumeFieldValue(num, typ, decoded[pos:])
		if m < 0 {
			return false
		}
		if num == 3 && typ == protowire.VarintType {
			hasTrailer = true
		}
		pos += m
	}
	return hasTrailer
}

func parseSignatureBytes(sigStr string) ([]byte, string) {
	s := strings.TrimSpace(sigStr)
	if s == "" {
		return nil, ""
	}
	if strings.HasPrefix(s, "sealed.v1.") {
		return []byte(s), "sealed"
	}
	if strings.HasPrefix(s, "claude#") {
		return []byte(strings.TrimPrefix(s, "claude#")), "anthropic"
	}
	if strings.HasPrefix(s, "gpt#") {
		return []byte(strings.TrimPrefix(s, "gpt#")), "openai"
	}
	if strings.HasPrefix(s, "gemini#") {
		return []byte(strings.TrimPrefix(s, "gemini#")), "gemini"
	}
	// Prioritize global signature detector for official cross-provider signatures
	switch internalsignature.DetectSignatureProvider(s) {
	case internalsignature.SignatureProviderClaude:
		return []byte(s), "anthropic"
	case internalsignature.SignatureProviderGPT:
		return []byte(s), "openai"
	case internalsignature.SignatureProviderGemini:
		return []byte(s), "gemini"
	case "meta":
		// Positively foreign to the Devin backend: never supplement it as a
		// sealed signature.
		return nil, ""
	}
	if strings.HasPrefix(s, "AY") {
		return []byte(s), "gemini"
	}
	if decoded, err := base64.StdEncoding.DecodeString(s); err == nil && len(decoded) > 0 {
		decStr := string(decoded)
		if strings.HasPrefix(decStr, "cpa-codex-gemini-carrier-v1:") {
			inner := strings.TrimSpace(strings.TrimPrefix(decStr, "cpa-codex-gemini-carrier-v1:"))
			if strings.HasPrefix(inner, "sealed.v1.") {
				return []byte(inner), "sealed"
			}
			switch internalsignature.DetectSignatureProvider(inner) {
			case internalsignature.SignatureProviderClaude:
				return []byte(inner), "anthropic"
			case internalsignature.SignatureProviderGPT:
				return []byte(inner), "openai"
			case internalsignature.SignatureProviderGemini:
				return []byte(inner), "gemini"
			default:
				return nil, ""
			}
		}
		if strings.HasPrefix(decStr, "sealed.v1.") {
			return decoded, "sealed"
		}
		switch internalsignature.DetectSignatureProvider(decStr) {
		case internalsignature.SignatureProviderClaude:
			return decoded, "anthropic"
		case internalsignature.SignatureProviderGPT:
			return decoded, "openai"
		case internalsignature.SignatureProviderGemini:
			return []byte(s), "gemini"
		case "meta":
			return nil, ""
		}
		if strings.HasPrefix(decStr, "CAQS") || strings.HasPrefix(decStr, "CAIS") {
			return decoded, "anthropic"
		}
		if strings.HasPrefix(decStr, "gAAAA") {
			return decoded, "openai"
		}
		if decoded[0] == 0x01 {
			return []byte(s), "gemini"
		}
	}
	return []byte(s), detectSignatureType(s)
}

func detectSignatureType(sig string) string {
	s := strings.TrimSpace(sig)
	if strings.HasPrefix(s, "sealed.v1.") {
		return "sealed"
	}
	if strings.HasPrefix(s, "claude#") {
		return "anthropic"
	}
	if strings.HasPrefix(s, "gpt#") {
		return "openai"
	}
	if strings.HasPrefix(s, "gemini#") {
		return "gemini"
	}
	switch internalsignature.DetectSignatureProvider(s) {
	case internalsignature.SignatureProviderClaude:
		return "anthropic"
	case internalsignature.SignatureProviderGPT:
		return "openai"
	case internalsignature.SignatureProviderGemini:
		return "gemini"
	}
	if strings.HasPrefix(s, "CAQS") || strings.HasPrefix(s, "CAIS") {
		return "anthropic"
	}
	if strings.HasPrefix(s, "gAAAA") {
		return "openai"
	}
	if strings.HasPrefix(s, "AY") {
		return "gemini"
	}
	return "sealed"
}

type originalAssistantMeta struct {
	signature     []byte
	signatureType string
	thinking      string
}

func supplementSignaturesFromOriginal(original []byte, prompts []helps.DevinPrompt) {
	origRoot := gjson.ParseBytes(original)
	messages := origRoot.Get("messages")
	if !messages.IsArray() {
		return
	}
	var originalAssistants []originalAssistantMeta
	for _, m := range messages.Array() {
		if strings.EqualFold(m.Get("role").String(), "assistant") {
			var meta originalAssistantMeta
			content := m.Get("content")
			if content.IsArray() {
				for _, part := range content.Array() {
					if part.Get("type").String() == "thinking" {
						if sig := part.Get("signature").String(); sig != "" {
							bytes, sType := parseSignatureBytes(sig)
							if len(bytes) > 0 {
								meta.signature = bytes
								meta.signatureType = sType
							}
						}
						if t := part.Get("thinking").String(); t != "" {
							meta.thinking = t
						}
					}
				}
			}
			originalAssistants = append(originalAssistants, meta)
		}
	}

	asstIdx := 0
	for i := range prompts {
		if prompts[i].Source == 2 {
			if asstIdx < len(originalAssistants) {
				orig := originalAssistants[asstIdx]
				if len(prompts[i].Signature) == 0 && len(orig.signature) > 0 {
					prompts[i].Signature = orig.signature
					prompts[i].SignatureType = orig.signatureType
				}
				if prompts[i].Thinking == "" && orig.thinking != "" {
					prompts[i].Thinking = orig.thinking
				}
				asstIdx++
			}
		}
	}
}

// devinApplyPatchStatusError keeps the sanitized client message and attaches a
// content-free log diagnostic.
func devinApplyPatchStatusError(diagnostic string) statusErr {
	return statusErr{code: http.StatusBadGateway, msg: diagnostic}
}

// devinTransientStreamError marks a pre-output Devin Connect stream failure
// (such as an empty 0-token completion or premature drop before any output)
// as HTTP 502 while carrying ErrorCodeTransientTransport so Conductor rotates
// across credentials and fallback layers without cooling healthy credentials.
type devinTransientStreamError struct {
	statusErr
	cause error
}

func (devinTransientStreamError) ErrorCode() string {
	return "transient_transport"
}

func (e devinTransientStreamError) Unwrap() error {
	return e.cause
}

func newDevinTransientStreamError(msg string, cause error) devinTransientStreamError {
	return devinTransientStreamError{
		statusErr: statusErr{code: http.StatusBadGateway, msg: msg},
		cause:     cause,
	}
}

func newDevinEmptyCompletionError() devinTransientStreamError {
	return newDevinTransientStreamError("devin upstream returned an empty completion (0 output tokens)", nil)
}

// devinTruncatedStreamError marks a mid-generation Devin stream drop after
// partial output was already produced, skipping credential cooldown and
// preventing replay of an already-accepted generation.
type devinTruncatedStreamError struct {
	statusErr
	cause error
}

func (devinTruncatedStreamError) IsStreamTruncated() bool {
	return true
}

func (e devinTruncatedStreamError) Unwrap() error {
	return e.cause
}

func newDevinTruncatedStreamError(msg string, cause error) devinTruncatedStreamError {
	return devinTruncatedStreamError{
		statusErr: statusErr{code: http.StatusBadGateway, msg: msg},
		cause:     cause,
	}
}

func isDevinEmptyCompletion(hasGeneratedOutput bool, stopReason uint64, u *helps.DevinUsage) bool {
	if hasGeneratedOutput || stopReason == 11 {
		return false
	}
	return u == nil || u.CompletionTokens == 0
}

func publishDevinUsageFailure(ctx context.Context, reporter *helps.UsageReporter, u *helps.DevinUsage, err error) {
	if reporter == nil || err == nil {
		return
	}
	reporter.PublishFailureWithUsage(ctx, u.UsageDetail(), err)
}

// devinTrailerStatusError builds the scheduling view of a Connect trailer
// error. Explicit account-wide daily/weekly usage quota exhaustion (issue
// #6690) is credential-scoped and, when auth carries a valid observed reset
// timestamp for that window, retries only after the reset. Transient
// capacity and generic rate-limit 429s stay model-scoped.
func devinTrailerStatusError(code int, msg string, auth *cliproxyauth.Auth) statusErr {
	return devinQuotaScopedStatusError(statusErr{code: code, msg: msg}, auth, time.Now())
}

// devinQuotaScopedStatusError upgrades a 429 to credential scope when its
// message reports daily/weekly usage quota exhaustion, deriving RetryAfter
// from the matching observed reset signal. An explicit Retry-After already
// carried by err is preserved and never overwritten by signal data.
func devinQuotaScopedStatusError(err statusErr, auth *cliproxyauth.Auth, now time.Time) statusErr {
	if err.code != http.StatusTooManyRequests {
		return err
	}
	period := devinquota.DevinUsageQuotaExhaustionPeriod(err.msg)
	if period == devinquota.DevinQuotaPeriodNone {
		return err
	}

	if err.retryAfter == nil && auth != nil {
		key := "daily_quota_reset_at"
		if period == devinquota.DevinQuotaPeriodWeekly {
			key = "weekly_quota_reset_at"
		}
		err.retryAfter = devinquota.DevinQuotaRetryAfter(devinSignal(auth, key), now)
	}
	return err
}

func newDevinStatusError(code int, headers http.Header, body []byte) statusErr {
	return newDevinStatusErrorForAuth(code, headers, body, nil)
}

// newDevinStatusErrorForAuth builds the scheduling view of a direct HTTP
// (non-trailer) upstream failure. Daily/weekly quota exhaustion becomes
// credential-scoped and, when auth is known, retries at the observed reset.
func newDevinStatusErrorForAuth(code int, headers http.Header, body []byte, auth *cliproxyauth.Auth) statusErr {
	err := statusErr{code: code, msg: string(body)}
	if code == http.StatusTooManyRequests && headers != nil {
		if raw := strings.TrimSpace(headers.Get("Retry-After")); raw != "" {
			if seconds, errParse := strconv.ParseInt(raw, 10, 64); errParse == nil && seconds >= 0 {
				delay := time.Duration(seconds) * time.Second
				err.retryAfter = &delay
			} else if deadline, errParse := http.ParseTime(raw); errParse == nil {
				delay := time.Until(deadline)
				if delay > 0 {
					err.retryAfter = &delay
				}
			}
		}
	}
	// An explicit Retry-After header parsed above keeps precedence inside
	// devinQuotaScopedStatusError; signal data only fills the gap.
	return devinQuotaScopedStatusError(err, auth, time.Now())
}

func devinAuthCredentials(auth *cliproxyauth.Auth) (apiKey string, baseURL string, deviceSeed string) {
	if auth == nil {
		return "", helps.DevinDefaultBaseURL, ""
	}
	baseURL = helps.DevinDefaultBaseURL
	if auth.Attributes != nil {
		if v := strings.TrimSpace(auth.Attributes["api_key"]); v != "" {
			apiKey = v
		}
		if v := strings.TrimSpace(auth.Attributes["session_token"]); v != "" && apiKey == "" {
			apiKey = v
		}
		if v := strings.TrimSpace(auth.Attributes["token"]); v != "" && apiKey == "" {
			apiKey = v
		}
		if v := strings.TrimSpace(auth.Attributes["base_url"]); v != "" {
			baseURL = v
		}
		if v := strings.TrimSpace(auth.Attributes["device_seed"]); v != "" {
			deviceSeed = v
		}
	}
	if auth.Metadata != nil {
		if v, ok := auth.Metadata["api_key"].(string); ok && strings.TrimSpace(v) != "" && apiKey == "" {
			apiKey = strings.TrimSpace(v)
		}
		if v, ok := auth.Metadata["session_token"].(string); ok && strings.TrimSpace(v) != "" && apiKey == "" {
			apiKey = strings.TrimSpace(v)
		}
		if v, ok := auth.Metadata["base_url"].(string); ok && strings.TrimSpace(v) != "" && baseURL == helps.DevinDefaultBaseURL {
			baseURL = strings.TrimSpace(v)
		}
		if v, ok := auth.Metadata["device_seed"].(string); ok && strings.TrimSpace(v) != "" && deviceSeed == "" {
			deviceSeed = strings.TrimSpace(v)
		}
	}
	return
}

func devinAuthLogFields(auth *cliproxyauth.Auth) (authID, authLabel, authType, authValue string) {
	if auth == nil {
		return "", "", "devin", ""
	}
	authID = auth.ID
	authLabel = auth.Label
	authType, authValue = auth.AccountInfo()
	return
}

func resolveDevinSessionAndCascadeIDs(ctx context.Context, sessionID, cascadeID string, opts cliproxyexecutor.Options) (string, string) {
	if sessionID == "" {
		if ctxSession, _ := opts.Metadata[cliproxyexecutor.ExecutionSessionMetadataKey].(string); ctxSession != "" {
			sessionID = ctxSession
		} else if canon := cliproxyauth.ExtractSessionID(opts.Headers, opts.OriginalRequest, opts.Metadata); canon != "" {
			sessionID = canon
		}
	}
	sessionID = normalizeDevinUUID(sessionID)
	if cascadeID == "" {
		cascadeID = sessionID
	} else {
		cascadeID = normalizeDevinUUID(cascadeID)
	}
	return sessionID, cascadeID
}

func normalizeDevinUUID(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return uuid.New().String()
	}
	if _, err := uuid.Parse(raw); err == nil {
		return raw
	}
	// Deterministically map any non-UUID session string (e.g. lcp:hash, conv:id) to an RFC 4122 UUID v5
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(raw)).String()
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func setDevinStringWithoutHTMLEscapeDoc(doc *jsondoc.Doc, path, value string) error {
	if doc == nil {
		return nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if errEncode := enc.Encode(value); errEncode != nil {
		return doc.Set(path, value)
	}
	raw := bytes.TrimRight(buf.Bytes(), "\n")
	return doc.SetRawBytes(path, raw)
}

func devinLogHeaders(headers http.Header) http.Header {
	safe := headers.Clone()
	safe.Del("Authorization")
	return safe
}

func devinSignal(a *cliproxyauth.Auth, key string) string {
	switch signals := a.Metadata["quota_signals"].(type) {
	case map[string]string:
		return signals[key]
	case map[string]any:
		v, _ := signals[key].(string)
		return v
	}
	return ""
}
func devinOriginal(req cliproxyexecutor.Request, opts cliproxyexecutor.Options) []byte {
	if len(opts.OriginalRequest) > 0 {
		return opts.OriginalRequest
	}
	return req.Payload
}
