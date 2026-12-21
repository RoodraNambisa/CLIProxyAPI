package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	devinauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/devin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
)

// DevinExecutor executes requests against the Codeium/Devin Connect-RPC backend.
type DevinExecutor struct {
	clients *helps.ClientSessions
	cfg     *config.Config
}

// NewDevinExecutor creates a new Devin executor instance.
func NewDevinExecutor(cfg *config.Config) *DevinExecutor {
	return &DevinExecutor{
		clients: &helps.ClientSessions{},
		cfg:     cfg,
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
