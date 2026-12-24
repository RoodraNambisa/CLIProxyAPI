package executor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/client/grokbuild"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxyregion"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	sdkauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
)

// CodexExecutor is an executor for Codex (OpenAI Responses API entrypoint).
// If api_key is unavailable on auth, it falls back to legacy via ClientAdapter.
type CodexExecutor struct {
	aliases                 *cache.CodexIdentityAliases
	clients                 *helps.ClientSessions
	turnOrigins             *codexTurnStateOriginTracker
	deadlines               helps.ResponseDeadlines
	identityPolicyOnce      sync.Once
	identityPolicies        *config.CodexIdentityPolicySet
	regions                 *proxyregion.Service
	cfg                     *config.Config
	agentIdentityBaseURL    string
	agentIdentityHTTPClient func(context.Context, *cliproxyauth.Auth) *http.Client
}

func NewCodexExecutor(cfg *config.Config) *CodexExecutor {
	return &CodexExecutor{cfg: cfg, aliases: cache.NewCodexIdentityAliases(), turnOrigins: newCodexTurnStateOriginTracker(codexTurnStateOriginLimit, codexTurnStateOriginTTL)}
}

func (e *CodexExecutor) Identifier() string { return "codex" }

// DeferAuthRequestCommitUntilUpstream excludes local validation and policy rejections.
func (*CodexExecutor) DeferAuthRequestCommitUntilUpstream() bool { return true }

// SupportsCodexClientTools reports client search and freeform patch support.
func (*CodexExecutor) SupportsCodexClientTools() bool { return true }

// SetIPRegionService attaches the backend-owned metadata service before use.
func (e *CodexExecutor) SetIPRegionService(service *proxyregion.Service) { e.regions = service }

func (e *CodexExecutor) timeContextRoute(auth *cliproxyauth.Auth, target string) proxyregion.Route {
	binding, owner := "", ""
	if auth != nil {
		owner = auth.ID
		binding = auth.EffectiveProxyBindingID()
	}
	return proxyregion.Route{ProxyURL: helps.ResolvedRequestProxy(e.cfg, auth, target), BindingID: binding, OwnerID: owner, Scope: proxyregion.ScopeForTarget(target)}
}

func (e *CodexExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	ctx = cliproxyexecutor.WithCodexStateSnapshot(ctx)
	if opts.SourceFormat == sdktranslator.FormatCodexLive {
		return resp, helps.CodexLiveNativeRouteError{}
	}
	if opts.SourceFormat == sdktranslator.FormatCodexAlphaSearch {
		return e.executeAlphaSearch(ctx, auth, req, opts)
	}
	if cliproxyexecutor.RequiredUpstreamWebsocket(ctx) {
		if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
			return resp, errCurrent
		}
		return resp, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	ctx = contextWithCodexFingerprintPersona(ctx, e.cfg, auth)
	opts, err = e.ensureCodexPreparedSessionIdentity(ctx, req, opts, cliproxyexecutor.RequestOperationExecute)
	if err != nil {
		return resp, err
	}
	ctx = helps.WithCodexPromptCacheLogRedaction(ctx, e.codexPreparedSessionIdentity(ctx, req, opts).PromptCacheLog)
	if isCodexOpenAIImageRequest(opts) {
		return e.executeOpenAIImage(ctx, auth, req, opts)
	}
	if opts.Alt == "responses/compact" {
		return e.executeCompact(ctx, auth, req, opts)
	}
	baseModel := thinking.ParseSuffix(req.Model).ModelName

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth, false)
	defer reporter.TrackFailure(ctx, &err)
	reporter.SetCodexClientRequest(req, opts, usage.TransportSSE)

	if codexvideo.File(ctx) != nil {
		return e.executeHostedVideo(ctx, auth, req, opts, reporter)
	}
	return e.executeCodexTurn(ctx, auth, req, opts, reporter, nil)
}

func (e *CodexExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	return e.executeStream(ctx, auth, req, opts, false)
}

func (e *CodexExecutor) executeStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, translated bool) (_ *cliproxyexecutor.StreamResult, err error) {
	ctx = cliproxyexecutor.WithCodexStateSnapshot(ctx)
	isGrokClient := grokbuild.IsGrokClientContext(ctx, opts.Headers)
	if opts.SourceFormat == sdktranslator.FormatCodexLive {
		return nil, helps.CodexLiveNativeRouteError{}
	}
	if opts.SourceFormat == sdktranslator.FormatCodexAlphaSearch {
		return nil, statusErr{code: http.StatusNotImplemented, msg: "Codex search does not support streaming", skipAuthResult: true}
	}
	if cliproxyexecutor.RequiredUpstreamWebsocket(ctx) {
		if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
			return nil, errCurrent
		}
		return nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	ctx = contextWithCodexFingerprintPersona(ctx, e.cfg, auth)
	opts, err = e.ensureCodexPreparedSessionIdentity(ctx, req, opts, cliproxyexecutor.RequestOperationStream)
	if err != nil {
		return nil, err
	}
	ctx = helps.WithCodexPromptCacheLogRedaction(ctx, e.codexPreparedSessionIdentity(ctx, req, opts).PromptCacheLog)
	if isCodexOpenAIImageRequest(opts) {
		return e.executeOpenAIImageStream(ctx, auth, req, opts)
	}
	if opts.Alt == "responses/compact" {
		return nil, statusErr{code: http.StatusBadRequest, msg: "streaming not supported for /responses/compact"}
	}
	baseModel := thinking.ParseSuffix(req.Model).ModelName

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth, true)
	defer reporter.TrackFailure(ctx, &err)
	reporter.SetCodexClientRequest(req, opts, usage.TransportSSE)

	route := codexHTTPRoute{mode: codexHTTPStreaming, baseModel: baseModel, translated: translated}
	exchange, err := e.sendCodexHTTP(ctx, auth, &req, &opts, reporter, route)
	if err != nil {
		return nil, err
	}
	policy := e.codexPreparedSessionIdentity(ctx, req, opts)
	probe := helps.NewCodexBootstrapProbe(policy.StreamBootstrapTimeout)
	if err = exchange.admit(ctx, e.cfg, auth, opts, route.mode); err != nil {
		return nil, err
	}

	responses := opts.SourceFormat == sdktranslator.FormatOpenAIResponse
	bridge := exchange.output.bridge != nil
	image := !bridge && responses && exchange.imageRequest && metadataBool(opts.Metadata, cliproxyexecutor.ImageGenerationStreamPassthroughMetadataKey)
	trust := responses && metadataBool(opts.Metadata, cliproxyexecutor.TrustUpstreamSSEMetadataKey)
	if state, ok := opts.Metadata[cliproxyexecutor.ImageGenerationStreamPassthroughStateMetadataKey].(*cliproxyexecutor.ImageGenerationStreamPassthroughState); ok {
		state.SetEnabled(image)
	}
	if err = exchange.bootstrap(ctx, e.cfg, auth, opts, &probe, policy.StreamBootstrapBuffering); err != nil {
		return nil, err
	}
	helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts)
	out := make(chan cliproxyexecutor.StreamChunk, cliproxyexecutor.StreamBufferSize)
	if probe.TimedOut() {
		out <- cliproxyexecutor.BootstrapCommitStreamChunk()
	}
	stream := codexHTTPStream{
		exchange: &exchange, cfg: e.cfg, auth: auth, baseModel: baseModel, out: out,
		trusted: !bridge && trust, image: image, frameVideo: bridge && trust, grok: isGrokClient,
		terminalMarker: metadataBool(opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey),
	}
	go stream.run(ctx, policy.ClaudeInputTokensEstimate)
	return &cliproxyexecutor.StreamResult{Headers: e.successfulResponseHeaders(auth, exchange.response.Header), Chunks: out}, nil
}

// PrepareRequest injects Codex credentials into the outgoing HTTP request.
func (e *CodexExecutor) PrepareRequest(req *http.Request, auth *cliproxyauth.Auth) error {
	return e.prepareRequestForModel(req, auth, "")
}

func (e *CodexExecutor) prepareRequestForModel(req *http.Request, auth *cliproxyauth.Auth, model string) error {
	if req == nil {
		return nil
	}
	apiKey, _ := codexCreds(auth, e.cfg)
	var attrs map[string]string
	if auth != nil {
		attrs = auth.Attributes
	}
	clientBetaFeatures := headerValueCaseInsensitive(req.Header, "X-Codex-Beta-Features")
	deleteHeaderCaseInsensitive(req.Header, "Authorization")
	util.ApplyCustomHeadersFromAttrs(req, attrs)
	if model == "" || codexAuthUsesAPIKey(auth) {
		applyCodexSoftwareIdentity(req.Header, auth, e.cfg)
	} else {
		policies := cliproxyauth.CodexIdentityPoliciesFromContext(req.Context())
		if policies == nil {
			policies = e.compiledIdentityPolicies()
		}
		policy := helps.ResolveCodexIdentityPolicy(policies, auth)
		helps.ApplyCodexSoftwarePolicy(req.Header, policy, model)
	}
	applyCodexBetaFeatures(req.Header, auth, e.cfg, clientBetaFeatures)
	authorization, err := codexauth.AuthorizationHeader(authMetadata(auth), apiKey, time.Now())
	if err != nil {
		return fmt.Errorf("codex executor: build authorization: %w", err)
	}
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	return nil
}

// HttpRequest injects Codex credentials into the request and executes it.
func (e *CodexExecutor) HttpRequest(ctx context.Context, auth *cliproxyauth.Auth, req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, fmt.Errorf("codex executor: request is nil")
	}
	if ctx == nil {
		ctx = req.Context()
	}
	ctx = contextWithCodexFingerprintPersona(ctx, e.cfg, auth)
	httpReq := req.WithContext(ctx)
	if err := e.PrepareRequest(httpReq, auth); err != nil {
		return nil, err
	}
	httpClient := e.newCodexHTTPClient(ctx, auth, false)
	return helps.DoUpstreamHTTPRequest(httpClient, httpReq)
}

func (e *CodexExecutor) newCodexHTTPClient(ctx context.Context, auth *cliproxyauth.Auth, imageRequest bool) *http.Client {
	var cfg *config.Config
	if e != nil {
		cfg = e.cfg
	}
	if codexFingerprintJA3Enabled(cfg) {
		return helps.StateProbeHTTPClient(ctx, helps.AutoCookieHTTPClient(ctx, cfg, auth, helps.NewCodexNativeTLSHTTP1Client(ctx, cfg, auth, 0)))
	}
	forceHTTP1 := codexFingerprintShouldForceHTTP1(cfg, imageRequest)
	if forceHTTP1 {
		return helps.StateProbeHTTPClient(ctx, helps.AutoCookieHTTPClient(ctx, cfg, auth, helps.NewProxyAwareHTTP1Client(ctx, cfg, auth, 0)))
	}
	return helps.StateProbeHTTPClient(ctx, helps.AutoCookieHTTPClient(ctx, cfg, auth, helps.NewProxyAwareHTTPClient(ctx, cfg, auth, 0)))
}

// ShouldPrepareRequestAuth reports whether persistent Codex identity metadata
// must be completed before the credential is used.
func (e *CodexExecutor) ShouldPrepareRequestAuth(auth *cliproxyauth.Auth) bool {
	policy := helps.ResolveCodexIdentityPolicy(e.compiledIdentityPolicies(), auth)
	return codexInstallationIDNeedsPreparation(auth, policy) || codexSessionIdentityPoolNeedsPreparation(auth, e.cfg, policy) || codexAgentIdentityNeedsTask(auth)
}

// PrepareRequestAuth prepares a stable installation ID and registers a missing
// Agent Identity task for the manager to persist in one credential update.
func (e *CodexExecutor) PrepareRequestAuth(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	if auth == nil {
		return nil, errors.New("codex executor: auth is nil")
	}
	policy := helps.ResolveCodexIdentityPolicy(e.compiledIdentityPolicies(), auth)
	updated, _ := prepareCodexInstallationID(auth, policy)
	var err error
	updated, _, err = prepareCodexSessionIdentityPool(updated, e.cfg, policy)
	if err != nil {
		return nil, err
	}
	if codexAgentIdentityNeedsTask(updated) {
		return e.registerAgentIdentityTask(ctx, updated)
	}
	return updated, nil
}

func codexAgentIdentityNeedsTask(auth *cliproxyauth.Auth) bool {
	if auth == nil || !codexauth.IsAgentIdentityMetadata(auth.Metadata) {
		return false
	}
	credential, err := codexauth.ParseAgentIdentityCredential(auth.Metadata)
	return err == nil && strings.TrimSpace(credential.TaskID) == ""
}

// ShouldRecoverUnauthorized limits task recovery to explicit upstream task errors.
func (e *CodexExecutor) ShouldRecoverUnauthorized(auth *cliproxyauth.Auth, err error) bool {
	return auth != nil && codexauth.IsAgentIdentityMetadata(auth.Metadata) && codexauth.IsAgentTaskUnauthorizedError(err)
}

// RecoverUnauthorized registers a replacement task for an invalid Agent Identity task.
func (e *CodexExecutor) RecoverUnauthorized(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	return e.registerAgentIdentityTask(ctx, auth)
}

func (e *CodexExecutor) registerAgentIdentityTask(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	if auth == nil {
		return nil, errors.New("codex executor: auth is nil")
	}
	credential, err := codexauth.ParseAgentIdentityCredential(auth.Metadata)
	if err != nil {
		return nil, fmt.Errorf("codex executor: parse Agent Identity: %w", err)
	}
	client := e.newCodexHTTPClient(ctx, auth, false)
	if e != nil && e.agentIdentityHTTPClient != nil {
		client = e.agentIdentityHTTPClient(ctx, auth)
	}
	baseURL := ""
	if e != nil {
		baseURL = e.agentIdentityBaseURL
	}
	var taskID string
	err = codexauth.RetryAgentIdentityRegistration(ctx, 3, func(registerCtx context.Context) error {
		var errRegister error
		taskID, errRegister = codexauth.RegisterAgentTask(registerCtx, client, baseURL, credential)
		return errRegister
	})
	if err != nil {
		return nil, fmt.Errorf("codex executor: register Agent Identity task: %w", err)
	}
	updated := auth.Clone()
	if updated.Metadata == nil {
		updated.Metadata = make(map[string]any)
	}
	updated.Metadata["task_id"] = taskID
	return updated, nil
}

func (e *CodexExecutor) Refresh(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	log.Debugf("codex executor: refresh called")
	if auth == nil {
		return nil, statusErr{code: 500, msg: "codex executor: auth is nil"}
	}
	if codexAuthUsesAPIKey(auth) {
		return auth, nil
	}
	refreshToken := helps.CodexRefreshGrant(auth)
	if refreshToken == "" {
		return auth, nil
	}
	var dir string
	if e.cfg != nil {
		dir = e.cfg.AuthDir
	}
	journal, errJournal := sdkauth.CodexRefreshJournalFor(ctx, auth, dir)
	if errJournal != nil {
		return nil, errJournal
	}
	svc := codexauth.NewCodexAuthWithProxyURL(e.cfg, auth.EffectiveProxyURL())
	defer svc.CloseIdleConnections()
	svc.SetRefreshJournal(journal)
	if codexEnforceSoftwareIdentity(e.cfg) {
		if userAgent := codexCustomHeaderValue(auth, "User-Agent"); userAgent != "" {
			svc.SetSoftwareIdentityUserAgent(userAgent)
		}
	}
	td, err := svc.RefreshTokensWithRetry(ctx, refreshToken, 3)
	if err != nil {
		return nil, err
	}
	return helps.ApplyCodexRefresh(auth, td)
}

func authMetadata(auth *cliproxyauth.Auth) map[string]any {
	if auth == nil {
		return nil
	}
	return auth.Metadata
}

func codexCreds(a *cliproxyauth.Auth, cfg *config.Config) (apiKey, baseURL string) {
	baseURL = helps.ResolveCodexUpstream(a, cfg).BaseURL
	if a == nil {
		return
	}
	if a.Attributes != nil {
		apiKey = a.Attributes["api_key"]
	}
	if apiKey == "" && a.Metadata != nil {
		if v, ok := a.Metadata["access_token"].(string); ok {
			apiKey = v
		}
	}
	return
}

func (e *CodexExecutor) resolveCodexConfig(auth *cliproxyauth.Auth) *config.CodexKey {
	if auth == nil || e.cfg == nil {
		return nil
	}
	var attrKey, attrBase string
	if auth.Attributes != nil {
		attrKey = strings.TrimSpace(auth.Attributes["api_key"])
		attrBase = strings.TrimSpace(auth.Attributes["base_url"])
	}
	for i := range e.cfg.CodexKey {
		entry := &e.cfg.CodexKey[i]
		cfgKey := strings.TrimSpace(entry.APIKey)
		cfgBase := strings.TrimSpace(entry.BaseURL)
		if attrKey != "" && attrBase != "" {
			if strings.EqualFold(cfgKey, attrKey) && strings.EqualFold(cfgBase, attrBase) {
				return entry
			}
			continue
		}
		if attrKey != "" && strings.EqualFold(cfgKey, attrKey) {
			if cfgBase == "" || strings.EqualFold(cfgBase, attrBase) {
				return entry
			}
		}
		if attrKey == "" && attrBase != "" && strings.EqualFold(cfgBase, attrBase) {
			return entry
		}
	}
	if attrKey != "" {
		for i := range e.cfg.CodexKey {
			entry := &e.cfg.CodexKey[i]
			if strings.EqualFold(strings.TrimSpace(entry.APIKey), attrKey) {
				return entry
			}
		}
	}
	return nil
}
