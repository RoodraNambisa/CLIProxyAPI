package executor

import (
	"bytes"
	"context"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

type codexSessionIdentityState struct {
	enabled             bool
	projectSession      bool
	converged           bool
	credentialRequestID bool
	identity            helps.CodexSessionIdentity
	turnMetadata        string
}

func (e *CodexExecutor) applyCodexHTTPSessionIdentity(
	ctx context.Context,
	auth *cliproxyauth.Auth,
	req cliproxyexecutor.Request,
	opts cliproxyexecutor.Options,
	httpReq *http.Request,
	rawJSON []byte,
	identityConfuse *codexIdentityConfuseState,
) ([]byte, error) {
	prepared := e.codexPreparedSessionIdentity(ctx, req, opts).forAuth(auth)
	prepared.ResponsesLite.ApplyHeaders(httpReq.Header)
	if !codexAuthUsesAPIKey(auth) {
		helps.ApplyCodexSoftwarePolicy(httpReq.Header, prepared.Policy, thinking.ParseSuffix(req.Model).ModelName)
	}
	projected, state, err := e.projectCodexSessionIdentity(ctx, auth, req, opts, rawJSON, identityConfuse)
	if err != nil {
		closeCodexRequestBody(httpReq)
		return nil, err
	}
	fillCodexProtocolHeaders(httpReq.Header, opts.Headers)
	ensureCodexTurnStateHeader(httpReq.Header, opts.Headers)
	applyCodexSessionIdentityHeaders(httpReq.Header, state, false)
	if identityConfuse != nil && identityConfuse.transform != nil {
		identityConfuse.transform.MapHeaders(httpReq.Header)
	}
	if isCodexOpenAIImageRequest(opts) {
		helps.RestoreCodexParentThreadHeader(httpReq.Header, projected)
	}
	projected, err = prepared.PromptCacheKey.ApplyFinal(projected, httpReq.Header)
	if err != nil {
		closeCodexRequestBody(httpReq)
		invalid := codexStreamStatusErr(http.StatusInternalServerError, err.Error(), "invalid_prompt_cache_key", "invalid_request_error", nil)
		invalid.skipAuthResult = true
		return nil, invalid
	}
	if !isCodexOpenAIImageRequest(opts) {
		projected = helps.ApplyCodexTimeContext(ctx, e.regions, auth, e.timeContextRoute(auth, httpReq.URL.String()), projected, prepared.TimeContext, opts.Alt == "responses/compact")
		syncCodexFrameHeaders(httpReq.Header, projected, auth, false)
		applyCodexRouteHint(httpReq.Header, auth, projected)
	}
	if state.enabled || !bytes.Equal(projected, rawJSON) {
		closeCodexRequestBody(httpReq)
		bodyReader := cliproxyexecutor.NewReleasableReadCloser(projected, nil)
		httpReq.Body = bodyReader
		httpReq.ContentLength = int64(bodyReader.Len())
	}
	guardCodexTurnStatePolicy(prepared.Policy.TurnStatePolicy, auth, httpReq.Header)
	if errState := helps.ApplyManagedState(ctx, e.cfg, auth, req.Model, httpReq.Header, httpReq.URL.String()); errState != nil {
		closeCodexRequestBody(httpReq)
		return nil, errState
	}
	if err := e.validateCodexHostedImage(auth, projected, req.Model, httpReq.Header, opts); err != nil {
		closeCodexRequestBody(httpReq)
		return nil, err
	}
	return projected, nil
}

func (e *CodexExecutor) projectCodexSessionIdentity(
	ctx context.Context,
	auth *cliproxyauth.Auth,
	req cliproxyexecutor.Request,
	opts cliproxyexecutor.Options,
	rawJSON []byte,
	identityConfuse *codexIdentityConfuseState,
) ([]byte, codexSessionIdentityState, error) {
	if auth == nil || codexAuthUsesAPIKey(auth) {
		return rawJSON, codexSessionIdentityState{}, nil
	}
	prepared := e.codexPreparedSessionIdentity(ctx, req, opts).forAuth(auth)
	if identityConfuse != nil && strings.TrimSpace(identityConfuse.turnIDBase) == "" {
		identityConfuse.turnIDBase = prepared.TurnID
	}
	client := codexClientSessionIdentitySource(ctx, opts)
	if cliproxyexecutor.DownstreamWebsocket(ctx) && prepared.RequestScope.ThreadID != "" {
		// A socket's initial turn and window belong to its original thread.
		// Filter them before merging defaults, without touching credential fields.
		original := client.ThreadID
		if original == "" {
			original = gjson.Get(client.TurnMetadata, "thread_id").Str
		}
		if original != "" && original != prepared.RequestScope.ThreadID {
			client.TurnMetadata, client.ThreadID, client.ParentThreadID, client.WindowID = "", "", "", ""
		}
	}
	originalBodySessionID := gjson.GetBytes(rawJSON, "client_metadata.session_id").String()
	currentPromptCacheKey := gjson.GetBytes(rawJSON, "prompt_cache_key").String()
	originalPromptCacheKey := currentPromptCacheKey
	if identityConfuse != nil && identityConfuse.originalPromptCacheKey != "" {
		originalPromptCacheKey = identityConfuse.originalPromptCacheKey
	}
	clientThreadID := strings.TrimSpace(prepared.ClientThreadID)
	if clientThreadID == "" {
		clientThreadID = originalCodexClientThreadID(client.ThreadID, rawJSON)
	}
	fingerprint, err := resolveCodexConvergedFingerprint(auth, prepared, clientThreadID)
	if err != nil {
		status := codexStreamStatusErr(
			http.StatusInternalServerError,
			"prepare Codex session identity: "+err.Error(),
			"codex_session_identity_preparation_failed",
			"server_error",
			nil,
		)
		status.skipAuthResult = true
		return nil, codexSessionIdentityState{}, status
	}
	converged := fingerprint.mode != codexauth.FingerprintModeOff
	projectSession := prepared.Enabled || fingerprint.mode == codexauth.FingerprintModeSession || fingerprint.mode == codexauth.FingerprintModeFull
	if prepared.RequestKind == "memory" {
		projectSession = false
	}
	mapContext := fingerprint.mode == codexauth.FingerprintModeSession || fingerprint.mode == codexauth.FingerprintModeFull || (identityConfuse != nil && identityConfuse.enabled)
	if !prepared.Enabled && !converged && !mapContext {
		return rawJSON, codexSessionIdentityState{}, nil
	}
	defaults := helps.CodexSessionIdentity{
		SessionID: prepared.SessionID, ThreadID: prepared.ThreadID, TurnID: prepared.TurnID,
		WindowID: prepared.WindowID, RequestKind: prepared.RequestKind,
	}
	if identityConfuse != nil {
		defaults.InstallationID = identityConfuse.originalInstallationID
	}
	admin := codexCredentialSessionIdentitySource(auth)
	if identityConfuse != nil && identityConfuse.enabled && identityConfuse.transform == nil {
		rawJSON = applyCodexIdentityConfuseFlatTurnID(rawJSON, identityConfuse)
		admin = applyCodexIdentityConfuseSessionSource(admin, identityConfuse)
		client = applyCodexIdentityConfuseSessionSource(client, identityConfuse)
	}
	projection := helps.CodexSessionIdentityProjection{
		ProtectedPromptCacheKey: prepared.PromptCacheKey.Key,
		InstallationID:          fingerprint.installationID,
		ProjectSession:          projectSession,
		ConvergeRequestID:       converged,
		CredentialRequestID:     codexCustomHeaderValue(auth, "X-Client-Request-Id"),
	}
	if prepared.OriginalChatIdentity != nil && (prepared.Policy.ConfuseEffective || prepared.Policy.SpoofSessionIdentity) {
		projection.FallbackMetadata = prepared.OriginalChatIdentity.Metadata
	}
	if identityConfuse != nil {
		projection.Transform = identityConfuse.transform
	}
	if mapContext && projection.Transform == nil {
		projection.ContextWindowScope = codexFingerprintAccountScope(auth)
	}
	if identityConfuse != nil {
		projection.ContextReplacements = &identityConfuse.contextWindows
		for _, replacement := range identityConfuse.turnIDs {
			projection.KnownReplacements = append(projection.KnownReplacements, helps.CodexResponseIdentityReplacement{From: replacement.original, To: replacement.confused, Role: helps.CodexResponseTurnIdentity})
		}
	}
	if fingerprint.mode == codexauth.FingerprintModeSession || fingerprint.mode == codexauth.FingerprintModeFull {
		projection.ForcedIdentity = helps.CodexSessionIdentity{
			SessionID: fingerprint.sessionID,
			ThreadID:  fingerprint.threadID,
			TurnID:    fingerprint.turnID,
			WindowID:  fingerprint.windowID,
		}
		if originalPromptCacheKey != "" && originalPromptCacheKey == originalBodySessionID {
			projection.PromptCacheKeyAlias = currentPromptCacheKey
		}
	}
	projected, identity, turnMetadata, err := helps.ProjectCodexSessionIdentityWithProjection(
		rawJSON,
		admin,
		helps.CodexSessionIdentityHeaderSource{},
		client,
		defaults,
		projection,
	)
	if err != nil {
		status := codexStreamStatusErr(
			http.StatusBadRequest,
			"invalid Codex session identity metadata: "+err.Error(),
			"invalid_session_identity_metadata",
			"invalid_request_error",
			nil,
		)
		status.skipAuthResult = true
		return nil, codexSessionIdentityState{}, status
	}
	if identityConfuse != nil && identityConfuse.transform != nil {
		identityConfuse.transform.SessionSlot = fingerprint.sessionID
	}
	if projection.PromptCacheKeyAlias != "" && identityConfuse != nil && identityConfuse.enabled {
		identityConfuse.promptCacheKey = identity.SessionID
	}
	if identityConfuse != nil && identity.TurnID != "" {
		oldNestedTurn := gjson.Get(gjson.GetBytes(rawJSON, "client_metadata.x-codex-turn-metadata").String(), "turn_id").String()
		oldFlatTurn := gjson.GetBytes(rawJSON, "client_metadata.turn_id").String()
		for index := range identityConfuse.turnIDs {
			if identityConfuse.turnIDs[index].confused == oldNestedTurn || identityConfuse.turnIDs[index].confused == oldFlatTurn || identityConfuse.turnIDs[index].confused == gjson.Get(admin.TurnMetadata, "turn_id").String() {
				identityConfuse.turnIDs[index].confused = identity.TurnID
			}
		}
	}
	return projected, codexSessionIdentityState{
		enabled: true, projectSession: projectSession || projection.Transform != nil, converged: converged,
		credentialRequestID: projection.CredentialRequestID != "",
		identity:            identity, turnMetadata: turnMetadata,
	}, nil
}

func codexCredentialSessionIdentitySource(auth *cliproxyauth.Auth) helps.CodexSessionIdentityHeaderSource {
	if auth == nil || len(auth.Attributes) == 0 {
		return helps.CodexSessionIdentityHeaderSource{}
	}
	headers := make(http.Header)
	util.ApplyCustomHeadersFromAttrs(&http.Request{Header: headers}, auth.Attributes)
	return codexSessionIdentitySourceFromHeaders(headers)
}

func codexClientSessionIdentitySource(ctx context.Context, opts cliproxyexecutor.Options) helps.CodexSessionIdentityHeaderSource {
	headers := make(http.Header)
	if ctx != nil {
		if ginCtx, ok := ctx.Value("gin").(*gin.Context); ok && ginCtx != nil && ginCtx.Request != nil {
			copyCodexHeaders(headers, ginCtx.Request.Header)
		}
	}
	copyCodexHeaders(headers, opts.Headers)
	return codexSessionIdentitySourceFromHeaders(headers)
}

func codexSessionIdentitySourceFromHeaders(headers http.Header) helps.CodexSessionIdentityHeaderSource {
	sessionID := headerValueCaseInsensitive(headers, "Session-Id")
	if sessionID == "" {
		sessionID = headerValueCaseInsensitive(headers, "Session_id")
	}
	return helps.CodexSessionIdentityHeaderSource{
		ParentThreadID: strings.TrimSpace(headerValueCaseInsensitive(headers, "X-Codex-Parent-Thread-Id")),
		InstallationID: strings.TrimSpace(headerValueCaseInsensitive(headers, "X-Codex-Installation-Id")),
		SessionID:      strings.TrimSpace(sessionID),
		ThreadID:       strings.TrimSpace(headerValueCaseInsensitive(headers, "Thread-Id")),
		WindowID:       strings.TrimSpace(headerValueCaseInsensitive(headers, "X-Codex-Window-Id")),
		TurnMetadata:   strings.TrimSpace(headerValueCaseInsensitive(headers, "X-Codex-Turn-Metadata")),
	}
}

func copyCodexHeaders(target, source http.Header) {
	for key, values := range source {
		deleteHeaderCaseInsensitive(target, key)
		for _, value := range values {
			target.Add(key, value)
		}
	}
}

func applyCodexSessionIdentityHeaders(headers http.Header, state codexSessionIdentityState, websocket bool) {
	if headers == nil || !state.enabled {
		return
	}
	deleteHeaderCaseInsensitive(headers, "X-Codex-Installation-Id")
	if state.identity.InstallationID != "" {
		setHeaderCasePreserved(headers, "X-Codex-Installation-Id", state.identity.InstallationID)
	}
	if state.turnMetadata != "" {
		deleteHeaderCaseInsensitive(headers, "X-Codex-Turn-Metadata")
		setHeaderCasePreserved(headers, "X-Codex-Turn-Metadata", state.turnMetadata)
	}
	if state.identity.ParentThreadID != "" {
		deleteHeaderCaseInsensitive(headers, "X-Codex-Parent-Thread-Id")
		setHeaderCasePreserved(headers, "X-Codex-Parent-Thread-Id", state.identity.ParentThreadID)
	}
	if !state.projectSession {
		return
	}
	for _, name := range []string{"Session-Id", "Session_id", "Thread-Id", "X-Codex-Window-Id"} {
		deleteHeaderCaseInsensitive(headers, name)
	}
	if state.identity.SessionID != "" {
		setHeaderCasePreserved(headers, "Session-Id", state.identity.SessionID)
	}
	if state.identity.ThreadID != "" {
		setHeaderCasePreserved(headers, "Thread-Id", state.identity.ThreadID)
	}
	if state.identity.WindowID != "" {
		setHeaderCasePreserved(headers, "X-Codex-Window-Id", state.identity.WindowID)
	}
	if state.converged && !state.credentialRequestID && state.identity.ThreadID != "" {
		deleteHeaderCaseInsensitive(headers, "X-Client-Request-Id")
		setHeaderCasePreserved(headers, "X-Client-Request-Id", state.identity.ThreadID)
	}
	if websocket {
		deleteHeaderCaseInsensitive(headers, "session_id")
		setHeaderCasePreserved(headers, "session_id", state.identity.SessionID)
	}
}

func closeCodexRequestBody(req *http.Request) {
	if req == nil || req.Body == nil {
		return
	}
	if err := req.Body.Close(); err != nil {
		log.Debugf("codex executor: close replaced request body: %v", err)
	}
}
