package executor

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	identitycache "github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

type codexPreparedSessionIdentity struct {
	aliases                       *identitycache.CodexIdentityAliases
	Policies                      *config.CodexIdentityPolicySet
	Policy                        config.CodexIdentityPolicy
	PolicyResolved                bool
	OriginalPromptCache           helps.CodexPromptCacheKeySnapshot
	OriginalChatIdentity          *helps.CodexProtocolIdentity
	CanonicalIdentityDigest       string
	ReturnedIdentityAlias         *identitycache.CodexIdentityAlias
	owner                         *CodexExecutor
	TimeContext                   helps.CodexTimeContextSnapshot
	RequestScope                  helps.CodexRequestScope
	IdentityConfuseEnabled        bool
	IdentityPolicyFrozen          bool
	MultiAgentV2                  helps.CodexMultiAgentPolicy
	StreamBootstrapBuffering      bool
	StreamBootstrapTimeout        time.Duration
	AllowClientServiceTier        bool
	ServiceTierRule               *config.CodexServiceTierRule
	ClaudeInputTokensEstimate     int64
	PromptCacheLog                *util.PromptCacheLogRedactor
	PromptCacheKey                helps.CodexPromptCacheKeySnapshot
	ResponsesLite                 helps.CodexResponsesLiteSnapshot
	OrphanDelegationCompatibility bool
	Enabled                       bool
	SessionID                     string
	ThreadID                      string
	TurnID                        string
	WindowID                      string
	RequestKind                   string
	AffinityKind                  string
	AffinityDigest                string
	TenantDigest                  string
	ClientThreadID                string
}

// PrepareProviderRequest creates one immutable identity fallback shared by all
// credential retries and transport fallbacks for the logical request.
func (e *CodexExecutor) PrepareProviderRequest(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, operation cliproxyexecutor.RequestOperation) (any, error) {
	if opts.SourceFormat == sdktranslator.FormatCodexLive {
		return nil, cliproxyexecutor.NewGlobalProviderRequestPreparationError(helps.CodexLiveNativeRouteError{})
	}
	if opts.SourceFormat == sdktranslator.FormatCodexAlphaSearch {
		if operation != cliproxyexecutor.RequestOperationExecute || opts.Stream {
			return nil, cliproxyexecutor.NewGlobalProviderRequestPreparationError(statusErr{code: http.StatusNotImplemented, msg: "Codex search supports non-streaming HTTP requests only", skipAuthResult: true})
		}
		if _, err := helps.ParseCodexAlphaSearchRouting(req.Payload); err != nil {
			code := http.StatusBadRequest
			if len(req.Payload) > helps.CodexAlphaSearchMaxRequestBytes {
				code = http.StatusRequestEntityTooLarge
			}
			return nil, cliproxyexecutor.NewGlobalProviderRequestPreparationError(statusErr{code: code, msg: err.Error(), skipAuthResult: true})
		}
		return nil, nil
	}
	if operation == cliproxyexecutor.RequestOperationCount {
		return nil, nil
	}
	payload := req.Payload
	if len(opts.OriginalRequest) > 0 {
		payload = opts.OriginalRequest
	}
	turnID, err := helps.NewCodexUUIDv7()
	if err != nil {
		return nil, err
	}
	policies := cliproxyauth.CodexIdentityPoliciesFromContext(ctx)
	if policies == nil {
		policies = e.compiledIdentityPolicies()
	}
	var identityCapture codexIdentityCapture
	var canonicalTarget *codexIdentityCapture
	if policies.NeedsIdentitySource() {
		identityCapture.aliases = cliproxyauth.CodexAliasesFromContext(ctx)
		if identityCapture.aliases == nil {
			identityCapture.aliases = e.aliases
		}
		canonicalTarget = &identityCapture
	}
	affinityKind, affinityDigest, tenantDigest, clientThreadID, spoofThreadID := codexPreparedRequestAffinity(ctx, opts, payload, turnID, canonicalTarget)
	if shared := cliproxyauth.SessionAffinityFingerprint(opts); shared != "" {
		// Reuse routing's pre-translation identity only for pool selection. Caller
		// authorization, turn state and client thread projection stay independent.
		affinityKind, affinityDigest, tenantDigest = "session_affinity", shared, "shared"
	}
	var incomingHeaders http.Header
	if ctx != nil {
		if ginCtx, ok := ctx.Value("gin").(*gin.Context); ok && ginCtx != nil && ginCtx.Request != nil {
			incomingHeaders = ginCtx.Request.Header
		}
	}
	liteHeaders := http.Header{}
	if value := firstCodexHeaderValue(helps.CodexResponsesLiteHeader, opts.Headers, incomingHeaders); value != "" {
		liteHeaders.Set(helps.CodexResponsesLiteHeader, value)
	}
	requestScope := helps.SnapshotCodexRequestScope(payload, opts.Headers, incomingHeaders)
	if strings.EqualFold(strings.Trim(strings.TrimSpace(opts.Alt), "/"), "responses/compact") {
		requestScope.Kind = "compaction"
	}
	timePolicy := config.CodexTimeContextConfig{}
	if e.cfg != nil {
		timePolicy = e.cfg.Codex.TimeContext
	}
	prepared := codexPreparedSessionIdentity{
		aliases:  identityCapture.aliases,
		Policies: policies, owner: e, CanonicalIdentityDigest: identityCapture.digest, ReturnedIdentityAlias: identityCapture.alias, OriginalPromptCache: helps.SnapshotCodexPromptCacheKey(payload, policies.NeedsCacheSource(), opts.Headers, incomingHeaders),
		TimeContext:                   helps.CodexTimeContextSnapshot{Policy: timePolicy, At: time.Now()},
		RequestScope:                  requestScope,
		IdentityConfuseEnabled:        codexIdentityConfuseEnabled(e.cfg),
		IdentityPolicyFrozen:          true,
		MultiAgentV2:                  helps.SnapshotCodexMultiAgentPolicy(ctx, opts.Headers, e.cfg != nil && e.cfg.Codex.OptimizeMultiAgentV2),
		StreamBootstrapBuffering:      e.cfg != nil && e.cfg.Codex.StreamBootstrapBuffering,
		AllowClientServiceTier:        e.cfg != nil && e.cfg.Codex.AllowClientServiceTier,
		PromptCacheLog:                helps.SnapshotCodexPromptCacheLog(ctx, payload),
		PromptCacheKey:                helps.SnapshotCodexPromptCacheKey(payload, e.cfg != nil && e.cfg.Codex.PassthroughPromptCacheKey, opts.Headers, incomingHeaders),
		ResponsesLite:                 helps.SnapshotCodexResponsesLite(payload, liteHeaders, cliproxyexecutor.DownstreamWebsocket(ctx)),
		OrphanDelegationCompatibility: helps.CodexOrphanDelegationEnabled(ctx, opts.Headers, e.cfg != nil && e.cfg.Codex.OrphanDelegationCompatibility),
		Enabled:                       codexSpoofSessionIdentityEnabled(e.cfg),
		TurnID:                        turnID,
		RequestKind:                   requestScope.Kind,
		AffinityKind:                  affinityKind,
		AffinityDigest:                affinityDigest,
		TenantDigest:                  tenantDigest,
		ClientThreadID:                clientThreadID,
	}
	if prepared.StreamBootstrapBuffering {
		prepared.StreamBootstrapTimeout, _ = e.cfg.Codex.StreamBootstrapDuration()
	}
	if opts.SourceFormat == sdktranslator.FormatOpenAI && policies.NeedsIdentitySource() {
		metadata := helps.SnapshotCodexProtocolMetadata(payload)
		key := strings.Clone(gjson.GetBytes(payload, "prompt_cache_key").String())
		if len(metadata) > 0 || key != "" {
			prepared.OriginalChatIdentity = &helps.CodexProtocolIdentity{Metadata: metadata, CacheKey: key}
		}
	}
	if e.cfg != nil {
		clientModel := thinking.ParseSuffix(helps.PayloadRequestedModel(opts, req.Model)).ModelName
		prepared.ServiceTierRule = config.CodexServiceTierRuleForModel(e.cfg.Codex.ServiceTierRules, clientModel)
	}

	if opts.SourceFormat != sdktranslator.FormatCodex && opts.SourceFormat != sdktranslator.FormatOpenAIResponse {
		prepared.MultiAgentV2 = helps.CodexMultiAgentPolicy{}
	}
	if operation == cliproxyexecutor.RequestOperationStream && opts.SourceFormat == sdktranslator.FormatClaude &&
		cliproxyexecutor.ResponseFormatOrSource(opts) == sdktranslator.FormatClaude && e.cfg != nil && e.cfg.Codex.EstimateClaudeInputTokens {
		prepared.ClaudeInputTokensEstimate = helps.EstimateClaudeInputTokens(ctx, payload)
	}
	if !policies.NeedsSpoof() {
		return prepared, nil
	}
	if spoofThreadID == "" {
		spoofThreadID, err = helps.NewCodexUUIDv7()
		if err != nil {
			return nil, err
		}
	}
	prepared.SessionID = spoofThreadID
	prepared.ThreadID = spoofThreadID
	prepared.WindowID = spoofThreadID + ":0"
	return prepared, nil
}

type codexIdentityCapture struct {
	aliases *identitycache.CodexIdentityAliases
	digest  string
	alias   *identitycache.CodexIdentityAlias
}

func codexPreparedRequestAffinity(ctx context.Context, opts cliproxyexecutor.Options, payload []byte, turnID string, canonical ...*codexIdentityCapture) (string, string, string, string, string) {
	client := codexClientSessionIdentitySource(ctx, opts)
	var bodyTurnMetadata, bodyThreadID, bodySessionID string
	if util.JSONMayContainAnyField(payload, "client_metadata") {
		bodyTurnMetadata = gjson.GetBytes(payload, "client_metadata.x-codex-turn-metadata").String()
		bodyThreadID = gjson.GetBytes(payload, "client_metadata.thread_id").String()
		bodySessionID = gjson.GetBytes(payload, "client_metadata.session_id").String()
	}
	clientTurnMetadata := client.TurnMetadata
	threadID := firstCodexPreparedIdentityValue(
		gjson.Get(bodyTurnMetadata, "thread_id").String(),
		bodyThreadID,
		gjson.Get(clientTurnMetadata, "thread_id").String(),
		client.ThreadID,
	)
	sessionID := firstCodexPreparedIdentityValue(
		gjson.Get(bodyTurnMetadata, "session_id").String(),
		bodySessionID,
		gjson.Get(clientTurnMetadata, "session_id").String(),
		client.SessionID,
	)
	promptCacheKey := ""
	if util.JSONMayContainAnyField(payload, "prompt_cache_key") {
		promptCacheKey = strings.TrimSpace(gjson.GetBytes(payload, "prompt_cache_key").String())
	}
	if len(canonical) > 0 && canonical[0] != nil {
		aliases := canonical[0].aliases
		for _, value := range []string{threadID, sessionID, promptCacheKey} {
			if alias, ok := aliases.Get("conversation", value); ok && alias.Converged && alias.SessionSlot != "" {
				copy := alias
				canonical[0].alias = &copy
				break
			}
		}
		// Canonicalize only known returned one-to-one aliases. Many-to-one aliases
		// retain their value; the selected credential resolves their owned pool slot.
		threadID = aliases.Canonical(threadID)
		sessionID = aliases.Canonical(sessionID)
		promptCacheKey = aliases.Canonical(promptCacheKey)
		if value := firstCodexPreparedIdentityValue(threadID, promptCacheKey, sessionID); value != "" {
			canonical[0].digest = codexFingerprintDigest(value)
		}
	}
	executionSessionID := executionSessionIDFromOptions(opts)

	affinityKind := "turn"
	affinityValue := turnID
	for _, candidate := range []struct {
		kind  string
		value string
	}{
		{kind: "execution_session_id", value: executionSessionID},
		{kind: "thread_id", value: threadID},
		{kind: "prompt_cache_key", value: promptCacheKey},
		{kind: "session_id", value: sessionID},
	} {
		if strings.TrimSpace(candidate.value) == "" {
			continue
		}
		affinityKind = candidate.kind
		affinityValue = candidate.value
		break
	}

	tenantDigest := "anonymous"
	if apiKey := strings.TrimSpace(helps.APIKeyFromContext(ctx)); apiKey != "" {
		tenantDigest = codexFingerprintDigest(apiKey)
	}
	clientThreadID := ""
	if parsed, err := uuid.Parse(strings.TrimSpace(threadID)); err == nil && parsed != uuid.Nil {
		clientThreadID = parsed.String()
	}
	spoofThreadID := ""
	for _, candidate := range []string{executionSessionID, threadID, promptCacheKey, sessionID} {
		parsed, err := uuid.Parse(strings.TrimSpace(candidate))
		if err == nil && parsed != uuid.Nil {
			spoofThreadID = parsed.String()
			break
		}
	}
	return affinityKind, codexFingerprintDigest(affinityValue), tenantDigest, clientThreadID, spoofThreadID
}

func firstCodexPreparedIdentityValue(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}

func codexSessionRequestKind(opts cliproxyexecutor.Options, payload []byte) string {
	if strings.EqualFold(strings.Trim(strings.TrimSpace(opts.Alt), "/"), "responses/compact") {
		return "compaction"
	}
	if util.JSONMayContainAnyField(payload, "generate") {
		if generate := gjson.GetBytes(payload, "generate"); generate.Exists() && !generate.Bool() {
			return "prewarm"
		}
	}
	return helps.SnapshotCodexRequestScope(payload, opts.Headers).Kind
}

func codexSpoofSessionIdentityEnabled(cfg *config.Config) bool {
	return cfg != nil && cfg.Codex.SpoofSessionIdentity
}

func (e *CodexExecutor) codexPreparedSessionIdentity(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) codexPreparedSessionIdentity {
	if opaque, ok := cliproxyexecutor.ProviderPreparedRequest(opts, e.Identifier()); ok {
		switch prepared := opaque.(type) {
		case codexPreparedSessionIdentity:
			return prepared
		case *codexPreparedSessionIdentity:
			if prepared != nil {
				return *prepared
			}
		}
	}
	operation := cliproxyexecutor.RequestOperationExecute
	if opts.Stream {
		operation = cliproxyexecutor.RequestOperationStream
	}
	opaque, _ := e.PrepareProviderRequest(ctx, req, opts, operation)
	prepared, _ := opaque.(codexPreparedSessionIdentity)
	return prepared
}

func (e *CodexExecutor) ensureCodexPreparedSessionIdentity(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, operation cliproxyexecutor.RequestOperation) (cliproxyexecutor.Options, error) {
	if _, ok := cliproxyexecutor.ProviderPreparedRequest(opts, e.Identifier()); ok {
		return opts, nil
	}
	prepared, err := e.PrepareProviderRequest(ctx, req, opts, operation)
	if err != nil {
		return opts, err
	}
	return cliproxyexecutor.WithProviderPreparedRequest(opts, e.Identifier(), prepared), nil
}

func (e *CodexExecutor) compiledIdentityPolicies() *config.CodexIdentityPolicySet {
	e.identityPolicyOnce.Do(func() { e.identityPolicies = config.CompileCodexIdentityPolicies(e.cfg) })
	return e.identityPolicies
}

func (p codexPreparedSessionIdentity) forAuth(auth *cliproxyauth.Auth) codexPreparedSessionIdentity {
	if p.Policies == nil {
		return p
	}
	p.Policy = helps.ResolveCodexIdentityPolicy(p.Policies, auth)
	p.PolicyResolved = true
	p.IdentityConfuseEnabled = p.Policy.ConfuseEffective
	if p.Policy.ConfuseEffective {
		p.TenantDigest = "shared"
		if p.CanonicalIdentityDigest != "" && p.AffinityKind != "session_affinity" {
			p.AffinityKind = "identity"
			p.AffinityDigest = p.CanonicalIdentityDigest
		}
	}

	p.Enabled = p.Policy.SpoofSessionIdentity
	p.PromptCacheKey = helps.CodexPromptCacheKeySnapshot{}
	if p.Policy.PassthroughPromptCacheKey {
		p.PromptCacheKey = p.OriginalPromptCache
	}
	return p
}

func (p codexPreparedSessionIdentity) ShouldPrepareRequestAuth(auth *cliproxyauth.Auth) bool {
	p = p.forAuth(auth)
	return codexInstallationIDNeedsPreparation(auth, p.Policy) || codexSessionIdentityPoolNeedsPreparation(auth, nil, p.Policy) || codexAgentIdentityNeedsTask(auth)
}

func (p codexPreparedSessionIdentity) PrepareRequestAuth(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	p = p.forAuth(auth)
	updated, _ := prepareCodexInstallationID(auth, p.Policy)
	updated, _, err := prepareCodexSessionIdentityPool(updated, nil, p.Policy)
	if err != nil {
		return nil, err
	}
	if codexAgentIdentityNeedsTask(updated) {
		if p.owner == nil {
			return nil, fmt.Errorf("Codex identity preparation owner unavailable")
		}
		return p.owner.registerAgentIdentityTask(ctx, updated)
	}
	return updated, nil
}

func (p codexPreparedSessionIdentity) RequestAuthPreparationScope() string {
	if p.Policies == nil {
		return ""
	}
	return p.Policies.Version
}
