package executor

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type codexIdentityConfuseState struct {
	originalInstallationID  string
	transform               *helps.CodexIdentityTransform
	protectedPromptCacheKey string
	protectedSessionID      string
	enabled                 bool
	authID                  string
	originalPromptCacheKey  string
	promptCacheKey          string
	turnIDBase              string
	turnIDs                 []codexIdentityReplacement
	contextWindows          []helps.CodexResponseIdentityReplacement
}

type codexIdentityReplacement struct {
	original string
	confused string
}

func (e *CodexExecutor) cacheHelper(ctx context.Context, from sdktranslator.Format, url string, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, userPayload []byte, rawJSON []byte, allowIdentityConfuse bool) (*http.Request, []byte, codexIdentityConfuseState, error) {
	var cache helps.CodexCache
	if from == "claude" {
		userIDResult := gjson.GetBytes(req.Payload, "metadata.user_id")
		if userIDResult.Exists() {
			key := fmt.Sprintf("%s-%s", req.Model, userIDResult.String())
			var errCache error
			cache, errCache = codexPromptCacheIdentity(key)
			if errCache != nil {
				return nil, nil, codexIdentityConfuseState{}, errCache
			}
		}
	} else if from == "openai-response" {
		promptCacheKey := gjson.GetBytes(req.Payload, "prompt_cache_key")
		if promptCacheKey.Exists() {
			cache.ID = promptCacheKey.String()
		}
	} else if from == "openai" {
		if apiKey := strings.TrimSpace(helps.APIKeyFromContext(ctx)); apiKey != "" {
			var errCache error
			cache, errCache = codexPromptCacheIdentity(codexPromptCacheLookupKey("openai", apiKey))
			if errCache != nil {
				return nil, nil, codexIdentityConfuseState{}, errCache
			}
		}
	}

	prepared := e.codexPreparedSessionIdentity(ctx, req, opts).forAuth(auth)
	if prepared.Policy.ConfuseEffective && prepared.OriginalChatIdentity != nil && prepared.OriginalChatIdentity.CacheKey != "" {
		cache.ID = prepared.OriginalChatIdentity.CacheKey
	}
	if cache.ID != "" {
		rawJSON, _ = helps.SetStringIfDifferent(rawJSON, "prompt_cache_key", cache.ID)
	}
	sessionHeaderID := ""
	if _, errParse := uuid.Parse(strings.TrimSpace(cache.ID)); errParse == nil {
		sessionHeaderID = cache.ID
	}
	var identityState codexIdentityConfuseState
	if allowIdentityConfuse {
		rawJSON, identityState = applyCodexPreparedIdentityConfuseBody(e.cfg, auth, userPayload, rawJSON, prepared)
	} else {
		rawJSON = prepared.PromptCacheKey.Apply(rawJSON)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return nil, nil, codexIdentityConfuseState{}, err
	}
	httpReq.Body = cliproxyexecutor.NewReleasableReadCloser(rawJSON, nil)
	httpReq.ContentLength = int64(len(rawJSON))
	if sessionHeaderID != "" {
		httpReq.Header.Set("Session-Id", sessionHeaderID)
	}
	return httpReq, rawJSON, identityState, nil
}

func codexPromptCacheIdentity(key string) (helps.CodexCache, error) {
	if cached, ok := helps.GetCodexCache(key); ok {
		if parsed, err := uuid.Parse(strings.TrimSpace(cached.ID)); err == nil && parsed.Version() == 7 {
			return cached, nil
		}
	}
	id, err := helps.NewCodexUUIDv7()
	if err != nil {
		return helps.CodexCache{}, err
	}
	cache := helps.CodexCache{ID: id, Expire: time.Now().Add(time.Hour)}
	helps.SetCodexCache(key, cache)
	return cache, nil
}

func codexPromptCacheLookupKey(namespace, value string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(value)))
	return fmt.Sprintf("%s:%x", strings.TrimSpace(namespace), sum)
}

func applyCodexIdentityConfuseBody(cfg *config.Config, auth *cliproxyauth.Auth, userPayload []byte, rawJSON []byte, turnIDBase ...string) ([]byte, codexIdentityConfuseState) {
	return applyCodexIdentityConfuseBodyWithCacheKey(cfg, auth, userPayload, rawJSON, "", turnIDBase...)
}

func applyCodexPreparedIdentityConfuseBody(cfg *config.Config, auth *cliproxyauth.Auth, userPayload, rawJSON []byte, prepared codexPreparedSessionIdentity) ([]byte, codexIdentityConfuseState) {
	prepared = prepared.forAuth(auth)
	enabled := prepared.IdentityConfuseEnabled
	if !prepared.IdentityPolicyFrozen {
		enabled = codexIdentityConfuseEnabled(cfg)
	}
	if !enabled || auth == nil || auth.ID == "" {
		return prepared.PromptCacheKey.Apply(rawJSON), codexIdentityConfuseState{}
	}
	restore := prepared.Policy.RestoreResponse
	if !prepared.PolicyResolved {
		restore = cfg == nil || cfg.Codex.IdentityConfuseRestoreResponse == nil || *cfg.Codex.IdentityConfuseRestoreResponse
	}
	state := codexIdentityConfuseState{enabled: true, authID: auth.ID, protectedPromptCacheKey: prepared.PromptCacheKey.Key, protectedSessionID: prepared.PromptCacheKey.SessionID,
		transform: &helps.CodexIdentityTransform{Scope: auth.ID, Generation: auth.RuntimeInstanceID(), Restore: restore}}
	state.originalInstallationID = gjson.GetBytes(userPayload, "client_metadata.x-codex-installation-id").String()
	state.transform.ProtectedCache = state.protectedPromptCacheKey
	state.transform.ProtectedSession = state.protectedSessionID
	if codexAuthUsesAPIKey(auth) {
		rawJSON = helps.RewriteCodexIdentityEnvelope(rawJSON, state.transform.Map)
	}
	return rawJSON, state
}

func applyCodexIdentityConfuseBodyWithCacheKey(cfg *config.Config, auth *cliproxyauth.Auth, userPayload []byte, rawJSON []byte, protectedKey string, turnIDBase ...string) ([]byte, codexIdentityConfuseState) {
	return applyCodexIdentityConfuseBodyWithPolicy(codexIdentityConfuseEnabled(cfg), auth, userPayload, rawJSON, protectedKey, turnIDBase...)
}

func applyCodexIdentityConfuseBodyWithPolicy(enabled bool, auth *cliproxyauth.Auth, userPayload []byte, rawJSON []byte, protectedKey string, turnIDBase ...string) ([]byte, codexIdentityConfuseState) {
	if !enabled || auth == nil || strings.TrimSpace(auth.ID) == "" || len(rawJSON) == 0 {
		return rawJSON, codexIdentityConfuseState{}
	}

	state := codexIdentityConfuseState{enabled: true, authID: strings.TrimSpace(auth.ID), protectedPromptCacheKey: protectedKey}
	if len(turnIDBase) > 0 {
		state.turnIDBase = strings.TrimSpace(turnIDBase[0])
	}
	promptCacheKey := gjson.GetBytes(userPayload, "prompt_cache_key").String()
	if protectedKey != "" {
		promptCacheKey = protectedKey
	}
	if strings.TrimSpace(promptCacheKey) != "" {
		state.originalPromptCacheKey = promptCacheKey
		state.promptCacheKey = codexIdentityConfuseUUID(auth.ID, "prompt-cache", promptCacheKey)
		if protectedKey == "" {
			rawJSON, _ = helps.SetStringIfDifferent(rawJSON, "prompt_cache_key", state.promptCacheKey)
		}
	}
	if installationID := strings.TrimSpace(gjson.GetBytes(userPayload, "client_metadata.x-codex-installation-id").String()); installationID != "" {
		rawJSON, _ = sjson.SetBytes(rawJSON, "client_metadata.x-codex-installation-id", codexIdentityConfuseUUID(auth.ID, "installation", installationID))
	}
	if turnMetadata := strings.TrimSpace(gjson.GetBytes(rawJSON, "client_metadata.x-codex-turn-metadata").String()); turnMetadata != "" {
		rawJSON, _ = sjson.SetBytes(rawJSON, "client_metadata.x-codex-turn-metadata", applyCodexTurnMetadataIdentityConfuse(turnMetadata, &state))
	}

	return rawJSON, state
}

func applyCodexIdentityConfuseHeaders(headers http.Header, state *codexIdentityConfuseState) {
	if headers == nil {
		return
	}
	if state == nil || !state.enabled {
		return
	}

	if state.transform != nil {
		return
	}
	if rawTurnMetadata := strings.TrimSpace(headers.Get("X-Codex-Turn-Metadata")); rawTurnMetadata != "" {
		headers.Set("X-Codex-Turn-Metadata", applyCodexTurnMetadataIdentityConfuse(rawTurnMetadata, state))
	}
	if state.promptCacheKey == "" {
		return
	}

	if headerValueCaseInsensitive(headers, "Conversation_id") != "" {
		setHeaderCasePreserved(headers, "Conversation_id", state.promptCacheKey)
	}
}

func applyCodexTurnMetadataIdentityConfuse(rawTurnMetadata string, state *codexIdentityConfuseState) string {
	updatedTurnMetadata := rawTurnMetadata
	if state == nil || !state.enabled {
		return updatedTurnMetadata
	}
	if state.promptCacheKey != "" && gjson.Get(rawTurnMetadata, "prompt_cache_key").Exists() {
		if state.protectedPromptCacheKey == "" {
			updatedTurnMetadata, _ = sjson.Set(updatedTurnMetadata, "prompt_cache_key", state.promptCacheKey)
		}
	}
	if turnID := strings.TrimSpace(gjson.Get(rawTurnMetadata, "turn_id").String()); turnID != "" {
		updatedTurnMetadata, _ = sjson.Set(updatedTurnMetadata, "turn_id", state.confuseTurnID(turnID))
	}
	return updatedTurnMetadata
}

func applyCodexIdentityExposeResponsePayload(payload []byte, state codexIdentityConfuseState) []byte {
	if state.transform != nil {
		return state.transform.Response(payload)
	}
	// Most SSE lines have no identity mapping. Avoid allocating an empty
	// replacement list for every chunk in that case.
	if state.originalPromptCacheKey == "" && len(state.turnIDs) == 0 && len(state.contextWindows) == 0 {
		return payload
	}
	// Upstream identities are already mapped. Restore directly from that snapshot;
	// mapping them forward again can mistake a mapped ID for another original ID.
	return helps.ReplaceCodexResponseIdentities(payload, state.responseIdentityReplacements(true))
}

func (state codexIdentityConfuseState) responseIdentityReplacements(reverse bool) []helps.CodexResponseIdentityReplacement {
	role := helps.CodexResponseCacheAndSessionIdentity
	if state.protectedSessionID != "" {
		role = helps.CodexResponseThreadAndWindowIdentity
	} else if state.protectedPromptCacheKey != "" {
		role = helps.CodexResponseSessionIdentity
	}
	replacements := make([]helps.CodexResponseIdentityReplacement, 0, 1+len(state.turnIDs))
	add := func(from, to string, role helps.CodexResponseIdentityRole) {
		if from == "" || to == "" || from == to {
			return
		}
		if reverse {
			from, to = to, from
		}
		replacements = append(replacements, helps.CodexResponseIdentityReplacement{From: from, To: to, Role: role})
	}
	add(state.originalPromptCacheKey, state.promptCacheKey, role)
	for _, turn := range state.turnIDs {
		add(turn.original, turn.confused, helps.CodexResponseTurnIdentity)
	}
	for _, window := range state.contextWindows {
		add(window.From, window.To, window.Role)
	}
	return replacements
}

func (state *codexIdentityConfuseState) confuseTurnID(turnID string) string {
	turnID = strings.TrimSpace(turnID)
	if state == nil || !state.enabled || strings.TrimSpace(state.authID) == "" || turnID == "" {
		return turnID
	}
	for _, replacement := range state.turnIDs {
		if replacement.original == turnID || replacement.confused == turnID {
			return replacement.confused
		}
	}
	confusedTurnID := codexIdentityConfuseTurnUUID(state.authID, turnID, state.turnIDBase)
	state.turnIDs = append(state.turnIDs, codexIdentityReplacement{original: turnID, confused: confusedTurnID})
	return confusedTurnID
}

func codexIdentityConfuseEnabled(cfg *config.Config) bool {
	if cfg == nil || !cfg.Codex.IdentityConfuse {
		return false
	}
	return cfg.Routing.SessionAffinity || cfg.Routing.ClaudeCodeSessionAffinity || (cfg.Codex.IdentityConfuseRequireSessionAffinity != nil && !*cfg.Codex.IdentityConfuseRequireSessionAffinity)
}

func codexIdentityConfuseUUID(authID string, kind string, value string) string {
	name := strings.Join([]string{"cli-proxy-api", "codex", "identity-confuse", kind, strings.TrimSpace(authID), strings.TrimSpace(value)}, ":")
	switch kind {
	case "installation":
		return deriveStableCodexFingerprintUUID("identity-confuse-installation", name)
	case "turn":
		return codexIdentityConfuseTurnUUID(authID, value, value)
	}
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(name)).String()
}

func codexIdentityConfuseTurnUUID(authID, value, timestampSource string) string {
	name := strings.Join([]string{"cli-proxy-api", "codex", "identity-confuse", "turn", strings.TrimSpace(authID), strings.TrimSpace(value)}, ":")
	sum := sha256.Sum256([]byte(name))
	var id uuid.UUID
	copy(id[:], sum[:16])
	if source, err := uuid.Parse(strings.TrimSpace(timestampSource)); err == nil && source.Version() == 7 {
		copy(id[:6], source[:6])
	}
	id[6] = (id[6] & 0x0f) | 0x70
	id[8] = (id[8] & 0x3f) | 0x80
	return id.String()
}

func applyCodexIdentityConfuseFlatTurnID(rawJSON []byte, state *codexIdentityConfuseState) []byte {
	if state == nil || !state.enabled {
		return rawJSON
	}
	turnID := strings.TrimSpace(gjson.GetBytes(rawJSON, "client_metadata.turn_id").String())
	if turnID == "" {
		return rawJSON
	}
	confusedTurnID := state.confuseTurnID(turnID)
	if confusedTurnID == turnID {
		return rawJSON
	}
	updated, err := sjson.SetBytes(rawJSON, "client_metadata.turn_id", confusedTurnID)
	if err != nil {
		return rawJSON
	}
	return updated
}

func applyCodexIdentityConfuseSessionSource(source helps.CodexSessionIdentityHeaderSource, state *codexIdentityConfuseState) helps.CodexSessionIdentityHeaderSource {
	if state == nil || !state.enabled {
		return source
	}
	if source.TurnMetadata != "" {
		source.TurnMetadata = applyCodexTurnMetadataIdentityConfuse(source.TurnMetadata, state)
	}
	return source
}
