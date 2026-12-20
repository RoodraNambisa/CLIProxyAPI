package executor

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"golang.org/x/net/http/httpguts"
)

const (
	codexUserAgent  = codexauth.DefaultUserAgent
	codexOriginator = codexauth.DefaultOriginator
)

func applyCodexHeaders(r *http.Request, auth *cliproxyauth.Auth, token string, stream bool, cfg *config.Config, policies ...config.CodexIdentityPolicy) error {
	var ginHeaders http.Header
	if ginCtx, ok := r.Context().Value("gin").(*gin.Context); ok && ginCtx != nil && ginCtx.Request != nil {
		ginHeaders = ginCtx.Request.Header
	}
	return applyCodexHeadersFromSources(r, auth, token, stream, cfg, ginHeaders, policies...)
}

func applyCodexDirectImageHeaders(r *http.Request, auth *cliproxyauth.Auth, token string, stream bool, cfg *config.Config, policies ...config.CodexIdentityPolicy) error {
	var ginHeaders http.Header
	if ginCtx, ok := r.Context().Value("gin").(*gin.Context); ok && ginCtx != nil && ginCtx.Request != nil {
		ginHeaders = ginCtx.Request.Header.Clone()
		ginHeaders.Del("User-Agent")
	}
	return applyCodexHeadersFromSources(r, auth, token, stream, cfg, ginHeaders, policies...)
}

func applyCodexHeadersFromSources(r *http.Request, auth *cliproxyauth.Auth, token string, stream bool, cfg *config.Config, ginHeaders http.Header, policies ...config.CodexIdentityPolicy) error {
	r.Header.Set("Content-Type", "application/json")
	clientBetaFeatures := firstCodexHeaderValue("X-Codex-Beta-Features", r.Header, ginHeaders)

	if clientBetaFeatures != "" {
		r.Header.Set("X-Codex-Beta-Features", clientBetaFeatures)
	}
	misc.EnsureHeader(r.Header, ginHeaders, "Version", "")
	misc.EnsureHeader(r.Header, ginHeaders, "X-Codex-Turn-Metadata", "")
	misc.EnsureHeader(r.Header, ginHeaders, codexTurnStateHeader, "")
	misc.EnsureHeader(r.Header, ginHeaders, "X-Client-Request-Id", "")
	misc.EnsureHeader(r.Header, ginHeaders, "X-Codex-Installation-Id", "")
	misc.EnsureHeader(r.Header, ginHeaders, "X-Codex-Window-Id", "")
	misc.EnsureHeader(r.Header, ginHeaders, "Thread-Id", "")
	misc.EnsureHeader(r.Header, ginHeaders, "X-Codex-Parent-Thread-Id", "")
	fillCodexSelectionHeaders(r.Header, ginHeaders)
	ensureCodexHTTPSessionHeader(r.Header, ginHeaders)
	misc.EnsureHeader(r.Header, ginHeaders, "X-OpenAI-Internal-Codex-Responses-Lite", "")
	cfgUserAgent, cfgOriginator, _ := codexHeaderDefaults(cfg, auth)
	ensureHeaderWithConfigPrecedence(r.Header, ginHeaders, "User-Agent", cfgUserAgent, codexUserAgent)

	if stream {
		r.Header.Set("Accept", "text/event-stream")
	} else {
		r.Header.Set("Accept", "application/json")
	}
	r.Header.Set("Connection", "Keep-Alive")

	isAPIKey := false
	if auth != nil && auth.Attributes != nil {
		if v := strings.TrimSpace(auth.Attributes["api_key"]); v != "" {
			isAPIKey = true
		}
	}
	if originator := strings.TrimSpace(ginHeaders.Get("Originator")); originator != "" {
		r.Header.Set("Originator", originator)
	} else if cfgOriginator != "" {
		r.Header.Set("Originator", cfgOriginator)
	} else if !isAPIKey {
		r.Header.Set("Originator", codexOriginator)
	}
	if !isAPIKey {
		metadata := authMetadata(auth)
		if accountID := codexauth.EffectiveRequestAccountID(metadata); accountID != "" {
			r.Header.Set("Chatgpt-Account-Id", accountID)
		}
		if codexauth.ChatGPTAccountIsFedRAMP(metadata) {
			r.Header.Set("X-OpenAI-Fedramp", "true")
		}
	}
	var attrs map[string]string
	if auth != nil {
		attrs = auth.Attributes
	}
	deleteHeaderCaseInsensitive(r.Header, "Authorization")
	util.ApplyCustomHeadersFromAttrs(r, attrs)
	normalizeCodexHTTPSessionHeader(r.Header, codexCustomHTTPSessionHeader(attrs))
	if len(policies) > 0 {
		helps.ApplyCodexSoftwarePolicy(r.Header, policies[0], "")
	} else {
		applyCodexSoftwareIdentity(r.Header, auth, cfg)
	}
	applyCodexBetaFeatures(r.Header, auth, cfg, clientBetaFeatures)
	authorization, err := codexauth.AuthorizationHeader(authMetadata(auth), token, time.Now())
	if err != nil {
		return fmt.Errorf("codex executor: build authorization: %w", err)
	}
	if authorization != "" {
		r.Header.Set("Authorization", authorization)
	}
	return nil
}

func applyCodexSoftwareIdentity(headers http.Header, auth *cliproxyauth.Auth, cfg *config.Config, models ...string) {
	if headers == nil {
		return
	}
	if codexAuthUsesAPIKey(auth) || !codexEnforceSoftwareIdentity(cfg) {
		if value := headerValueCaseInsensitive(headers, "User-Agent"); !httpguts.ValidHeaderFieldValue(value) {
			candidate := ""
			if cfg != nil {
				candidate = cfg.CodexHeaderDefaults.UserAgent
			}
			deleteHeaderCaseInsensitive(headers, "User-Agent")
			setHeaderCasePreserved(headers, "User-Agent", codexauth.ResolveSoftwareIdentity(candidate).UserAgent)
		}
		return
	}
	candidate := codexCustomHeaderValue(auth, "User-Agent")
	if !codexauth.ValidSoftwareIdentityUserAgent(candidate) && cfg != nil {
		candidate = cfg.CodexHeaderDefaults.UserAgent
	}
	identity := codexauth.ResolveSoftwareIdentity(candidate)
	if len(models) > 0 {
		identity = codexauth.ResolveSoftwareIdentityForModel(candidate, thinking.ParseSuffix(models[0]).ModelName)
	}
	deleteHeaderCaseInsensitive(headers, "User-Agent")
	deleteHeaderCaseInsensitive(headers, "Originator")
	deleteHeaderCaseInsensitive(headers, "Version")
	setHeaderCasePreserved(headers, "User-Agent", identity.UserAgent)
	setHeaderCasePreserved(headers, "Originator", identity.Originator)
	setHeaderCasePreserved(headers, "Version", identity.Version)
}

func applyCodexBetaFeatures(headers http.Header, auth *cliproxyauth.Auth, cfg *config.Config, clientValue string) {
	if headers == nil || codexAuthUsesAPIKey(auth) {
		return
	}
	value := codexCustomHeaderValue(auth, "X-Codex-Beta-Features")
	if value == "" {
		value = strings.TrimSpace(clientValue)
	}
	if value == "" && cfg != nil {
		value = strings.TrimSpace(cfg.CodexHeaderDefaults.BetaFeatures)
	}
	deleteHeaderCaseInsensitive(headers, "X-Codex-Beta-Features")
	if value != "" {
		setHeaderCasePreserved(headers, "X-Codex-Beta-Features", value)
	}
}

func codexEnforceSoftwareIdentity(cfg *config.Config) bool {
	return cfg == nil || cfg.Codex.ResolvedEnforceSoftwareIdentity()
}

func codexCustomHeaderValue(auth *cliproxyauth.Auth, name string) string {
	if auth == nil {
		return ""
	}
	for key, value := range auth.Attributes {
		if !strings.HasPrefix(key, "header:") || !strings.EqualFold(strings.TrimSpace(strings.TrimPrefix(key, "header:")), name) {
			continue
		}
		if strings.EqualFold(name, "User-Agent") {
			return value
		}
		return strings.TrimSpace(value)
	}
	return ""
}

func firstCodexHeaderValue(name string, sources ...http.Header) string {
	for _, source := range sources {
		if value := headerValueCaseInsensitive(source, name); value != "" {
			return value
		}
	}
	return ""
}

func ensureCodexHTTPSessionHeader(target, source http.Header) {
	value := headerValueCaseInsensitive(source, "Session-Id")
	if value == "" {
		value = headerValueCaseInsensitive(source, "Session_id")
	}
	if value == "" {
		value = headerValueCaseInsensitive(target, "Session-Id")
	}
	if value == "" {
		value = headerValueCaseInsensitive(target, "Session_id")
	}
	normalizeCodexHTTPSessionHeader(target, value)
}

func normalizeCodexHTTPSessionHeader(headers http.Header, preferredValue string) {
	if headers == nil {
		return
	}
	value := strings.TrimSpace(preferredValue)
	if value == "" {
		value = headerValueCaseInsensitive(headers, "Session-Id")
	}
	if value == "" {
		value = headerValueCaseInsensitive(headers, "Session_id")
	}
	deleteHeaderCaseInsensitive(headers, "Session-Id")
	deleteHeaderCaseInsensitive(headers, "Session_id")
	if value != "" {
		setHeaderCasePreserved(headers, "Session-Id", value)
	}
}

func codexCustomHTTPSessionHeader(attrs map[string]string) string {
	var legacyValue string
	for key, value := range attrs {
		if !strings.HasPrefix(key, "header:") {
			continue
		}
		name := strings.TrimSpace(strings.TrimPrefix(key, "header:"))
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if strings.EqualFold(name, "Session-Id") {
			return value
		}
		if strings.EqualFold(name, "Session_id") {
			legacyValue = value
		}
	}
	return legacyValue
}
