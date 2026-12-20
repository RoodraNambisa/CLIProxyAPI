// Package executor provides runtime execution capabilities for various AI service providers.
// This file implements the Antigravity executor that proxies requests to the antigravity
// upstream using OAuth credentials.
package executor

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	antigravityclaude "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/antigravity/claude"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const (
	antigravityBaseURLDaily                = "https://daily-cloudcode-pa.googleapis.com"
	antigravitySandboxBaseURLDaily         = "https://daily-cloudcode-pa.sandbox.googleapis.com"
	antigravityBaseURLProd                 = "https://cloudcode-pa.googleapis.com"
	antigravityCountTokensPath             = "/v1internal:countTokens"
	antigravityStreamPath                  = "/v1internal:streamGenerateContent"
	antigravityGeneratePath                = "/v1internal:generateContent"
	antigravityClientID                    = "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com"
	antigravityClientSecret                = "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"
	defaultAntigravityAgent                = "antigravity/1.21.9 darwin/arm64" // fallback only; overridden at runtime by misc.AntigravityUserAgent()
	antigravityAuthType                    = "antigravity"
	refreshSkew                            = 3000 * time.Second
	antigravityCreditsHintRefreshInterval  = cliproxyauth.AntigravityCreditsHintRefreshInterval
	antigravityCreditsRetryTTL             = 5 * time.Hour
	antigravityCreditsAutoDisableDuration  = 5 * time.Hour
	antigravityCredentialRefreshTimeout    = 30 * time.Second
	antigravityShortQuotaCooldownThreshold = 5 * time.Minute
	antigravityInstantRetryThreshold       = 3 * time.Second
	// systemInstruction              = "You are Antigravity, a powerful agentic AI coding assistant designed by the Google Deepmind team working on Advanced Agentic Coding.You are pair programming with a USER to solve their coding task. The task may require creating a new codebase, modifying or debugging an existing codebase, or simply answering a question.**Absolute paths only****Proactiveness**"
)

type antigravity429Category string

type antigravityCreditsFailureState struct {
	Count                    int
	DisabledUntil            time.Time
	PermanentlyDisabled      bool
	ExplicitBalanceExhausted bool
	CredentialKey            string
}

type antigravityCreditsHintRefreshState struct {
	mu                 sync.Mutex
	lastAttempt        time.Time
	inFlight           bool
	inFlightGeneration uint64
	generation         uint64
	credentialKey      string
	cancel             context.CancelFunc
}

type antigravity429DecisionKind string

const (
	antigravity429Unknown                         antigravity429Category     = "unknown"
	antigravity429RateLimited                     antigravity429Category     = "rate_limited"
	antigravity429QuotaExhausted                  antigravity429Category     = "quota_exhausted"
	antigravity429SoftRateLimit                   antigravity429Category     = "soft_rate_limit"
	antigravity429DecisionSoftRetry               antigravity429DecisionKind = "soft_retry"
	antigravity429DecisionInstantRetrySameAuth    antigravity429DecisionKind = "instant_retry_same_auth"
	antigravity429DecisionShortCooldownSwitchAuth antigravity429DecisionKind = "short_cooldown_switch_auth"
	antigravity429DecisionFullQuotaExhausted      antigravity429DecisionKind = "full_quota_exhausted"
)

type antigravity429Decision struct {
	kind       antigravity429DecisionKind
	retryAfter *time.Duration
	reason     string
}

var (
	randSource                        = rand.New(rand.NewSource(time.Now().UnixNano()))
	randSourceMutex                   sync.Mutex
	antigravityCreditsFailureByAuth   sync.Map
	antigravityPreferCreditsByModel   sync.Map
	antigravityCreditsHintRefreshByID sync.Map
	antigravityShortCooldownByAuth    sync.Map
	antigravityQuotaExhaustedKeywords = []string{
		"quota_exhausted",
		"quota exhausted",
	}
	antigravityCreditsExhaustedKeywords = []string{
		"google_one_ai",
		"insufficient credit",
		"insufficient credits",
		"not enough credit",
		"not enough credits",
		"credit exhausted",
		"credits exhausted",
		"credit balance",
		"minimumcreditamountforusage",
		"minimum credit amount for usage",
		"minimum credit",
		"resource has been exhausted",
	}
)

func antigravityCreditsRefreshState(authID string) *antigravityCreditsHintRefreshState {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return nil
	}
	state := &antigravityCreditsHintRefreshState{}
	existing, loaded := antigravityCreditsHintRefreshByID.LoadOrStore(authID, state)
	if !loaded {
		return state
	}
	if current, ok := existing.(*antigravityCreditsHintRefreshState); ok && current != nil {
		return current
	}
	antigravityCreditsHintRefreshByID.Delete(authID)
	antigravityCreditsHintRefreshByID.Store(authID, state)
	return state
}

func invalidateAntigravityCreditsRefreshLocked(state *antigravityCreditsHintRefreshState) {
	if state == nil {
		return
	}
	if state.cancel != nil {
		state.cancel()
		state.cancel = nil
	}
	state.generation++
	state.inFlight = false
}

type antigravityTokenRefreshData struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	ExpiresIn    int64  `json:"expires_in"`
	TokenType    string `json:"token_type"`
}

type antigravityTokenRefreshCall struct {
	key       string
	done      chan struct{}
	cancel    context.CancelFunc
	waiters   int
	completed bool
	result    *antigravityTokenRefreshData
	err       error
}

// AntigravityExecutor proxies requests to the antigravity upstream.
type AntigravityExecutor struct {
	cfg             *config.Config
	lifecycleCtx    context.Context
	lifecycleCancel context.CancelFunc
	closeOnce       sync.Once
	tokenRefreshMu  sync.Mutex
	tokenRefreshes  map[string]*antigravityTokenRefreshCall
}

// NewAntigravityExecutor creates a new Antigravity executor instance.
//
// Parameters:
//   - cfg: The application configuration
//
// Returns:
//   - *AntigravityExecutor: A new Antigravity executor instance
func NewAntigravityExecutor(cfg *config.Config) *AntigravityExecutor {
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	return &AntigravityExecutor{cfg: cfg, lifecycleCtx: lifecycleCtx, lifecycleCancel: lifecycleCancel}
}

// Close stops background work owned by this executor.
func (e *AntigravityExecutor) Close() error {
	if e == nil {
		return nil
	}
	e.closeOnce.Do(func() {
		if e.lifecycleCancel != nil {
			e.lifecycleCancel()
		}
	})
	return nil
}

// antigravityTransport is a singleton HTTP/1.1 transport shared by all Antigravity requests.
// It is initialized once via antigravityTransportOnce to avoid leaking a new connection pool
// (and the goroutines managing it) on every request.
var (
	antigravityTransport     *http.Transport
	antigravityTransportOnce sync.Once
)

func initAntigravityTransport() {
	antigravityTransport = helps.NewDirectHTTP1Transport()
}

// newAntigravityHTTPClient creates an HTTP client specifically for Antigravity,
// enforcing HTTP/1.1 by disabling HTTP/2 to perfectly mimic Node.js https defaults.
// The underlying Transport is a singleton to avoid leaking connection pools.
func newAntigravityHTTPClient(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, timeout time.Duration) *http.Client {
	antigravityTransportOnce.Do(initAntigravityTransport)

	return helps.NewProxyAwareHTTP1ClientWithDefault(ctx, cfg, auth, timeout, antigravityTransport)
}

func validateAntigravityRequestSignatures(from sdktranslator.Format, rawJSON []byte) ([]byte, error) {
	if from.String() != "claude" {
		return rawJSON, nil
	}
	// Always strip thinking blocks with empty signatures (proxy-generated).
	rawJSON = antigravityclaude.StripEmptySignatureThinkingBlocks(rawJSON)
	if cache.SignatureCacheEnabled() {
		return rawJSON, nil
	}
	if !cache.SignatureBypassStrictMode() {
		// Non-strict bypass: let the translator handle invalid signatures
		// by dropping unsigned thinking blocks silently (no 400).
		return rawJSON, nil
	}
	if err := antigravityclaude.ValidateClaudeBypassSignatures(rawJSON); err != nil {
		return rawJSON, statusErr{code: http.StatusBadRequest, msg: err.Error()}
	}
	return rawJSON, nil
}

func hasAntigravityClaudeTypedWebSearchTool(payload []byte) bool {
	tools := gjson.GetBytes(payload, "tools")
	if !tools.IsArray() {
		return false
	}
	for _, tool := range tools.Array() {
		switch tool.Get("type").String() {
		case "web_search_20250305", "web_search_20260209":
			return true
		}
	}
	return false
}

func hasAntigravityGoogleSearchTool(payload []byte) bool {
	tools := gjson.GetBytes(payload, "request.tools")
	if !tools.IsArray() {
		return false
	}
	for _, tool := range tools.Array() {
		if tool.Get("googleSearch").Exists() {
			return true
		}
	}
	return false
}

func shouldResolveAntigravityWebSearchGroundingURLs(from sdktranslator.Format, originalRequestRawJSON, requestRawJSON []byte) bool {
	return from.String() == "claude" &&
		hasAntigravityClaudeTypedWebSearchTool(originalRequestRawJSON) &&
		hasAntigravityGoogleSearchTool(requestRawJSON)
}

func (e *AntigravityExecutor) resolveWebSearchGroundingURLs(ctx context.Context, auth *cliproxyauth.Auth, from sdktranslator.Format, originalRequestRawJSON, requestRawJSON, responseRawJSON []byte) []byte {
	if !shouldResolveAntigravityWebSearchGroundingURLs(from, originalRequestRawJSON, requestRawJSON) {
		return responseRawJSON
	}
	return helps.ResolveAntigravityGroundingURLs(ctx, e.cfg, auth, responseRawJSON)
}

func prepareAntigravityWebSearchTranslationPayload(auth *cliproxyauth.Auth, model string, payload []byte) []byte {
	supported := auth != nil && registry.GetGlobalRegistry().ClientSupportsWebSearch(auth.ID, model)
	return antigravityclaude.WithAntigravityWebSearchCapability(payload, supported)
}

// Identifier returns the executor identifier.
func (e *AntigravityExecutor) Identifier() string { return antigravityAuthType }

func (*AntigravityExecutor) DeferAuthRequestCommitUntilUpstream() bool { return true }

// PrepareRequest injects Antigravity credentials into the outgoing HTTP request.
func (e *AntigravityExecutor) PrepareRequest(req *http.Request, auth *cliproxyauth.Auth) error {
	if req == nil {
		return nil
	}
	token, _, errToken := e.ensureAccessToken(req.Context(), auth)
	if errToken != nil {
		return errToken
	}
	if strings.TrimSpace(token) == "" {
		return statusErr{code: http.StatusUnauthorized, msg: "missing access token"}
	}
	req.Header.Set("Authorization", "Bearer "+token)
	return nil
}

// HttpRequest injects Antigravity credentials into the request and executes it.
// It uses a whitelist approach: all incoming headers are stripped and only
// the minimum set required by the Antigravity protocol is explicitly set.
func (e *AntigravityExecutor) HttpRequest(ctx context.Context, auth *cliproxyauth.Auth, req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, fmt.Errorf("antigravity executor: request is nil")
	}
	if ctx == nil {
		ctx = req.Context()
	}
	httpReq := req.WithContext(ctx)

	// --- Whitelist: save only the headers we need from the original request ---
	contentType := httpReq.Header.Get("Content-Type")

	// Wipe ALL incoming headers
	for k := range httpReq.Header {
		delete(httpReq.Header, k)
	}

	// --- Set only the headers Antigravity actually sends ---
	if contentType != "" {
		httpReq.Header.Set("Content-Type", contentType)
	}
	// Content-Length is managed automatically by Go's http.Client from the Body
	httpReq.Header.Set("User-Agent", resolveUserAgent(auth))
	httpReq.Close = true // sends Connection: close

	// Inject Authorization: Bearer <token>
	if err := e.PrepareRequest(httpReq, auth); err != nil {
		return nil, err
	}

	httpClient := newAntigravityHTTPClient(ctx, e.cfg, auth, 0)
	return helps.DoUpstreamHTTPRequest(httpClient, httpReq)
}

func injectEnabledCreditTypes(payload []byte) []byte {
	if len(payload) == 0 {
		return nil
	}
	if !gjson.ValidBytes(payload) {
		return nil
	}
	updated, err := sjson.SetRawBytes(payload, "enabledCreditTypes", []byte(`["GOOGLE_ONE_AI"]`))
	if err != nil {
		return nil
	}
	return updated
}

func classifyAntigravity429(body []byte) antigravity429Category {
	switch decideAntigravity429(body).kind {
	case antigravity429DecisionInstantRetrySameAuth, antigravity429DecisionShortCooldownSwitchAuth:
		return antigravity429RateLimited
	case antigravity429DecisionFullQuotaExhausted:
		return antigravity429QuotaExhausted
	case antigravity429DecisionSoftRetry:
		return antigravity429SoftRateLimit
	default:
		return antigravity429Unknown
	}
}

func decideAntigravity429(body []byte) antigravity429Decision {
	decision := antigravity429Decision{kind: antigravity429DecisionSoftRetry}
	if len(body) == 0 {
		return decision
	}

	if retryAfter, parseErr := helps.ParseRetryDelay(body); parseErr == nil && retryAfter != nil {
		decision.retryAfter = retryAfter
	}

	lowerBody := strings.ToLower(string(body))
	for _, keyword := range antigravityQuotaExhaustedKeywords {
		if strings.Contains(lowerBody, keyword) {
			decision.kind = antigravity429DecisionFullQuotaExhausted
			decision.reason = "quota_exhausted"
			return decision
		}
	}

	status := strings.TrimSpace(gjson.GetBytes(body, "error.status").String())
	if !strings.EqualFold(status, "RESOURCE_EXHAUSTED") {
		return decision
	}

	details := gjson.GetBytes(body, "error.details")
	if !details.Exists() || !details.IsArray() {
		decision.kind = antigravity429DecisionSoftRetry
		return decision
	}

	for _, detail := range details.Array() {
		if detail.Get("@type").String() != "type.googleapis.com/google.rpc.ErrorInfo" {
			continue
		}
		reason := strings.TrimSpace(detail.Get("reason").String())
		decision.reason = reason
		switch {
		case strings.EqualFold(reason, "QUOTA_EXHAUSTED"):
			decision.kind = antigravity429DecisionFullQuotaExhausted
			return decision
		case strings.EqualFold(reason, "RATE_LIMIT_EXCEEDED"):
			if decision.retryAfter == nil {
				decision.kind = antigravity429DecisionSoftRetry
				return decision
			}
			switch {
			case *decision.retryAfter < antigravityInstantRetryThreshold:
				decision.kind = antigravity429DecisionInstantRetrySameAuth
			case *decision.retryAfter < antigravityShortQuotaCooldownThreshold:
				decision.kind = antigravity429DecisionShortCooldownSwitchAuth
			default:
				decision.kind = antigravity429DecisionFullQuotaExhausted
			}
			return decision
		}
	}

	decision.kind = antigravity429DecisionSoftRetry
	return decision
}

func antigravityHasQuotaResetDelayOrModelInfo(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	details := gjson.GetBytes(body, "error.details")
	if !details.Exists() || !details.IsArray() {
		return false
	}
	for _, detail := range details.Array() {
		if detail.Get("@type").String() != "type.googleapis.com/google.rpc.ErrorInfo" {
			continue
		}
		if strings.TrimSpace(detail.Get("metadata.quotaResetDelay").String()) != "" {
			return true
		}
		if strings.TrimSpace(detail.Get("metadata.model").String()) != "" {
			return true
		}
	}
	return false
}

func antigravityCreditsRetryEnabled(cfg *config.Config) bool {
	return cfg != nil && cfg.QuotaExceeded.AntigravityCredits
}

func antigravityCreditsFailureStateForAuth(auth *cliproxyauth.Auth) (string, antigravityCreditsFailureState, bool) {
	if auth == nil || strings.TrimSpace(auth.ID) == "" {
		return "", antigravityCreditsFailureState{}, false
	}
	authID := strings.TrimSpace(auth.ID)
	refreshState := antigravityCreditsRefreshState(authID)
	if refreshState == nil {
		return "", antigravityCreditsFailureState{}, false
	}
	refreshState.mu.Lock()
	defer refreshState.mu.Unlock()
	credentialKey := cliproxyauth.AntigravityCreditsCredentialKey(auth)
	if refreshState.credentialKey != "" && refreshState.credentialKey != credentialKey {
		return authID, antigravityCreditsFailureState{}, true
	}
	return antigravityCreditsFailureStateForAuthLocked(authID, credentialKey)
}

func antigravityCreditsFailureStateForAuthLocked(authID, credentialKey string) (string, antigravityCreditsFailureState, bool) {
	value, ok := antigravityCreditsFailureByAuth.Load(authID)
	if !ok {
		return authID, antigravityCreditsFailureState{}, true
	}
	state, ok := value.(antigravityCreditsFailureState)
	if !ok {
		antigravityCreditsFailureByAuth.Delete(authID)
		return authID, antigravityCreditsFailureState{}, true
	}
	if state.CredentialKey != "" && state.CredentialKey != credentialKey {
		antigravityCreditsFailureByAuth.Delete(authID)
		return authID, antigravityCreditsFailureState{}, true
	}
	return authID, state, true
}

func antigravityCreditsDisabled(auth *cliproxyauth.Auth, now time.Time) bool {
	if auth == nil || strings.TrimSpace(auth.ID) == "" {
		return false
	}
	authID := strings.TrimSpace(auth.ID)
	refreshState := antigravityCreditsRefreshState(authID)
	if refreshState == nil {
		return false
	}
	refreshState.mu.Lock()
	defer refreshState.mu.Unlock()
	credentialKey := cliproxyauth.AntigravityCreditsCredentialKey(auth)
	if refreshState.credentialKey != "" && refreshState.credentialKey != credentialKey {
		return false
	}
	_, state, _ := antigravityCreditsFailureStateForAuthLocked(authID, credentialKey)
	if state.PermanentlyDisabled {
		return true
	}
	if state.DisabledUntil.IsZero() {
		return false
	}
	if state.DisabledUntil.After(now) {
		return true
	}
	antigravityCreditsFailureByAuth.Delete(authID)
	return false
}

func antigravityShouldUseCreditsDirect(cfg *config.Config, auth *cliproxyauth.Auth, modelName string, requested bool, now time.Time) bool {
	if !antigravityCreditsRetryEnabled(cfg) {
		return false
	}
	if antigravityCreditsDisabled(auth, now) {
		return false
	}
	return requested || antigravityShouldPreferCredits(auth, modelName, now)
}

func recordAntigravityCreditsFailure(auth *cliproxyauth.Auth, now time.Time) {
	if auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	authID := strings.TrimSpace(auth.ID)
	refreshState := antigravityCreditsRefreshState(authID)
	if refreshState == nil {
		return
	}
	refreshState.mu.Lock()
	defer refreshState.mu.Unlock()
	credentialKey := cliproxyauth.AntigravityCreditsCredentialKey(auth)
	if refreshState.credentialKey != "" && refreshState.credentialKey != credentialKey {
		return
	}

	_, state, _ := antigravityCreditsFailureStateForAuthLocked(authID, credentialKey)
	if state.PermanentlyDisabled {
		return
	}
	state.Count++
	state.DisabledUntil = now.Add(antigravityCreditsAutoDisableDuration)
	state.CredentialKey = credentialKey
	invalidateAntigravityCreditsRefreshLocked(refreshState)
	refreshState.credentialKey = credentialKey
	antigravityCreditsFailureByAuth.Store(authID, state)
	cliproxyauth.SetAntigravityCreditsHint(authID, cliproxyauth.AntigravityCreditsHint{
		Known:            true,
		Available:        false,
		CredentialKey:    state.CredentialKey,
		UnavailableUntil: state.DisabledUntil,
		UpdatedAt:        now,
	})
}

func markAntigravityCreditsAvailable(auth *cliproxyauth.Auth, now time.Time) {
	if auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	authID := strings.TrimSpace(auth.ID)
	credentialKey := cliproxyauth.AntigravityCreditsCredentialKey(auth)
	refreshState := antigravityCreditsRefreshState(authID)
	if refreshState == nil {
		return
	}
	refreshState.mu.Lock()
	defer refreshState.mu.Unlock()
	if refreshState.credentialKey != "" && refreshState.credentialKey != credentialKey {
		return
	}
	if value, ok := antigravityCreditsFailureByAuth.Load(authID); ok {
		state, okState := value.(antigravityCreditsFailureState)
		if !okState {
			antigravityCreditsFailureByAuth.Delete(authID)
		} else {
			if state.CredentialKey != "" && state.CredentialKey != credentialKey {
				return
			}
			if state.PermanentlyDisabled {
				return
			}
		}
	}
	hint, hasHint := cliproxyauth.GetAntigravityCreditsHint(authID)
	if hasHint && !hint.MatchesAuth(auth) {
		return
	}
	if hasHint && hint.PermanentlyUnavailable {
		return
	}
	invalidateAntigravityCreditsRefreshLocked(refreshState)
	refreshState.credentialKey = credentialKey
	antigravityCreditsFailureByAuth.Delete(authID)
	hint.Known = true
	hint.Available = true
	hint.CredentialKey = credentialKey
	hint.UnavailableUntil = time.Time{}
	hint.PermanentlyUnavailable = false
	hint.UpdatedAt = now
	cliproxyauth.SetAntigravityCreditsHint(authID, hint)
}

func markAntigravityCreditsPermanentlyDisabled(auth *cliproxyauth.Auth) {
	if auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	authID := strings.TrimSpace(auth.ID)
	credentialKey := cliproxyauth.AntigravityCreditsCredentialKey(auth)
	refreshState := antigravityCreditsRefreshState(authID)
	if refreshState != nil {
		refreshState.mu.Lock()
		defer refreshState.mu.Unlock()
		if refreshState.credentialKey != "" && refreshState.credentialKey != credentialKey {
			return
		}
		invalidateAntigravityCreditsRefreshLocked(refreshState)
		refreshState.credentialKey = credentialKey
	}
	state := antigravityCreditsFailureState{
		PermanentlyDisabled:      true,
		ExplicitBalanceExhausted: true,
		CredentialKey:            credentialKey,
	}
	antigravityCreditsFailureByAuth.Store(authID, state)
	cliproxyauth.SetAntigravityCreditsHint(authID, cliproxyauth.AntigravityCreditsHint{
		Known:                  true,
		Available:              false,
		CreditAmount:           0,
		MinCreditAmount:        1,
		CredentialKey:          state.CredentialKey,
		PermanentlyUnavailable: true,
		UpdatedAt:              time.Now(),
	})
}

func antigravityHasExplicitCreditsBalanceExhaustedReason(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	details := gjson.GetBytes(body, "error.details")
	if !details.Exists() || !details.IsArray() {
		return false
	}
	for _, detail := range details.Array() {
		if detail.Get("@type").String() != "type.googleapis.com/google.rpc.ErrorInfo" {
			continue
		}
		reason := strings.TrimSpace(detail.Get("reason").String())
		if strings.EqualFold(reason, "INSUFFICIENT_G1_CREDITS_BALANCE") {
			return true
		}
	}
	return false
}

func antigravityPreferCreditsKey(auth *cliproxyauth.Auth, modelName string) string {
	if auth == nil {
		return ""
	}
	authID := strings.TrimSpace(auth.ID)
	modelName = strings.TrimSpace(modelName)
	if authID == "" || modelName == "" {
		return ""
	}
	return authID + "|" + modelName
}

func antigravityShouldPreferCredits(auth *cliproxyauth.Auth, modelName string, now time.Time) bool {
	key := antigravityPreferCreditsKey(auth, modelName)
	if key == "" {
		return false
	}
	value, ok := antigravityPreferCreditsByModel.Load(key)
	if !ok {
		return false
	}
	until, ok := value.(time.Time)
	if !ok || until.IsZero() {
		antigravityPreferCreditsByModel.Delete(key)
		return false
	}
	if !until.After(now) {
		antigravityPreferCreditsByModel.Delete(key)
		return false
	}
	return true
}

func markAntigravityPreferCredits(auth *cliproxyauth.Auth, modelName string, now time.Time, retryAfter *time.Duration) {
	key := antigravityPreferCreditsKey(auth, modelName)
	if key == "" {
		return
	}
	until := now.Add(antigravityCreditsRetryTTL)
	if retryAfter != nil && *retryAfter > 0 {
		until = now.Add(*retryAfter)
	}
	antigravityPreferCreditsByModel.Store(key, until)
}

func clearAntigravityPreferCredits(auth *cliproxyauth.Auth, modelName string) {
	key := antigravityPreferCreditsKey(auth, modelName)
	if key == "" {
		return
	}
	antigravityPreferCreditsByModel.Delete(key)
}

func shouldMarkAntigravityCreditsExhausted(statusCode int, body []byte, reqErr error) bool {
	if reqErr != nil || statusCode == 0 {
		return false
	}
	if statusCode >= http.StatusInternalServerError || statusCode == http.StatusRequestTimeout {
		return false
	}
	lowerBody := strings.ToLower(string(body))
	for _, keyword := range antigravityCreditsExhaustedKeywords {
		if strings.Contains(lowerBody, keyword) {
			if keyword == "resource has been exhausted" &&
				statusCode == http.StatusTooManyRequests &&
				decideAntigravity429(body).kind == antigravity429DecisionSoftRetry &&
				!antigravityHasQuotaResetDelayOrModelInfo(body) {
				return false
			}
			return true
		}
	}
	return false
}

func newAntigravityStatusErr(statusCode int, body []byte) statusErr {
	err := statusErr{code: statusCode, msg: string(body)}
	if statusCode == http.StatusTooManyRequests {
		if retryAfter, parseErr := helps.ParseRetryDelay(body); parseErr == nil && retryAfter != nil {
			err.retryAfter = retryAfter
		}
	}
	return err
}
