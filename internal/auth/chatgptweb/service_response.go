package chatgptweb

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
)

func classifyPagePayload(payload []byte) *AuthError {
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return authError
	}
	return classifyPageType(parseAPIEnvelope(payload).PageType)
}

func classifyPermanentAccountPayload(payload []byte) *AuthError {
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return nil
	}
	code, message := responseError(payload)
	_, hasStructuredError := decoded["error"]
	if code != "" || hasStructuredError {
		if authError := classifyPermanentAccountFields(code, message); authError != nil {
			return authError
		}
	}
	page, _ := decoded["page"].(map[string]any)
	pageType := stringValue(page["type"])
	if authError := classifyPageType(pageType); authError != nil && authError.State == LifecycleDead {
		return authError
	}
	pagePayload, _ := page["payload"].(map[string]any)
	pageCode := firstNonEmptyString(stringValue(pagePayload["code"]), stringValue(pagePayload["error"]), stringValue(pagePayload["type"]))
	pageMessage := stringValue(pagePayload["message"])
	if nestedError, ok := pagePayload["error"].(map[string]any); ok {
		pageCode = firstNonEmptyString(stringValue(nestedError["code"]), stringValue(nestedError["type"]), pageCode)
		pageMessage = firstNonEmptyString(stringValue(nestedError["message"]), pageMessage)
	}
	if errorList, ok := pagePayload["errors"].([]any); ok {
		for _, item := range errorList {
			switch typed := item.(type) {
			case map[string]any:
				code := firstNonEmptyString(stringValue(typed["code"]), stringValue(typed["type"]), stringValue(typed["error"]))
				message := firstNonEmptyString(stringValue(typed["message"]), stringValue(typed["detail"]))
				if authError := classifyPermanentAccountFields(code, message); authError != nil {
					return authError
				}
			case string:
				if authError := classifyPermanentAccountFields("", typed); authError != nil {
					return authError
				}
			}
		}
	}
	if authError := classifyPermanentAccountCode(pageCode, 0); authError != nil {
		return authError
	}
	if !strings.Contains(normalizeCode(pageType), "error") {
		return nil
	}
	return classifyPermanentAccountFields(pageCode, pageMessage)
}

func classifyPermanentAccountFields(code, message string) *AuthError {
	normalizedCode := normalizeCode(code)
	if authError := classifyPermanentAccountCode(normalizedCode, 0); authError != nil {
		return authError
	}
	message = strings.ToLower(strings.TrimSpace(message))
	normalizedMessage := normalizeCode(message)
	if normalizedMessage == "account_deactivated" || startsWithPermanentAccountStatement(message,
		"your account has been deactivated",
		"your account was deactivated",
		"this account has been deactivated",
		"this account was deactivated",
		"this account was deleted or deactivated",
		"your account was deleted or deactivated",
	) {
		return newAuthError("account_deactivated", LifecycleDead, 0, false, true, "account is deactivated", nil)
	}
	if normalizedMessage == "account_deleted" || startsWithPermanentAccountStatement(message,
		"your account has been deleted",
		"your account was deleted",
		"this account has been deleted",
		"this account was deleted",
		"you do not have an account because it has been deleted",
	) {
		return newAuthError("account_deleted", LifecycleDead, 0, false, true, "account is deleted", nil)
	}
	return nil
}

func startsWithPermanentAccountStatement(message string, statements ...string) bool {
	message = strings.TrimSpace(message)
	for _, statement := range statements {
		if message == statement || strings.HasPrefix(message, statement+".") ||
			strings.HasPrefix(message, statement+",") || strings.HasPrefix(message, statement+";") {
			return true
		}
	}
	return false
}

func classifyPermanentAccountCode(code string, status int) *AuthError {
	normalized := normalizeCode(code)
	if normalized == "account_deleted" || normalized == "deleted" {
		return newAuthError("account_deleted", LifecycleDead, status, false, true, "account is deleted", nil)
	}
	if normalized == "account_deactivated" || normalized == "deactivated" {
		return newAuthError("account_deactivated", LifecycleDead, status, false, true, "account is deactivated", nil)
	}
	return nil
}

func hasExplicitRuntimeAccountTermination(payload []byte) bool {
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return false
	}
	if explicitRuntimeAccountTerminationCode(stringValue(decoded["code"])) {
		return true
	}
	if errorValue, ok := decoded["error"]; ok && hasExplicitAccountTerminationValue(errorValue) {
		return true
	}
	page, _ := decoded["page"].(map[string]any)
	if explicitRuntimeAccountTerminationCode(stringValue(page["type"])) {
		return true
	}
	if !strings.Contains(normalizeCode(stringValue(page["type"])), "error") {
		return false
	}
	return hasExplicitAccountTerminationValue(page["payload"])
}

func hasExplicitAccountTerminationValue(value any) bool {
	switch typed := value.(type) {
	case string:
		return explicitRuntimeAccountTerminationCode(typed)
	case map[string]any:
		for key, nested := range typed {
			switch normalizeCode(key) {
			case "code", "type", "error":
				if text, ok := nested.(string); ok && explicitRuntimeAccountTerminationCode(text) {
					return true
				}
			case "message", "detail":
				if text, ok := nested.(string); ok &&
					classifyPermanentAccountFields("", text) != nil {
					return true
				}
			}
			if nestedMap, ok := nested.(map[string]any); ok && hasExplicitAccountTerminationValue(nestedMap) {
				return true
			}
			if nestedList, ok := nested.([]any); ok && hasExplicitAccountTerminationValue(nestedList) {
				return true
			}
		}
	case []any:
		for _, nested := range typed {
			if hasExplicitAccountTerminationValue(nested) {
				return true
			}
		}
	}
	return false
}

func explicitRuntimeAccountTerminationCode(value string) bool {
	switch normalizeCode(value) {
	case "account_deleted", "account_deactivated":
		return true
	default:
		return false
	}
}

func classifyPageType(pageType string) *AuthError {
	normalized := normalizeCode(pageType)
	if normalized == "" {
		return nil
	}
	var reason string
	switch {
	case strings.Contains(normalized, "totp") || strings.Contains(normalized, "authenticator") || strings.Contains(normalized, "mfa"):
		reason = "totp_required"
	case strings.Contains(normalized, "email") && (strings.Contains(normalized, "otp") || strings.Contains(normalized, "verification") || strings.Contains(normalized, "code")):
		reason = "email_otp_required"
	case strings.Contains(normalized, "sms") || (strings.Contains(normalized, "phone") && (strings.Contains(normalized, "otp") || strings.Contains(normalized, "verification") || strings.Contains(normalized, "code"))):
		reason = "sms_otp_required"
	case strings.Contains(normalized, "passkey") || strings.Contains(normalized, "webauthn"):
		reason = "passkey_required"
	case strings.Contains(normalized, "browser") && (strings.Contains(normalized, "confirm") || strings.Contains(normalized, "verification") || strings.Contains(normalized, "approval")):
		reason = "browser_confirmation_required"
	case strings.Contains(normalized, "turnstile"):
		reason = "turnstile_required"
	case strings.Contains(normalized, "arkose"):
		reason = "arkose_required"
	case normalized == "account_deactivated" || normalized == "deactivated":
		return newAuthError("account_deactivated", LifecycleDead, 0, false, true, "account is deactivated", nil)
	case normalized == "account_deleted" || normalized == "deleted":
		return newAuthError("account_deleted", LifecycleDead, 0, false, true, "account is deleted", nil)
	}
	if reason == "" {
		return nil
	}
	return newAuthError(reason, LifecycleInteractionRequired, 0, false, true, "authentication requires user interaction", nil)
}

func classifyHTTPResponse(stage string, status int, payload []byte, defaultState LifecycleState) (result *AuthError) {
	defer func() {
		if result != nil && result.FailureStage == "" {
			result.FailureStage = stage
		}
	}()
	if status >= 200 && status < 300 {
		return nil
	}
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		authError.Status = status
		authError.StatusCode = status
		return authError
	}
	code, message := responseError(payload)
	normalized := normalizeCode(code)
	if authError := classifyPermanentAccountCode(normalized, status); authError != nil {
		return authError
	}
	if normalized == "" && strings.TrimSpace(message) == "" {
		if authError := classifyPermanentAccountFields(string(payload), string(payload)); authError != nil {
			authError.Status = status
			authError.StatusCode = status
			return authError
		}
	}
	messageLower := strings.ToLower(message)
	if normalized == "" {
		normalized = normalizeCode(stage + "_failed")
	}
	if normalized == "cloudflare_challenge" {
		return newAuthError(normalized, defaultState, status, true, false, "Cloudflare challenge blocked authentication", nil)
	}
	if status == http.StatusRequestTimeout || status == http.StatusTooEarly || status == http.StatusTooManyRequests || status >= http.StatusInternalServerError {
		return newAuthError(normalized, defaultState, status, true, false, "upstream authentication service is temporarily unavailable", nil)
	}
	if normalized == "password_reset_required" {
		return newAuthError(normalized, LifecycleInteractionRequired, status, false, true, "upstream requires a password reset; the current password cannot complete login", nil)
	}
	if stage == "mfa_verify" && normalized == "incorrect_code" {
		return newAuthError(normalized, LifecycleReauthRequired, status, false, true, "authenticator verification code was rejected", nil)
	}
	if normalized == "invalid_grant" || normalized == "app_session_terminated" {
		return newAuthError(normalized, LifecycleReauthRequired, status, false, true, "authentication must be renewed", nil)
	}
	if normalized == "interaction_required" {
		return newAuthError(normalized, LifecycleInteractionRequired, status, false, true, "authentication requires user interaction", nil)
	}
	if normalized == "reauth_required" {
		return newAuthError(normalized, LifecycleReauthRequired, status, false, true, "authentication must be renewed", nil)
	}
	if normalized == "invalid_password" || normalized == "invalid_credentials" || normalized == "wrong_password" ||
		strings.Contains(messageLower, "invalid credentials") || strings.Contains(messageLower, "wrong password") {
		return newAuthError("invalid_password", LifecycleReauthRequired, status, false, true, "password was rejected", nil)
	}
	if normalized == "invalid_totp" || strings.Contains(normalized, "invalid_otp") {
		return newAuthError("invalid_totp", LifecycleReauthRequired, status, false, true, "TOTP was rejected", nil)
	}
	if strings.Contains(normalized, "turnstile") || strings.Contains(normalized, "arkose") {
		return newAuthError(normalized, LifecycleInteractionRequired, status, false, true, "interactive challenge is required", nil)
	}
	if status == http.StatusForbidden {
		return newAuthError("authentication_forbidden", defaultState, status, true, false, "authentication was forbidden without explicit credential failure evidence", nil)
	}
	if stage == "mfa_verify" && (status == http.StatusBadRequest || status == http.StatusUnauthorized) {
		return newAuthError("invalid_totp", LifecycleReauthRequired, status, false, true, "TOTP was rejected", nil)
	}
	if stage == "password_verify" && (status == http.StatusBadRequest || status == http.StatusUnauthorized) {
		return newAuthError("invalid_password", LifecycleReauthRequired, status, false, true, "password was rejected", nil)
	}
	return newAuthError(normalized, defaultState, status, false, true, "authentication request was rejected", nil)
}

func responseError(payload []byte) (string, string) {
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return "", ""
	}
	message := stringValue(decoded["error_description"])
	if message == "" {
		message = stringValue(decoded["message"])
	}
	switch value := decoded["error"].(type) {
	case string:
		return value, message
	case map[string]any:
		code := stringValue(value["code"])
		if code == "" {
			code = stringValue(value["type"])
		}
		if message == "" {
			message = stringValue(value["message"])
		}
		return code, message
	}
	return stringValue(decoded["code"]), message
}

func normalizeCode(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	var builder strings.Builder
	for _, character := range value {
		if character >= 'a' && character <= 'z' || character >= '0' && character <= '9' {
			builder.WriteRune(character)
		} else if builder.Len() > 0 && !strings.HasSuffix(builder.String(), "_") {
			builder.WriteByte('_')
		}
	}
	return strings.Trim(builder.String(), "_")
}

func parseOAuthCallback(rawURL, redirectURL, expectedState string) (string, bool, *AuthError) {
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	parsedRedirect, errRedirect := url.Parse(strings.TrimSpace(redirectURL))
	if err != nil || errRedirect != nil || !sameOAuthEndpoint(parsedURL, parsedRedirect) {
		return "", false, nil
	}
	query := parsedURL.Query()
	state := strings.TrimSpace(query.Get("state"))
	if state == "" || state != expectedState {
		return "", true, newAuthError("invalid_state", LifecycleReauthRequired, 0, false, true, "OAuth state did not match", nil)
	}
	if oauthCode := strings.TrimSpace(query.Get("error")); oauthCode != "" {
		normalizedCode := normalizeCode(oauthCode)
		lifecycleState := LifecycleReauthRequired
		if normalizedCode == "access_denied" || normalizedCode == "interaction_required" {
			lifecycleState = LifecycleInteractionRequired
		}
		return "", true, newAuthError(normalizedCode, lifecycleState, 0, false, true, "OAuth authorization failed", nil)
	}
	code := strings.TrimSpace(query.Get("code"))
	if code == "" {
		return "", false, nil
	}
	return code, true, nil
}

func sameOAuthEndpoint(candidate, expected *url.URL) bool {
	return sameOAuthOrigin(candidate, expected) &&
		normalizeOAuthPath(candidate.Path) == normalizeOAuthPath(expected.Path)
}

func sameOAuthOrigin(candidate, expected *url.URL) bool {
	if candidate == nil || expected == nil || candidate.User != nil || expected.User != nil {
		return false
	}
	candidateScheme := strings.ToLower(strings.TrimSpace(candidate.Scheme))
	expectedScheme := strings.ToLower(strings.TrimSpace(expected.Scheme))
	return (candidateScheme == "http" || candidateScheme == "https") && candidateScheme == expectedScheme &&
		candidate.Hostname() != "" && strings.EqualFold(candidate.Hostname(), expected.Hostname()) &&
		oauthEffectivePort(candidate, candidateScheme) == oauthEffectivePort(expected, expectedScheme)
}

func oauthEffectivePort(parsed *url.URL, scheme string) string {
	if parsed == nil {
		return ""
	}
	if port := parsed.Port(); port != "" {
		return port
	}
	switch scheme {
	case "http":
		return "80"
	case "https":
		return "443"
	default:
		return ""
	}
}

func normalizeOAuthPath(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "/"
	}
	return value
}

func classifyOAuthContinuationURL(rawURL, authBaseURL string) *AuthError {
	if authError := validateOAuthContinuationOrigin(rawURL, authBaseURL); authError != nil {
		return authError
	}
	parsedURL, _ := url.Parse(strings.TrimSpace(rawURL))
	return classifyPageType(parsedURL.Path)
}

func validateOAuthContinuationOrigin(rawURL, authBaseURL string) *AuthError {
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	parsedAuthBase, errBase := url.Parse(strings.TrimSpace(authBaseURL))
	if err != nil || errBase != nil || !sameOAuthOrigin(parsedURL, parsedAuthBase) {
		return newAuthError("oauth_redirect_untrusted", LifecycleInteractionRequired, 0, false, true, "OAuth continuation left the trusted authentication origin", nil)
	}
	return nil
}

func responseRequestURL(response *fhttp.Response) string {
	if response == nil || response.Request == nil || response.Request.URL == nil {
		return ""
	}
	return response.Request.URL.String()
}

func classifyAuthorizeNavigation(rawURL string) (bool, *AuthError) {
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || parsedURL.Path == "" {
		authError := authorizationCompletionError("authorize", 0, "authorize request did not reach a recognized login page")
		authError.Cause = err
		return false, authError
	}
	path := strings.ToLower(strings.TrimRight(parsedURL.Path, "/"))
	switch path {
	case "/log-in/password":
		return false, nil
	case "/log-in", "/sign-in", "/log-in-or-create-account":
		return true, nil
	}
	if authError := classifyPageType(path); authError != nil {
		return false, authError
	}
	return false, authorizationCompletionError("authorize", 0, "authorize request requires user interaction")
}

func authorizationCompletionError(stage string, status int, message string) *AuthError {
	authError := newAuthError("authorization_completion_required", LifecycleInteractionRequired, status, false, true, message, nil)
	authError.FailureStage = strings.TrimSpace(stage)
	return authError
}

func resolveURL(baseURL, reference string) string {
	parsedReference, err := url.Parse(strings.TrimSpace(reference))
	if err != nil {
		return strings.TrimSpace(reference)
	}
	if parsedReference.IsAbs() {
		return parsedReference.String()
	}
	parsedBase, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil {
		return strings.TrimSpace(reference)
	}
	return parsedBase.ResolveReference(parsedReference).String()
}

func redirectOrigin(rawURL string) string {
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || parsedURL.Scheme == "" || parsedURL.Host == "" {
		return "https://platform.openai.com"
	}
	return parsedURL.Scheme + "://" + parsedURL.Host
}

func JWTExpiry(token string) (time.Time, bool) {
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) < 2 {
		return time.Time{}, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, false
	}
	var claims struct {
		ExpiresAt json.Number `json:"exp"`
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&claims); err != nil {
		return time.Time{}, false
	}
	expiresAt, err := claims.ExpiresAt.Int64()
	if err != nil || expiresAt <= 0 {
		return time.Time{}, false
	}
	return time.Unix(expiresAt, 0).UTC(), true
}

// PopulateCredentialIdentity fills non-secret account metadata from available
// JWTs without replacing values already returned by an authenticated endpoint.
func PopulateCredentialIdentity(credential *Credential) {
	if credential == nil {
		return
	}
	for _, token := range []string{credential.AccessToken, credential.IDToken} {
		claims := jwtClaims(token)
		if len(claims) == 0 {
			continue
		}
		authClaims, _ := claims["https://api.openai.com/auth"].(map[string]any)
		if credential.Email == "" {
			credential.Email = strings.TrimSpace(stringValue(claims["email"]))
		}
		if credential.AccountID == "" {
			credential.AccountID = firstStringValue(authClaims, "chatgpt_account_id", "account_id")
			if credential.AccountID == "" {
				credential.AccountID = firstStringValue(claims, "chatgpt_account_id", "account_id")
			}
		}
		if credential.UserID == "" {
			credential.UserID = firstStringValue(authClaims, "chatgpt_user_id", "user_id")
			if credential.UserID == "" {
				credential.UserID = firstStringValue(claims, "chatgpt_user_id", "user_id")
			}
		}
		if credential.PlanType == "" {
			credential.PlanType = firstStringValue(authClaims, "chatgpt_plan_type", "plan_type")
		}
	}
}

func jwtClaims(token string) map[string]any {
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) < 2 {
		return nil
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil
	}
	var claims map[string]any
	if err = json.Unmarshal(payload, &claims); err != nil {
		return nil
	}
	return claims
}

func firstStringValue(values map[string]any, keys ...string) string {
	for _, key := range keys {
		if value := strings.TrimSpace(stringValue(values[key])); value != "" {
			return value
		}
	}
	return ""
}

func tokenExpiryString(tokens ...string) string {
	for _, token := range tokens {
		if expiresAt, ok := JWTExpiry(token); ok {
			return expiresAt.Format(time.RFC3339)
		}
	}
	return ""
}

func stringValue(value any) string {
	text, _ := value.(string)
	return strings.TrimSpace(text)
}
