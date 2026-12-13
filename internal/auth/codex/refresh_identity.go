package codex

import (
	"encoding/base64"
	"encoding/json"
	"strings"
)

// OAuthIdentity distinguishes members of a shared workspace. Keep the OAuth subject and ChatGPT
// user in separate namespaces. Never substitute the filename for either.
type OAuthIdentity struct {
	Account, User, Subject, Email string
	verifiedEmail                 bool
}

// OAuthIdentityClaims contains only local continuity claims. Always compare
// with the result of the server-side exchange, never browser-supplied claims.
type OAuthIdentityClaims struct {
	Subject        string `json:"sub"`
	Email          string `json:"email"`
	EmailVerified  *bool  `json:"email_verified"`
	Account        string `json:"account_id"`
	ChatGPTAccount string `json:"chatgpt_account_id"`
	User           string `json:"user_id"`
	ChatGPTUser    string `json:"chatgpt_user_id"`
	Profile        struct {
		Email string `json:"email"`
	} `json:"https://api.openai.com/profile"`
	Auth struct {
		Account     string `json:"chatgpt_account_id"`
		AccountID   string `json:"account_id"`
		ChatGPTUser string `json:"chatgpt_user_id"`
		User        string `json:"user_id"`
		Plan        string `json:"chatgpt_plan_type"`
	} `json:"https://api.openai.com/auth"`
}

// ParseOAuthIdentityClaims reads bounded claims for continuity checks only.
// It does not authenticate a token or verify its signature.
func ParseOAuthIdentityClaims(token string) (OAuthIdentityClaims, bool) {
	var claims OAuthIdentityClaims
	if len(token) > 64<<10 {
		return claims, false
	}
	header, rest, ok := strings.Cut(token, ".")
	payload, signature, split := strings.Cut(rest, ".")
	if !ok || !split || header == "" || payload == "" || signature == "" || strings.Contains(signature, ".") {
		return claims, false
	}
	data, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(payload, "="))
	if err != nil || json.Unmarshal(data, &claims) != nil {
		return claims, false
	}
	return claims, true
}

func consistentIdentityValue(field *string, values ...string) bool {
	for _, raw := range values {
		value := strings.TrimSpace(raw)
		if value == "" {
			continue
		}
		if *field != "" && *field != value || strings.ContainsAny(value, "\r\n\x00") {
			return false
		}
		*field = value
	}
	return true
}

func (identity *OAuthIdentity) addClaims(claims OAuthIdentityClaims) bool {
	return consistentIdentityValue(&identity.Account, claims.Auth.Account, claims.Auth.AccountID, claims.Account, claims.ChatGPTAccount) &&
		consistentIdentityValue(&identity.User, claims.Auth.ChatGPTUser, claims.Auth.User, claims.User, claims.ChatGPTUser) &&
		consistentIdentityValue(&identity.Subject, claims.Subject) &&
		consistentIdentityValue(&identity.Email, strings.ToLower(claims.Email), strings.ToLower(claims.Profile.Email))
}

// RecoveryIdentityFromMetadata requires enough evidence to target a login.
func RecoveryIdentityFromMetadata(meta map[string]any) (OAuthIdentity, bool) {
	var result OAuthIdentity
	for key, field := range map[string]*string{
		"account_id": &result.Account, "accountId": &result.Account, "chatgpt_account_id": &result.Account,
		"chatgpt_user_id": &result.User, "user_id": &result.User,
		"sub": &result.Subject, "email": &result.Email,
	} {
		raw, exists := meta[key]
		if !exists || raw == nil {
			continue
		}
		value, ok := raw.(string)
		if key == "email" {
			value = strings.ToLower(value)
		}
		if !ok || !consistentIdentityValue(field, value) {
			return result, false
		}
	}
	var idToken, accessToken, grant string
	for key, field := range map[string]*string{
		"id_token": &idToken, "idToken": &idToken, "access_token": &accessToken,
		"accessToken": &accessToken, "refresh_token": &grant, "refreshToken": &grant,
	} {
		if raw := meta[key]; raw != nil {
			text, ok := raw.(string)
			if !ok || !consistentIdentityValue(field, text) {
				return result, false
			}
		}
	}
	if raw := idToken; raw != "" {
		claims, ok := ParseOAuthIdentityClaims(raw)
		if !ok || !result.addClaims(claims) {
			return result, false
		}
		result.verifiedEmail = claims.EmailVerified != nil && *claims.EmailVerified && strings.TrimSpace(claims.Email) != ""
		if !result.strong() && claims.EmailVerified != nil && !*claims.EmailVerified {
			return result, false
		}
	}
	if token := accessToken; strings.Count(token, ".") == 2 {
		claims, ok := ParseOAuthIdentityClaims(token)
		if !ok || !result.addClaims(claims) {
			return result, false
		}
	}
	return result, result.Account != "" && (result.strong() || validRecoveryEmail(result.Email))
}

func validRecoveryEmail(email string) bool {
	local, domain, ok := strings.Cut(email, "@")
	return ok && local != "" && domain != "" && !strings.ContainsAny(domain, "@") && !strings.ContainsAny(email, " \r\n\t\x00")
}

func (identity OAuthIdentity) strong() bool {
	return identity.User != "" || identity.Subject != ""
}

// MatchesLogin requires a comparable strong identity if one was previously known.
func (identity OAuthIdentity) MatchesLogin(other OAuthIdentity) bool {
	if identity.Account == "" || identity.Account != other.Account {
		return false
	}
	if identity.strong() {
		user := identity.User != "" && other.User != ""
		sub := identity.Subject != "" && other.Subject != ""
		return (user || sub) && (!user || identity.User == other.User) && (!sub || identity.Subject == other.Subject)
	}
	// Legacy files with no stable subject need a verified email from this login.
	return other.verifiedEmail && validRecoveryEmail(identity.Email) && identity.Email == other.Email
}

// RefreshIdentityMatches checks continuity for an exchange or journal receipt.
// Grant binding permits opaque access tokens and omitted optional ID tokens.
// No comparable workspace, user or subject may disagree, even if email matches.
func RefreshIdentityMatches(before map[string]any, storage *CodexTokenStorage, after map[string]any) bool {
	return RefreshStorageIdentityMatches(before, storage, after, nil)
}

// RefreshStorageIdentityMatches also checks SDK credentials whose identity
// fields are provided by token storage instead of the metadata map.
func RefreshStorageIdentityMatches(before map[string]any, storage *CodexTokenStorage, after map[string]any, updated *CodexTokenStorage) bool {
	old, ok := refreshIdentity(before, storage)
	if !ok {
		return false
	}
	next, ok := refreshIdentity(after, updated)
	if !ok || !consistentIdentityValue(&old.Account, next.Account) {
		return false
	}
	user := old.User != "" && next.User != ""
	subject := old.Subject != "" && next.Subject != ""
	if old.strong() && next.strong() && !user && !subject {
		return false
	}
	if user && old.User != next.User || subject && old.Subject != next.Subject {
		return false
	}
	return user || subject || old.Email == "" || next.Email == "" || old.Email == next.Email
}

func refreshIdentity(meta map[string]any, storage *CodexTokenStorage) (OAuthIdentity, bool) {
	var identity OAuthIdentity
	var account, id, access string
	for key, target := range map[string]*string{
		"chatgpt_account_id": &identity.Account, "account_id": &account, "accountId": &account,
		"user_id": &identity.User, "chatgpt_user_id": &identity.User, "sub": &identity.Subject,
		"id_token": &id, "idToken": &id, "access_token": &access, "accessToken": &access,
	} {
		if raw := meta[key]; raw != nil {
			text, ok := raw.(string)
			if !ok || !consistentIdentityValue(target, text) {
				return identity, false
			}
		}
	}
	if storage != nil {
		if id == "" {
			id = storage.IDToken
		}
		if access == "" {
			access = storage.AccessToken
		}
		if account == "" {
			account = storage.AccountID
		}
	}
	// Agent Identity credentials may carry a root account and a distinct
	// ChatGPT workspace. Only the latter identifies the shared workspace.
	var root string
	for _, token := range []string{id, access} {
		if strings.Count(token, ".") != 2 {
			continue
		}
		claims, ok := ParseOAuthIdentityClaims(token)
		if !ok {
			return identity, false
		}
		if claims.Auth.Account != "" || claims.Auth.AccountID != "" || claims.ChatGPTAccount != "" {
			if !consistentIdentityValue(&root, claims.Account) {
				return identity, false
			}
			claims.Account = ""
		}
		if !identity.addClaims(claims) {
			return identity, false
		}
	}
	if identity.Account == "" || account != root && !IsAgentIdentityMetadata(meta) {
		if !consistentIdentityValue(&identity.Account, account) {
			return identity, false
		}
	}
	if identity.Email == "" {
		identity.Email = strings.ToLower(metadataString(meta, "email"))
	}
	return identity, true
}
