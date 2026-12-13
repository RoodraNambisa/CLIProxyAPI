package management

import (
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Replace only provider-owned token fields. Leave custom fields, disabled state,
// links, routing metadata, per-model restrictions and proxy bindings intact.
func codexReauthorizedAuth(target *coreauth.Auth, token *codex.CodexTokenStorage, now time.Time) (*coreauth.Auth, bool) {
	if token == nil || !coreauth.IsCodexOAuthCredential(target) {
		return nil, false
	}
	for _, value := range []string{token.AccessToken, token.RefreshToken, token.IDToken} {
		if strings.TrimSpace(value) == "" || strings.TrimSpace(value) != value || strings.ContainsAny(value, "\r\n\x00") {
			return nil, false
		}
	}
	if token.RefreshToken == codexRefreshTokenFromMetadata(target.Metadata) || token.AccessToken == codexAccessTokenFromMetadata(target.Metadata) {
		return nil, false
	}
	expiry, err := time.Parse(time.RFC3339, token.Expire)
	if err != nil || !expiry.After(now) {
		return nil, false
	}
	before, ok := codex.RecoveryIdentityFromMetadata(target.Metadata)
	if !ok {
		return nil, false
	}
	fields := map[string]any{
		"access_token": token.AccessToken, "refresh_token": token.RefreshToken, "id_token": token.IDToken,
		"account_id": token.AccountID, "email": token.Email, "expired": token.Expire, "last_refresh": now.UTC().Format(time.RFC3339),
	}
	after, ok := codex.RecoveryIdentityFromMetadata(fields)
	if !ok || !before.MatchesLogin(after) {
		return nil, false
	}
	fields["account_id"] = after.Account
	email := firstNonEmptyValue(token.Email, after.Email)
	if email == "" {
		delete(fields, "email")
	} else {
		fields["email"] = email
	}
	candidate := target.Clone()
	candidate.Storage = nil
	if candidate.Attributes == nil {
		candidate.Attributes = make(map[string]string)
	}
	for key, value := range fields {
		candidate.Metadata[key] = value
	}
	for alias, field := range map[string]string{"accessToken": "access_token", "refreshToken": "refresh_token", "idToken": "id_token", "accountId": "account_id"} {
		if _, exists := candidate.Metadata[alias]; exists {
			candidate.Metadata[alias] = fields[field]
		}
	}
	for _, key := range []string{"expires_at", "expiresAt", "expire", "expiry", "expires", "expires_in", "lastRefresh", "last_refreshed_at", "lastRefreshedAt"} {
		delete(candidate.Metadata, key)
	}
	if target.LifecycleState() == coreauth.LifecycleStateReauthRequired {
		delete(candidate.Metadata, "lifecycle_state")
		delete(candidate.Metadata, "lifecycle_reason")
		delete(candidate.Metadata, "lifecycle_updated_at")
	}
	if email != "" {
		if candidate.Attributes["email"] != "" {
			candidate.Attributes["email"] = email
		}
		if strings.EqualFold(candidate.Label, before.Email) {
			candidate.Label = email
		}
	}
	if claims, parsed := codex.ParseOAuthIdentityClaims(token.IDToken); parsed && strings.TrimSpace(claims.Auth.Plan) != "" {
		candidate.Metadata["plan_type"] = strings.TrimSpace(claims.Auth.Plan)
		candidate.Attributes["plan_type"] = strings.TrimSpace(claims.Auth.Plan)
	}
	if exp, known := candidate.AccessTokenExpirationTime(); known && !exp.After(now) {
		return nil, false
	}
	return candidate, true
}
