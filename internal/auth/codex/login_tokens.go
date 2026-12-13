package codex

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// LoginFileName keeps SDK and management logins scoped to the same account
// even when optional claims such as aud differ in representation.
func (ts *CodexTokenStorage) LoginFileName() (name, plan string) {
	var hash string
	if claims, ok := ParseOAuthIdentityClaims(ts.IDToken); ok {
		plan = strings.TrimSpace(claims.Auth.Plan)
		if account := strings.TrimSpace(claims.Auth.Account); account != "" {
			digest := sha256.Sum256([]byte(account))
			hash = hex.EncodeToString(digest[:4])
		}
	}
	return CredentialFileName(ts.Email, plan, hash, true), plan
}

// ValidBearerToken checks the wire format of a newly issued access token.
// Imported credentials are not reclassified based on their spelling.
func ValidBearerToken(token string) bool {
	value := strings.TrimRight(token, "=")
	if value == "" {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' {
			continue
		}
		switch c {
		case '-', '.', '_', '~', '+', '/':
		default:
			return false
		}
	}
	return true
}

// ValidRefreshGrant checks the visible ASCII format used by the token exchange.
func ValidRefreshGrant(value string) bool {
	return validRefreshTokenField(value)
}

// Decode the common success envelope. A login may omit the grant. A refresh
// must additionally supply it before a receipt can be sealed.
func decodeOAuthTokenResponse(body []byte, now time.Time) (*CodexTokenData, bool) {
	var response struct {
		AccessToken  string          `json:"access_token"`
		RefreshToken string          `json:"refresh_token"`
		IDToken      string          `json:"id_token"`
		TokenType    string          `json:"token_type"`
		ExpiresIn    int64           `json:"expires_in"`
		Error        json.RawMessage `json:"error"`
	}
	if !utf8.Valid(body) || json.Unmarshal(body, &response) != nil || len(response.Error) != 0 ||
		response.TokenType != "" && !strings.EqualFold(response.TokenType, "Bearer") ||
		response.ExpiresIn <= 0 || response.ExpiresIn > int64((1<<63-1)/time.Second) {
		return nil, false
	}
	deadline := now.Add(time.Duration(response.ExpiresIn) * time.Second)
	expiry, valid := tokenDeadline(response.AccessToken, response.RefreshToken, response.IDToken, deadline)
	if !valid {
		return nil, false
	}
	result := &CodexTokenData{
		AccessToken: response.AccessToken, RefreshToken: response.RefreshToken, IDToken: response.IDToken,
		Expire: expiry.Format(time.RFC3339Nano), LastRefresh: now.Format(time.RFC3339),
	}
	if claims, ok := ParseOAuthIdentityClaims(response.IDToken); ok {
		result.AccountID = claims.Auth.Account
		result.Email = claims.Email
	}
	return result, true
}

func tokenDeadline(access, grant, idToken string, deadline time.Time) (time.Time, bool) {
	if !ValidBearerToken(access) || grant != "" && !validRefreshTokenField(grant) ||
		idToken != "" && !validRefreshTokenField(idToken) {
		return time.Time{}, false
	}
	if jwtExpiry, valid := oauthJWTExpiry(access); !valid {
		return time.Time{}, false
	} else if !jwtExpiry.IsZero() && jwtExpiry.Before(deadline) {
		deadline = jwtExpiry
	}
	return deadline.UTC(), true
}

// LoginExpiry rechecks a fresh login at the management save boundary.
func LoginExpiry(access, grant, idToken, expires string, now time.Time) (time.Time, bool) {
	expiry, err := time.Parse(time.RFC3339, expires)
	if err != nil {
		return time.Time{}, false
	}
	expiry, valid := tokenDeadline(access, grant, idToken, expiry)
	if !valid || !expiry.After(now) {
		return time.Time{}, false
	}
	idExpiry, valid := oauthJWTExpiry(idToken)
	return expiry, valid && (idExpiry.IsZero() || idExpiry.After(now))
}

// An opaque token has no local deadline. For a decodable JWT, inspect only
// exp so unrelated claims such as a string audience cannot mask expiry.
// This is a lifetime check, not signature or account verification.
func oauthJWTExpiry(token string) (time.Time, bool) {
	_, rest, ok := strings.Cut(token, ".")
	payload, signature, split := strings.Cut(rest, ".")
	if !ok || !split || strings.Contains(signature, ".") {
		return time.Time{}, true
	}
	if len(token) > 64<<10 {
		return time.Time{}, false
	}
	claims, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(payload, "="))
	var fields struct {
		Exp json.RawMessage `json:"exp"`
	}
	if err != nil || json.Unmarshal(claims, &fields) != nil || len(fields.Exp) == 0 {
		return time.Time{}, true
	}
	var numeric json.Number
	if json.Unmarshal(fields.Exp, &numeric) != nil {
		return time.Time{}, false
	}
	seconds, err := strconv.ParseFloat(numeric.String(), 64)
	if err != nil || math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds <= 0 || seconds >= 253402300800 {
		return time.Time{}, false
	}
	whole, fraction := math.Modf(seconds)
	expiry := time.Unix(int64(whole), int64(fraction*float64(time.Second))).UTC()
	return expiry, true
}
