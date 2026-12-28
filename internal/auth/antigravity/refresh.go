package antigravity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/tidwall/gjson"
)

// RefreshToken uses a single OAuth client for the lifetime of a grant.
// Only an explicit scope refusal allows a second, narrower request.
func RefreshToken(ctx context.Context, client *http.Client, refresh string, metadata map[string]any) (*TokenResponse, error) {
	if strings.TrimSpace(refresh) == "" {
		return nil, errors.New("antigravity: missing refresh token")
	}
	profile, err := profileFor(metadata)
	if err != nil {
		return nil, err
	}
	form := url.Values{"grant_type": {"refresh_token"}, "refresh_token": {refresh}}
	profile.clientValues(form)
	if profile.track != "" {
		form.Set("scope", profile.scope())
	}
	token, err := requestGrant(ctx, client, form)
	if err != nil && profile.track != "" && !profile.reduced && ctx.Err() == nil && scopeRefusal(err) {
		profile.reduced = true
		form.Set("scope", profile.scope())
		token, err = requestGrant(ctx, client, form)
	}
	if err != nil {
		return nil, err
	}
	if err = profile.confirmGrant(token); err != nil {
		return nil, err
	}
	return token, nil
}

type grantError struct {
	controlPlaneHTTPError
	code string
}

func scopeRefusal(err error) bool {
	var failure *grantError
	if !errors.As(err, &failure) || (failure.statusCode != 400 && failure.statusCode != 403) {
		return false
	}
	return failure.code == "invalid_scope" || failure.code == "insufficient_scope_authorize"
}

// Authorization forms can contain a refresh token, a client secret, or a
// one-time authorization code. Never forward them across redirects or
// expose a provider's raw rejection body in a diagnostic.
func requestGrant(ctx context.Context, client *http.Client, form url.Values) (*TokenResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, TokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if client == nil {
		client = http.DefaultClient
	}
	grantClient := *client
	grantClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	now := time.Now()
	resp, err := grantClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, errRead := io.ReadAll(io.LimitReader(resp.Body, controlPlaneErrorBodyLimit))
		if errRead != nil {
			return nil, errRead
		}
		code := gjson.GetBytes(body, "error").Str
		switch code {
		case "invalid_scope", "insufficient_scope_authorize", "invalid_grant", "invalid_client", "access_denied", "unauthorized_client", "temporarily_unavailable", "invalid_request", "unsupported_grant_type":
		default:
			code = "oauth_error"
		}
		retryAfter := parseControlPlaneRetryAfter(resp.Header.Get("Retry-After"), time.Now())
		if retryAfter == nil {
			retryAfter = parseControlPlaneRetryDelayBody(body)
		}
		return nil, &grantError{controlPlaneHTTPError: controlPlaneHTTPError{statusCode: resp.StatusCode, message: fmt.Sprintf("antigravity token exchange: HTTP %d (%s)", resp.StatusCode, code), retryAfter: retryAfter}, code: code}
	}
	body, err := readControlPlaneSuccessBody(resp.Body)
	if err != nil {
		return nil, err
	}
	var token TokenResponse
	if json.Unmarshal(body, &token) != nil || gjson.GetBytes(body, "error").Type != gjson.Null || strings.TrimSpace(token.AccessToken) == "" || token.ExpiresIn <= 0 || token.ExpiresIn > int64((1<<63-1)/time.Second) {
		return nil, errors.New("antigravity token exchange: invalid access token or expiration")
	}
	token.requestedAt = now
	return &token, nil
}

// ApplyRefresh updates only fields from the successful exchange. The
// refresh response may omit a replacement refresh token.
func (t *TokenResponse) ApplyRefresh(metadata map[string]any) time.Time {
	now := t.requestedAt
	if now.IsZero() {
		now = time.Now()
	}
	metadata["access_token"] = strings.TrimSpace(t.AccessToken)
	if grant := strings.TrimSpace(t.RefreshToken); grant != "" {
		metadata["refresh_token"] = grant
	}
	metadata["expires_in"] = t.ExpiresIn
	metadata["timestamp"] = now.UnixMilli()
	metadata["expired"] = now.Add(time.Duration(t.ExpiresIn) * time.Second).Format(time.RFC3339)
	metadata["type"] = "antigravity"
	metadata["last_refresh"] = now.Format(time.RFC3339Nano)
	t.ApplyProfile(metadata)
	return now
}
