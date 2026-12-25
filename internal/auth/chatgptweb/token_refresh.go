package chatgptweb

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
)

// The refresh endpoint can decode a response but cannot publish it.
// The coordinator checks the returned identity before updating the account.
type refreshTokenClient struct {
	baseURL, clientID string
}

func (p *refreshTokenClient) exchange(ctx context.Context, client *Client, refreshToken string) (tokenPayload, *AuthError) {
	form := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {refreshToken},
		"client_id":     {p.clientID},
	}
	response, payload, err := client.DoNoRedirect(ctx, http.MethodPost,
		p.baseURL+"/oauth/token",
		map[string]string{
			"accept":       "application/json",
			"content-type": "application/x-www-form-urlencoded",
		}, strings.NewReader(form.Encode()))
	if err != nil {
		authError := networkAuthError("token_refresh_network_error", LifecycleActive, err)
		return tokenPayload{}, authError
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", LifecycleActive, response.StatusCode, true, false, "Cloudflare challenge blocked token refresh", nil)
		authError.FailureStage = "token_refresh"
		return tokenPayload{}, authError
	}
	if authError := classifyHTTPResponse("token_refresh", response.StatusCode, payload, LifecycleActive); authError != nil {
		return tokenPayload{}, authError
	}
	var tokenResponse tokenPayload
	if err := json.Unmarshal(payload, &tokenResponse); err != nil {
		authError := newAuthError("token_response_invalid", LifecycleActive, response.StatusCode, true, false, "refresh endpoint returned invalid JSON", err)
		return tokenPayload{}, authError
	}
	if strings.TrimSpace(tokenResponse.AccessToken) == "" {
		authError := newAuthError("access_token_missing", LifecycleReauthRequired, response.StatusCode, false, true, "refresh endpoint did not return an access token", nil)
		return tokenPayload{}, authError
	}

	return tokenResponse, nil
}
