package executor

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/googleultra"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type GoogleUltraExecutor struct{ *GeminiExecutor }

func NewGoogleUltraExecutor(cfg *config.Config) *GoogleUltraExecutor {
	return &GoogleUltraExecutor{&GeminiExecutor{cfg: cfg, identifier: constant.GoogleUltra}}
}

func (e *GoogleUltraExecutor) RequestToFormat(cliproxyexecutor.Request, cliproxyexecutor.Options) sdktranslator.Format {
	return sdktranslator.FormatInteractions
}

func (e *GoogleUltraExecutor) validate(a *cliproxyauth.Auth) error {
	if _, err := googleultra.ResolveClientSettings(e.cfg); err != nil {
		return statusErr{code: 503, msg: err.Error(), skipAuthResult: true}
	}
	if a == nil || a.Provider != constant.GoogleUltra || googleUltraAccessToken(a) == "" || geminiAPIKey(a) != "" {
		return statusErr{code: 401, msg: "Google AI Ultra OAuth credential required"}
	}
	return nil
}

func (e *GoogleUltraExecutor) Execute(ctx context.Context, a *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if err := e.validate(a); err != nil {
		return cliproxyexecutor.Response{}, err
	}
	if opts.Alt == "responses/compact" || !nativeInteractionsSourceFormat(opts.SourceFormat) {
		return cliproxyexecutor.Response{}, statusErr{code: 501, msg: "unsupported Google AI Ultra operation", skipAuthResult: true}
	}
	return e.executeInteractions(ctx, a, req, opts)
}

func (e *GoogleUltraExecutor) ExecuteStream(ctx context.Context, a *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	if err := e.validate(a); err != nil {
		return nil, err
	}
	if opts.Alt == "responses/compact" || !nativeInteractionsSourceFormat(opts.SourceFormat) {
		return nil, statusErr{code: 501, msg: "unsupported Google AI Ultra operation", skipAuthResult: true}
	}
	return e.executeInteractionsStream(ctx, a, req, opts)
}

func (e *GoogleUltraExecutor) CountTokens(context.Context, *cliproxyauth.Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{}, statusErr{code: 501, msg: "countTokens is not supported for google-ultra", skipAuthResult: true}
}

func (e *GoogleUltraExecutor) PrepareRequest(req *http.Request, a *cliproxyauth.Auth) error {
	if err := e.validate(a); err != nil {
		return err
	}
	if req == nil || req.URL == nil || req.Method != http.MethodPost || req.URL.String() != googleUltraURL(a) {
		return fmt.Errorf("Google AI Ultra requires the per-user quota endpoint")
	}
	applyGoogleUltraHeaders(req, a, e.cfg.GoogleUltra.ClientVersion, false)
	return nil
}

func rejectUltraRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func (e *GoogleUltraExecutor) HttpRequest(ctx context.Context, a *cliproxyauth.Auth, req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, fmt.Errorf("missing Google AI Ultra request")
	}
	if ctx == nil {
		ctx = req.Context()
	}
	owned := req.Clone(ctx)
	if err := e.PrepareRequest(owned, a); err != nil {
		return nil, err
	}
	client := helps.NewProxyAwareHTTPClient(ctx, e.cfg, a, 0)
	client.CheckRedirect = rejectUltraRedirect
	return helps.DoUpstreamHTTPRequest(client, owned)
}

func googleUltraAccessToken(auth *cliproxyauth.Auth) string {
	token, _ := auth.Metadata["access_token"].(string)
	return strings.TrimSpace(token)
}

func applyGoogleUltraHeaders(req *http.Request, a *cliproxyauth.Auth, version string, stream bool) {
	version = strings.TrimSpace(version)
	for k := range req.Header {
		switch strings.ToLower(k) {
		case "x-goog-api-key", "x-goog-user-project", "dpop", "authorization", "api-revision", "x-goog-api-client", "user-agent", "content-type":
			delete(req.Header, k)
		}
	}
	req.Header.Set("Authorization", "Bearer "+googleUltraAccessToken(a))
	req.Header.Set("Api-Revision", geminiInteractionsAPIRevision)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", version)
	req.Header.Set("X-Goog-Api-Client", version)
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	}
}

func (e *GoogleUltraExecutor) Refresh(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	if _, err := googleultra.ResolveClientSettings(e.cfg); err != nil {
		return nil, err
	}
	if auth == nil || auth.Provider != constant.GoogleUltra {
		return nil, fmt.Errorf("Google AI Ultra credential required")
	}
	refreshToken, _ := auth.Metadata["refresh_token"].(string)
	dpopCfg := googleultra.ExtractDPoPConfig(auth.Metadata)
	client := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, googleultra.TokenTimeout)
	authSvc := googleultra.NewGoogleUltraAuth(e.cfg, client)
	tokenResp, errRefresh := authSvc.RefreshTokens(ctx, refreshToken, dpopCfg)
	if errRefresh != nil {
		return nil, errRefresh
	}

	updated := auth.Clone()
	if updated.Metadata == nil {
		updated.Metadata = make(map[string]any)
	}
	now := time.Now()
	expiredAt := now.Add(time.Duration(tokenResp.ExpiresIn) * time.Second)
	nextRefreshToken := refreshToken
	if tokenResp.RefreshToken != "" {
		nextRefreshToken = tokenResp.RefreshToken
	}

	updated.Metadata["type"] = constant.GoogleUltra
	updated.Metadata["access_token"] = tokenResp.AccessToken
	updated.Metadata["refresh_token"] = nextRefreshToken
	updated.Metadata["expires_in"] = tokenResp.ExpiresIn
	updated.Metadata["timestamp"] = now.UnixMilli()
	updated.Metadata["expired"] = expiredAt.Format(time.RFC3339)
	updated.Metadata["last_refresh"] = now.Format(time.RFC3339)
	if tokenResp.TokenType != "" {
		updated.Metadata["token_type"] = tokenResp.TokenType
	}
	if tokenResp.Scope != "" {
		updated.Metadata["scope"] = tokenResp.Scope
	}
	var refreshExpiresAt int64
	if tokenResp.RefreshTokenExpiresIn > 0 {
		refreshExpiresAt = now.Add(time.Duration(tokenResp.RefreshTokenExpiresIn) * time.Second).UnixMilli()
		updated.Metadata["refresh_expires_at"] = refreshExpiresAt
	}
	nextDPoP := &googleultra.DPoPConfig{
		JWK:   dpopCfg.JWK,
		Nonce: strings.TrimSpace(tokenResp.DPoPNonce),
	}
	updated.Metadata["dpop"] = googleultra.DPoPToMetadataMap(nextDPoP)

	updated.LastRefreshedAt = now
	updated.UpdatedAt = now
	return updated, nil
}

func googleUltraURL(auth *cliproxyauth.Auth) string {
	baseURL := ""
	if auth != nil {
		if auth.Attributes != nil {
			baseURL = strings.TrimSpace(auth.Attributes["base_url"])
		}
		if baseURL == "" && auth.Metadata != nil {
			if raw, ok := auth.Metadata["base_url"].(string); ok {
				baseURL = strings.TrimSpace(raw)
			}
		}
	}
	if baseURL == "" {
		baseURL = googleultra.DefaultAPIBaseURL
	}
	baseURL = strings.TrimRight(baseURL, "/")
	if strings.HasSuffix(strings.ToLower(baseURL), "/"+googleultra.DefaultAPIVersion) {
		return baseURL + "/interactions:createPerUserQuota"
	}
	return fmt.Sprintf("%s/%s/interactions:createPerUserQuota", baseURL, googleultra.DefaultAPIVersion)
}

var (
	googleUltraRefreshesInPattern  = regexp.MustCompile(`(?i)refreshes in ((?:\d+ (?:days?|hours?|minutes?|seconds?)(?:, | and )?)+)`)
	googleUltraDurationUnitPattern = regexp.MustCompile(`(?i)(\d+)\s+(days?|hours?|minutes?|seconds?)`)
)

func (e *GeminiExecutor) interactionsError(resp *http.Response, message string) error {
	issue := statusErr{code: resp.StatusCode, msg: message}
	if e.identifier == constant.GoogleUltra && resp.StatusCode == 429 {
		if seconds, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && seconds > 0 && seconds <= 86400 {
			d := time.Duration(seconds) * time.Second
			issue.retryAfter = &d
		} else {
			issue.retryAfter = parseGoogleUltraRefreshesIn([]byte(message))
		}
	}
	return issue
}
func parseGoogleUltraRefreshesIn(body []byte) *time.Duration {
	if len(body) == 0 {
		return nil
	}
	match := googleUltraRefreshesInPattern.FindSubmatch(body)
	if len(match) < 2 {
		return nil
	}
	unitMatches := googleUltraDurationUnitPattern.FindAllSubmatch(match[1], -1)
	if len(unitMatches) == 0 {
		return nil
	}
	var total time.Duration
	for _, m := range unitMatches {
		if len(m) < 3 {
			continue
		}
		n, errAtoi := strconv.Atoi(string(m[1]))
		if errAtoi != nil || n <= 0 {
			continue
		}
		unit := strings.ToLower(string(m[2]))
		switch {
		case strings.HasPrefix(unit, "day"):
			total += time.Duration(n) * 24 * time.Hour
		case strings.HasPrefix(unit, "hour"):
			total += time.Duration(n) * time.Hour
		case strings.HasPrefix(unit, "minute"):
			total += time.Duration(n) * time.Minute
		case strings.HasPrefix(unit, "second"):
			total += time.Duration(n) * time.Second
		}
	}
	if total <= 0 {
		return nil
	}
	return &total
}

func googleUltraInteractionsEventType(payload []byte) string {
	if len(payload) == 0 || payload[0] != '{' {
		return ""
	}
	eventType := strings.TrimSpace(gjson.GetBytes(payload, "event_type").String())
	if eventType == "" {
		eventType = strings.TrimSpace(gjson.GetBytes(payload, "type").String())
	}
	return eventType
}

// Ultra uses two terminal spellings and may put the discriminator in type.
// Shared protocol translators read event_type. The native frame stays intact.
func normalizeUltraTerminal(payload []byte) []byte {
	if gjson.GetBytes(payload, "type").String() == "interaction.complete" {
		payload, _ = sjson.SetBytes(payload, "type", "interaction.completed")
	}
	if gjson.GetBytes(payload, "event_type").String() != "interaction.completed" {
		payload, _ = sjson.SetBytes(payload, "event_type", "interaction.completed")
	}
	return payload
}

func googleUltraStreamErrorHTTPStatus(code string) int {
	switch strings.ToUpper(strings.TrimSpace(code)) {
	case "UNAVAILABLE":
		return http.StatusServiceUnavailable
	case "DEADLINE_EXCEEDED":
		return http.StatusGatewayTimeout
	case "RESOURCE_EXHAUSTED":
		return http.StatusTooManyRequests
	case "PERMISSION_DENIED":
		return http.StatusForbidden
	case "UNAUTHENTICATED":
		return http.StatusUnauthorized
	default:
		return http.StatusBadGateway
	}
}

func checkGoogleUltraInteractionsResponseStatus(payload []byte) error {
	if len(payload) == 0 || payload[0] != '{' {
		return nil
	}
	if errObj := gjson.GetBytes(payload, "error"); errObj.Exists() && errObj.IsObject() {
		code := strings.TrimSpace(errObj.Get("code").String())
		if code == "" {
			code = strings.TrimSpace(errObj.Get("status").String())
		}
		msg := strings.TrimSpace(errObj.Get("message").String())
		if msg == "" {
			msg = "Google Interactions request failed"
		}
		if code != "" && !strings.Contains(msg, code) {
			msg = fmt.Sprintf("%s (%s)", msg, code)
		}
		return statusErr{code: googleUltraStreamErrorHTTPStatus(code), msg: msg}
	}
	status := strings.TrimSpace(gjson.GetBytes(payload, "interaction.status").String())
	if status == "" {
		status = strings.TrimSpace(gjson.GetBytes(payload, "status").String())
	}
	if status != "" && status != "completed" && status != "requires_action" && status != "incomplete" {
		return statusErr{code: http.StatusBadGateway, msg: fmt.Sprintf("Google Interactions API completed with status: %s", status)}
	}
	return nil
}

func checkGoogleUltraInteractionsStreamError(payload []byte) error {
	if len(payload) == 0 || payload[0] != '{' {
		return nil
	}
	eventType := googleUltraInteractionsEventType(payload)
	if eventType == "error" {
		code := strings.TrimSpace(gjson.GetBytes(payload, "error.code").String())
		if code == "" {
			code = strings.TrimSpace(gjson.GetBytes(payload, "error.status").String())
		}
		msg := strings.TrimSpace(gjson.GetBytes(payload, "error.message").String())
		if msg == "" {
			msg = "Google Interactions stream failed"
		}
		if code != "" && !strings.Contains(msg, code) {
			msg = fmt.Sprintf("%s (%s)", msg, code)
		}
		return statusErr{code: googleUltraStreamErrorHTTPStatus(code), msg: msg}
	}
	if eventType == "interaction.completed" || eventType == "interaction.complete" {
		return checkGoogleUltraInteractionsResponseStatus(payload)
	}
	return nil
}

// A non-streaming RPC can still return SSE. Keep the terminal interaction and
// recover steps by index only if the server omitted them from the final event.
func googleUltraInteractionResponse(data []byte, h http.Header) ([]byte, error) {
	if !strings.HasPrefix(h.Get("Content-Type"), "text/event-stream") && gjson.ValidBytes(data) {
		return data, checkGoogleUltraInteractionsResponseStatus(data)
	}
	type step struct {
		raw        []byte
		text, args strings.Builder
		thought    bool
	}
	steps := make(map[int]*step)
	active := -1
	var result, frame []byte
	consume := func() error {
		payload := geminiInteractionsSSEPayload(frame)
		frame = nil
		if err := checkGoogleUltraInteractionsStreamError(payload); err != nil {
			return err
		}
		event := googleUltraInteractionsEventType(payload)
		switch event {
		case "interaction.complete", "interaction.completed":
			if complete := gjson.GetBytes(payload, "interaction"); complete.IsObject() {
				result = []byte(complete.Raw)
			} else {
				result = payload
			}
		case "step.start", "step.stop", "step.delta":
			node := gjson.ParseBytes(payload)
			index := node.Get("index")
			if !index.Exists() {
				index = node.Get("step.index")
			}
			if index.Exists() {
				active = int(index.Int())
			} else if active < 0 || event == "step.start" {
				active++
			}
			st := steps[active]
			if st == nil {
				st = &step{}
				steps[active] = st
			}
			if obj := node.Get("step"); obj.IsObject() && (st.raw == nil || obj.Get("type").Exists()) {
				st.raw = []byte(obj.Raw)
			}
			delta := node.Get("delta")
			switch delta.Get("type").String() {
			case "text":
				st.text.WriteString(delta.Get("text").String())
			case "thought", "thought_summary", "raw_thought":
				st.thought = true
				st.text.WriteString(delta.Get("text").String())
			case "thought_signature":
				st.thought = true
				st.raw, _ = sjson.SetBytes(st.raw, "signature", delta.Get("signature").String())
			case "arguments_delta":
				st.args.WriteString(delta.Get("arguments").String())
			}
		}
		return nil
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(nil, streamScannerBuffer)
	for scanner.Scan() {
		if len(scanner.Bytes()) == 0 {
			if err := consume(); err != nil {
				return nil, err
			}
			continue
		}
		next, err := appendGeminiInteractionsFrameLine(frame, scanner.Bytes(), streamScannerBuffer)
		if err != nil {
			return nil, err
		}
		frame = next
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if err := consume(); err != nil {
		return nil, err
	}
	if len(result) == 0 {
		return nil, statusErr{code: 502, msg: "incomplete Google AI Ultra response"}
	}
	if !gjson.GetBytes(result, "steps.0").Exists() && len(steps) > 0 {
		var rawSteps [][]byte
		for _, index := range slices.Sorted(maps.Keys(steps)) {
			st := steps[index]
			if st.text.Len() > 0 {
				kind, field := "model_output", "content"
				if st.thought {
					kind, field = "thought", "summary"
				}
				st.raw, _ = sjson.SetBytes(st.raw, "type", kind)
				st.raw, _ = sjson.SetBytes(st.raw, field, []map[string]string{{"type": "text", "text": st.text.String()}})
			}
			if st.args.Len() > 0 && gjson.Valid(st.args.String()) {
				st.raw, _ = sjson.SetRawBytes(st.raw, "arguments", []byte(st.args.String()))
			}
			if len(st.raw) > 0 {
				rawSteps = append(rawSteps, st.raw)
			}
		}
		result, _ = sjson.SetRawBytes(result, "steps", append(append([]byte{'['}, bytes.Join(rawSteps, []byte(","))...), ']'))
	}
	return result, nil
}
