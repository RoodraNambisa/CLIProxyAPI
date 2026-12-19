package handlers

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/tidwall/gjson"
)

type cooldownFixture struct{}

func (cooldownFixture) Error() string {
	return `{"error":{"code":"model_cooldown","message":"cooling down","type":"rate_limit_error","status":429}}`
}
func (cooldownFixture) IsModelCooldown() bool { return true }
func (cooldownFixture) StatusCode() int       { return http.StatusTooManyRequests }
func (cooldownFixture) Headers() http.Header  { return http.Header{"Retry-After": {"42"}} }

type signatureBlockFixture struct{}

func (signatureBlockFixture) Error() string        { return "Forbidden" }
func (signatureBlockFixture) ResponseBody() []byte { return []byte("error code: 1010") }

type quotaSummaryFixture struct{}

func (quotaSummaryFixture) StatusCode() int { return http.StatusForbidden }
func (quotaSummaryFixture) Error() string   { return "error code: 1010" }
func (quotaSummaryFixture) ResponseBody() []byte {
	return []byte(`{"error":{"message":"error code: 1010","code":"insufficient_quota"}}`)
}

func TestClientCloudflareSignatureBlock(t *testing.T) {
	h := NewBaseAPIHandlers(nil, nil)
	for _, tc := range []struct {
		cause error
		code  string
	}{
		{errors.New("error code: 1010"), "unauthorized_client"},
		{&coreauth.Error{Code: "request_scoped", HTTPStatus: 403, Message: "Error Code: 1010"}, "unauthorized_client"},
		{signatureBlockFixture{}, "unauthorized_client"},
		{quotaSummaryFixture{}, "permission_denied"},
		{coreauth.NewProviderError(nil, quotaSummaryFixture{}), "permission_denied"},
		{errors.New("forbidden: error code: 1010"), "permission_denied"},
		{errors.New("error code: 10100"), "permission_denied"},
		{errors.New(`{"error":{"message":"error code: 1010","code":"insufficient_quota"}}`), "insufficient_quota"},
	} {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		msg := &interfaces.ErrorMessage{StatusCode: 403, Error: tc.cause}
		h.WriteErrorResponse(c, msg)
		if recorder.Code != 403 || gjson.GetBytes(recorder.Body.Bytes(), "error.code").String() != tc.code ||
			gjson.GetBytes(h.ClientErrorBody(msg), "error.code").String() != tc.code {
			t.Errorf("error %q: got %d %s, want %s", tc.cause, recorder.Code, recorder.Body.String(), tc.code)
		}
		if msg.Error != tc.cause || msg.StatusCode != 403 {
			t.Fatal("response changed the upstream error")
		}
	}
}

type imageCooldownFixture struct{ cooldownFixture }

func (imageCooldownFixture) Error() string {
	return `{"error":{"code":"model_cooldown","message":"All credentials via provider chatgpt-web are cooling down","provider":"chatgpt-web"}}`
}

func TestClientCooldownStatusCodeWithImageSanitization(t *testing.T) {
	safeBody := map[string]any{"error": map[string]any{
		"message": "Please try again later.", "type": "rate_limit_error", "code": "rate_limit_exceeded",
	}}
	for _, tc := range []struct {
		name       string
		configured int
		rule       config.ErrorResponseRewriteRule
		want       int
	}{
		{"default", 0, config.ErrorResponseRewriteRule{}, 429},
		{"override", 529, config.ErrorResponseRewriteRule{}, 529},
		{"status rule", 529, config.ErrorResponseRewriteRule{StatusCode: 429, ResponseStatusCode: 503}, 503},
		{"body rule", 529, config.ErrorResponseRewriteRule{StatusCode: 429, ResponseBody: &safeBody}, 429},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.SDKConfig{CooldownStatusCode: tc.configured, PassthroughHeaders: true}
			cfg.Images.ChatGPTWeb.SanitizeErrorResponses = true
			if tc.rule.StatusCode != 0 {
				cfg.ErrorResponseRewrites = []config.ErrorResponseRewriteRule{tc.rule}
			}
			h := NewBaseAPIHandlers(cfg, nil)
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", nil)
			h.BeginChatGPTWebImageErrorSanitization(c, true)
			original := ExecutionErrorMessage(imageCooldownFixture{})
			original.Addon.Set("X-Private", "fixture")
			msg := h.RewriteExecutionErrorResponse(original)
			sanitized := h.ProjectChatGPTWebImageErrorResponse(c, msg)
			if !IsChatGPTWebImageErrorResponseSanitized(sanitized) {
				t.Fatal("fixture did not trigger image sanitization")
			}
			h.WriteErrorResponse(c, msg)
			if recorder.Code != tc.want || recorder.Header().Get("Retry-After") != "42" || recorder.Header().Get("X-Private") != "" {
				t.Errorf("got status %d and headers %v, want %d and safe retry hint", recorder.Code, recorder.Header(), tc.want)
			}
			if recorder.Body.String() != sanitized.Error.Error() || strings.Contains(recorder.Body.String(), "chatgpt-web") {
				t.Fatal("cooldown mapping replaced the sanitized body")
			}
			if original.StatusCode != 429 || original.Addon.Get("X-Private") != "fixture" || original.Error != (imageCooldownFixture{}) {
				t.Fatal("client projection mutated the execution failure")
			}
		})
	}
}

func TestClientCooldownStatusCode(t *testing.T) {
	h := NewBaseAPIHandlers(nil, nil)
	msg := ExecutionErrorMessage(cooldownFixture{})
	for _, tc := range []struct {
		configured, want int
		code             string
	}{
		{0, 429, "model_cooldown"},
		{529, 529, "internal_server_error"},
		{400, 400, ""},
		{599, 599, "internal_server_error"},
		{600, 429, "model_cooldown"},
		{429, 429, "model_cooldown"},
	} {
		h.UpdateClients(&config.SDKConfig{CooldownStatusCode: tc.configured})
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
		h.WriteErrorResponse(c, msg)
		if recorder.Code != tc.want || recorder.Header().Get("Retry-After") != "42" ||
			gjson.GetBytes(recorder.Body.Bytes(), "error.code").String() != tc.code ||
			gjson.GetBytes(recorder.Body.Bytes(), "error.message").String() != "cooling down" {
			t.Errorf("configured %d: got %d %s", tc.configured, recorder.Code, recorder.Body)
		}
		if msg.StatusCode != 429 || statusFromError(msg.Error) != 429 || msg.Addon.Get("Retry-After") != "42" ||
			!strings.Contains(msg.Error.Error(), "model_cooldown") {
			t.Fatal("client status escaped into execution error")
		}
	}
}

func TestClientCooldownStatusCodePreservesOtherErrors(t *testing.T) {
	h := NewBaseAPIHandlers(&config.SDKConfig{CooldownStatusCode: 529, ErrorResponseRewrites: []config.ErrorResponseRewriteRule{
		{StatusCode: 429, ResponseStatusCode: 418},
	}}, nil)
	for _, msg := range []*interfaces.ErrorMessage{
		{StatusCode: 429, Error: errors.New("ordinary rate limit")},
		{StatusCode: 429, Error: errors.New(`{"error":{"code":"model_cooldown"}}`)},
		{StatusCode: 503, Error: cooldownFixture{}},
		{StatusCode: 503, Error: &coreauth.Error{Code: "auth_unavailable"}, Addon: http.Header{"Retry-After": {"42"}}},
		{StatusCode: 429, Error: &coreauth.Error{Code: "auth_unavailable"}},
		h.RewriteExecutionErrorResponse(ExecutionErrorMessage(cooldownFixture{})),
	} {
		if status, _, cooldown := h.ClientErrorDetails(msg); status != msg.StatusCode || cooldown {
			t.Errorf("unexpected mapping of %+v to %d", msg, status)
		}
	}
}

func TestClientCooldownStatusCodeConcurrentReload(t *testing.T) {
	defaults := &config.SDKConfig{}
	overloaded := &config.SDKConfig{CooldownStatusCode: 529, PassthroughHeaders: true}
	h := NewBaseAPIHandlers(defaults, nil)
	msg := ExecutionErrorMessage(cooldownFixture{})
	msg.Addon.Set("X-Fixture", "enabled")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 256 {
			h.UpdateClients(overloaded)
			h.UpdateClients(defaults)
		}
	}()
	for range 128 {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
		h.WriteErrorResponse(c, msg)
		code := gjson.GetBytes(recorder.Body.Bytes(), "error.code").String()
		header := recorder.Header().Get("X-Fixture")
		if !(recorder.Code == 429 && code == "model_cooldown" && header == "") &&
			!(recorder.Code == 529 && code == "internal_server_error" && header == "enabled") {
			t.Errorf("mixed snapshots: status=%d code=%s header=%q", recorder.Code, code, header)
			break
		}
	}
	<-done
}

func TestClientCooldownStatusCodePreservesOriginalLog(t *testing.T) {
	h := NewBaseAPIHandlers(&config.SDKConfig{CooldownStatusCode: 529}, nil)
	hook := logtest.NewGlobal()
	defer hook.Reset()
	router := gin.New()
	router.Use(logging.GinLogrusLogger())
	router.POST("/http", func(c *gin.Context) {
		h.WriteErrorResponse(c, ExecutionErrorMessage(cooldownFixture{}))
	})
	router.POST("/stream", func(c *gin.Context) {
		c.Writer.Flush()
		h.recordResponseError(c, ExecutionErrorMessage(cooldownFixture{}))
	})
	for _, path := range []string{"/http", "/stream"} {
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, path, nil))
		entry := hook.LastEntry()
		if entry == nil || entry.Data["original_status"] != 429 || !strings.Contains(entry.Message, "error_status=529") {
			t.Fatalf("%s log lost original or client status: %v", path, entry)
		}
	}
}
