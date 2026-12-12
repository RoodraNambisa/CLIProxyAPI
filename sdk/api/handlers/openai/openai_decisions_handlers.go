package openai

import (
	"context"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// Decisions forwards a non-streaming structured decision request.
func (h *OpenAIAPIHandler) Decisions(c *gin.Context) {
	raw, err := readOpenAIJSONRequestBody(c)
	if err != nil {
		status := http.StatusBadRequest
		if openAIJSONRequestTooLarge(err) {
			status = http.StatusRequestEntityTooLarge
		}
		c.JSON(status, handlers.ErrorResponse{Error: handlers.ErrorDetail{Message: err.Error(), Type: "invalid_request_error"}})
		return
	}
	root := gjson.ParseBytes(raw)
	model, input, questions, stream := root.Get("model"), root.Get("input"), root.Get("questions"), root.Get("stream")
	var message string
	switch {
	case !gjson.ValidBytes(raw) || !root.IsObject():
		message = "request body must be a JSON object"
	case model.Type != gjson.String || strings.TrimSpace(model.String()) == "":
		message = "model must be a non-empty string"
	case input.Type != gjson.String && !input.IsArray() && !input.IsObject():
		message = "input must be a string or structured input"
	case !questions.IsArray() || len(questions.Array()) == 0:
		message = "questions must be a non-empty array"
	case stream.Exists() && stream.Type != gjson.False:
		message = "Decisions supports only non-streaming requests. Omit stream or set it to false."
	default:
		questions.ForEach(func(_, question gjson.Result) bool {
			if !question.IsObject() {
				message = "each question must be a JSON object"
				return false
			}
			return true
		})
	}
	if message != "" {
		c.JSON(http.StatusBadRequest, handlers.ErrorResponse{Error: handlers.ErrorDetail{Message: message, Type: "invalid_request_error"}})
		return
	}
	base := thinking.ParseSuffix(strings.TrimSpace(model.String())).ModelName
	if !h.validDecisionsModel(base) {
		c.JSON(http.StatusBadRequest, handlers.ErrorResponse{Error: handlers.ErrorDetail{Type: "invalid_request_error", Message: "model requires a dedicated media endpoint"}})
		return
	}
	if !handlers.ExecutionProviderAllowedForGin(c, "copilot") {
		c.JSON(http.StatusForbidden, handlers.ErrorResponse{Error: handlers.ErrorDetail{Type: "permission_error", Message: "provider not allowed"}})
		return
	}
	name := h.decisionsModels(c)[strings.ToLower(base)]
	if name == "" {
		c.JSON(http.StatusNotFound, handlers.ErrorResponse{Error: handlers.ErrorDetail{Type: "invalid_request_error", Message: "no account supports /v1/decisions for the requested model"}})
		return
	}
	c.Header("Content-Type", "application/json")
	ctx, cancel := h.GetContextWithCancel(h, c, c.Request.Context())
	stopKeepAlive := h.StartNonStreamingKeepAlive(c, ctx)
	resp, headers, errMsg := h.ExecuteWithProviders(ctx, []string{"copilot"}, translator.FormatOpenAIDecisions.String(), name, raw, "")
	stopKeepAlive()
	if errMsg != nil {
		if prior := coreauth.StoredAuthFailureOf(errMsg.Error); errMsg.StatusCode == http.StatusServiceUnavailable && prior != nil && prior.HTTPStatus == http.StatusTooManyRequests {
			errMsg.StatusCode = http.StatusTooManyRequests
			errMsg.Error = &coreauth.Error{HTTPStatus: http.StatusTooManyRequests, Code: "rate_limit_exceeded", Message: "Decisions accounts are rate limited"}
		}
		h.WriteErrorResponse(c, errMsg)
		cancel(errMsg.Error)
		return
	}
	handlers.WriteUpstreamHeaders(c.Writer.Header(), headers)
	c.Data(http.StatusOK, "application/json", resp)
	cancel(nil)
}

func (h *OpenAIAPIHandler) validDecisionsModel(model string) bool {
	tail := strings.ToLower(model[strings.LastIndex(model, "/")+1:])
	return tail != defaultXAISpeechModel && tail != xaiSpeechVoiceModel && !h.IsImageOnlyModel(model)
}

func (h *OpenAIAPIHandler) decisionsModels(c *gin.Context) map[string]string {
	if !handlers.ExecutionProviderAllowedForGin(c, "copilot") {
		return nil
	}
	return h.AuthManager.DecisionsModels(context.WithValue(c.Request.Context(), "gin", c), c.GetString(access.CredentialTargetAuthIDContextKey))
}

func (h *OpenAIAPIHandler) applyDecisionsCapabilities(c *gin.Context, catalog map[string]any) {
	if c.Query("client_version") != "pi" || c.Request.URL.Path != "/v1/models" {
		return
	}
	supported := h.decisionsModels(c)
	if len(supported) == 0 {
		return
	}
	models, _ := catalog["models"].([]map[string]any)
	for _, entry := range models {
		slug, _ := entry["slug"].(string)
		base := thinking.ParseSuffix(slug).ModelName
		if supported[strings.ToLower(base)] != "" && h.validDecisionsModel(base) {
			entry["supports_decisions"] = true
		}
	}
}
