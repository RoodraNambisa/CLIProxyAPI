package handlers

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/tidwall/gjson"
)

// IsCooldownError matches only typed pool rejections. An upstream 429 or
// Retry-After header alone does not establish that all credentials are cooling.
func IsCooldownError(err error) bool {
	var marker interface{ IsModelCooldown() bool }
	return errors.As(err, &marker) && marker.IsModelCooldown()
}

func isCooldownResponse(status int, err error) bool {
	if status == http.StatusTooManyRequests {
		return IsCooldownError(err)
	}
	// The local manager finalizes a cooldown as auth_unavailable. Only that
	// marked selection error can override the normal unavailable response.
	var selection *coreauth.Error
	return status == http.StatusServiceUnavailable && errors.As(err, &selection) &&
		selection != nil && selection.Code == "auth_unavailable" && selection.IsModelCooldown()
}

// ClientErrorDetails resolves the final HTTP or stream error without changing
// the execution error used by retry, affinity, or upstream accounting.
func (h *BaseAPIHandler) ClientErrorDetails(msg *interfaces.ErrorMessage) (status int, text string, cooldown bool) {
	return clientErrorDetails(h.ConfigSnapshot(), msg)
}

func clientErrorDetails(cfg *config.SDKConfig, msg *interfaces.ErrorMessage) (status int, text string, cooldown bool) {
	status = http.StatusInternalServerError
	if msg != nil {
		if msg.StatusCode > 0 {
			status = msg.StatusCode
		}
		if msg.Error != nil {
			text = strings.TrimSpace(msg.Error.Error())
		}
	}
	if text == "" {
		text = http.StatusText(status)
	}
	if msg == nil || IsErrorResponseRewritten(msg) {
		return status, text, false
	}
	if isCooldownResponse(status, msg.Error) {
		// Existing deployments may expose 503 for auth_unavailable with
		// a previous failure hint. An unset override preserves that contract.
		if cfg == nil || cfg.CooldownStatusCode < 400 || cfg.CooldownStatusCode > 599 {
			return status, text, true
		}
		resolved := cfg.CooldownStatusCode
		if resolved != status {
			text = cooldownMessage(text)
		}
		return resolved, text, true
	}
	if status == http.StatusForbidden && clienterror.IsCloudflareSignatureBlock(status, msg.Error) &&
		!clienterror.IsCloudflareSignatureBlockText(text) {
		// A provider may expose only a generic summary outside ResponseBody.
		text = "error code: 1010"
	}
	return status, text, false
}

// Preserve the original status in diagnostics independently of the public status.
func clientErrorCause(msg *interfaces.ErrorMessage, status int) error {
	if msg == nil {
		return nil
	}
	if msg.StatusCode > 0 && status != msg.StatusCode {
		return &projectedExecutionError{cause: msg.Error, originalStatusCode: msg.StatusCode, responseStatusRewritten: true}
	}
	return msg.Error
}

// A structured 429 payload would otherwise override the new protocol error type.
func cooldownMessage(text string) string {
	if !json.Valid([]byte(text)) {
		return text
	}
	for _, key := range []string{"error.message", "message"} {
		if message := gjson.Get(text, key); message.Type == gjson.String && strings.TrimSpace(message.Str) != "" {
			return message.Str
		}
	}
	return "All eligible credentials are cooling down"
}

// ClientErrorBody encodes the terminal error for chat completions and Gemini.
func (h *BaseAPIHandler) ClientErrorBody(msg *interfaces.ErrorMessage) []byte {
	status, text, _ := h.ClientErrorDetails(msg)
	return BuildErrorResponseBodyForMessage(status, text, msg)
}
