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

// IsCloudflareSignatureBlock checks the upstream rejection independently of
// public error rewrites, including rewrites that replace the entire body.
func IsCloudflareSignatureBlock(msg *interfaces.ErrorMessage) bool {
	if OriginalErrorStatusCode(msg) != http.StatusForbidden {
		return false
	}
	cause := msg.Error
	if image, ok := errors.AsType[*sanitizedImageExecutionError](cause); ok {
		cause = image.cause
	}
	if rewrite, ok := errors.AsType[*projectedExecutionError](cause); ok {
		cause = rewrite.cause
	}
	return clienterror.IsCloudflareSignatureBlock(http.StatusForbidden, cause)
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
	if msg == nil {
		return status, text, false
	}
	rewritten := IsErrorResponseRewritten(msg)
	if rewritten {
		// Image sanitization owns the safe body, not the cooldown status.
		// Keep explicit rewrite rules authoritative even under sanitization.
		if !IsChatGPTWebImageErrorResponseSanitized(msg) {
			return status, text, false
		}
		if _, explicit := errors.AsType[*projectedExecutionError](msg.Error); explicit {
			return status, text, false
		}
	}
	if isCooldownResponse(status, msg.Error) {
		// Existing deployments may expose 503 for auth_unavailable with
		// a previous failure hint. An unset override preserves that contract.
		if cfg == nil || cfg.CooldownStatusCode < 400 || cfg.CooldownStatusCode > 599 {
			return status, text, true
		}
		resolved := cfg.CooldownStatusCode
		if resolved != status && !rewritten {
			text = cooldownMessage(text)
		}
		return resolved, text, true
	}
	if status == http.StatusForbidden && !rewritten {
		// Text-only protocol encoders must not contradict the actual body.
		blocked := IsCloudflareSignatureBlock(msg)
		if blocked != clienterror.IsCloudflareSignatureBlockText(text) {
			if blocked {
				text = "error code: 1010"
			} else {
				text = http.StatusText(status)
			}
		}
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
