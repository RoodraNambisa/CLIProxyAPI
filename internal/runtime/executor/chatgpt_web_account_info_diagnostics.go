package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementdiag"
)

type chatGPTWebAccountInfoDiagnosticContextKey struct{}

type chatGPTWebAccountInfoDiagnosticContext struct {
	authIndex string
	attempt   int
}

func withChatGPTWebAccountInfoDiagnosticContext(
	ctx context.Context,
	authIndex string,
	attempt int,
) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	diagnostic, _ := ctx.Value(chatGPTWebAccountInfoDiagnosticContextKey{}).(chatGPTWebAccountInfoDiagnosticContext)
	if trimmed := strings.TrimSpace(authIndex); trimmed != "" {
		diagnostic.authIndex = trimmed
	}
	if attempt > 0 {
		diagnostic.attempt = attempt
	}
	return context.WithValue(ctx, chatGPTWebAccountInfoDiagnosticContextKey{}, diagnostic)
}

func (e *ChatGPTWebExecutor) recordChatGPTWebAccountInfoDiagnostic(
	ctx context.Context,
	phase string,
	stage string,
	response *fhttp.Response,
	payload []byte,
	err error,
) {
	if e == nil || e.accountInfo == nil || e.accountInfo.diagnostics == nil ||
		!e.accountInfo.diagnostics.Enabled() {
		return
	}
	event := e.chatGPTWebAccountInfoDiagnosticEvent(ctx, phase, stage, response, payload, err)
	e.accountInfo.diagnostics.Record(event)
}

func (e *ChatGPTWebExecutor) recordChatGPTWebAccountInfoRawQuotaResponse(
	ctx context.Context,
	response *fhttp.Response,
	payload []byte,
	quota *chatgptwebauth.ImageQuota,
	err error,
) {
	if e == nil || e.accountInfo == nil || e.accountInfo.rawQuotaResponses == nil {
		return
	}
	event := chatgptwebauth.AccountInfoRawQuotaResponseEvent{
		CapturedAt:  e.currentTime().UTC(),
		Body:        payload,
		ParsedQuota: quota,
	}
	if ctx != nil {
		diagnostic, _ := ctx.Value(chatGPTWebAccountInfoDiagnosticContextKey{}).(chatGPTWebAccountInfoDiagnosticContext)
		event.AuthIndex = diagnostic.authIndex
		event.Attempt = diagnostic.attempt
	}
	if response != nil {
		event.HTTPStatus = response.StatusCode
		event.ContentType = safeChatGPTWebAccountInfoContentType(response.Header.Get("content-type"))
	}
	if err != nil {
		event.ParseError, _ = classifyChatGPTWebAccountInfoError(err)
		event.Truncated = len(payload) >= chatGPTWebAccountInfoMaxBodyBytes
	}
	e.accountInfo.rawQuotaResponses.Record(event)
}

func (e *ChatGPTWebExecutor) chatGPTWebAccountInfoDiagnosticEvent(
	ctx context.Context,
	phase string,
	stage string,
	response *fhttp.Response,
	payload []byte,
	err error,
) chatgptwebauth.AccountInfoDiagnosticEvent {
	event := chatgptwebauth.AccountInfoDiagnosticEvent{
		OccurredAt: e.currentTime().UTC(),
		Phase:      strings.TrimSpace(phase),
		Stage:      strings.TrimSpace(stage),
	}
	if ctx != nil {
		diagnostic, _ := ctx.Value(chatGPTWebAccountInfoDiagnosticContextKey{}).(chatGPTWebAccountInfoDiagnosticContext)
		event.AuthIndex = diagnostic.authIndex
		event.Attempt = diagnostic.attempt
	}
	if response != nil {
		event.HTTPStatus = response.StatusCode
		event.ContentType = safeChatGPTWebAccountInfoContentType(response.Header.Get("content-type"))
		event.ContentLength = max(0, response.ContentLength)
		event.Cloudflare = strings.TrimSpace(response.Header.Get("cf-ray")) != "" ||
			strings.Contains(strings.ToLower(response.Header.Get("server")), "cloudflare")
	} else if err != nil {
		var status interface{ StatusCode() int }
		if errors.As(err, &status) {
			event.HTTPStatus = status.StatusCode()
		}
	}
	chatGPTWebAccountInfoBodyDiagnosticEvent(payload, &event)
	event.ResponseBody, event.ResponseBodyTruncated = managementdiag.ProcessResponseBody(
		string(payload),
		managementdiag.DetailLevelFull,
		chatGPTWebAccountInfoDiagnosticBodyMaxBytes,
	)
	if err != nil {
		event.ErrorMessage, _ = managementdiag.ProcessText(
			err.Error(),
			managementdiag.DetailLevelFull,
			chatGPTWebAccountInfoDiagnosticBodyMaxBytes,
		)
		event.ErrorType = safeChatGPTWebAccountInfoDiagnosticErrorType(err)
		errorCode, _ := classifyChatGPTWebAccountInfoError(err)
		event.Reason = safeChatGPTWebAccountInfoDiagnosticReason(err)
		if event.Reason == "" {
			event.Reason = safeChatGPTWebAccountInfoDiagnosticCode(errorCode)
		}
	}
	if event.Reason == "" {
		event.Reason = safeChatGPTWebAccountInfoDiagnosticCode(event.Stage + "_failed")
	}
	return event
}

func safeChatGPTWebAccountInfoContentType(value string) string {
	value = strings.ToLower(strings.TrimSpace(strings.SplitN(value, ";", 2)[0]))
	if value == "" {
		return "unknown"
	}
	if len(value) > 80 {
		return "other"
	}
	for _, character := range value {
		if (character >= 'a' && character <= 'z') ||
			(character >= '0' && character <= '9') ||
			strings.ContainsRune("/+.-", character) {
			continue
		}
		return "other"
	}
	return value
}

func chatGPTWebAccountInfoBodyDiagnosticEvent(payload []byte, event *chatgptwebauth.AccountInfoDiagnosticEvent) {
	if event == nil {
		return
	}
	event.ResponseBytes = len(payload)
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 {
		event.BodyKind = "empty"
		return
	}
	var document map[string]json.RawMessage
	if errDecode := json.Unmarshal(trimmed, &document); errDecode != nil {
		lower := bytes.ToLower(trimmed)
		if bytes.HasPrefix(lower, []byte("<!doctype html")) || bytes.HasPrefix(lower, []byte("<html")) {
			event.BodyKind = "html"
		} else if trimmed[0] == '[' {
			event.BodyKind = "json_array"
		} else {
			event.BodyKind = "non_json"
		}
		return
	}
	event.BodyKind = "json_object"
	if raw, ok := document["accounts"]; ok {
		event.AccountsKind = chatGPTWebAccountInfoJSONKind(raw)
	}
	if raw, ok := document["limits_progress"]; ok {
		event.LimitsProgressKind = chatGPTWebAccountInfoJSONKind(raw)
		var limits []map[string]json.RawMessage
		if errLimits := json.Unmarshal(raw, &limits); errLimits == nil {
			event.LimitsProgressCount = len(limits)
			featurePresent := false
			event.ImageQuotaFeaturePresent = &featurePresent
			for _, limit := range limits {
				var featureName string
				if errFeature := json.Unmarshal(limit["feature_name"], &featureName); errFeature != nil ||
					!strings.EqualFold(strings.TrimSpace(featureName), "image_gen") {
					continue
				}
				featurePresent = true
				event.ImageQuotaFeaturePresent = &featurePresent
				event.ImageQuotaRemainingKind = chatGPTWebAccountInfoJSONKind(limit["remaining"])
				if remaining, okRemaining := chatGPTWebAccountInfoDiagnosticInteger(limit["remaining"]); okRemaining {
					event.ImageQuotaRemaining = &remaining
				}
				event.ImageQuotaResetAfter = safeChatGPTWebAccountInfoDiagnosticResetAfter(limit["reset_after"])
				break
			}
		}
	}
	if raw, ok := document["error"]; ok {
		event.ErrorEnvelopeKind = chatGPTWebAccountInfoJSONKind(raw)
		var envelope struct {
			Code json.RawMessage `json:"code"`
		}
		if errEnvelope := json.Unmarshal(raw, &envelope); errEnvelope == nil {
			var code string
			if errCode := json.Unmarshal(envelope.Code, &code); errCode == nil {
				if safeCode := safeChatGPTWebAccountInfoDiagnosticUpstreamCode(code); safeCode != "" {
					event.UpstreamErrorCode = safeCode
				}
			}
		}
	}
	if event.UpstreamErrorCode == "" {
		var code string
		if errCode := json.Unmarshal(document["code"], &code); errCode == nil {
			event.UpstreamErrorCode = safeChatGPTWebAccountInfoDiagnosticUpstreamCode(code)
		}
	}
}

func chatGPTWebAccountInfoJSONKind(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "missing"
	}
	switch trimmed[0] {
	case '{':
		return "object"
	case '[':
		return "array"
	case '"':
		return "string"
	case 'n':
		return "null"
	case 't', 'f':
		return "bool"
	default:
		return "number"
	}
}

func chatGPTWebAccountInfoDiagnosticInteger(raw json.RawMessage) (int64, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return 0, false
	}
	var number json.Number
	if errNumber := json.Unmarshal(trimmed, &number); errNumber == nil {
		value, errValue := strconv.ParseInt(number.String(), 10, 64)
		return value, errValue == nil
	}
	var text string
	if errText := json.Unmarshal(trimmed, &text); errText != nil {
		return 0, false
	}
	value, errValue := strconv.ParseInt(strings.TrimSpace(text), 10, 64)
	return value, errValue == nil
}

func safeChatGPTWebAccountInfoDiagnosticResetAfter(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var text string
	if errText := json.Unmarshal(trimmed, &text); errText == nil {
		text = strings.TrimSpace(text)
		if parsed, errParse := time.Parse(time.RFC3339Nano, text); errParse == nil {
			return parsed.UTC().Format(time.RFC3339Nano)
		}
		if parsed, errParse := time.Parse(time.RFC3339, text); errParse == nil {
			return parsed.UTC().Format(time.RFC3339Nano)
		}
		seconds, errSeconds := strconv.ParseFloat(text, 64)
		if errSeconds != nil {
			return ""
		}
		return safeChatGPTWebAccountInfoDiagnosticUnixTime(seconds)
	}
	var number json.Number
	if errNumber := json.Unmarshal(trimmed, &number); errNumber != nil {
		return ""
	}
	seconds, errSeconds := strconv.ParseFloat(number.String(), 64)
	if errSeconds != nil {
		return ""
	}
	return safeChatGPTWebAccountInfoDiagnosticUnixTime(seconds)
}

func safeChatGPTWebAccountInfoDiagnosticUnixTime(seconds float64) string {
	if math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds <= 0 {
		return ""
	}
	if seconds >= 1e12 {
		seconds /= 1000
	}
	whole, fraction := math.Modf(seconds)
	if whole <= 0 || whole > float64(math.MaxInt64) {
		return ""
	}
	parsed := time.Unix(int64(whole), int64(fraction*float64(time.Second))).UTC()
	if parsed.Year() > 9999 {
		return ""
	}
	return parsed.Format(time.RFC3339Nano)
}

func safeChatGPTWebAccountInfoDiagnosticCode(value string) string {
	value = strings.TrimSpace(value)
	if value == "" || len(value) > 80 {
		return ""
	}
	for _, character := range value {
		if (character >= 'a' && character <= 'z') ||
			(character >= 'A' && character <= 'Z') ||
			(character >= '0' && character <= '9') ||
			strings.ContainsRune("._-", character) {
			continue
		}
		return ""
	}
	return value
}

func safeChatGPTWebAccountInfoDiagnosticUpstreamCode(value string) string {
	value = strings.ToLower(safeChatGPTWebAccountInfoDiagnosticCode(value))
	switch value {
	case "account_deactivated",
		"authentication_error",
		"authorization_completion_required",
		"cloudflare_challenge",
		"credential_unavailable",
		"identity_mismatch",
		"internal_server_error",
		"invalid_grant",
		"invalid_response",
		"invalid_token",
		"rate_limit_exceeded",
		"rate_limited",
		"refresh_failed",
		"server_error",
		"service_unavailable",
		"temporarily_unavailable",
		"token_expired",
		"unauthorized",
		"upstream_unavailable":
		return value
	default:
		return ""
	}
}

func safeChatGPTWebAccountInfoDiagnosticErrorType(err error) string {
	if err == nil {
		return ""
	}
	value := fmt.Sprintf("%T", err)
	if len(value) > 160 {
		return "error"
	}
	return value
}

func safeChatGPTWebAccountInfoDiagnosticReason(err error) string {
	if err == nil {
		return ""
	}
	message := strings.ToLower(err.Error())
	switch {
	case strings.Contains(message, "image quota remaining is missing"):
		return "quota_remaining_missing"
	case strings.Contains(message, "image quota remaining is invalid"):
		return "quota_remaining_invalid"
	case strings.Contains(message, "image quota reset_after is invalid"):
		return "quota_reset_invalid"
	case strings.Contains(message, "image quota is missing from conversation init"):
		return "quota_feature_missing"
	case strings.Contains(message, "decode conversation limits"):
		return "quota_json_invalid"
	case strings.Contains(message, "decode account profile"):
		return "profile_json_invalid"
	case strings.Contains(message, "account profile identity mismatch"):
		return "profile_identity_mismatch"
	case strings.Contains(message, "account profile"):
		return "profile_structure_invalid"
	default:
		return ""
	}
}
