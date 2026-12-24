package executor

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/devinquota"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	internalsignature "github.com/router-for-me/CLIProxyAPI/v6/internal/signature"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
	"google.golang.org/protobuf/encoding/protowire"
)

func supplementImagesFromOriginal(original []byte, prompts []helps.DevinPrompt) {
	origRoot := gjson.ParseBytes(original)
	messages := origRoot.Get("messages")
	if !messages.IsArray() {
		return
	}

	var userImages [][]helps.DevinImage
	toolImagesByID := make(map[string][]helps.DevinImage)

	for _, m := range messages.Array() {
		role := strings.ToLower(strings.TrimSpace(m.Get("role").String()))
		switch role {
		case "user":
			var imgs []helps.DevinImage
			content := m.Get("content")
			if content.IsArray() {
				for _, part := range content.Array() {
					partType := strings.ToLower(strings.TrimSpace(part.Get("type").String()))
					if partType == "tool_result" {
						toolCallID := firstNonEmpty(part.Get("tool_use_id").String(), part.Get("id").String())
						var toolImgs []helps.DevinImage
						toolContent := part.Get("content")
						if toolContent.IsArray() {
							for _, subPart := range toolContent.Array() {
								if img, ok := extractDevinImage(subPart); ok {
									toolImgs = append(toolImgs, img)
								}
							}
						} else if img, ok := extractDevinImage(part); ok {
							toolImgs = append(toolImgs, img)
						}
						if len(toolImgs) > 0 && toolCallID != "" {
							toolImagesByID[toolCallID] = append(toolImagesByID[toolCallID], toolImgs...)
						}
					} else if img, ok := extractDevinImage(part); ok {
						imgs = append(imgs, img)
					}
				}
			}
			userImages = append(userImages, imgs)

		case "tool":
			toolCallID := firstNonEmpty(m.Get("tool_call_id").String(), m.Get("id").String())
			var toolImgs []helps.DevinImage
			content := m.Get("content")
			if content.IsArray() {
				for _, subPart := range content.Array() {
					if img, ok := extractDevinImage(subPart); ok {
						toolImgs = append(toolImgs, img)
					}
				}
			} else if img, ok := extractDevinImage(m); ok {
				toolImgs = append(toolImgs, img)
			}
			if len(toolImgs) > 0 && toolCallID != "" {
				toolImagesByID[toolCallID] = append(toolImagesByID[toolCallID], toolImgs...)
			}
		}
	}

	userPromptIdx := 0
	for i := range prompts {
		if prompts[i].Source == 1 {
			if prompts[i].IsOrphanedTool {
				// Downgraded orphaned tool result; do not consume userImages from user messages
				if len(prompts[i].Images) == 0 && prompts[i].OriginalToolCallID != "" {
					if matchedImgs, ok := toolImagesByID[prompts[i].OriginalToolCallID]; ok && len(matchedImgs) > 0 {
						prompts[i].Images = matchedImgs
						if !strings.Contains(prompts[i].Content, "[Image ") {
							var imgHeaders []string
							for imgIdx, img := range prompts[i].Images {
								imgHeaders = append(imgHeaders, fmt.Sprintf("[Image %d: pasted_image_%d.%s]", imgIdx+1, imgIdx+1, mimeExtension(img.MimeType)))
							}
							header := strings.Join(imgHeaders, "\n")
							if prompts[i].Content != "" {
								prompts[i].Content = header + "\n\n" + prompts[i].Content
							} else {
								prompts[i].Content = header
							}
						}
					}
				}
				continue
			}
			if len(prompts[i].Images) == 0 && userPromptIdx < len(userImages) && len(userImages[userPromptIdx]) > 0 {
				prompts[i].Images = userImages[userPromptIdx]
				if !strings.Contains(prompts[i].Content, "[Image ") {
					var imgHeaders []string
					for imgIdx, img := range prompts[i].Images {
						imgHeaders = append(imgHeaders, fmt.Sprintf("[Image %d: pasted_image_%d.%s]", imgIdx+1, imgIdx+1, mimeExtension(img.MimeType)))
					}
					header := strings.Join(imgHeaders, "\n")
					if prompts[i].Content != "" {
						prompts[i].Content = header + "\n\n" + prompts[i].Content
					} else {
						prompts[i].Content = header
					}
				}
			}
			userPromptIdx++
		} else if prompts[i].Source == 4 {
			// Strictly match by tool call ID; never cross-associate images from different tools
			if len(prompts[i].Images) == 0 && prompts[i].ToolCallID != "" {
				if matchedImgs, ok := toolImagesByID[prompts[i].ToolCallID]; ok && len(matchedImgs) > 0 {
					prompts[i].Images = matchedImgs
					if !strings.Contains(prompts[i].Content, "[Image ") {
						var imgHeaders []string
						for imgIdx, img := range prompts[i].Images {
							imgHeaders = append(imgHeaders, fmt.Sprintf("[Image %d: pasted_image_%d.%s]", imgIdx+1, imgIdx+1, mimeExtension(img.MimeType)))
						}
						header := strings.Join(imgHeaders, "\n")
						if prompts[i].Content != "" {
							prompts[i].Content = header + "\n\n" + prompts[i].Content
						} else {
							prompts[i].Content = header
						}
					}
				}
			}
		}
	}
}

func isCompleteDevinThoughtSignature(raw, sigType string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	switch strings.TrimSpace(sigType) {
	case "anthropic":
		return isCompleteClaudeThoughtSignature(s)
	case "openai":
		return internalsignature.IsDevinOpenAIReasoningSignature(s)
	case "gemini":
		return internalsignature.DetectSignatureProvider(s) == internalsignature.SignatureProviderGemini
	case "sealed":
		return isCompleteDevinSealedSignature(s)
	default:
		return isCompleteClaudeThoughtSignature(s) ||
			internalsignature.IsDevinOpenAIReasoningSignature(s) ||
			isCompleteDevinSealedSignature(s)
	}
}

func isCompleteDevinSealedSignature(raw string) bool {
	const prefix = "sealed.v1."
	return strings.HasPrefix(raw, prefix) && len(raw) > len(prefix)
}

func isCompleteClaudeThoughtSignature(raw string) bool {
	if !internalsignature.IsValidClaudeCAISSignature(raw) &&
		!internalsignature.IsValidClaudeThinkingSignature(raw, internalsignature.ClaudeSignatureValidationOptions{Strict: true}) {
		return false
	}
	return hasClaudeSignatureTopLevelTrailer(raw)
}

func hasClaudeSignatureTopLevelTrailer(raw string) bool {
	s := strings.TrimSpace(raw)
	if idx := strings.IndexByte(s, '#'); idx >= 0 {
		s = strings.TrimSpace(s[idx+1:])
	}
	if s == "" {
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(s)
	if err != nil || len(decoded) == 0 {
		return false
	}
	if s[0] == 'R' || s[0] == 'Q' {
		decoded, err = base64.StdEncoding.DecodeString(string(decoded))
		if err != nil || len(decoded) == 0 {
			return false
		}
	}
	hasTrailer := false
	pos := 0
	for pos < len(decoded) {
		num, typ, n := protowire.ConsumeTag(decoded[pos:])
		if n < 0 {
			return false
		}
		pos += n
		m := protowire.ConsumeFieldValue(num, typ, decoded[pos:])
		if m < 0 {
			return false
		}
		if num == 3 && typ == protowire.VarintType {
			hasTrailer = true
		}
		pos += m
	}
	return hasTrailer
}

func parseSignatureBytes(sigStr string) ([]byte, string) {
	s := strings.TrimSpace(sigStr)
	if s == "" {
		return nil, ""
	}
	if strings.HasPrefix(s, "sealed.v1.") {
		return []byte(s), "sealed"
	}
	if strings.HasPrefix(s, "claude#") {
		return []byte(strings.TrimPrefix(s, "claude#")), "anthropic"
	}
	if strings.HasPrefix(s, "gpt#") {
		return []byte(strings.TrimPrefix(s, "gpt#")), "openai"
	}
	if strings.HasPrefix(s, "gemini#") {
		return []byte(strings.TrimPrefix(s, "gemini#")), "gemini"
	}
	// Prioritize global signature detector for official cross-provider signatures
	switch internalsignature.DetectSignatureProvider(s) {
	case internalsignature.SignatureProviderClaude:
		return []byte(s), "anthropic"
	case internalsignature.SignatureProviderGPT:
		return []byte(s), "openai"
	case internalsignature.SignatureProviderGemini:
		return []byte(s), "gemini"
	case "meta":
		// Positively foreign to the Devin backend: never supplement it as a
		// sealed signature.
		return nil, ""
	}
	if strings.HasPrefix(s, "AY") {
		return []byte(s), "gemini"
	}
	if decoded, err := base64.StdEncoding.DecodeString(s); err == nil && len(decoded) > 0 {
		decStr := string(decoded)
		if strings.HasPrefix(decStr, "cpa-codex-gemini-carrier-v1:") {
			inner := strings.TrimSpace(strings.TrimPrefix(decStr, "cpa-codex-gemini-carrier-v1:"))
			if strings.HasPrefix(inner, "sealed.v1.") {
				return []byte(inner), "sealed"
			}
			switch internalsignature.DetectSignatureProvider(inner) {
			case internalsignature.SignatureProviderClaude:
				return []byte(inner), "anthropic"
			case internalsignature.SignatureProviderGPT:
				return []byte(inner), "openai"
			case internalsignature.SignatureProviderGemini:
				return []byte(inner), "gemini"
			default:
				return nil, ""
			}
		}
		if strings.HasPrefix(decStr, "sealed.v1.") {
			return decoded, "sealed"
		}
		switch internalsignature.DetectSignatureProvider(decStr) {
		case internalsignature.SignatureProviderClaude:
			return decoded, "anthropic"
		case internalsignature.SignatureProviderGPT:
			return decoded, "openai"
		case internalsignature.SignatureProviderGemini:
			return []byte(s), "gemini"
		case "meta":
			return nil, ""
		}
		if strings.HasPrefix(decStr, "CAQS") || strings.HasPrefix(decStr, "CAIS") {
			return decoded, "anthropic"
		}
		if strings.HasPrefix(decStr, "gAAAA") {
			return decoded, "openai"
		}
		if decoded[0] == 0x01 {
			return []byte(s), "gemini"
		}
	}
	return []byte(s), detectSignatureType(s)
}

func detectSignatureType(sig string) string {
	s := strings.TrimSpace(sig)
	if strings.HasPrefix(s, "sealed.v1.") {
		return "sealed"
	}
	if strings.HasPrefix(s, "claude#") {
		return "anthropic"
	}
	if strings.HasPrefix(s, "gpt#") {
		return "openai"
	}
	if strings.HasPrefix(s, "gemini#") {
		return "gemini"
	}
	switch internalsignature.DetectSignatureProvider(s) {
	case internalsignature.SignatureProviderClaude:
		return "anthropic"
	case internalsignature.SignatureProviderGPT:
		return "openai"
	case internalsignature.SignatureProviderGemini:
		return "gemini"
	}
	if strings.HasPrefix(s, "CAQS") || strings.HasPrefix(s, "CAIS") {
		return "anthropic"
	}
	if strings.HasPrefix(s, "gAAAA") {
		return "openai"
	}
	if strings.HasPrefix(s, "AY") {
		return "gemini"
	}
	return "sealed"
}

type originalAssistantMeta struct {
	signature     []byte
	signatureType string
	thinking      string
}

func supplementSignaturesFromOriginal(original []byte, prompts []helps.DevinPrompt) {
	origRoot := gjson.ParseBytes(original)
	messages := origRoot.Get("messages")
	if !messages.IsArray() {
		return
	}
	var originalAssistants []originalAssistantMeta
	for _, m := range messages.Array() {
		if strings.EqualFold(m.Get("role").String(), "assistant") {
			var meta originalAssistantMeta
			content := m.Get("content")
			if content.IsArray() {
				for _, part := range content.Array() {
					if part.Get("type").String() == "thinking" {
						if sig := part.Get("signature").String(); sig != "" {
							bytes, sType := parseSignatureBytes(sig)
							if len(bytes) > 0 {
								meta.signature = bytes
								meta.signatureType = sType
							}
						}
						if t := part.Get("thinking").String(); t != "" {
							meta.thinking = t
						}
					}
				}
			}
			originalAssistants = append(originalAssistants, meta)
		}
	}

	asstIdx := 0
	for i := range prompts {
		if prompts[i].Source == 2 {
			if asstIdx < len(originalAssistants) {
				orig := originalAssistants[asstIdx]
				if len(prompts[i].Signature) == 0 && len(orig.signature) > 0 {
					prompts[i].Signature = orig.signature
					prompts[i].SignatureType = orig.signatureType
				}
				if prompts[i].Thinking == "" && orig.thinking != "" {
					prompts[i].Thinking = orig.thinking
				}
				asstIdx++
			}
		}
	}
}

// devinApplyPatchStatusError keeps the sanitized client message and attaches a
// content-free log diagnostic.
func devinApplyPatchStatusError(diagnostic string) statusErr {
	return statusErr{code: http.StatusBadGateway, msg: diagnostic}
}

// devinTransientStreamError marks a pre-output Devin Connect stream failure
// (such as an empty 0-token completion or premature drop before any output)
// as HTTP 502 while carrying ErrorCodeTransientTransport so Conductor rotates
// across credentials and fallback layers without cooling healthy credentials.
type devinTransientStreamError struct {
	statusErr
	cause error
}

func (devinTransientStreamError) ErrorCode() string {
	return "transient_transport"
}

func (e devinTransientStreamError) Unwrap() error {
	return e.cause
}

func newDevinTransientStreamError(msg string, cause error) devinTransientStreamError {
	return devinTransientStreamError{
		statusErr: statusErr{code: http.StatusBadGateway, msg: msg},
		cause:     cause,
	}
}

func newDevinEmptyCompletionError() devinTransientStreamError {
	return newDevinTransientStreamError("devin upstream returned an empty completion (0 output tokens)", nil)
}

// devinTruncatedStreamError marks a mid-generation Devin stream drop after
// partial output was already produced, skipping credential cooldown and
// preventing replay of an already-accepted generation.
type devinTruncatedStreamError struct {
	statusErr
	cause error
}

func (devinTruncatedStreamError) IsStreamTruncated() bool {
	return true
}

func (e devinTruncatedStreamError) Unwrap() error {
	return e.cause
}

func newDevinTruncatedStreamError(msg string, cause error) devinTruncatedStreamError {
	return devinTruncatedStreamError{
		statusErr: statusErr{code: http.StatusBadGateway, msg: msg},
		cause:     cause,
	}
}

func isDevinEmptyCompletion(hasGeneratedOutput bool, stopReason uint64, u *helps.DevinUsage) bool {
	if hasGeneratedOutput || stopReason == 11 {
		return false
	}
	return u == nil || u.CompletionTokens == 0
}

func publishDevinUsageFailure(ctx context.Context, reporter *helps.UsageReporter, u *helps.DevinUsage, err error) {
	if reporter == nil || err == nil {
		return
	}
	reporter.PublishFailureWithUsage(ctx, u.UsageDetail(), err)
}

// devinTrailerStatusError builds the scheduling view of a Connect trailer
// error. Explicit account-wide daily/weekly usage quota exhaustion (issue
// #6690) is credential-scoped and, when auth carries a valid observed reset
// timestamp for that window, retries only after the reset. Transient
// capacity and generic rate-limit 429s stay model-scoped.
func devinTrailerStatusError(code int, msg string, auth *cliproxyauth.Auth) statusErr {
	return devinQuotaScopedStatusError(statusErr{code: code, msg: msg}, auth, time.Now())
}

// devinQuotaScopedStatusError upgrades a 429 to credential scope when its
// message reports daily/weekly usage quota exhaustion, deriving RetryAfter
// from the matching observed reset signal. An explicit Retry-After already
// carried by err is preserved and never overwritten by signal data.
func devinQuotaScopedStatusError(err statusErr, auth *cliproxyauth.Auth, now time.Time) statusErr {
	if err.code != http.StatusTooManyRequests {
		return err
	}
	period := devinquota.DevinUsageQuotaExhaustionPeriod(err.msg)
	if period == devinquota.DevinQuotaPeriodNone {
		return err
	}

	if err.retryAfter == nil && auth != nil {
		key := "daily_quota_reset_at"
		if period == devinquota.DevinQuotaPeriodWeekly {
			key = "weekly_quota_reset_at"
		}
		err.retryAfter = devinquota.DevinQuotaRetryAfter(devinSignal(auth, key), now)
	}
	return err
}

func newDevinStatusError(code int, headers http.Header, body []byte) statusErr {
	return newDevinStatusErrorForAuth(code, headers, body, nil)
}

// newDevinStatusErrorForAuth builds the scheduling view of a direct HTTP
// (non-trailer) upstream failure. Daily/weekly quota exhaustion becomes
// credential-scoped and, when auth is known, retries at the observed reset.
func newDevinStatusErrorForAuth(code int, headers http.Header, body []byte, auth *cliproxyauth.Auth) statusErr {
	err := statusErr{code: code, msg: string(body)}
	if code == http.StatusTooManyRequests && headers != nil {
		if raw := strings.TrimSpace(headers.Get("Retry-After")); raw != "" {
			if seconds, errParse := strconv.ParseInt(raw, 10, 64); errParse == nil && seconds >= 0 {
				delay := time.Duration(seconds) * time.Second
				err.retryAfter = &delay
			} else if deadline, errParse := http.ParseTime(raw); errParse == nil {
				delay := time.Until(deadline)
				if delay > 0 {
					err.retryAfter = &delay
				}
			}
		}
	}
	// An explicit Retry-After header parsed above keeps precedence inside
	// devinQuotaScopedStatusError; signal data only fills the gap.
	return devinQuotaScopedStatusError(err, auth, time.Now())
}

func devinAuthCredentials(auth *cliproxyauth.Auth) (apiKey string, baseURL string, deviceSeed string) {
	if auth == nil {
		return "", helps.DevinDefaultBaseURL, ""
	}
	baseURL = helps.DevinDefaultBaseURL
	if auth.Attributes != nil {
		if v := strings.TrimSpace(auth.Attributes["api_key"]); v != "" {
			apiKey = v
		}
		if v := strings.TrimSpace(auth.Attributes["session_token"]); v != "" && apiKey == "" {
			apiKey = v
		}
		if v := strings.TrimSpace(auth.Attributes["token"]); v != "" && apiKey == "" {
			apiKey = v
		}
		if v := strings.TrimSpace(auth.Attributes["base_url"]); v != "" {
			baseURL = v
		}
		if v := strings.TrimSpace(auth.Attributes["device_seed"]); v != "" {
			deviceSeed = v
		}
	}
	if auth.Metadata != nil {
		if v, ok := auth.Metadata["api_key"].(string); ok && strings.TrimSpace(v) != "" && apiKey == "" {
			apiKey = strings.TrimSpace(v)
		}
		if v, ok := auth.Metadata["session_token"].(string); ok && strings.TrimSpace(v) != "" && apiKey == "" {
			apiKey = strings.TrimSpace(v)
		}
		if v, ok := auth.Metadata["base_url"].(string); ok && strings.TrimSpace(v) != "" && baseURL == helps.DevinDefaultBaseURL {
			baseURL = strings.TrimSpace(v)
		}
		if v, ok := auth.Metadata["device_seed"].(string); ok && strings.TrimSpace(v) != "" && deviceSeed == "" {
			deviceSeed = strings.TrimSpace(v)
		}
	}
	return
}

func devinAuthLogFields(auth *cliproxyauth.Auth) (authID, authLabel, authType, authValue string) {
	if auth == nil {
		return "", "", "devin", ""
	}
	authID = auth.ID
	authLabel = auth.Label
	authType, authValue = auth.AccountInfo()
	return
}

func resolveDevinSessionAndCascadeIDs(ctx context.Context, sessionID, cascadeID string, opts cliproxyexecutor.Options) (string, string) {
	if sessionID == "" {
		if ctxSession, _ := opts.Metadata[cliproxyexecutor.ExecutionSessionMetadataKey].(string); ctxSession != "" {
			sessionID = ctxSession
		} else if canon := cliproxyauth.SessionIDFromContext(ctx, opts.Headers, opts.OriginalRequest, opts.Metadata); canon != "" {
			sessionID = canon
		}
	}
	sessionID = normalizeDevinUUID(sessionID)
	if cascadeID == "" {
		cascadeID = sessionID
	} else {
		cascadeID = normalizeDevinUUID(cascadeID)
	}
	return sessionID, cascadeID
}

func normalizeDevinUUID(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return uuid.New().String()
	}
	if _, err := uuid.Parse(raw); err == nil {
		return raw
	}
	// Deterministically map any non-UUID session string (e.g. lcp:hash, conv:id) to an RFC 4122 UUID v5
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(raw)).String()
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func setDevinStringWithoutHTMLEscapeDoc(doc *jsondoc.Doc, path, value string) error {
	if doc == nil {
		return nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if errEncode := enc.Encode(value); errEncode != nil {
		return doc.Set(path, value)
	}
	raw := bytes.TrimRight(buf.Bytes(), "\n")
	return doc.SetRawBytes(path, raw)
}

func devinLogHeaders(headers http.Header) http.Header {
	safe := headers.Clone()
	safe.Del("Authorization")
	return safe
}

func devinSignal(a *cliproxyauth.Auth, key string) string {
	switch signals := a.Metadata["quota_signals"].(type) {
	case map[string]string:
		return signals[key]
	case map[string]any:
		v, _ := signals[key].(string)
		return v
	}
	return ""
}
func devinOriginal(req cliproxyexecutor.Request, opts cliproxyexecutor.Options) []byte {
	if len(opts.OriginalRequest) > 0 {
		return opts.OriginalRequest
	}
	return req.Payload
}
