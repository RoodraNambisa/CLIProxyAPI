package config

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
)

// NormalizeStatusCodes keeps valid HTTP status codes in first-seen order and removes duplicates.
func NormalizeStatusCodes(codes []int) []int {
	if len(codes) == 0 {
		return nil
	}
	seen := make(map[int]struct{}, len(codes))
	out := make([]int, 0, len(codes))
	for _, code := range codes {
		if code < 100 || code > 599 {
			continue
		}
		if _, ok := seen[code]; ok {
			continue
		}
		seen[code] = struct{}{}
		out = append(out, code)
	}
	return out
}

// NormalizeFixedErrorCooldowns keeps valid custom cooldown rules in first-seen order.
func NormalizeFixedErrorCooldowns(rules []FixedErrorCooldownRule) []FixedErrorCooldownRule {
	if len(rules) == 0 {
		return nil
	}
	out := make([]FixedErrorCooldownRule, 0, len(rules))
	for _, rule := range rules {
		statusCode := rule.StatusCode
		if statusCode != 0 && (statusCode < 100 || statusCode > 599) {
			continue
		}
		message := strings.TrimSpace(rule.MessageContains)
		if statusCode == 0 && message == "" {
			continue
		}
		if rule.CooldownSeconds <= 0 {
			continue
		}
		scope := strings.ToLower(strings.TrimSpace(rule.Scope))
		switch scope {
		case "", "model":
			scope = "model"
		case "auth":
		default:
			continue
		}
		out = append(out, FixedErrorCooldownRule{
			StatusCode:      statusCode,
			MessageContains: message,
			CooldownSeconds: rule.CooldownSeconds,
			Scope:           scope,
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// NormalizeErrorResponseRewrites validates final client-facing execution error projections.
func NormalizeErrorResponseRewrites(rules []ErrorResponseRewriteRule) ([]ErrorResponseRewriteRule, error) {
	if len(rules) == 0 {
		return nil, nil
	}
	out := make([]ErrorResponseRewriteRule, 0, len(rules))
	for index, rule := range rules {
		sources := normalizeStringListLower(rule.Sources)
		for _, source := range sources {
			if !validErrorResponseRewriteSource(source) {
				return nil, fmt.Errorf("error-response-rewrites[%d].sources contains invalid provider ID %q", index, source)
			}
		}
		authPriorities := normalizeIntList(rule.AuthPriorities)
		statusCode := rule.StatusCode
		if statusCode != 0 && (statusCode < 100 || statusCode > 599) {
			return nil, fmt.Errorf("error-response-rewrites[%d].status-code must be between 100 and 599", index)
		}
		message := strings.TrimSpace(rule.MessageContains)
		if statusCode == 0 && message == "" {
			return nil, fmt.Errorf("error-response-rewrites[%d] requires status-code or message-contains", index)
		}
		responseStatusCode := rule.ResponseStatusCode
		if responseStatusCode != 0 && (responseStatusCode < 400 || responseStatusCode > 599) {
			return nil, fmt.Errorf("error-response-rewrites[%d].response-status-code must be between 400 and 599", index)
		}
		if responseStatusCode == 0 && rule.ResponseBody == nil {
			return nil, fmt.Errorf("error-response-rewrites[%d] requires response-status-code or response-body", index)
		}

		var responseBody *map[string]any
		if rule.ResponseBody != nil {
			if *rule.ResponseBody == nil {
				return nil, fmt.Errorf("error-response-rewrites[%d].response-body must be a JSON object", index)
			}
			_, errMarshal := json.Marshal(*rule.ResponseBody)
			if errMarshal != nil {
				return nil, fmt.Errorf("error-response-rewrites[%d].response-body must be a JSON object: %w", index, errMarshal)
			}
			normalizedBody := cloneErrorResponseBody(*rule.ResponseBody)
			responseBody = &normalizedBody
		}

		out = append(out, ErrorResponseRewriteRule{
			Sources:            sources,
			AuthPriorities:     authPriorities,
			StatusCode:         statusCode,
			MessageContains:    message,
			ResponseStatusCode: responseStatusCode,
			ResponseBody:       responseBody,
		})
	}
	return out, nil
}

func validErrorResponseRewriteSource(source string) bool {
	if source == "" {
		return false
	}
	for index, r := range source {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') ||
			(index > 0 && (r == '-' || r == '_' || r == '.')) {
			continue
		}
		return false
	}
	return true
}

func cloneErrorResponseBody(src map[string]any) map[string]any {
	dst := make(map[string]any, len(src))
	for key, value := range src {
		cloned := cloneErrorResponseValue(reflect.ValueOf(value))
		if cloned.IsValid() {
			dst[key] = cloned.Interface()
		} else {
			dst[key] = nil
		}
	}
	return dst
}

func cloneErrorResponseValue(value reflect.Value) reflect.Value {
	if !value.IsValid() {
		return reflect.Value{}
	}
	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		cloned := cloneErrorResponseValue(value.Elem())
		out := reflect.New(value.Type()).Elem()
		out.Set(cloned)
		return out
	case reflect.Pointer:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		out := reflect.New(value.Type().Elem())
		out.Elem().Set(cloneErrorResponseValue(value.Elem()))
		return out
	case reflect.Map:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		out := reflect.MakeMapWithSize(value.Type(), value.Len())
		iter := value.MapRange()
		for iter.Next() {
			out.SetMapIndex(cloneErrorResponseValue(iter.Key()), cloneErrorResponseValue(iter.Value()))
		}
		return out
	case reflect.Slice:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		out := reflect.MakeSlice(value.Type(), value.Len(), value.Len())
		for index := 0; index < value.Len(); index++ {
			out.Index(index).Set(cloneErrorResponseValue(value.Index(index)))
		}
		return out
	case reflect.Array:
		out := reflect.New(value.Type()).Elem()
		for index := 0; index < value.Len(); index++ {
			out.Index(index).Set(cloneErrorResponseValue(value.Index(index)))
		}
		return out
	default:
		return value
	}
}

// DefaultNonRetryableErrorRules returns stable upstream request errors that should not be retried by default.
func DefaultNonRetryableErrorRules() []NonRetryableErrorRule {
	return []NonRetryableErrorRule{
		{StatusCode: http.StatusBadRequest, Type: "image_generation_user_error", Code: "invalid_value"},
		{StatusCode: http.StatusBadRequest, Type: "image_generation_user_error", Code: "moderation_blocked"},
	}
}

// NormalizeNonRetryableErrorRules keeps valid non-retryable error rules in first-seen order.
func NormalizeNonRetryableErrorRules(rules []NonRetryableErrorRule) []NonRetryableErrorRule {
	if rules == nil {
		return nil
	}
	out := make([]NonRetryableErrorRule, 0, len(rules))
	seen := make(map[string]struct{}, len(rules))
	for _, rule := range rules {
		statusCode := rule.StatusCode
		if statusCode != 0 && (statusCode < 100 || statusCode > 599) {
			continue
		}
		errType := strings.ToLower(strings.TrimSpace(rule.Type))
		code := strings.ToLower(strings.TrimSpace(rule.Code))
		message := strings.ToLower(strings.TrimSpace(rule.MessageContains))
		if statusCode == 0 && errType == "" && code == "" && message == "" {
			continue
		}
		key := fmt.Sprintf("%d\x00%s\x00%s\x00%s", statusCode, errType, code, message)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, NonRetryableErrorRule{
			StatusCode:      statusCode,
			Type:            errType,
			Code:            code,
			MessageContains: message,
		})
	}
	return out
}

// NormalizeAuthModelExclusionRules keeps active exclusion rules with at least one matcher.
func NormalizeAuthModelExclusionRules(rules []AuthModelExclusionRule) []AuthModelExclusionRule {
	if len(rules) == 0 {
		return nil
	}
	out := make([]AuthModelExclusionRule, 0, len(rules))
	seen := make(map[string]struct{}, len(rules))
	for _, rule := range rules {
		models := NormalizeExcludedModels(rule.Models)
		if len(models) == 0 && !rule.DisableImageGeneration {
			continue
		}
		providers := normalizeStringListLower(rule.Providers)
		priorities := normalizeIntList(rule.Priorities)
		imagePriorities := normalizeIntList(rule.DisableImageGenerationPriorities)
		keywords := normalizeStringListLower(rule.KeywordContains)
		if len(providers) == 0 && len(priorities) == 0 && len(keywords) == 0 {
			continue
		}
		key := strings.Join(models, ",") + "\x00" + strings.Join(providers, ",") + "\x00" + intsSignature(priorities) + "\x00" + strings.Join(keywords, ",") + fmt.Sprintf("\x00%t", rule.DisableImageGeneration) + "\x00" + intsSignature(imagePriorities)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, AuthModelExclusionRule{
			Models:                           models,
			Providers:                        providers,
			Priorities:                       priorities,
			KeywordContains:                  keywords,
			DisableImageGeneration:           rule.DisableImageGeneration,
			DisableImageGenerationPriorities: imagePriorities,
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// NormalizeDisabledImageGenerationToolAction validates the configured disabled image tool behavior.
func NormalizeDisabledImageGenerationToolAction(action string) (string, bool) {
	action = strings.ToLower(strings.TrimSpace(action))
	if action == "" {
		return DisabledImageGenerationToolActionRemove, true
	}
	switch action {
	case DisabledImageGenerationToolActionRemove, DisabledImageGenerationToolActionError:
		return action, true
	default:
		return "", false
	}
}

// NormalizeDisabledImageGenerationToolError fills defaults for disabled image tool error responses.
func NormalizeDisabledImageGenerationToolError(in DisabledImageGenerationToolErrorConfig) DisabledImageGenerationToolErrorConfig {
	out := in
	if out.StatusCode < 100 || out.StatusCode > 599 {
		out.StatusCode = DefaultDisabledImageGenerationToolStatusCode
	}
	out.Message = strings.TrimSpace(out.Message)
	if out.Message == "" {
		out.Message = DefaultDisabledImageGenerationToolMessage
	}
	out.Type = strings.TrimSpace(out.Type)
	if out.Type == "" {
		out.Type = DefaultDisabledImageGenerationToolType
	}
	out.Code = strings.TrimSpace(out.Code)
	if out.Code == "" {
		out.Code = DefaultDisabledImageGenerationToolCode
	}
	return out
}

// NormalizeDisabledImageGenerationTool canonicalizes disabled image tool settings.
func (cfg *Config) NormalizeDisabledImageGenerationTool() error {
	if cfg == nil {
		return nil
	}
	action, ok := NormalizeDisabledImageGenerationToolAction(cfg.DisabledImageGenerationToolAction)
	if !ok {
		return fmt.Errorf("invalid disabled-image-generation-tool-action %q: must be remove or error", cfg.DisabledImageGenerationToolAction)
	}
	cfg.DisabledImageGenerationToolAction = action
	cfg.DisabledImageGenerationToolError = NormalizeDisabledImageGenerationToolError(cfg.DisabledImageGenerationToolError)
	return nil
}

func normalizeStringListLower(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.ToLower(strings.TrimSpace(value))
		if value == "" {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func normalizeIntList(values []int) []int {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[int]struct{}, len(values))
	out := make([]int, 0, len(values))
	for _, value := range values {
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

func intsSignature(values []int) string {
	if len(values) == 0 {
		return ""
	}
	parts := make([]string, 0, len(values))
	for _, value := range values {
		parts = append(parts, fmt.Sprintf("%d", value))
	}
	return strings.Join(parts, ",")
}
