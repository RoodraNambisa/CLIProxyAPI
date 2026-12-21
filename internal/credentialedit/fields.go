package credentialedit

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

var providerCredentialEditableFields = map[string]bool{
	"stream-function-call-arguments": true, "connection-pool": true, "channel-name": true, "api-key": true, "base-url": true, "proxy-url": true, "proxy-region": true, "priority": true, "weight": true, "disabled": true,
	"prefix": true, "headers": true, "models": true, "models-mode": true, "models-endpoint": true, "excluded-models": true, "websockets": true, "alpha-search": true,
	"disable-image-generation": true, "service-tier-policy": true, "service-tier-models": true,
	"request-retry": true, "request-scoped-errors": true, "time-context": true, "cloak": true,
	"name": true, "api-key-entries": true, "test-model": true,
}

// ApplyFields validates a partial update before replacing the target.
func ApplyFields(ref config.APICredentialRef, values map[string]json.RawMessage) error {
	if ref.Value == nil || reflect.TypeOf(ref.Value).Kind() != reflect.Pointer || reflect.ValueOf(ref.Value).IsNil() {
		return ErrInvalidDraft
	}
	b, err := json.Marshal(ref.Value)
	if err != nil {
		return err
	}
	var merged map[string]json.RawMessage
	if err = json.Unmarshal(b, &merged); err != nil {
		return err
	}
	for key, value := range values {
		if key == "stream-function-call-arguments" && ref.Kind != "vertex" {
			return fmt.Errorf("stream-function-call-arguments requires a Vertex credential")
		}
		if (key == "service-tier-policy" || key == "service-tier-models") && ref.Kind != "codex" && ref.Kind != "openai" {
			return fmt.Errorf("service tier policies require Codex or OpenAI-compatible channels")
		}
		if key == "disable-image-generation" && ref.Kind != "codex" {
			return fmt.Errorf("disable-image-generation is only supported for Codex channels")
		}
		if !providerCredentialEditableFields[key] {
			return fmt.Errorf("unsupported field: %s", key)
		}
		if key == "name" || key == "api-key-entries" || key == "test-model" {
			if ref.Kind != "openai" || ref.KeyPosition >= 0 {
				return fmt.Errorf("field %s belongs to the parent channel", key)
			}
		}
		if key == "api-key-entries" {
			if ref.Parent == nil {
				return ErrInvalidDraft
			}
			value, err = mergeKeys(ref.Parent.APIKeyEntries, value)
			if err != nil {
				return err
			}
		}
		if ref.Parent != nil && ref.KeyPosition >= 0 && !childEditable(key) {
			return fmt.Errorf("field %s belongs to the parent channel", key)
		}
		if key == "api-key" {
			var v string
			if json.Unmarshal(value, &v) != nil {
				return fmt.Errorf("invalid api-key")
			}
			if strings.TrimSpace(v) == "" {
				continue
			}
		}
		if key == "proxy-url" {
			var proxy string
			if json.Unmarshal(value, &proxy) != nil {
				return fmt.Errorf("invalid proxy-url")
			}
			var current string
			_ = json.Unmarshal(merged[key], &current)
			next, errProxy := ProxyURL(current, &proxy, false)
			if errProxy != nil {
				return errProxy
			}
			value, _ = json.Marshal(next)
		}
		merged[key] = value
	}
	b, err = json.Marshal(merged)
	if err != nil {
		return err
	}
	replacement := reflect.New(reflect.TypeOf(ref.Value).Elem())
	if errDecode := json.Unmarshal(b, replacement.Interface()); errDecode != nil {
		return errDecode
	}
	check := ref
	check.Value = replacement.Interface()
	if err := check.TierSettings().Validate(); err != nil {
		return err
	}
	reflect.ValueOf(ref.Value).Elem().Set(replacement.Elem())
	return nil
}

// ProxyURL retains a masked URL only when it still matches this credential.
func ProxyURL(current string, incoming *string, replaceMasked bool) (string, error) {
	if incoming == nil {
		return current, nil
	}
	value := strings.TrimSpace(*incoming)
	if replaceMasked || !proxyutil.IsMaskedProxyURL(value) {
		return value, nil
	}
	if !proxyutil.MaskedProxyURLMatches(value, current) {
		return "", errors.New("proxy-url must contain the complete proxy credential")
	}
	return current, nil
}
