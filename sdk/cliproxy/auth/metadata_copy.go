package auth

import "encoding/json"

// Configuration that can be edited in place always needs its own copy.
// Only a callback crossing the SDK boundary needs detached JSON containers.
func cloneCredentialMetadata(source map[string]any, detachJSON bool) map[string]any {
	if source == nil {
		return nil
	}
	target := make(map[string]any, len(source))
	for key, value := range source {
		switch key {
		case credentialAliasesKey, legacyCredentialAliasesKey:
			value = cloneCredentialAliases(value)
		case "request_scoped_errors", "request-scoped-errors":
			value = cloneRequestScopedRuleMetadata(value)
		default:
			if detachJSON {
				value = cloneMetadataValue(value)
			}
		}
		target[key] = value
	}
	return target
}

// Detach the mutable containers in JSON-backed metadata, including the typed
// string variants used by providers. Opaque plugin values retain their own
// copy semantics.
func cloneMetadataValue(value any) any {
	switch typed := value.(type) {
	case []byte:
		if typed == nil {
			return typed
		}
		return append([]byte{}, typed...)
	case json.RawMessage:
		if typed == nil {
			return typed
		}
		return append(json.RawMessage{}, typed...)
	case map[string]any:
		if typed == nil {
			return typed
		}
		result := make(map[string]any, len(typed))
		for key, item := range typed {
			result[key] = cloneMetadataValue(item)
		}
		return result
	case []any:
		if typed == nil {
			return typed
		}
		result := make([]any, len(typed))
		for index, item := range typed {
			result[index] = cloneMetadataValue(item)
		}
		return result
	case map[string]string:
		if typed == nil {
			return typed
		}
		result := make(map[string]string, len(typed))
		for key, item := range typed {
			result[key] = item
		}
		return result
	case []string:
		if typed == nil {
			return typed
		}
		return append([]string{}, typed...)
	default:
		return value
	}
}
