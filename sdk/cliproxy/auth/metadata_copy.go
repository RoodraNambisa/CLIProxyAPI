package auth

// Detach the mutable containers in JSON-backed metadata, including the typed
// string variants used by providers. Opaque plugin values retain their own
// copy semantics.
func cloneMetadataValue(value any) any {
	switch typed := value.(type) {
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
