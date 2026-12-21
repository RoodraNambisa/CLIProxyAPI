package credentialedit

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func childEditable(key string) bool {
	switch key {
	case "service-tier-policy", "service-tier-models", "connection-pool", "channel-name", "api-key", "proxy-url", "priority", "weight", "disabled", "models", "models-mode", "models-endpoint":
		return true
	}
	return false
}

// The array defines membership and order. Fields on each retained key have
// PATCH semantics, including explicit zero, false, empty lists and null.
// Only the server assigns identities. Never transfer state by array index.
func mergeKeys(previous []config.OpenAICompatibilityAPIKey, raw json.RawMessage) (json.RawMessage, error) {
	var patches []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &patches); err != nil {
		return nil, fmt.Errorf("invalid channel keys: %w", err)
	}
	byID := make(map[string]*config.OpenAICompatibilityAPIKey, len(previous))
	for i := range previous {
		key := &previous[i]
		if key.CredentialID != "" {
			byID[key.CredentialID] = key
		}
	}
	keys := make([]config.OpenAICompatibilityAPIKey, len(patches))
	for i, patch := range patches {
		var id string
		if field, ok := patch["credential-id"]; ok && json.Unmarshal(field, &id) != nil {
			return nil, errors.New("invalid channel key identity")
		}
		entry := &keys[i]
		if id == "" {
			entry.APIManagement = newIdentity()
		} else {
			old, ok := byID[id]
			if !ok {
				return nil, errors.New("channel key identity is duplicated or does not belong to this channel")
			}
			delete(byID, id)
			*entry = *old
		}
		// Legacy clients may include read-only fields or unsupported extensions.
		for field := range patch {
			if !childEditable(field) {
				delete(patch, field)
			}
		}
		ref := config.APICredentialRef{Kind: "openai", Value: entry, KeyPosition: i, Management: &entry.APIManagement}
		if err := ApplyFields(ref, patch); err != nil {
			return nil, err
		}
		if strings.TrimSpace(entry.APIKey) == "" {
			return nil, errors.New("api-key is required")
		}
	}
	return json.Marshal(keys)
}
