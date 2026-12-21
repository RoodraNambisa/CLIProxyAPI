// Package credentialedit applies provider changes to an isolated configuration.
// The caller owns the draft and discards it on failure. No file, runtime or
// transport state is changed by an edit.
package credentialedit

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

var (
	ErrNotFound      = errors.New("API credential not found")
	ErrChanged       = errors.New("configuration changed; refresh before saving")
	ErrParentChanged = errors.New("parent channel changed")
	ErrInvalidDraft  = errors.New("unable to locate prepared credential")
)

type Operation uint8

const (
	Create Operation = iota + 1
	Patch
	Delete
)

// Mutation contains editable fields and the revision the client observed.
type Mutation struct {
	Kind     string                     `json:"kind"`
	ParentID string                     `json:"parent_id"`
	Revision string                     `json:"revision"`
	Values   map[string]json.RawMessage `json:"values"`
}

// Find accepts both indexed snapshots and isolated drafts.
func Find(cfg *config.Config, id string) (config.APICredentialRef, bool) {
	if id == "" {
		return config.APICredentialRef{}, false
	}
	if ref, ok := cfg.APICredentialByID(id); ok && ref.Management.CredentialID == id {
		return ref, true
	}
	for _, ref := range cfg.APICredentialRefs() {
		if ref.Management.CredentialID == id {
			return ref, true
		}
	}
	return config.APICredentialRef{}, false
}

// Apply checks the target and its version before changing an owned draft.
// A successful creation returns the ID to resolve after final normalization.
func Apply(candidate *config.Config, op Operation, id string, body Mutation) (string, error) {
	if candidate == nil {
		return "", ErrInvalidDraft
	}
	if op == Create {
		return create(candidate, body)
	}
	if op != Delete && op != Patch {
		return "", errors.New("unsupported credential operation")
	}
	ref, ok := Find(candidate, id)
	if !ok {
		return "", ErrNotFound
	}
	if body.Revision == "" || ref.Revision() != body.Revision {
		return "", ErrChanged
	}
	if op == Delete {
		remove(candidate, ref)
	} else {
		if err := ApplyFields(ref, body.Values); err != nil {
			return "", err
		}
		if err := validate(ref); err != nil {
			return "", err
		}
	}
	// Replacing a parent or removing a row invalidates pointers into its slice.
	candidate.IndexAPICredentials()
	return "", candidate.ValidateAPICredentials()
}

func remove(cfg *config.Config, r config.APICredentialRef) {
	i := r.Position
	switch r.Kind {
	case "gemini":
		cfg.GeminiKey = append(cfg.GeminiKey[:i], cfg.GeminiKey[i+1:]...)
	case "interactions":
		cfg.InteractionsKey = append(cfg.InteractionsKey[:i], cfg.InteractionsKey[i+1:]...)
	case "claude":
		cfg.ClaudeKey = append(cfg.ClaudeKey[:i], cfg.ClaudeKey[i+1:]...)
	case "codex":
		cfg.CodexKey = append(cfg.CodexKey[:i], cfg.CodexKey[i+1:]...)
	case "meta":
		cfg.MetaKey = append(cfg.MetaKey[:i], cfg.MetaKey[i+1:]...)
	case "xai":
		cfg.XAIKey = append(cfg.XAIKey[:i], cfg.XAIKey[i+1:]...)
	case "vertex":
		cfg.VertexCompatAPIKey = append(cfg.VertexCompatAPIKey[:i], cfg.VertexCompatAPIKey[i+1:]...)
	case "openai":
		if r.KeyPosition < 0 {
			cfg.OpenAICompatibility = append(cfg.OpenAICompatibility[:i], cfg.OpenAICompatibility[i+1:]...)
		} else {
			p := &cfg.OpenAICompatibility[i]
			j := r.KeyPosition
			p.APIKeyEntries = append(p.APIKeyEntries[:j], p.APIKeyEntries[j+1:]...)
			if len(p.APIKeyEntries) == 0 {
				p.Disabled = true
			}
		}
	}
}

func newIdentity() config.APIManagement {
	id := "api-credential:" + uuid.NewString()
	sum := sha256.Sum256([]byte(id))
	return config.APIManagement{CredentialID: id, CredentialIndex: hex.EncodeToString(sum[:8])}
}

func create(candidate *config.Config, body Mutation) (string, error) {
	if body.ParentID != "" && body.Kind != "openai" {
		return "", errors.New("parent channel requires an OpenAI-compatible key")
	}
	m := newIdentity()
	switch body.Kind {
	case "gemini":
		candidate.GeminiKey = append(candidate.GeminiKey, config.GeminiKey{APIManagement: m})
	case "interactions":
		candidate.InteractionsKey = append(candidate.InteractionsKey, config.GeminiKey{APIManagement: m})
	case "claude":
		candidate.ClaudeKey = append(candidate.ClaudeKey, config.ClaudeKey{APIManagement: m})
	case "codex":
		candidate.CodexKey = append(candidate.CodexKey, config.CodexKey{APIManagement: m})
	case "meta":
		candidate.MetaKey = append(candidate.MetaKey, config.MetaKey{APIManagement: m, BaseURL: config.MetaDefaultBaseURL})
	case "xai":
		candidate.XAIKey = append(candidate.XAIKey, config.XAIKey{APIManagement: m})
	case "vertex":
		candidate.VertexCompatAPIKey = append(candidate.VertexCompatAPIKey, config.VertexCompatKey{APIManagement: m})
	case "openai":
		if body.ParentID != "" {
			parent, ok := Find(candidate, body.ParentID)
			if !ok || parent.Kind != "openai" || parent.KeyPosition >= 0 {
				return "", errors.New("parent channel not found")
			}
			if parent.Revision() != body.Revision {
				return "", ErrParentChanged
			}
			parent.Parent.APIKeyEntries = append(parent.Parent.APIKeyEntries, config.OpenAICompatibilityAPIKey{APIManagement: m})
		} else {
			candidate.OpenAICompatibility = append(candidate.OpenAICompatibility, config.OpenAICompatibility{APIManagement: m, Name: "channel-" + uuid.NewString()})
		}
	default:
		return "", errors.New("unsupported API credential type")
	}
	candidate.IndexAPICredentials()
	ref, ok := Find(candidate, m.CredentialID)
	if !ok {
		return "", ErrInvalidDraft
	}
	if err := ApplyFields(ref, body.Values); err != nil {
		return "", err
	}
	if body.Kind == "openai" && body.ParentID == "" {
		var key string
		_ = json.Unmarshal(body.Values["api-key"], &key)
		if strings.TrimSpace(key) != "" {
			child := newIdentity()
			ref.Parent.APIKeyEntries = []config.OpenAICompatibilityAPIKey{{APIManagement: child, APIKey: strings.TrimSpace(key)}}
			m = child
		}
	}
	if err := validate(ref); err != nil {
		return "", err
	}

	candidate.IndexAPICredentials()
	return m.CredentialID, candidate.ValidateAPICredentials()
}

func validate(ref config.APICredentialRef) error {
	raw, err := json.Marshal(ref.Value)
	if err != nil {
		return err
	}
	var fields struct {
		APIKey  string `json:"api-key"`
		BaseURL string `json:"base-url"`
		Models  []struct {
			Name string `json:"name"`
		} `json:"models"`
	}
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	if (ref.Kind != "openai" || ref.KeyPosition >= 0) && strings.TrimSpace(fields.APIKey) == "" {
		return fmt.Errorf("api-key is required")
	}
	if (ref.Kind == "codex" || ref.Kind == "openai" && ref.KeyPosition < 0) && strings.TrimSpace(fields.BaseURL) == "" {
		return fmt.Errorf("base-url is required")
	}
	for _, m := range fields.Models {
		if strings.TrimSpace(m.Name) == "" {
			return fmt.Errorf("model name is required")
		}
	}
	return nil
}
