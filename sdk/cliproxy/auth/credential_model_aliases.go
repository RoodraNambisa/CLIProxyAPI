package auth

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

const credentialAliasesKey = "model_aliases"
const legacyCredentialAliasesKey = "model-aliases"

// Compiled at projection/installation only. Cloned auth snapshots share the
// immutable table; no credential JSON is parsed on the request path.
type credentialAliasTable struct {
	entries []config.OAuthModelAlias
	reverse map[string]oauthModelAliasEntry
}

func prepareAuthSettings(a *Auth) error {
	if err := PrepareCredentialAliases(a); err != nil {
		return err
	}
	return prepareAuthRequestScopedErrors(a)
}

func SupportsOAuthModelAliases(a *Auth) bool {
	if a == nil || a.Attributes["config_id"] != "" {
		return false
	}
	kind := strings.ToLower(strings.TrimSpace(a.Attributes["auth_kind"]))
	if kind == "" {
		kind = strings.ToLower(strings.TrimSpace(metadataStringValue(a.Metadata, "auth_kind")))
	}
	channel := OAuthModelAliasChannel(a.Provider, kind)
	if channel == "" || kind == "apikey" || kind == "api_key" {
		return false
	}
	// Devin stores its session token as api_key. Meta OAuth also keeps a
	// minted API key alongside the OAuth token for upstream requests.
	return a.Attributes["api_key"] == "" || kind == "oauth" && (channel == "devin" || channel == "meta")
}

func DecodeCredentialModelAliases(data []byte) ([]config.OAuthModelAlias, error) {
	var raw []*config.OAuthModelAlias
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, errors.New("invalid model_aliases: expected an array of model mappings")
	}
	entries := make([]config.OAuthModelAlias, 0, len(raw))
	for _, item := range raw {
		if item == nil {
			return nil, errors.New("invalid null model alias")
		}
		entries = append(entries, *item)
	}
	cfg := config.Config{OAuthModelAlias: map[string][]config.OAuthModelAlias{"auth": entries}}
	cfg.SanitizeOAuthModelAlias()
	return cfg.OAuthModelAlias["auth"], nil
}

// PrepareCredentialAliases projects persisted settings onto the runtime view.
// An explicit empty canonical list wins over any legacy value.
func PrepareCredentialAliases(a *Auth) error {
	if a == nil {
		return nil
	}
	raw, ok := a.Metadata[credentialAliasesKey]
	if !ok {
		raw, ok = a.Metadata[legacyCredentialAliasesKey]
	}
	if !ok && a.credentialAliases == nil && a.Attributes[credentialAliasesKey] == "" {
		return nil
	}
	if !SupportsOAuthModelAliases(a) {
		a.credentialAliases = nil
		delete(a.Attributes, credentialAliasesKey)
		return nil
	}
	if prepared, typed := raw.([]config.OAuthModelAlias); typed && a.credentialAliases != nil && slices.Equal(prepared, a.credentialAliases.entries) && a.Attributes[credentialAliasesKey] != "" {
		delete(a.Metadata, legacyCredentialAliasesKey)
		return nil
	}
	var entries []config.OAuthModelAlias
	if ok && raw != nil {
		data, err := json.Marshal(raw)
		if err != nil {
			return errors.New("invalid model_aliases")
		}
		entries, err = DecodeCredentialModelAliases(data)
		if err != nil {
			return err
		}
	} else if !ok && a.credentialAliases == nil && a.Attributes[credentialAliasesKey] != "" {
		var err error
		entries, err = DecodeCredentialModelAliases([]byte(a.Attributes[credentialAliasesKey]))
		if err != nil {
			return err
		}
	}
	a.SetCredentialModelAliases(entries)
	return nil
}

// SetCredentialModelAliases installs normalized mappings on an unpublished auth.
func (a *Auth) SetCredentialModelAliases(entries []config.OAuthModelAlias) {
	delete(a.Metadata, legacyCredentialAliasesKey)
	if len(entries) == 0 {
		delete(a.Metadata, credentialAliasesKey)
		delete(a.Attributes, credentialAliasesKey)
		a.credentialAliases = nil
		return
	}
	if a.Metadata == nil {
		a.Metadata = make(map[string]any)
	}
	if a.Attributes == nil {
		a.Attributes = make(map[string]string)
	}
	encoded, _ := json.Marshal(entries)
	a.Attributes[credentialAliasesKey] = string(encoded)
	a.Metadata[credentialAliasesKey] = slices.Clone(entries)
	if a.credentialAliases != nil && slices.Equal(entries, a.credentialAliases.entries) {
		return
	}
	table := compileOAuthModelAliasTable(map[string][]config.OAuthModelAlias{"auth": entries})
	a.credentialAliases = &credentialAliasTable{entries: slices.Clone(entries), reverse: table.reverse["auth"]}
}

func (a *Auth) CredentialModelAliases() []config.OAuthModelAlias {
	if a == nil || a.credentialAliases == nil {
		return nil
	}
	return slices.Clone(a.credentialAliases.entries)
}

func carryCredentialAliases(current, next *Auth) {
	if current.credentialAliases != nil || next.credentialAliases != nil || next.Metadata[credentialAliasesKey] != nil || next.Metadata[legacyCredentialAliasesKey] != nil {
		next.SetCredentialModelAliases(current.CredentialModelAliases())
	}
}

func cloneCredentialAliases(value any) any {
	if entries, ok := value.([]config.OAuthModelAlias); ok {
		return slices.Clone(entries)
	}
	if entries, ok := value.([]any); ok {
		out := slices.Clone(entries)
		for i, v := range out {
			if entry, ok := v.(map[string]any); ok {
				out[i] = maps.Clone(entry)
			}
		}
		return out
	}
	return value
}
