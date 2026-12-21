package auth

import (
	"cmp"
	"slices"
	"sort"
	"strings"

	metaauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/meta"
)

// UsageAuthInfo is the non-sensitive credential metadata exposed to usage
// management endpoints. It deliberately excludes tokens, cookies, model maps,
// and arbitrary credential metadata.
type UsageAuthInfo struct {
	AuthIndex string
	ID        string
	Name      string
	Provider  string
	Label     string
	Status    string
	Disabled  bool
	// Older reporters could mark a withheld account as a searchable source.
	SourceWithheld bool `json:"-"`
	AccountType    string
	Account        string
	Email          string
	ConfigID       string `json:"-"`
	ParentID       string `json:"-"`
	ParentName     string `json:"-"`
	// Changing which sources may be shown must invalidate cached usage
	// pages even when the credential's visible fields are identical.
	protected usageSourceIDs
}

// ListUsageAuthInfos returns lightweight summaries for all runtime credentials
// without cloning credential payloads. Callers apply their requested ordering.
func (m *Manager) ListUsageAuthInfos() []UsageAuthInfo {
	_, items := m.UsageAuthCatalogSnapshot()
	return items
}

// UsageAuthCatalogSnapshot returns summaries ordered by runtime ID. The first
// entry for an index owns it, even if its display ID has been withheld.
func (m *Manager) UsageAuthCatalogSnapshot() (uint64, []UsageAuthInfo) {
	return m.readCredentials().usageAuthCatalogSnapshot()
}

func (view credentialReader) usageAuthCatalogSnapshot() (uint64, []UsageAuthInfo) {
	if view.directory == nil {
		return 0, nil
	}
	view.guard.RLock()
	revision := view.directory.indexes.revision
	ids := make([]string, 0, len(view.directory.indexes.usage))
	for id := range view.directory.indexes.usage {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	items := make([]UsageAuthInfo, 0, len(ids))
	for _, id := range ids {
		items = append(items, view.directory.indexes.usage[id])
	}
	view.guard.RUnlock()
	return revision, items
}

// UsageAuthInfoByIndex returns one lightweight runtime credential summary.
func (m *Manager) UsageAuthInfoByIndex(authIndex string) (UsageAuthInfo, bool) {
	return m.readCredentials().usageAuthInfoByIndex(authIndex)
}

func (view credentialReader) usageAuthInfoByIndex(authIndex string) (UsageAuthInfo, bool) {
	if view.directory == nil {
		return UsageAuthInfo{}, false
	}
	authIndex = strings.TrimSpace(authIndex)
	if authIndex == "" {
		return UsageAuthInfo{}, false
	}
	view.guard.RLock()
	var result UsageAuthInfo
	var selectedID string
	var withheld bool
	found := false
	ids := view.directory.indexes.byIndex[authIndex]
	for id := range ids {
		info, ok := view.directory.indexes.usage[id]
		if !ok {
			continue
		}
		// The catalog has a stable owner, but historical rows only carry the index.
		withheld = withheld || info.SourceWithheld || len(ids) > 1 && info.AccountType == "api_key"
		if !found || id < selectedID {
			selectedID = id
			result = info
			found = true
		}
	}
	view.guard.RUnlock()
	result.SourceWithheld = withheld
	return result, found
}

// OAuthRefreshTarget binds queued work to one runtime instance. Only Name
// is suitable for a management response.
type OAuthRefreshTarget struct {
	ID         string `json:"-"`
	InstanceID string `json:"-"`
	Name       string `json:"name"`
}

// OAuthRefreshTarget preserves the requested name when it is safe to echo.
func (a *Auth) OAuthRefreshTarget(name string) OAuthRefreshTarget {
	id, file := strings.TrimSpace(a.ID), strings.TrimSpace(a.FileName)
	excludeCredentialMaterial(a, nil, &name, &file, &id)
	return OAuthRefreshTarget{ID: a.ID, InstanceID: a.RuntimeInstanceID(), Name: cmp.Or(name, file, id)}
}

// SnapshotOAuthRefreshTargets keeps one target per runtime ID, including
// credentials sharing an index. Workers load the full auth only when needed.
func (m *Manager) SnapshotOAuthRefreshTargets() []OAuthRefreshTarget {
	return m.readCredentials().oauthRefreshTargets()
}

func (view credentialReader) oauthRefreshTargets() []OAuthRefreshTarget {
	if view.directory == nil {
		return nil
	}
	view.guard.RLock()
	targets := make([]OAuthRefreshTarget, 0, len(view.directory.indexes.usage))
	for id, info := range view.directory.indexes.usage {
		a := view.directory.get(id)
		if a == nil || info.AccountType == "api_key" || strings.TrimSpace(a.Provider) == "chatgpt-web" {
			continue
		}
		targets = append(targets, OAuthRefreshTarget{ID: id, InstanceID: a.RuntimeInstanceID(), Name: info.Name})
	}
	view.guard.RUnlock()
	slices.SortFunc(targets, func(a, b OAuthRefreshTarget) int { return cmp.Compare(a.ID, b.ID) })
	return targets
}

func usageAuthInfoLocked(auth *Auth, authIndex string) UsageAuthInfo {
	if auth == nil {
		return UsageAuthInfo{}
	}
	accountType, account := auth.AccountInfo()
	// API keys must never be copied into usage-management summaries.
	if strings.EqualFold(accountType, "api_key") {
		account = ""
	}
	info := UsageAuthInfo{
		AuthIndex:   strings.TrimSpace(authIndex),
		ID:          strings.TrimSpace(auth.ID),
		Name:        strings.TrimSpace(auth.FileName),
		Provider:    strings.TrimSpace(auth.Provider),
		Label:       strings.TrimSpace(auth.Label),
		Status:      string(auth.Status),
		Disabled:    auth.Disabled,
		AccountType: strings.TrimSpace(accountType),
		Account:     strings.TrimSpace(account),
		Email:       authUsageEmail(auth),
		ConfigID:    strings.TrimSpace(auth.Attributes["config_id"]),
		ParentID:    strings.TrimSpace(auth.Attributes["config_parent_id"]),
		ParentName:  strings.TrimSpace(auth.Attributes["config_parent_name"]),
	}
	originalAccount, originalEmail := info.Account, info.Email
	excludeCredentialMaterial(auth, &info.protected,
		&info.ID, &info.Name, &info.Provider, &info.Label, &info.Account, &info.Email, &info.Status,
		&info.ConfigID, &info.ParentID, &info.ParentName,
	)
	if info.Account != originalAccount {
		info.protected[usageHiddenAccount] = usageSourceID(originalAccount)
		info.SourceWithheld = true
	}
	if info.Email != originalEmail {
		info.protected[usageHiddenEmail] = usageSourceID(originalEmail)
		info.SourceWithheld = true
	}
	if info.Name == "" {
		info.Name = info.ID
	}
	return info
}

// AllowsUsageAccountSource checks only this credential and the current caller.
// The original source remains the grouping key, even when it is not searchable.
func (a *Auth) AllowsUsageAccountSource(source, callerKey string) bool {
	source = strings.TrimSpace(source)
	callerKey = strings.TrimSpace(callerKey)
	if a == nil || source == "" || (callerKey != "" && strings.Contains(source, callerKey)) {
		return false
	}
	excludeCredentialMaterial(a, nil, &source)
	return source != ""
}

// AccountInfo can prefer an email even on a credential with an API key.
// Drop the whole field so overlapping secrets cannot leave a searchable fragment.
func excludeCredentialMaterial(auth *Auth, protected *usageSourceIDs, fields ...*string) {
	exclude := func(secret string) {
		secret = strings.TrimSpace(secret)
		if secret == "" {
			return
		}
		for _, value := range fields {
			if strings.Contains(*value, secret) {
				*value = ""
			}
		}
	}
	for _, field := range [...]string{"api_key", "access_token", "refresh_token", "id_token", "dca_token", "session_token", "cookie", "session_cookie"} {
		if value := auth.Attributes[field]; value != "" {
			exclude(value)
			if protected != nil && field == "api_key" {
				protected[usageAttributeKey] = usageSourceID(value)
			}
		}
		if value, _ := auth.Metadata[field].(string); value != "" {
			exclude(value)
			if protected != nil && field == "api_key" {
				protected[usageMetadataKey] = usageSourceID(value)
			}
		}
	}
	// Meta can also serve an in-memory credential before its tokens have
	// been projected into attributes or persisted metadata.
	if storage, ok := auth.Storage.(*metaauth.MetaTokenStorage); ok && storage != nil {
		exclude(storage.DCAToken)
		exclude(storage.AccessToken)
		exclude(storage.APIKey)
		if protected != nil && storage.APIKey != "" {
			protected[usageStorageKey] = usageSourceID(storage.APIKey)
		}
	}
}

func authUsageEmail(auth *Auth) string {
	if auth == nil {
		return ""
	}
	if value, ok := auth.Metadata["email"].(string); ok {
		if email := strings.TrimSpace(value); email != "" {
			return email
		}
	}
	if email := strings.TrimSpace(auth.Attributes["email"]); email != "" {
		return email
	}
	return strings.TrimSpace(auth.Attributes["account_email"])
}
