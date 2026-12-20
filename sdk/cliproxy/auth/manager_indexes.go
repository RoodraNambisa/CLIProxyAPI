package auth

import (
	"encoding/json"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

var managementCatalogAttributeKeys = [...]string{
	CodexImageGenerationAttributeKey,
	"config_tier_policy", "config_tier_models_count", "config_id", "config_kind", "config_revision", "config_parent_id", "config_parent_name",

	"auth_kind",
	"credential_uid",
	"note",
	"path",
	"plan_type",
	"priority",
	"refresh_strategy",
	"runtime_only",
	"source_auth_id",
	"source_credential_uid",
}

var managementCatalogMetadataKeys = [...]string{
	CodexImageGenerationField, CodexImageGenerationAttributeKey, TierPolicyField, TierModelsField,
	"auth_kind",
	"credential_uid",
	"deletion_state",
	"email",
	"lifecycle_reason",
	"lifecycle_state",
	"note",
	"plan_type",
	"priority",
	"refresh_strategy",
	"source_auth_id",
	"source_credential_uid",
}

type providerRequestRetryEntry struct {
	aliases     *credentialAliasTable
	provider    string
	override    int
	hasOverride bool
}

type providerRequestRetryAggregate struct {
	aliases        map[string]int
	authCount      int
	defaultCount   int
	overrideCounts map[int]int
	maxOverride    int
}

func (m *Manager) removeProviderSchedulingIndexesLocked(id string) {
	if m == nil {
		return
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return
	}
	entry, ok := m.providerRetryByAuthID[id]
	if ok {
		delete(m.providerRetryByAuthID, id)
		aggregate := m.providerRetryAggregates[entry.provider]
		if aggregate != nil {
			aggregate.authCount--
			if entry.aliases != nil {
				for key := range entry.aliases.reverse {
					aggregate.aliases[key]--
					if aggregate.aliases[key] <= 0 {
						delete(aggregate.aliases, key)
					}
				}
			}
			if entry.hasOverride {
				if count := aggregate.overrideCounts[entry.override]; count <= 1 {
					delete(aggregate.overrideCounts, entry.override)
					if entry.override == aggregate.maxOverride {
						aggregate.maxOverride = 0
						for value, remaining := range aggregate.overrideCounts {
							if remaining > 0 && value > aggregate.maxOverride {
								aggregate.maxOverride = value
							}
						}
					}
				} else {
					aggregate.overrideCounts[entry.override] = count - 1
				}
			} else {
				aggregate.defaultCount--
			}
			if aggregate.authCount <= 0 {
				delete(m.providerRetryAggregates, entry.provider)
			}
		}
	}
	if ok {
		if ids := m.providerPrefixedAuthIDs[entry.provider]; ids != nil {
			delete(ids, id)
			if len(ids) == 0 {
				delete(m.providerPrefixedAuthIDs, entry.provider)
			}
		}
	}
}

func (m *Manager) addProviderSchedulingIndexesLocked(auth *Auth) {
	if m == nil || auth == nil {
		return
	}
	id := strings.TrimSpace(auth.ID)
	provider := strings.ToLower(strings.TrimSpace(auth.Provider))
	if id == "" || provider == "" {
		return
	}
	override, hasOverride := auth.RequestRetryOverride()
	if override < 0 {
		override = 0
	}
	m.providerRetryByAuthID[id] = providerRequestRetryEntry{
		aliases:     auth.credentialAliases,
		provider:    provider,
		override:    override,
		hasOverride: hasOverride,
	}
	aggregate := m.providerRetryAggregates[provider]
	if aggregate == nil {
		aggregate = &providerRequestRetryAggregate{overrideCounts: make(map[int]int)}
		m.providerRetryAggregates[provider] = aggregate
	}
	aggregate.authCount++
	if auth.credentialAliases != nil {
		if aggregate.aliases == nil {
			aggregate.aliases = make(map[string]int)
		}
		for key := range auth.credentialAliases.reverse {
			aggregate.aliases[key]++
		}
	}
	if hasOverride {
		aggregate.overrideCounts[override]++
		if override > aggregate.maxOverride {
			aggregate.maxOverride = override
		}
	} else {
		aggregate.defaultCount++
	}
	if strings.TrimSpace(auth.Prefix) != "" {
		ids := m.providerPrefixedAuthIDs[provider]
		if ids == nil {
			ids = make(map[string]struct{})
			m.providerPrefixedAuthIDs[provider] = ids
		}
		ids[id] = struct{}{}
	}
}

func managementCatalogScalar(value any) (any, bool) {
	switch typed := value.(type) {
	case string:
		return typed, true
	case bool:
		return typed, true
	case int:
		return typed, true
	case int8:
		return typed, true
	case int16:
		return typed, true
	case int32:
		return typed, true
	case int64:
		return typed, true
	case uint:
		return typed, true
	case uint8:
		return typed, true
	case uint16:
		return typed, true
	case uint32:
		return typed, true
	case uint64:
		return typed, true
	case float32:
		return typed, true
	case float64:
		return typed, true
	case json.Number:
		return typed, true
	default:
		return nil, false
	}
}

func managementCatalogErrorCode(value string) string {
	value = strings.TrimSpace(value)
	if value == "" || len(value) > 128 {
		return ""
	}
	for _, char := range value {
		if (char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z') ||
			(char >= '0' && char <= '9') || char == '_' || char == '-' || char == '.' || char == ':' {
			continue
		}
		return ""
	}
	return value
}

func managementAuthCatalogSummary(auth *Auth, planType string) *Auth {
	if auth == nil {
		return nil
	}
	summary := &Auth{
		fillOrderRecord: auth.fillOrderRecord,
		ID:              strings.TrimSpace(auth.ID),
		Index:           strings.TrimSpace(auth.Index),
		Provider:        strings.TrimSpace(auth.Provider),
		FileName:        strings.TrimSpace(auth.FileName),
		Label:           strings.TrimSpace(auth.Label),
		Status:          auth.Status,
		StatusMessage:   "",
		Disabled:        auth.Disabled,
		Unavailable:     auth.Unavailable,
	}
	if strings.TrimSpace(auth.StatusMessage) != "" {
		summary.StatusMessage = "problem"
	}
	for _, key := range managementCatalogAttributeKeys {
		if value := strings.TrimSpace(auth.Attributes[key]); value != "" {
			if summary.Attributes == nil {
				summary.Attributes = make(map[string]string)
			}
			summary.Attributes[key] = value
		}
	}
	for _, key := range managementCatalogMetadataKeys {
		if value, ok := managementCatalogScalar(auth.Metadata[key]); ok {
			if summary.Metadata == nil {
				summary.Metadata = make(map[string]any)
			}
			summary.Metadata[key] = value
		}
	}
	if summary.Metadata == nil && strings.TrimSpace(planType) != "" {
		summary.Metadata = make(map[string]any, 1)
	}
	if summary.Metadata != nil {
		if _, explicit := summary.Metadata["plan_type"]; !explicit && strings.TrimSpace(planType) != "" {
			summary.Metadata["plan_type"] = strings.TrimSpace(planType)
		}
	}
	if auth.LastError != nil {
		summary.LastError = &Error{
			Code:       managementCatalogErrorCode(auth.LastError.Code),
			Retryable:  auth.LastError.Retryable,
			HTTPStatus: auth.LastError.HTTPStatus,
		}
	}
	return summary
}

func (m *Manager) updateManagementAuthCatalogLocked(auth *Auth) {
	if m == nil || auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	m.refreshChatGPTWebImageQuotaCheckLocked(auth, time.Now())
	if m.managementAuthCatalog == nil {
		m.managementAuthCatalog = make(map[string]*Auth)
	}
	id := strings.TrimSpace(auth.ID)
	// A routing alias can change without affecting either catalog projection.
	m.credentialTargets.update(id, auth)
	if index := strings.TrimSpace(auth.Index); index != m.authIndexesByID[id] {
		// A live catalog refresh need not be a full index installation.
		m.credentialTargets.watch(id, "", index)
	}
	next := managementAuthCatalogSummary(auth, m.authPlanTypesByID[id])
	nextUsage := usageAuthInfoLocked(auth, strings.TrimSpace(auth.Index))
	if reflect.DeepEqual(m.managementAuthCatalog[id], next) && m.usageAuthCatalog[id] == nextUsage {
		return
	}
	m.managementAuthCatalog[id] = next
	if m.usageAuthCatalog == nil {
		m.usageAuthCatalog = make(map[string]UsageAuthInfo)
	}
	m.usageAuthCatalog[id] = nextUsage
	m.managementCatalogRevision++
}

func (m *Manager) removeManagementAuthCatalogLocked(id string) {
	if m == nil {
		return
	}
	id = strings.TrimSpace(id)
	if id == "" || m.managementAuthCatalog[id] == nil {
		return
	}
	delete(m.managementAuthCatalog, id)
	delete(m.usageAuthCatalog, id)
	m.managementCatalogRevision++
}

func authBackingPathKey(auth *Auth, cfg *internalconfig.Config) string {
	if auth == nil {
		return ""
	}
	path := ""
	if auth.Attributes != nil {
		path = strings.TrimSpace(auth.Attributes["path"])
	}
	if path == "" {
		path = strings.TrimSpace(auth.FileName)
	}
	if path == "" {
		return ""
	}
	if !filepath.IsAbs(path) && cfg != nil && strings.TrimSpace(cfg.AuthDir) != "" {
		path = filepath.Join(cfg.AuthDir, path)
	}
	return authfileguard.PathIdentity(path)
}

func authManagedFileIndexKeys(auth *Auth) []string {
	if auth == nil {
		return nil
	}
	values := []string{auth.FileName, auth.ID}
	if auth.Attributes != nil {
		values = append(values, auth.Attributes["path"])
	}
	keys := make(map[string]struct{}, len(values)*2)
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		cleaned := filepath.ToSlash(filepath.Clean(value))
		cleaned = strings.TrimPrefix(cleaned, "./")
		if cleaned == "" || cleaned == "." {
			continue
		}
		keys[strings.ToLower(cleaned)] = struct{}{}
		if base := filepath.Base(cleaned); base != "" && base != "." {
			keys[strings.ToLower(filepath.ToSlash(base))] = struct{}{}
		}
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Strings(ordered)
	return ordered
}

func managedFileLookupKey(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return ""
	}
	cleaned := filepath.ToSlash(filepath.Clean(name))
	cleaned = strings.TrimPrefix(cleaned, "./")
	if cleaned == "" || cleaned == "." {
		return ""
	}
	return strings.ToLower(cleaned)
}
