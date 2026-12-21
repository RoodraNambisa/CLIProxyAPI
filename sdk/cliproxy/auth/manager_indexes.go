package auth

import (
	"encoding/json"
	"reflect"
	"strings"
	"time"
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

func managementCatalogScalar(value any) (any, bool) {
	switch value.(type) {
	case string, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, json.Number:
		return value, true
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

func (d *credentialDirectory) updateManagementAuthCatalogLocked(auth *Auth) {
	if d == nil || auth == nil {
		return
	}
	d.indexes.updateViews(auth, d.sessionCleanupPendingLocked(auth.ID))
}

func (idx *credentialIndexes) updateViews(auth *Auth, cleaning bool) {
	if idx == nil || auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	idx.images.refresh(auth, time.Now(), cleaning)
	if idx.management == nil {
		idx.management = make(map[string]*Auth)
	}
	id := strings.TrimSpace(auth.ID)
	// A routing alias can change without affecting either catalog projection.
	idx.targets.update(id, auth)
	if index := strings.TrimSpace(auth.Index); index != idx.byID[id] {
		// A live catalog refresh need not be a full index installation.
		idx.targets.watch(id, "", index)
	}
	next := managementAuthCatalogSummary(auth, idx.plans[id])
	nextUsage := usageAuthInfoLocked(auth, strings.TrimSpace(auth.Index))
	if reflect.DeepEqual(idx.management[id], next) && idx.usage[id] == nextUsage {
		return
	}
	idx.management[id] = next
	if idx.usage == nil {
		idx.usage = make(map[string]UsageAuthInfo)
	}
	idx.usage[id] = nextUsage
	idx.revision++
}

func (idx *credentialIndexes) removeViews(id string) {
	if idx == nil {
		return
	}
	id = strings.TrimSpace(id)
	if id == "" || idx.management[id] == nil {
		return
	}
	delete(idx.management, id)
	delete(idx.usage, id)
	idx.revision++
}
