package synthesizer

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func applyManagedCredential(a *coreauth.Auth, m *config.APIManagement, disabled bool, kind string, position, keyPosition int, parent *config.OpenAICompatibility) {
	if a == nil || m == nil {
		return
	}
	if m.CredentialID != "" {
		a.ID = m.CredentialID
		a.Attributes["source"] = fmt.Sprintf("config:%s[%s]", kind, m.CredentialID)
	}
	if m.RuntimeID != "" {
		a.ID = m.RuntimeID
	}
	a.Attributes["config_id"] = m.CredentialID
	if m.CredentialID == "" {
		a.Attributes["config_id"] = a.ID
	}
	a.Attributes["config_kind"] = kind
	pool := m.ConnectionPool
	if pool == nil && parent != nil {
		pool = parent.ConnectionPool
	}
	if pool != nil {
		idle, count, err := pool.Settings()
		if err == nil {
			a.Attributes[config.APIConnectionPoolAttribute] = strconv.Itoa(count) + ":" + strconv.FormatInt(int64(idle), 10)
		}
	}
	a.Attributes["config_slot"] = fmt.Sprintf("%s:%d:%d", kind, position, keyPosition)
	if m.CredentialIndex != "" {
		a.Attributes["config_usage_index"] = m.CredentialIndex
	}
	if m.FillOrderScope != "" {
		a.Attributes["config_fill_scope"] = m.FillOrderScope
	}
	if m.ChannelName != "" {
		a.Label = m.ChannelName
	}
	if m.ModelsMode != "" {
		a.Attributes["config_models_mode"] = m.ModelsMode
	}
	if parent != nil {
		a.Attributes["config_parent_id"] = parent.CredentialID
		a.Attributes["config_parent_disabled"] = strconv.FormatBool(parent.Disabled)
		a.Attributes["config_parent_name"] = parent.ChannelName
		if parent.ChannelName == "" {
			a.Attributes["config_parent_name"] = parent.Name
		}
		if m.ChannelName == "" {
			a.Label = a.Attributes["config_parent_name"] + " / " + strconv.Itoa(keyPosition+1)
		}
		if m.ModelsMode == "" {
			a.Attributes["config_models_mode"] = parent.ModelsMode
		}
	}
	if disabled {
		a.Disabled = true
		a.Status = coreauth.StatusDisabled
	}
}

// PrepareManagedCredentials must run on an unpublished configuration candidate.
// It captures the legacy IDs before a key or endpoint is changed.
func PrepareManagedCredentials(cfg *config.Config) (bool, error) {
	if cfg == nil {
		return false, nil
	}
	auths, err := NewConfigSynthesizer().Synthesize(&SynthesisContext{Config: cfg, Now: time.Now(), IDGenerator: NewStableIDGenerator()})
	if err != nil {
		return false, err
	}
	bySlot := make(map[string]*coreauth.Auth, len(auths))
	for _, a := range auths {
		bySlot[a.Attributes["config_slot"]] = a
	}
	changed := false
	completeInactive := false
	for _, r := range cfg.APICredentialRefs() {
		m := r.Management
		a := bySlot[fmt.Sprintf("%s:%d:%d", r.Kind, r.Position, r.KeyPosition)]
		if m.CredentialID == "" {
			if a != nil {
				m.CredentialID = a.ID
				if strings.ContainsAny(a.ID, "/\\") {
					m.CredentialID = "api-credential:" + uuid.NewString()
					m.RuntimeID = a.ID
				}
			} else {
				m.CredentialID = "api-channel:" + uuid.NewString()
			}
			changed = true
		}
		if a == nil {
			if r.Kind == "openai" && r.KeyPosition >= 0 {
				completeInactive = true
			}
			continue
		}
		if m.CredentialIndex == "" {
			m.CredentialIndex = a.EnsureIndex()
			changed = true
		}
		if m.FillOrderScope == "" {
			base := strings.TrimRight(a.Attributes["base_url"], "/")
			if a.Provider == "codex" {
				base = coreauth.ResolveCodexUpstream(a, cfg).BaseURL
			}
			sum := sha256.Sum256([]byte(strings.ToLower(strings.TrimSpace(a.Provider)) + "\x00" + base))
			m.FillOrderScope = hex.EncodeToString(sum[:])
			changed = true
		}
	}
	if completeInactive {
		_, err := PrepareManagedCredentials(cfg)
		if err != nil {
			return changed, err
		}
	}
	cfg.IndexAPICredentials()
	return changed, cfg.ValidateAPICredentials()
}

// The model list is public presentation data. Project only these fields;
// serializing an effective channel here also serializes all sibling keys.
type managedModelList struct {
	names string
	count string
}

func managedModels[T interface {
	GetAlias() string
	GetName() string
}](models []T) managedModelList {
	names := make([]string, len(models))
	for i := range models {
		name := models[i].GetAlias()
		if name == "" {
			name = models[i].GetName()
		}
		names[i] = name
	}
	data, _ := json.Marshal(names)
	return managedModelList{names: string(data), count: strconv.Itoa(len(names))}
}

func projectModels(ref config.APICredentialRef, inherited map[*config.OpenAICompatibility]managedModelList) managedModelList {
	switch v := ref.Value.(type) {
	case *config.ClaudeKey:
		return managedModels(v.Models)
	case *config.GeminiKey:
		return managedModels(v.Models)
	case *config.CodexKey:
		return managedModels(v.Models)
	case *config.VertexCompatKey:
		return managedModels(v.Models)
	case *config.OpenAICompatibilityAPIKey:
		if v.Models != nil {
			return managedModels(*v.Models)
		}
	}
	if parent := ref.Parent; parent != nil {
		if list, ok := inherited[parent]; ok {
			return list
		}
		list := managedModels(parent.Models)
		inherited[parent] = list
		return list
	}
	return managedModelList{names: "[]", count: "0"}
}

func finalizeManagedCredentials(cfg *config.Config, auths []*coreauth.Auth) {
	var revisions config.APIRevisionBatch
	inherited := make(map[*config.OpenAICompatibility]managedModelList)
	refs := make(map[string]config.APICredentialRef)
	for _, r := range cfg.APICredentialRefs() {
		refs[fmt.Sprintf("%s:%d:%d", r.Kind, r.Position, r.KeyPosition)] = r
	}
	for _, a := range auths {
		r, ok := refs[a.Attributes["config_slot"]]
		if !ok {
			continue
		}
		a.Attributes["config_revision"] = revisions.Revision(r)
		s := r.TierSettings()
		if config.ExplicitServiceTierPolicy(s.ServiceTierPolicy) {
			a.Attributes["config_tier_policy"] = s.ServiceTierPolicy
		}
		if len(s.ServiceTierModels) > 0 {
			a.Attributes["config_tier_models_count"] = strconv.Itoa(len(s.ServiceTierModels))
		}
		// Unmanaged SDK configurations may not have durable IDs yet.
		if r.Management.CredentialID == "" {
			a.SetUnmanagedServiceTiers(r)
		}
		list := projectModels(r, inherited)
		a.Attributes["config_models"] = list.names
		a.Attributes["config_models_count"] = list.count
	}
}

// PrepareManagedCredentialsWithPrevious carries durable metadata through legacy
// configuration editors before assigning identities to newly added entries.
func PrepareManagedCredentialsWithPrevious(cfg, previous *config.Config) (bool, error) {
	refs := cfg.APICredentialRefs()
	before := make([]config.APIManagement, len(refs))
	for i, ref := range refs {
		before[i] = *ref.Management
	}
	config.RetainAPIManagement(cfg, previous)
	changed, err := PrepareManagedCredentials(cfg)
	if err != nil {
		return changed, err
	}
	for i, ref := range refs {
		changed = changed || before[i] != *ref.Management
	}
	return changed, nil
}
