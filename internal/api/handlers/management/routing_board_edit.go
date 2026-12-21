package management

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type routingBatch struct {
	Kind    string                   `json:"kind"`
	Changes []coreauth.RoutingChange `json:"changes"`
}
type routingWriteResult struct {
	Index  string `json:"auth_index"`
	Status int    `json:"status"`
	Code   string `json:"code,omitempty"`
}

// ChangeRoutingCredentials checks every revision up front. Config-backed entries
// share one transaction. Independent files report the outcome of each write.
func (h *Handler) ChangeRoutingCredentials(c *gin.Context) {
	var batch routingBatch
	if !decodeRoutingRequest(c, &batch) {
		return
	}
	op := h.credentialOperation()
	owner := op.owner
	if owner.manager == nil || h.sentinelOnly {
		routingBoardError(c, 503, "unavailable", "Routing is unavailable on this instance.")
		return
	}
	if _, err := coreauth.ValidateRoutingChanges(batch.Changes); err != nil || len(batch.Changes) == 0 || (batch.Kind != "api" && batch.Kind != "file") {
		routingBoardError(c, 400, "invalid_changes", "Supply 1 to 200 unique changes of the same kind.")
		return
	}
	targets := make([]*coreauth.Auth, 0, len(batch.Changes))
	for _, edit := range batch.Changes {
		target, unique := owner.manager.RoutingTarget(edit.Index)
		if !unique || coreauth.RoutingRevision(target) != edit.Revision || (target.Attributes["config_id"] != "") != (batch.Kind == "api") {
			routingBoardError(c, 409, "changed", "A credential changed. Refresh and review the changes.")
			return
		}
		if edit.Weight != nil && !coreauth.RoutingWeightEditable(target) {
			routingBoardError(c, 400, "unsupported_change", "Weight requires a key-backed channel.")
			return
		}
		if batch.Kind == "file" {
			name, ok := h.credentialFiles().managedAuthBackingFileName(target)
			if !ok || !isTopLevelManagedAuthName(name) || isRuntimeOnlyAuth(target) {
				routingBoardError(c, 409, "read_only", "The selected credential is read-only.")
				return
			}
			current, status, _ := op.resolveAuthFileFieldPatchTarget(name)
			if status != http.StatusOK || current == nil || current.ID != target.ID {
				routingBoardError(c, 409, "changed", "A file is no longer available for editing.")
				return
			}
		}
		targets = append(targets, target)
	}
	if batch.Kind == "api" {
		h.changeAPIChannelRoutes(c, batch.Changes, targets, owner)
		return
	}
	status := http.StatusOK
	results := make([]routingWriteResult, 0, len(targets))
	for i, edit := range batch.Changes {
		if c.Request.Context().Err() != nil {
			return
		}
		fields := authFileFieldValues{routingOwner: owner, routingRevision: edit.Revision, priority: edit.Priority, prioritySet: edit.Priority != nil, weight: edit.Weight, weightSet: edit.Weight != nil}
		_, result, _ := op.updateAuthFileFields(c.Request.Context(), targets[i], fields)
		row := routingWriteResult{Index: edit.Index, Status: result}
		if result != http.StatusOK {
			status = http.StatusMultiStatus
			row.Code = "routing_write_failed"
			if result == 409 || result == 404 {
				row.Code = "routing_changed"
			}
		}
		results = append(results, row)
	}
	c.JSON(status, gin.H{"items": results})
}

func (h *Handler) changeAPIChannelRoutes(c *gin.Context, changes []coreauth.RoutingChange, targets []*coreauth.Auth, owner routingOwner) {
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	if h.credentialResources().routing.generation.Load() != owner.generation {
		routingBoardError(c, 409, "changed", "The credential manager changed.")
		return
	}
	cfg, err := config.Clone(h.settings.draft)
	if err != nil || cfg == nil {
		routingBoardError(c, 500, "config", "Unable to prepare configuration.")
		return
	}
	cfg.IndexAPICredentials()
	for i, edit := range changes {
		ref, ok := cfg.APICredentialByID(targets[i].Attributes["config_id"])
		if !ok || ref.IsParent() || ref.Revision() != edit.Revision {
			routingBoardError(c, 409, "changed", "Channel settings changed. Refresh and review the changes.")
			return
		}
		if !updateChannelRoute(ref, edit) {
			routingBoardError(c, 400, "unsupported_change", "This channel does not support the requested fields.")
			return
		}
	}
	if cfg.ValidateAPICredentials() != nil {
		routingBoardError(c, 400, "invalid_changes", "Invalid channel routing configuration.")
		return
	}
	previous := h.settings.draft
	h.settings.draft = cfg
	if !h.persistLocked(c) {
		h.settings.draft = previous
	}
}

// Update fields directly. A JSON round trip could drop an omitted secret,
// a provider-specific extension, or explicit zero on an unrelated setting.
func updateChannelRoute(ref config.APICredentialRef, edit coreauth.RoutingChange) bool {
	assign := func(priority *int, weight **int) {
		if edit.Priority != nil {
			*priority = *edit.Priority
		}
		if edit.Weight != nil {
			*weight = edit.Weight
		}
	}
	switch v := ref.Value.(type) {
	case *config.CodexKey:
		assign(&v.Priority, &v.Weight)
	case *config.ClaudeKey:
		assign(&v.Priority, &v.Weight)
	case *config.GeminiKey:
		assign(&v.Priority, &v.Weight)
	case *config.VertexCompatKey:
		assign(&v.Priority, &v.Weight)
	case *config.OpenAICompatibilityAPIKey:
		if edit.Priority != nil {
			v.Priority = edit.Priority
		}
		if edit.Weight != nil {
			v.Weight = edit.Weight
		}
	case *config.OpenAICompatibility:
		if edit.Weight != nil || edit.Priority == nil {
			return false
		}
		v.Priority = *edit.Priority
	default:
		return false
	}
	return true
}
