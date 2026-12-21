package management

import (
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
)

// GetAuthFileModels returns the models supported by a specific auth file
func (h *Handler) GetAuthFileModels(c *gin.Context) {
	name := c.Query("name")
	if name == "" {
		c.JSON(400, gin.H{"error": "name is required"})
		return
	}
	op := h.credentialOperation()
	if op.rejectRetiredGeminiCLIAuthFileOperation(c, name) {
		return
	}

	manager := op.owner.manager

	var authID string
	auth := h.findManagedAuthWithManager(name, manager)
	if auth != nil {
		authID = auth.ID
	}

	if authID == "" {
		if exists, errPresence := h.managedAuthFileExists(name); errPresence != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": errPresence.Error()})
			return
		} else if exists {
			c.JSON(http.StatusOK, gin.H{"models": []gin.H{}})
			return
		}
		authID = name
	}

	// Get models from registry
	reg := registry.GetGlobalRegistry()
	models := reg.GetSelectableModelsForClient(authID)

	result := make([]gin.H, 0, len(models))
	now := time.Now()
	var chatGPTWebCredential *chatgptwebauth.Credential
	var chatGPTWebAccountInfo *chatgptwebauth.AccountInfoAuthRuntimeState
	chatGPTWebAuth := auth != nil && strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider)
	if chatGPTWebAuth {
		chatGPTWebCredential, _ = chatgptwebauth.ParseCredential(auth.Metadata)
		if controller, ok := chatGPTWebAccountInfoControllerForManager(manager); ok {
			state := controller.AccountInfoAuthState(auth.ID)
			chatGPTWebAccountInfo = &state
		}
	}
	var xaiProvenance map[string][]string
	cfg := h.currentConfig()
	if auth != nil && strings.EqualFold(auth.Provider, "xai") {
		xaiProvenance = helps.XAIModelCatalogProvenance(auth, cfg)
	}
	for _, m := range models {
		entry := gin.H{
			"id": m.ID,
		}
		if m.SupportsDecisions {
			entry["supports_decisions"] = true
		}
		if m.UpstreamID != "" {
			entry["upstream_id"] = m.UpstreamID
		}
		if m.DisplayName != "" {
			entry["display_name"] = m.DisplayName
		}
		if m.Type != "" {
			entry["type"] = m.Type
		}
		if m.OwnedBy != "" {
			entry["owned_by"] = m.OwnedBy
		}
		if xaiProvenance != nil {
			modelID := m.UpstreamID
			if modelID == "" {
				modelID = m.ID
			}
			entry["catalog_sources"] = xaiProvenance[modelID]
			if route, err := helps.ResolveXAIModelUpstream(auth, cfg, modelID); err == nil {
				entry["upstream_url"], entry["upstream_source"] = route.BaseURL, route.Source
				entry["websocket_upstream_url"], _ = helps.XAIModelAPIOnlyBaseURL(auth, cfg, modelID)
			} else {
				entry["routing_error"] = err.Error()
			}
		}
		modelIDs := []string{m.ID, m.UpstreamID, trimModelsPrefix(m.Name)}
		status := modelCooldownForAuth(auth, now, modelIDs...)
		if chatGPTWebAuth {
			imageQuotaModel := containsChatGPTWebImageModel(modelIDs)
			if imageQuotaModel {
				entry["image_quota_model"] = true
			}
			status = chatGPTWebImageModelCooldownStatus(auth, chatGPTWebCredential, chatGPTWebAccountInfo, now, modelIDs...)
			if chatGPTWebCredential != nil && imageQuotaModel {
				entry["quota_state"] = string(chatGPTWebCredential.QuotaState)
				entry["quota_stale"] = chatGPTWebCredential.QuotaStale
				if chatGPTWebCredential.ImageQuotaRemaining != nil {
					entry["image_quota_remaining"] = *chatGPTWebCredential.ImageQuotaRemaining
				}
				if resetAt, ok := parseLastRefreshValue(chatGPTWebCredential.ImageQuotaResetAt); ok {
					entry["image_quota_reset_at"] = resetAt
				}
			}
		}
		applyModelCooldownStatus(entry, status)
		result = append(result, entry)
	}

	c.JSON(200, gin.H{"models": result})
}
