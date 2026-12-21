package management

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialedit"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

func providerCredentialValues(value any) map[string]any {
	b, _ := json.Marshal(value)
	out := map[string]any{}
	_ = json.Unmarshal(b, &out)
	_, hasKey := out["api-key"]
	out["has_api_key"] = hasKey && out["api-key"] != ""
	delete(out, "api-key")
	delete(out, "api-key-entries")
	delete(out, "credential-id")
	delete(out, "credential-runtime-id")
	delete(out, "credential-index")
	delete(out, "fill-order-scope")
	if proxy, ok := out["proxy-url"].(string); ok {
		out["proxy-url"] = proxyutil.MaskProxyURL(proxy)
	}
	return out
}

func (h *Handler) GetProviderCredential(c *gin.Context) {
	ref, ok := credentialedit.Find(h.currentConfig(), c.Param("id"))
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": "API credential not found"})
		return
	}
	result := gin.H{"id": ref.Management.CredentialID, "kind": ref.Kind, "revision": ref.Revision(), "values": providerCredentialValues(ref.Value), "is_parent": ref.IsParent()}
	if ref.Kind == "codex" || ref.Kind == "openai" {
		result["capabilities"] = gin.H{"disable_image_generation": ref.Kind == "codex", "service_tier_policy": true}
	}
	if ref.Parent != nil && ref.KeyPosition >= 0 {
		result["parent"] = providerCredentialValues(ref.Parent)
		result["parent_id"] = ref.Parent.CredentialID
	}
	if ref.IsParent() {
		children := make([]gin.H, 0, len(ref.Parent.APIKeyEntries))
		for i, key := range ref.Parent.APIKeyEntries {
			name := key.ChannelName
			if name == "" {
				name = fmt.Sprintf("Key %d", i+1)
			}
			children = append(children, gin.H{"id": key.CredentialID, "name": name, "disabled": key.Disabled})
		}
		result["keys"] = children
	}
	c.JSON(http.StatusOK, result)
}

func (h *Handler) PatchProviderCredential(c *gin.Context) {
	h.writeProviderCredential(c, credentialedit.Patch)
}
func (h *Handler) DeleteProviderCredential(c *gin.Context) {
	h.writeProviderCredential(c, credentialedit.Delete)
}
func (h *Handler) CreateProviderCredential(c *gin.Context) {
	h.writeProviderCredential(c, credentialedit.Create)
}

func (h *Handler) writeProviderCredential(c *gin.Context, op credentialedit.Operation) {
	var body credentialedit.Mutation
	err := c.ShouldBindJSON(&body)
	if op == credentialedit.Create {
		if err != nil || body.Values == nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "kind and values are required"})
			return
		}
	} else if err != nil || body.Revision == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "revision is required"})
		return
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	candidate, err := config.Clone(h.settings.draft)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "unable to snapshot configuration"})
		return
	}
	created, err := credentialedit.Apply(candidate, op, c.Param("id"), body)
	if err != nil {
		status := http.StatusBadRequest
		switch {
		case errors.Is(err, credentialedit.ErrNotFound):
			status = http.StatusNotFound
		case errors.Is(err, credentialedit.ErrChanged), errors.Is(err, credentialedit.ErrParentChanged):
			status = http.StatusConflict
		case errors.Is(err, credentialedit.ErrInvalidDraft):
			status = http.StatusInternalServerError
		}
		c.JSON(status, gin.H{"error": err.Error()})
		return
	}
	if err := validateConfigDraft(candidate); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	var prepared func(*config.Config) bool
	if created != "" {
		prepared = func(cfg *config.Config) bool {
			ref, ok := credentialedit.Find(cfg, created)
			if !ok {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "unable to locate prepared credential"})
				return false
			}
			c.Set(managementResponseFieldsKey, gin.H{"id": created, "revision": ref.Revision()})
			return true
		}
	}
	h.commitConfigCandidateLocked(c, candidate, nil, prepared)
}
