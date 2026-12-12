package management

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// The zero value leaves the setting unchanged. JSON null restores inheritance.
type codexImageGenerationPatch struct {
	set   bool
	value *config.DisableImageGenerationMode
}

func (p *codexImageGenerationPatch) UnmarshalJSON(raw []byte) error {
	if p.set {
		return errors.New("duplicate disable-image-generation setting")
	}
	p.set = true
	return json.Unmarshal(raw, &p.value)
}

func (p codexImageGenerationPatch) apply(a *coreauth.Auth) {
	if !p.set {
		return
	}
	delete(a.Metadata, coreauth.CodexImageGenerationAttributeKey)
	delete(a.Metadata, coreauth.CodexImageGenerationField)
	if p.value != nil {
		v, _ := p.value.MarshalYAML()
		a.Metadata[coreauth.CodexImageGenerationField] = v
	}
	_ = coreauth.ApplyCodexImageGenerationMetadata(a)
}

func applyCodexImageGenerationSummary(entry gin.H, a *coreauth.Auth) {
	if a == nil || !strings.EqualFold(strings.TrimSpace(a.Provider), "codex") {
		return
	}
	if mode := coreauth.CodexCredentialImageGeneration(nil, a); mode != "" {
		entry[coreauth.CodexImageGenerationField] = mode
	}
	capabilities, _ := entry["capabilities"].(gin.H)
	if capabilities == nil {
		capabilities = gin.H{}
		entry["capabilities"] = capabilities
	}
	capabilities["disable_image_generation"] = true
}
