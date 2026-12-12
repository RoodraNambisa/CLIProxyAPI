package synthesizer

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/diff"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (s *ConfigSynthesizer) synthesizeMetaKeys(ctx *SynthesisContext) []*coreauth.Auth {
	cfg := ctx.Config
	now := ctx.Now
	idGen := ctx.IDGenerator

	out := make([]*coreauth.Auth, 0, len(cfg.MetaKey))
	for i := range cfg.MetaKey {
		ck := cfg.MetaKey[i]
		key := strings.TrimSpace(ck.APIKey)
		if key == "" {
			continue
		}
		if ck.BaseURL == "" {
			ck.BaseURL = config.MetaDefaultBaseURL
		}
		prefix := strings.TrimSpace(ck.Prefix)
		id, token := idGen.Next("meta:apikey", key, ck.BaseURL)
		attrs := map[string]string{
			"source":       fmt.Sprintf("config:meta[%s]", token),
			"runtime_only": "true",
			"api_key":      key,
		}
		if ck.Priority != 0 {
			attrs["priority"] = strconv.Itoa(ck.Priority)
		}
		applyConfigCredentialWeight(attrs, ck.Weight)
		if ck.BaseURL != "" {
			attrs["base_url"] = ck.BaseURL
		}

		if hash := diff.ComputeCodexModelsHash(ck.Models); hash != "" {
			attrs["models_hash"] = hash
		}
		addConfigHeadersToAttrs(ck.Headers, attrs)
		proxyURL := strings.TrimSpace(ck.ProxyURL)
		a := &coreauth.Auth{
			ID:         id,
			Provider:   "meta",
			Label:      "meta-apikey",
			Prefix:     prefix,
			Status:     coreauth.StatusActive,
			ProxyURL:   proxyURL,
			Attributes: attrs,
			CreatedAt:  now,
			UpdatedAt:  now,
		}
		applyManagedCredential(a, &ck.APIManagement, ck.Disabled, "meta", i, -1, nil)
		ApplyAuthExcludedModelsMeta(a, cfg, ck.ExcludedModels, "apikey")
		applyConfigCredentialRequestRetry(a, ck.RequestRetry)
		applyConfigRequestScopedErrors(a, ck.RequestScopedErrors)
		out = append(out, a)
	}
	return out
}
