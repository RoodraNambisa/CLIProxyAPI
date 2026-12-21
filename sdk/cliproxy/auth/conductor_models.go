package auth

import (
	"bytes"
	"slices"
	"strings"
	"sync"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func isAPIKeyAuth(auth *Auth) bool {
	if auth == nil {
		return false
	}
	kind, _ := auth.AccountInfo()
	return strings.EqualFold(strings.TrimSpace(kind), "api_key")
}

func isOpenAICompatAPIKeyAuth(auth *Auth) bool {
	if !isAPIKeyAuth(auth) {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "openai-compatibility") {
		return true
	}
	if auth.Attributes == nil {
		return false
	}
	return strings.TrimSpace(auth.Attributes["compat_name"]) != ""
}

func openAICompatProviderKey(auth *Auth) string {
	if auth == nil {
		return ""
	}
	if auth.Attributes != nil {
		if providerKey := strings.TrimSpace(auth.Attributes["provider_key"]); providerKey != "" {
			return strings.ToLower(providerKey)
		}
		if compatName := strings.TrimSpace(auth.Attributes["compat_name"]); compatName != "" {
			return strings.ToLower(compatName)
		}
	}
	return strings.ToLower(strings.TrimSpace(auth.Provider))
}

func openAICompatModelPoolKey(auth *Auth, requestedModel string) string {
	base := strings.TrimSpace(thinking.ParseSuffix(requestedModel).ModelName)
	if base == "" {
		base = strings.TrimSpace(requestedModel)
	}
	return strings.ToLower(strings.TrimSpace(auth.ID)) + "|" + openAICompatProviderKey(auth) + "|" + strings.ToLower(base)
}

// Pool rotation has no dependency on credential mutation or admission.
type modelPoolRotation struct {
	mu      sync.Mutex
	offsets map[string]int
}

func (r *modelPoolRotation) next(key string, size int) int {
	key = strings.TrimSpace(key)
	if key == "" || size <= 1 {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.offsets == nil {
		r.offsets = make(map[string]int)
	}
	offset := r.offsets[key]
	if offset >= 2_147_483_640 {
		offset = 0
	}
	r.offsets[key] = offset + 1
	return offset % size
}

func rotateStrings(values []string, offset int) []string {
	if len(values) <= 1 {
		return values
	}
	if offset <= 0 {
		out := make([]string, len(values))
		copy(out, values)
		return out
	}
	offset = offset % len(values)
	out := make([]string, 0, len(values))
	out = append(out, values[offset:]...)
	out = append(out, values[:offset]...)
	return out
}

func (m *Manager) resolveOpenAICompatUpstreamModelPool(auth *Auth, requestedModel string, snapshots ...*apiKeyModelRoutingSnapshot) []string {
	if m == nil || !isOpenAICompatAPIKeyAuth(auth) {
		return nil
	}
	requestedModel = strings.TrimSpace(requestedModel)
	if requestedModel == "" {
		return nil
	}
	return resolveModelAliasPoolFromConfigModels(requestedModel, openAICompatModels(m.modelRoutingForAttempt(snapshots).config, auth))
}

func openAICompatModels(cfg *internalconfig.Config, auth *Auth) []internalconfig.OpenAICompatibilityModel {
	if cfg == nil {
		return nil
	}
	providerKey := ""
	compatName := ""
	if auth.Attributes != nil {
		providerKey = strings.TrimSpace(auth.Attributes["provider_key"])
		compatName = strings.TrimSpace(auth.Attributes["compat_name"])
	}
	entry := resolveOpenAICompatAuthConfig(cfg, auth, providerKey, compatName, auth.Provider)
	if entry == nil {
		return nil
	}
	return entry.Models
}

func preserveRequestedModelSuffix(requestedModel, resolved string) string {
	return preserveResolvedModelSuffix(resolved, thinking.ParseSuffix(requestedModel))
}

func (m *Manager) executionModelCandidates(auth *Auth, executionRouteModel string, snapshots ...*apiKeyModelRoutingSnapshot) []string {
	return m.modelCandidatesForProtocol(auth, executionRouteModel, false, snapshots...)
}

func (m *Manager) modelCandidatesForProtocol(auth *Auth, executionRouteModel string, projectLive bool, snapshots ...*apiKeyModelRoutingSnapshot) []string {
	routing := m.modelRoutingForAttempt(snapshots)
	requestedModel := rewriteModelForAuth(executionRouteModel, auth)
	requestedModel = m.applyOAuthModelAlias(auth, requestedModel)
	if pool := m.resolveOpenAICompatUpstreamModelPool(auth, requestedModel, routing); len(pool) > 0 {
		// Filter the fresh candidate slice before rotation. A shared alias
		// must never forward chat or a chat retry to a native audio model.
		if !projectLive {
			pool = slices.DeleteFunc(pool, func(id string) bool {
				return registry.IsCodexRealtimeModel(canonicalModelKey(id))
			})
		} else if slices.Contains(pool, OpenAILiveModel) {
			return []string{OpenAILiveModel}
		}
		if len(pool) <= 1 {
			return pool
		}
		offset := m.rotation.next(openAICompatModelPoolKey(auth, requestedModel), len(pool))
		return rotateStrings(pool, offset)
	}
	resolved := m.applyAPIKeyModelAlias(auth, requestedModel, routing)
	if strings.TrimSpace(resolved) == "" {
		resolved = requestedModel
	}
	return []string{resolved}
}

func (m *Manager) selectionModelForAuth(auth *Auth, routeModel string) string {
	requestedModel := rewriteModelForAuth(routeModel, auth)
	if strings.TrimSpace(requestedModel) == "" {
		requestedModel = strings.TrimSpace(routeModel)
	}
	resolvedModel := m.applyOAuthModelAlias(auth, requestedModel)
	if strings.TrimSpace(resolvedModel) == "" {
		resolvedModel = requestedModel
	}
	return resolvedModel
}

func (m *Manager) selectionModelKeyForAuth(auth *Auth, routeModel string) string {
	return canonicalModelKey(m.selectionModelForAuth(auth, routeModel))
}

func (m *Manager) stateModelForExecution(auth *Auth, routeModel, upstreamModel string, pooled bool) string {
	stateModel := executionResultModel(routeModel, upstreamModel, pooled)
	selectionModel := m.selectionModelForAuth(auth, routeModel)
	if canonicalModelKey(selectionModel) == canonicalModelKey(upstreamModel) && strings.TrimSpace(selectionModel) != "" {
		return strings.TrimSpace(upstreamModel)
	}
	return stateModel
}

func executionResultModel(routeModel, upstreamModel string, pooled bool) string {
	if pooled {
		if resolved := strings.TrimSpace(upstreamModel); resolved != "" {
			return resolved
		}
	}
	if requested := strings.TrimSpace(routeModel); requested != "" {
		return requested
	}
	return strings.TrimSpace(upstreamModel)
}

func (m *Manager) filterExecutionModels(auth *Auth, routeModel string, candidates []string, pooled bool) []string {
	if len(candidates) == 0 {
		return nil
	}
	now := time.Now()
	out := make([]string, 0, len(candidates))
	for _, upstreamModel := range candidates {
		stateModel := m.stateModelForExecution(auth, routeModel, upstreamModel, pooled)
		blocked, _, _ := isAuthBlockedForModel(auth, stateModel, now)
		if blocked {
			continue
		}
		out = append(out, upstreamModel)
	}
	return out
}

func (m *Manager) preparedExecutionModels(auth *Auth, routeModel string, opts cliproxyexecutor.Options) ([]string, bool) {
	candidates := m.modelCandidatesForProtocol(auth, effectiveExecutionRouteModel(routeModel, opts), opts.SourceFormat == openAILiveFormat)
	pooled := len(candidates) > 1
	return m.filterExecutionModels(auth, routeModel, candidates, pooled), pooled
}

func (m *Manager) preparedExecutionModelsWithAlias(auth *Auth, routeModel string, opts cliproxyexecutor.Options) ([]string, bool, OAuthModelAliasResult, *apiKeyModelRoutingSnapshot) {
	routing := m.loadAPIKeyModelRouting()
	executionRouteModel := effectiveExecutionRouteModel(routeModel, opts)
	candidates := m.executionModelCandidates(auth, executionRouteModel, routing)
	pooled := len(candidates) > 1
	models := m.filterExecutionModels(auth, routeModel, candidates, pooled)
	return models, pooled, m.resolveExecutionAliasResult(auth, executionRouteModel, routing), routing
}

func (m *Manager) resolveExecutionAliasResult(auth *Auth, executionRouteModel string, snapshots ...*apiKeyModelRoutingSnapshot) OAuthModelAliasResult {
	requestedModel := rewriteModelForAuth(executionRouteModel, auth)
	if isAPIKeyAuth(auth) {
		return m.resolveAPIKeyModelAliasWithResult(auth, requestedModel, snapshots...)
	}
	return m.applyOAuthModelAliasWithResult(auth, requestedModel)
}

func (m *Manager) prepareExecutionModels(auth *Auth, routeModel string, opts cliproxyexecutor.Options) []string {
	models, _ := m.preparedExecutionModels(auth, routeModel, opts)
	return models
}

func rewriteForceMappedResponse(resp *cliproxyexecutor.Response, aliasResult OAuthModelAliasResult) {
	if resp == nil || !aliasResult.ForceMapping || strings.TrimSpace(aliasResult.OriginalAlias) == "" {
		return
	}
	resp.Payload = rewriteModelInResponse(resp.Payload, aliasResult.OriginalAlias)
}

func rewriteForceMappedStreamChunk(rewriter *StreamRewriter, payload []byte) []byte {
	if rewriter == nil || len(payload) == 0 {
		return payload
	}
	rewritten := rewriter.RewriteChunk(payload)
	if len(rewritten) > 0 {
		return rewritten
	}
	if len(rewriter.pendingBuf) > 0 {
		return nil
	}
	if bytes.Contains(payload, []byte("data:")) {
		if lineWise := rewriteSSEPayloadLinesWithOptions(payload, rewriter.options); len(lineWise) > 0 {
			return lineWise
		}
	}
	return payload
}

func finishForceMappedStreamChunks(rewriter *StreamRewriter) []byte {
	if rewriter == nil {
		return nil
	}
	return rewriter.Finish()
}
