package helps

import (
	"context"
	"net/http"
	"slices"
	"strconv"
	"strings"

	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexstate"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

type stateProbeKey struct{}
type stateCaptureKey struct{}
type codexStateDiagnosticKey struct{}
type codexStateDiagnostic struct {
	mode, value string
	observe     func(string, string)
}

// WithCodexStateDiagnostic applies temporary management-test options after normal header guards.
func WithCodexStateDiagnostic(ctx context.Context, mode, value string, observe func(string, string)) context.Context {
	return context.WithValue(ctx, codexStateDiagnosticKey{}, &codexStateDiagnostic{mode, value, observe})
}

func WithStateCapture(ctx context.Context, capture *codexstate.Result) context.Context {
	return context.WithValue(WithStateProbe(ctx), stateCaptureKey{}, capture)
}
func CaptureStateCompletion(ctx context.Context, headers http.Header, data []byte) {
	capture, _ := ctx.Value(stateCaptureKey{}).(*codexstate.Result)
	if capture == nil {
		return
	}
	root := gjson.GetBytes(data, "response")
	capture.Completed = root.Get("status").String() == "completed"
	capture.State = headers.Get("X-Codex-Turn-State")
	capture.Status = 200
	capture.Model = root.Get("model").String()
	capture.Tokens = root.Get("usage.total_tokens").Int()
	for _, item := range root.Get("output").Array() {
		if item.Get("type").String() == "message" {
			for _, content := range item.Get("content").Array() {
				if content.Get("type").String() == "output_text" {
					capture.Answer += content.Get("text").String()
				}
			}
		}
	}
}

func WithStateProbe(ctx context.Context) context.Context {
	return context.WithValue(ctx, stateProbeKey{}, true)
}
func IsStateProbe(ctx context.Context) bool { return ctx != nil && ctx.Value(stateProbeKey{}) == true }

func StateCredential(a *auth.Auth, model string) codexstate.Credential {
	if a == nil {
		return codexstate.Credential{}
	}
	owner := codexauth.EffectiveRequestAccountID(a.Metadata)
	if owner == "" {
		owner = a.ID
	}
	plan := strings.TrimSpace(a.Attributes["plan_type"])
	if plan == "" {
		plan = codexauth.EffectivePlanType(a.Metadata)
	}
	c := codexstate.Credential{ID: a.ID, Name: a.FileName, Owner: owner, Instance: a.RuntimeInstanceID(), Model: thinking.ParseSuffix(model).ModelName, Plan: config.NormalizeCodexStatePlanType(plan), ShortID: a.Index, Priority: StateCredentialPriority(a)}
	if c.Model != "" {
		for _, info := range a.ModelCatalog().GetModelsForClient(a.ID) {
			if info == nil {
				continue
			}
			upstream := info.UpstreamID
			if upstream == "" {
				upstream = info.ID
			}
			if thinking.ParseSuffix(upstream).ModelName == c.Model {
				c.Aliases = append(c.Aliases, thinking.ParseSuffix(info.ID).ModelName)
			}
		}
	}
	return c
}

// StateCredentialAvailable validates a live Codex OAuth credential independently of automatic scope.
func StateCredentialAvailable(a *auth.Auth) bool {
	return a != nil && !a.Disabled && a.Status != auth.StatusDisabled && !a.RuntimeInstanceRetired() && a.ExecutionProvider() == "codex" && a.Attributes["api_key"] == ""
}

// ManagedStateCredentialEligible checks credential scope without requiring a registered model.
func ManagedStateCredentialEligible(cfg *config.Config, a *auth.Auth) bool {
	if cfg == nil || !cfg.Codex.StateOverride.Enabled || !StateCredentialAvailable(a) {
		return false
	}
	c := cfg.Codex.StateOverride
	if c.Rules != nil {
		return c.MatchesCredential(StateCredential(a, "").Scope())
	}
	if slices.Contains(c.ExcludedCredentials, a.ID) || slices.Contains(c.ExcludedCredentials, a.Index) || slices.Contains(c.ExcludedCredentials, a.FileName) {
		return false
	}
	priority := StateCredentialPriority(a)
	included := slices.Contains(c.IncludedCredentials, a.ID) || slices.Contains(c.IncludedCredentials, a.Index) || slices.Contains(c.IncludedCredentials, a.FileName)
	// Explicit credentials extend the priority scope. Empty selectors preserve all-credential scope.
	if (len(c.Priorities) > 0 || len(c.IncludedCredentials) > 0) && !included && !slices.Contains(c.Priorities, priority) {
		return false
	}
	return true
}

// ManagedStateModels uses the credential's registered catalog, including exclusions.
func ManagedStateModels(cfg *config.Config, a *auth.Auth) []codexstate.Credential {
	if !ManagedStateCredentialEligible(cfg, a) {
		return nil
	}
	c := cfg.Codex.StateOverride
	result := []codexstate.Credential{}
	seen := map[string]bool{}
	for _, info := range a.ModelCatalog().GetModelsForClient(a.ID) {
		if info == nil {
			continue
		}
		model := info.UpstreamID
		if model == "" {
			model = info.ID
		}
		model = thinking.ParseSuffix(model).ModelName
		if !StateTextModel(model) {
			continue
		}
		if len(info.SupportedOutputModalities) > 0 {
			text := false
			for _, v := range info.SupportedOutputModalities {
				text = text || strings.EqualFold(v, "text")
			}
			if !text {
				continue
			}
		}
		if c.Rules == nil && len(c.Models) > 0 && !slices.Contains(c.Models, model) && !slices.Contains(c.Models, info.ID) {
			continue
		}
		if seen[model] {
			continue
		}
		seen[model] = true
		item := StateCredential(a, model)
		item.Route = info.ID
		if c.Rules != nil {
			if _, _, ok := c.PolicyFor(item.Scope()); !ok {
				continue
			}
		}
		result = append(result, item)
	}
	return result
}

// StateTextModel excludes non-text protocols from both managed and manual acquisition.
func StateTextModel(model string) bool {
	model = strings.ToLower(strings.TrimSpace(model))
	if model == "" {
		return false
	}
	for _, kind := range []string{"image", "audio", "video", "realtime", "search"} {
		if strings.Contains(model, kind) {
			return false
		}
	}
	return true
}

// StateCredentialPriority shares the effective default-zero priority with option discovery.
func StateCredentialPriority(a *auth.Auth) int {
	if a == nil {
		return 0
	}
	if p := a.Attributes["priority"]; p != "" {
		value, _ := strconv.Atoi(p)
		return value
	}
	switch p := a.Metadata["priority"].(type) {
	case int:
		return p
	case float64:
		return int(p)
	case string:
		value, _ := strconv.Atoi(p)
		return value
	}
	return 0
}

type stateUnavailableError struct {
	body   string
	status int
}

func (e stateUnavailableError) Error() string { return e.body }
func (e stateUnavailableError) StatusCode() int {
	if e.status != 0 {
		return e.status
	}
	return http.StatusTooManyRequests
}
func (stateUnavailableError) SkipAuthResult() bool        { return true }
func (stateUnavailableError) RetryOtherAuth() bool        { return true }
func (stateUnavailableError) PreserveErrorResponse() bool { return true }

// ApplyManagedState runs after client headers and account guards. It never changes session IDs.
func ApplyManagedState(ctx context.Context, cfg *config.Config, a *auth.Auth, model string, headers http.Header, targetURLs ...string) (err error) {
	if guard := core.ResponseGuardConfigFromContext(ctx); cfg != nil && guard != nil {
		copy := *cfg
		copy.Codex.ResponseGuard = *guard
		cfg = &copy
	}
	if ctx == nil {
		ctx = context.Background()
	}
	diagnostic, _ := ctx.Value(codexStateDiagnosticKey{}).(*codexStateDiagnostic)
	targetRespectsState := sdkaccess.CredentialTargetRespectsStatePolicy(ctx)
	if diagnostic == nil && sdkaccess.CredentialTargetAuthID(ctx) != "" && !targetRespectsState {
		diagnostic = &codexStateDiagnostic{mode: "auto"}
	}
	request := managedStateRequest{state: a.CodexState(), headers: headers, source: "none", targetRespectsState: targetRespectsState}
	if headers.Get("X-Codex-Turn-State") != "" {
		request.source = "configured"
	}
	if diagnostic != nil {
		request.mode = diagnostic.mode
		if diagnostic.observe != nil {
			defer func() {
				value := headers.Get("X-Codex-Turn-State")
				if err != nil {
					value = ""
				}
				diagnostic.observe(request.source, value)
			}()
		}
	}
	var targetURL string
	if len(targetURLs) > 0 {
		targetURL = targetURLs[0]
	} else {
		targetURL = ResolveCodexUpstream(a, cfg).BaseURL + "/responses"
	}
	if IsStateProbe(ctx) {
		request.source = "none"
		return applyStateProbeHeaders(ctx, headers, targetURL)
	}
	if handled, errCookie := applyCookieDiagnostic(ctx, cfg, a, model, headers, targetURL); handled {
		request.source = "cookie"
		return errCookie
	}
	switch request.mode {
	case "auto", "none":
		request.setState("")
		request.source = "none"
	case "custom":
		request.setState(diagnostic.value)
		request.source = "custom"
		return nil
	case "acquired":
		return request.applyAcquired(ctx, cfg, a, model)
	}
	if cfg == nil || !cfg.Codex.StateOverride.Enabled {
		return request.missingManaged()
	}
	c := StateCredential(a, model)
	if !request.inScope(cfg, a, c) {
		return request.missingManaged()
	}
	resolved := managedStatePolicy(cfg, c)
	if resolved.CookieOnly() {
		return request.applyCookie(ctx, cfg, c, targetURL, resolved)
	}
	if request.mode == "none" {
		return nil
	}
	if cfg.Codex.ResolvedTurnStatePolicy() == config.CodexTurnStatePolicyStrip {
		return request.missingManaged()
	}
	return request.applyState(ctx, a, c, resolved)
}

// ObserveManagedStateCompletion counts only requests that actually sent a managed value.
func ObserveManagedStateCompletion(ctx context.Context, a *auth.Auth, model string, headers http.Header) {
	if !IsStateProbe(ctx) && headers.Get("X-Codex-Turn-State") != "" {
		manager := a.CodexState().Managed
		if ctx != nil {
			if diagnostic, _ := ctx.Value(codexStateDiagnosticKey{}).(*codexStateDiagnostic); diagnostic != nil && diagnostic.mode == "acquired" {
				manager = a.CodexState().Diagnostic
			}
		}
		manager.Complete(StateCredential(a, model), headers.Get("X-Codex-Turn-State"))
	}
}

// ManagedStatePairAllowed checks the full scope for explicit diagnostic pairs.
func ManagedStatePairAllowed(cfg *config.Config, c codexstate.Credential) bool {
	_, _, ok := cfg.Codex.ManagedStateConfig().PolicyFor(c.Scope())
	return ok
}

// ResolveStateModel maps a route against the original credential's catalog.
func ResolveStateModel(a *auth.Auth, requested string) string {
	model := thinking.ParseSuffix(strings.TrimSpace(requested)).ModelName
	if a == nil {
		return model
	}
	for _, info := range a.ModelCatalog().GetModelsForClient(a.ID) {
		if info != nil && thinking.ParseSuffix(info.ID).ModelName == model {
			if info.UpstreamID != "" {
				return thinking.ParseSuffix(info.UpstreamID).ModelName
			}
			break
		}
	}
	return model
}

func stateObservationPolicy(policy config.CodexStateOverrideConfig) *core.CodexStateObservationPolicy {
	return &core.CodexStateObservationPolicy{AcceptedReturnedModels: slices.Clone(policy.AcceptedReturnedModels), ReturnedLengthMode: policy.ReturnedLengthMode, MatchModel: policy.MatchModel == nil || *policy.MatchModel, ModelMismatch: policy.InvalidateOnModelMismatch, LengthMismatch: policy.InvalidateOnStateLengthMismatch, Lengths: slices.Clone(policy.Lengths), MissingReturnedState: policy.MissingReturnedState, Strategy: policy.Strategy, CookieMaxAgeSeconds: policy.CookieMaxAgeSeconds}
}
