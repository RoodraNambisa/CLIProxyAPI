package auth

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

// IsOfficialCodexVideoOAuth uses the same account and effective upstream as
// Codex request headers. Pass the executor config to include global overrides.
func IsOfficialCodexVideoOAuth(a *Auth, configs ...*config.Config) bool {
	// The HTTP executor reads only access_token. A refresh grant, storage
	// fallback or camel-case alias alone cannot authorize a video upload.
	if !IsCodexOAuthCredential(a) || a.Attributes["api_key"] != "" {
		return false
	}
	token, _ := a.Metadata["access_token"].(string)
	account := codex.EffectiveRequestAccountID(a.Metadata)
	if token == "" || token != strings.TrimSpace(token) || strings.ContainsAny(token, " \r\n\t\x00") ||
		account == "" || strings.ContainsAny(account, "\r\n\x00") {
		return false
	}
	if expires, known := a.AccessTokenExpirationTime(); known && !expires.After(time.Now()) {
		return false
	}
	var cfg *config.Config
	if len(configs) != 0 {
		cfg = configs[0]
	}
	return ResolveCodexUpstream(a, cfg).BaseURL == config.DefaultCodexBaseURL
}

const codexVideoRouteKey = "cliproxy.codex_video_route"

type codexVideoRoute struct {
	mode   codexvideo.Mode
	compat []string
}

func videoRoute(opts core.Options) *codexVideoRoute {
	route, _ := opts.Metadata[codexVideoRouteKey].(*codexVideoRoute)
	return route
}

// An SDK caller can reuse the metadata of an earlier attempt. Always replace
// the private route from the working payload, including on non-video requests.
func prepareVideoRoute(ctx context.Context, req core.Request, opts core.Options, op core.RequestOperation) (*codexVideoRoute, error) {
	var mode codexvideo.Mode
	if opts.SourceFormat == translator.FormatOpenAIResponse || opts.SourceFormat == translator.FormatCodex {
		mode = codexvideo.Inspect(req.Payload)
	}
	if mode != codexvideo.Staged && codexvideo.File(ctx) != nil {
		return nil, invalidVideoRequest()
	}
	if mode == codexvideo.None {
		return nil, nil
	}
	// Reject before compaction can remove tools or a counter can reduce the
	// request to text. Never switch a video request to a native image variant.
	if mode == codexvideo.Invalid || op == core.RequestOperationCount || opts.Alt != "" ||
		core.IsResponsesCompaction(req.Payload, opts.Alt) || core.CodexNativeImageRequestFromOptions(opts) != nil {
		return nil, invalidVideoRequest()
	}
	// Use native credential eligibility for stored continuations. Keep the
	// public client execution mode and parent untouched in the actual payload.
	if mode == codexvideo.Client && codexvideo.ClientRequiresNative(req.Payload) {
		mode = codexvideo.Native
	}
	if mode == codexvideo.Staged {
		if op != core.RequestOperationExecute || opts.Stream || opts.SourceFormat != translator.FormatOpenAIResponse ||
			core.ResponseFormatOrSource(opts) != translator.FormatOpenAIResponse ||
			(req.Format != "" && req.Format != translator.FormatOpenAIResponse) ||
			core.DownstreamWebsocket(ctx) || core.RequiredUpstreamWebsocket(ctx) || core.WebsocketTurnFromContext(ctx) != nil ||
			codexvideo.UploadStarted(ctx) || !codexvideo.MatchesFile(ctx, req.Payload) {
			return nil, invalidVideoRequest()
		}
	}
	return &codexVideoRoute{mode: mode}, nil
}

// Publish only the completed plan. A provider preparer cannot replace the
// credential filter by editing the metadata it receives during preflight.
func (r *codexVideoRoute) bind(opts core.Options) core.Options {
	if _, exists := opts.Metadata[codexVideoRouteKey]; r == nil && !exists {
		return opts
	}
	meta := make(map[string]any, len(opts.Metadata)+1)
	maps.Copy(meta, opts.Metadata)
	if r == nil {
		delete(meta, codexVideoRouteKey)
	} else {
		meta[codexVideoRouteKey] = r
	}
	opts.Metadata = meta
	return opts
}

func invalidVideoRequest() error {
	return videoRequestError{&Error{
		Code: "invalid_video_request", Message: "Invalid or unsupported Responses video request", HTTPStatus: http.StatusUnprocessableEntity,
	}}
}

// Compatibility executors must explicitly preserve video on /responses.
// Generic Codex client-tool support also exists on non-Responses providers.
func supportsVideoResponses(exec ProviderExecutor) bool {
	supported, ok := exec.(interface{ SupportsCodexVideoResponses() bool })
	return ok && supported.SupportsCodexVideoResponses()
}

func (r *codexVideoRoute) prepareProvider(provider string, exec ProviderExecutor, source translator.Format) bool {
	if provider == "codex" {
		return true
	}
	if r.mode == codexvideo.Staged || source != translator.FormatOpenAIResponse || !supportsVideoResponses(exec) {
		return false
	}
	r.compat = append(r.compat, provider)
	return true
}

func (r *codexVideoRoute) allows(a *Auth, cfg *config.Config) bool {
	if a == nil || codex.IsAgentIdentityMetadata(a.Metadata) {
		return false
	}
	if r.mode == codexvideo.Staged {
		return IsOfficialCodexVideoOAuth(a, cfg)
	}
	if strings.TrimSpace(a.Attributes["api_key"]) == "" {
		return r.mode == codexvideo.Client && IsOfficialCodexVideoOAuth(a, cfg)
	}
	provider := a.ExecutionProvider()
	if provider == "codex" {
		return a.Attributes["compat_name"] == "" && (a.Attributes["config_kind"] == "" || a.Attributes["config_kind"] == "codex")
	}
	return slices.Contains(r.compat, provider) && isOpenAICompatAPIKeyAuth(a) &&
		(a.Attributes["config_kind"] == "" || a.Attributes["config_kind"] == "openai")
}

func (r *codexVideoRoute) filter(m *Manager, allowed func(*Auth) bool) func(*Auth) bool {
	if r == nil {
		return allowed
	}
	return func(a *Auth) bool {
		return allowed(a) && r.allows(a, m.currentConfig())
	}
}

// Recheck the selected executor and credential after preparation or recovery.
// A replacement may have changed the endpoint or authentication mode.
func (r *codexVideoRoute) canExecute(m *Manager, a *Auth, provider string, exec ProviderExecutor) bool {
	return r == nil || (r.allows(a, m.currentConfig()) && a.ExecutionProvider() == provider &&
		(provider == "codex" || supportsVideoResponses(exec)))
}

// Leave empty retry rounds recognizable so they keep the prior upstream failure.
func (r *codexVideoRoute) selectionError(err error, attempt int) error {
	if r != nil && attempt == 0 {
		if failure, ok := errors.AsType[*Error](err); ok && (failure.Code == "auth_not_found" || failure.Code == "auth_unavailable") {
			if r.mode == codexvideo.Staged {
				return codexvideo.ErrUnsupported
			}
			return invalidVideoRequest()
		}
	}
	return err
}

func (r *codexVideoRoute) stopped(ctx context.Context, err error) bool {
	return err != nil && r != nil && (codexvideo.UploadStarted(ctx) || isRequestScopedStopError(err))
}

// Keep local rejections and bare post-upload transport errors scoped to the
// request. Expose the no-replay decision to callers outside Manager.
type videoRequestError struct{ error }

func (e videoRequestError) StatusCode() int     { return statusCodeFromError(e.error) }
func (e videoRequestError) Unwrap() error       { return e.error }
func (videoRequestError) IsRequestStop() bool   { return true }
func (videoRequestError) SkipAuthResult() bool  { return true }
func (videoRequestError) IsRequestScoped() bool { return true }

func (r *codexVideoRoute) preferredError(ctx context.Context, history *upstreamErrorHistory, err error) error {
	if !r.stopped(ctx, err) {
		return history.preferred(err)
	}
	if !isRequestScopedStopError(err) {
		return withInheritedErrorResponseSource(videoRequestError{core.WithoutErrorResponseSource(err)}, err)
	}
	return err
}
