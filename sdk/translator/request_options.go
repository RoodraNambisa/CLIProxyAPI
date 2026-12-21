package translator

import (
	"context"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

// ModelInfo describes the target model for one translation.
type ModelInfo = registry.ModelInfo

// RequestOptions belongs to one attempt. Treat the optional model snapshot
// as read-only. Neither it nor the history policy belongs in the wire JSON.
type RequestOptions struct {
	ModelInfo        *ModelInfo
	PreserveThinking bool
}

// Model returns the bound capabilities, falling back to the SDK directory
// only for legacy calls that did not supply a snapshot.
func (o RequestOptions) Model(name, provider string) *ModelInfo {
	if o.ModelInfo != nil {
		return o.ModelInfo
	}
	return registry.LookupModelInfo(name, provider)
}

// RequestTransformWithOptions accepts request-local capability information.
type RequestTransformWithOptions func(model string, rawJSON []byte, stream bool, options RequestOptions) []byte

// TranslateRequestWithOptions retains the byte-only fallback of TranslateRequest.
func (r *Registry) TranslateRequestWithOptions(from, to Format, model string, rawJSON []byte, stream bool, options RequestOptions) []byte {
	return r.TranslateRequestContext(context.Background(), from, to, model, rawJSON, stream, options)
}

// RequestTransformWithContext receives the same operation context used for
// response translation. Callbacks should only keep the data needed per turn.
type RequestTransformWithContext func(ctx context.Context, model string, rawJSON []byte, stream bool, options RequestOptions) []byte

// TranslateRequestContext forwards request-local state without adding it to
// the wire payload or the application-wide registry.
func (r *Registry) TranslateRequestContext(ctx context.Context, from, to Format, model string, rawJSON []byte, stream bool, options RequestOptions) []byte {
	if ctx == nil {
		ctx = context.Background()
	}
	body, err := r.translateRequest(ctx, from, to, model, rawJSON, stream, options)
	if err != nil {
		return rawJSON
	}
	return body
}
