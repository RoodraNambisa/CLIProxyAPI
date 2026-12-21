package translator

import "github.com/router-for-me/CLIProxyAPI/v6/internal/registry"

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
	body, err := r.translateRequest(from, to, model, rawJSON, stream, options)
	if err != nil {
		return rawJSON
	}
	return body
}
