package translator

import (
	"context"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Registry manages translation functions across schemas.
type Registry struct {
	mu        sync.RWMutex
	requests  map[Format]map[Format]RequestTransformWithContext
	responses map[Format]map[Format]ResponseTransform
}

// NewRegistry constructs an empty translator registry.
func NewRegistry() *Registry {
	return &Registry{
		requests:  make(map[Format]map[Format]RequestTransformWithContext),
		responses: make(map[Format]map[Format]ResponseTransform),
	}
}

// Register stores request/response transforms between two formats.
func (r *Registry) Register(from, to Format, request RequestTransform, response ResponseTransform) {
	var adapted RequestTransformWithOptions
	if request != nil {
		adapted = func(model string, body []byte, stream bool, _ RequestOptions) []byte {
			return request(model, body, stream)
		}
	}
	r.RegisterWithOptions(from, to, adapted, response)
}

// RegisterWithOptions installs a request transform that accepts the selected
// model and history policy. A nil request preserves any existing transform.
func (r *Registry) RegisterWithOptions(from, to Format, request RequestTransformWithOptions, response ResponseTransform) {

	var adapted RequestTransformWithContext
	if request != nil {
		adapted = func(_ context.Context, m string, body []byte, stream bool, o RequestOptions) []byte {
			return request(m, body, stream, o)
		}
	}
	r.RegisterWithContext(from, to, adapted, response)
}

// RegisterWithContext installs a translator that accepts request-scoped state.
// A nil request leaves the existing request transform unchanged.
func (r *Registry) RegisterWithContext(from, to Format, request RequestTransformWithContext, response ResponseTransform) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.requests[from]; !ok {
		r.requests[from] = make(map[Format]RequestTransformWithContext)
	}
	if request != nil {
		r.requests[from][to] = request
	}

	if _, ok := r.responses[from]; !ok {
		r.responses[from] = make(map[Format]ResponseTransform)
	}
	r.responses[from][to] = response
}

// TranslateRequest converts a payload between schemas, returning the original payload
// if no translator is registered. When falling back to the original payload, the
// "model" field is still updated to match the resolved model name so that
// client-side prefixes (e.g. "copilot/gpt-5-mini") are not leaked upstream.
func (r *Registry) TranslateRequest(from, to Format, model string, rawJSON []byte, stream bool) []byte {
	return r.TranslateRequestWithOptions(from, to, model, rawJSON, stream, RequestOptions{})
}

// TranslateRequestChecked converts a payload and reports retired formats as an
// explicit error. TranslateRequest retains its legacy byte-only signature.
func (r *Registry) TranslateRequestChecked(from, to Format, model string, rawJSON []byte, stream bool) ([]byte, error) {
	return r.translateRequest(context.Background(), from, to, model, rawJSON, stream, RequestOptions{})
}

func (r *Registry) translateRequest(ctx context.Context, from, to Format, model string, rawJSON []byte, stream bool, options RequestOptions) ([]byte, error) {
	if usesRetiredGeminiCLIFormat(from, to) {
		return nil, ErrGeminiCLIFormatNotSupported
	}
	// An extension may register another transform. Snapshot just the callback
	// under the lock and run parsing, translation and user code after release.
	r.mu.RLock()
	fn := r.requests[from][to]
	r.mu.RUnlock()
	if fn != nil {
		summary := thinking.ExtractSummaryConfig(rawJSON, from.String())
		body := fn(ctx, model, rawJSON, stream, options)
		return thinking.ApplySummaryConfigWithModelInfo(body, to.String(), model, options.ModelInfo, summary), nil
	}
	if model != "" && gjson.GetBytes(rawJSON, "model").String() != model {
		if updated, err := sjson.SetBytes(rawJSON, "model", model); err != nil {
			log.Warnf("translator: failed to normalize model in request fallback: %v", err)
		} else {
			return updated, nil
		}
	}
	return rawJSON, nil
}

// HasRequestTransformer reports whether a supported request conversion exists.
func (r *Registry) HasRequestTransformer(from, to Format) bool {
	if usesRetiredGeminiCLIFormat(from, to) {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.requests[from][to] != nil
}

// HasResponseTransformer indicates whether a response translator exists.
func (r *Registry) HasResponseTransformer(from, to Format) bool {
	if usesRetiredGeminiCLIFormat(from, to) {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()

	if byTarget, ok := r.responses[from]; ok {
		if _, isOk := byTarget[to]; isOk {
			return true
		}
	}
	return false
}

// TranslateStream applies the registered streaming response translator.
func (r *Registry) TranslateStream(ctx context.Context, from, to Format, model string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, param *any) [][]byte {
	if usesRetiredGeminiCLIFormat(from, to) {
		return [][]byte{rawJSON}
	}
	r.mu.RLock()
	fn := r.responses[to][from].Stream
	r.mu.RUnlock()
	if fn != nil {
		return fn(ctx, model, originalRequestRawJSON, requestRawJSON, rawJSON, param)
	}
	return [][]byte{rawJSON}
}

// TranslateNonStream applies the registered non-stream response translator.
func (r *Registry) TranslateNonStream(ctx context.Context, from, to Format, model string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, param *any) []byte {
	if usesRetiredGeminiCLIFormat(from, to) {
		return rawJSON
	}
	r.mu.RLock()
	fn := r.responses[to][from].NonStream
	r.mu.RUnlock()
	if fn != nil {
		return fn(ctx, model, originalRequestRawJSON, requestRawJSON, rawJSON, param)
	}
	return rawJSON
}

// TranslateTokenCount applies the registered token count response translator.
func (r *Registry) TranslateTokenCount(ctx context.Context, from, to Format, count int64, rawJSON []byte) []byte {
	if usesRetiredGeminiCLIFormat(from, to) {
		return rawJSON
	}
	r.mu.RLock()
	fn := r.responses[to][from].TokenCount
	r.mu.RUnlock()
	if fn != nil {
		return fn(ctx, count)
	}
	return rawJSON
}

var defaultRegistry = NewRegistry()

// Default exposes the package-level registry for shared use.
func Default() *Registry {
	return defaultRegistry
}

// Register attaches transforms to the default registry.
func Register(from, to Format, request RequestTransform, response ResponseTransform) {
	defaultRegistry.Register(from, to, request, response)
}

// TranslateRequest is a helper on the default registry.
func TranslateRequest(from, to Format, model string, rawJSON []byte, stream bool) []byte {
	return defaultRegistry.TranslateRequest(from, to, model, rawJSON, stream)
}

// TranslateRequestChecked is the error-returning counterpart to TranslateRequest.
func TranslateRequestChecked(from, to Format, model string, rawJSON []byte, stream bool) ([]byte, error) {
	return defaultRegistry.TranslateRequestChecked(from, to, model, rawJSON, stream)
}

// HasRequestTransformer inspects the default registry.
func HasRequestTransformer(from, to Format) bool {
	return defaultRegistry.HasRequestTransformer(from, to)
}

// HasResponseTransformer inspects the default registry.
func HasResponseTransformer(from, to Format) bool {
	return defaultRegistry.HasResponseTransformer(from, to)
}

// TranslateStream is a helper on the default registry.
func TranslateStream(ctx context.Context, from, to Format, model string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, param *any) [][]byte {
	return defaultRegistry.TranslateStream(ctx, from, to, model, originalRequestRawJSON, requestRawJSON, rawJSON, param)
}

// TranslateNonStream is a helper on the default registry.
func TranslateNonStream(ctx context.Context, from, to Format, model string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, param *any) []byte {
	return defaultRegistry.TranslateNonStream(ctx, from, to, model, originalRequestRawJSON, requestRawJSON, rawJSON, param)
}

// TranslateTokenCount is a helper on the default registry.
func TranslateTokenCount(ctx context.Context, from, to Format, count int64, rawJSON []byte) []byte {
	return defaultRegistry.TranslateTokenCount(ctx, from, to, count, rawJSON)
}
