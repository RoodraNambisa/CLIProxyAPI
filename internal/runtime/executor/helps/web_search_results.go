package helps

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"strings"
	"time"
	"unsafe"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const (
	maxSearchResultBytes = 1 << 20
	maxSearchCacheBytes  = 32 << 20
	maxSearchTurnBytes   = 4 << 20
)

type WebSearchReplay struct {
	cache   *sessionValueCache
	scope   [32]byte
	ttl     time.Duration
	limit   int
	pending map[[32]byte]string
	size    int
}

func explicitCaller(ctx context.Context, req core.Request, opts core.Options) string {
	if caller := util.AuthenticatedSessionScope(ctx); caller != "" {
		return caller
	}
	if caller := codexReplayMetadataString(opts.Metadata, core.CallerScopeMetadataKey); caller != "" {
		return caller
	}
	if caller := codexReplayMetadataString(req.Metadata, core.CallerScopeMetadataKey); caller != "" {
		return caller
	}
	return APIKeyFromContext(ctx)
}

func originalHeaders(ctx context.Context) http.Header {
	if ctx != nil {
		if c, ok := ctx.Value("gin").(*gin.Context); ok && c != nil && c.Request != nil {
			return c.Request.Header
		}
	}
	return nil
}

// NewWebSearchReplay uses the original client session, before any upstream
// identity projection. No content fingerprints or process-wide fallback.
func (s *ClientSessions) NewWebSearchReplay(ctx context.Context, cfg *config.Config, cred *auth.Auth, req core.Request, opts core.Options) *WebSearchReplay {
	if cfg == nil || !cfg.Client.Codex.WebSearchResultCache.Enabled || cred == nil || cred.ID == "" || (opts.SourceFormat != translator.FormatOpenAIResponse && opts.SourceFormat != translator.FormatCodex) {
		return nil
	}
	ttl, limit, err := cfg.Client.Codex.WebSearchResultCache.Policy()
	if err != nil {
		return nil
	}
	raw := opts.OriginalRequest
	if len(raw) == 0 {
		raw = req.Payload
	}
	headers := originalHeaders(ctx)
	scope := SnapshotCodexRequestScope(raw, opts.Headers, headers)
	if scope.SessionID == "" {
		scope.SessionID = firstCodexIdentityValue(opts.Headers.Get("X-Session-ID"), headers.Get("X-Session-ID"), codexReplayMetadataString(opts.Metadata, "execution_session_id"), codexReplayMetadataString(req.Metadata, "execution_session_id"), codexReplaySessionKeyFromPayload(raw), codexReplaySessionKeyFromHeaders(opts.Headers), codexReplaySessionKeyFromHeaders(headers))
	}
	if scope.SessionID == "" && scope.ThreadID == "" {
		return nil
	}
	identity, _ := json.Marshal([]string{explicitCaller(ctx, req, opts), cred.Provider, cred.ID, cred.RuntimeInstanceID(), req.Model, scope.SessionID, scope.ThreadID})
	return &WebSearchReplay{cache: &s.owner().results, scope: sha256.Sum256(identity), ttl: ttl, limit: limit}
}

func (r *WebSearchReplay) key(item gjson.Result) [32]byte {
	return sha256.Sum256(append(r.scope[:], item.Get("id").Str...))
}

// RequestResults runs before payload policy so an explicit admin filter wins.
func (r *WebSearchReplay) RequestResults(body []byte) []byte {
	if r == nil || !bytes.Contains(body, []byte("web_search")) {
		return body
	}
	view := unsafe.String(unsafe.SliceData(body), len(body))
	include := gjson.Get(view, "include")
	if include.Exists() && (!include.IsArray() || strings.Contains(include.Raw, "web_search_call.results")) {
		return body
	}
	found := codexToolsContainHostedSearch(gjson.Get(view, "tools"))
	if !found {
		gjson.Get(view, "input").ForEach(func(_, item gjson.Result) bool {
			found = item.Get("type").Str == "additional_tools" && codexToolsContainHostedSearch(item.Get("tools"))
			return !found
		})
	}
	if !found {
		return body
	}
	body, _ = sjson.SetBytes(body, "include.-1", "web_search_call.results")
	return body
}

func (r *WebSearchReplay) Restore(body []byte) []byte {
	if r == nil || (!bytes.Contains(body, []byte("web_search_call")) && !bytes.Contains(body, []byte(`\u`))) {
		return body
	}
	input := gjson.Get(unsafe.String(unsafe.SliceData(body), len(body)), "input")
	if !input.IsArray() {
		return body
	}
	var out []byte
	last, total := 0, 0
	for _, item := range input.Array() {
		if item.Get("type").Str != "web_search_call" || item.Get("id").Str == "" {
			continue
		}
		results := item.Get("results")
		if results.Exists() && results.Type != gjson.Null && !(results.IsArray() && results.Get("#").Int() == 0) {
			continue
		}
		value := r.cache.load(r.key(item), "", false, time.Now(), r.ttl, r.limit, maxSearchCacheBytes)
		if value == "" || total+len(value) > maxSearchTurnBytes {
			continue
		}
		total += len(value)
		updated, err := sjson.SetRaw(item.Raw, "results", value)
		if err != nil {
			continue
		}
		if last == 0 {
			out = make([]byte, 0, len(body)+len(value))
		}
		out = append(out, body[last:item.Index]...)
		out = append(out, updated...)
		last = item.Index + len(item.Raw)
	}
	if last == 0 {
		return body
	}
	return append(out, body[last:]...)
}

func (r *WebSearchReplay) collect(item gjson.Result) {
	if item.Get("type").Str != "web_search_call" || item.Get("id").Str == "" || len(item.Get("id").Str) > 512 {
		return
	}
	if status := item.Get("status").Str; status != "" && status != "completed" {
		return
	}
	results := item.Get("results")
	if !results.IsArray() || len(results.Raw) > maxSearchResultBytes || results.Get("#").Int() == 0 {
		return
	}
	key := r.key(item)
	size := r.size - len(r.pending[key]) + len(results.Raw)
	if size > maxSearchTurnBytes || (len(r.pending) >= r.limit && r.pending[key] == "") {
		return
	}
	if r.pending == nil {
		r.pending = make(map[[32]byte]string)
	}
	r.pending[key] = strings.Clone(results.Raw)
	r.size = size
}

// Observe stages item-only SSE results until a successful terminal event.
func (r *WebSearchReplay) Observe(ctx context.Context, data []byte) {
	if r == nil || ctx != nil && ctx.Err() != nil {
		return
	}
	if len(r.pending) == 0 && !bytes.Contains(data, []byte("web_search_call")) {
		return
	}
	if _, payload, ok := bytes.Cut(data, []byte("\ndata: ")); ok {
		data = payload
	}
	root := gjson.Parse(unsafe.String(unsafe.SliceData(data), len(data)))
	switch root.Get("type").Str {
	case "response.output_item.done":
		r.collect(root.Get("item"))
		return
	case "response.completed", "response.done":
		root = root.Get("response")
	case "":
		if !root.Get("output").IsArray() {
			return
		}
	default:
		return
	}
	if status := root.Get("status").Str; status != "" && status != "completed" {
		return
	}
	if root.Get("error").Type != gjson.Null {
		return
	}
	root.Get("output").ForEach(func(_, item gjson.Result) bool { r.collect(item); return true })
	for key, value := range r.pending {
		r.cache.load(key, value, true, time.Now(), r.ttl, r.limit, maxSearchCacheBytes)
	}
	r.pending = nil
	r.size = 0
}
