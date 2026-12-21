package management

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type routingBoardRequest struct {
	coreauth.RoutingPreviewQuery
	Snapshot string `json:"snapshot"`
	Priority *int   `json:"priority"`
	Page     int    `json:"page"`
	Size     int    `json:"page_size"`
	Search   string `json:"search"`
	State    string `json:"state"`
}
type routingBoardPage struct {
	Priority int                    `json:"priority"`
	Page     int                    `json:"page"`
	Size     int                    `json:"page_size"`
	Total    int                    `json:"total"`
	Items    []*coreauth.RoutingRow `json:"items"`
}
type routingBoardResponse struct {
	Before     *routingBoardResponse `json:"before,omitempty"`
	ConfigETag string                `json:"config_etag,omitempty"`
	*coreauth.RoutingPreview
	Snapshot string            `json:"snapshot"`
	Page     *routingBoardPage `json:"page,omitempty"`
}

func routingBoardError(c *gin.Context, status int, code, message string) {
	c.JSON(status, managementRequestError("routing_"+code, message, message, status == 409 || status == 429 || status == 503))
}

func decodeRoutingRequest(c *gin.Context, body any) bool {
	c.Header("Cache-Control", "no-store")
	decoder := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 128<<10))
	decoder.DisallowUnknownFields()
	if decoder.Decode(body) != nil || !errors.Is(decoder.Decode(&struct{}{}), io.EOF) {
		routingBoardError(c, 400, "invalid_request", "Expected one routing request with known fields.")
		return false
	}
	return true
}

func (q *routingBoardRequest) validate() bool {
	if q.Page == 0 {
		q.Page = 1
	}
	if q.Size == 0 {
		q.Size = 25
	}
	q.Search = strings.ToLower(strings.TrimSpace(q.Search))
	if q.Page < 1 || q.Page > 10000000 || q.Size < 1 || q.Size > 100 || len(q.Search) > 256 || len(q.Model) > 512 || len(q.Provider) > 256 || len(q.Binding) > 256 || len(q.KeyID) > 64 || len(q.Snapshot) > 128 || strings.ContainsAny(q.Model+q.Provider, "\r\n\x00") {
		return false
	}
	if q.Compare && (len(q.Draft) == 0 || q.Snapshot != "" || q.Priority != nil) {
		return false
	}
	if q.Snapshot != "" && (q.Priority == nil || q.Model != "" || q.Provider != "" || q.Websocket || q.KeyID != "" || q.Binding != "" || len(q.Draft) > 0) {
		return false
	}
	switch q.State {
	case "", "pool", "image", "excluded", "allowlist", "channel_models", "available", "blocked", "candidate", "model", "format", "rpm", "concurrency", "cooldown", "disabled", "quota", "unavailable", "state", "weight_zero", "provider_scope", "priority_scope", "refreshing":
		return true
	}
	return false
}

func (q *routingBoardRequest) match(r *coreauth.RoutingRow) bool {
	if q.Search != "" && !strings.Contains(strings.ToLower(r.Name), q.Search) && !strings.Contains(r.Index, q.Search) && !strings.Contains(r.Provider, q.Search) {
		return false
	}
	switch q.State {
	case "":
		return true
	case "available":
		return r.Reason == ""
	case "blocked":
		return r.Reason != ""
	case "candidate":
		return r.Candidate
	default:
		return r.Reason == q.State
	}
}

func (q *routingBoardRequest) page(view *coreauth.RoutingPreview) *routingBoardPage {
	if q.Priority == nil {
		return nil
	}
	result := &routingBoardPage{Priority: *q.Priority, Page: q.Page, Size: q.Size, Items: []*coreauth.RoutingRow{}}
	start := (q.Page - 1) * q.Size
	for _, layer := range view.Priorities {
		if layer.Priority != *q.Priority {
			continue
		}
		if q.Search == "" && q.State == "" {
			result.Total = len(layer.Rows)
			if start < result.Total {
				result.Items = layer.Rows[start:min(start+q.Size, result.Total)]
			}
		} else {
			for i := range layer.Rows {
				if !q.match(layer.Rows[i]) {
					continue
				}
				if result.Total >= start && len(result.Items) < q.Size {
					result.Items = append(result.Items, layer.Rows[i])
				}
				result.Total++
			}
		}
		break
	}
	return result
}

// One bounded cache per management instance. Page reads keep the same ordering
// and counts even while the scheduler changes. Expiration never depends on traffic.
type routingBoardCache struct {
	generation atomic.Uint64
	once       sync.Once
	build      chan struct{}
	mu         sync.Mutex
	closed     bool
	entries    []routingBoardEntry
	timer      *time.Timer
}
type routingBoardEntry struct {
	id     string
	expiry time.Time
	view   *coreauth.RoutingPreview
}

type routingOwner struct {
	manager    *coreauth.Manager
	generation uint64
}

func (h *Handler) routingSnapshot() routingOwner {
	if h == nil {
		return routingOwner{}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return routingOwner{h.authManager, h.credentialResources().routing.generation.Load()}
}

func (cache *routingBoardCache) reset() {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	cache.generation.Add(1)
	cache.entries = nil
}

func (cache *routingBoardCache) lookup(id string) *coreauth.RoutingPreview {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	for _, entry := range cache.entries {
		if entry.id == id && time.Now().Before(entry.expiry) {
			return entry.view
		}
	}
	return nil
}
func (cache *routingBoardCache) close() {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	cache.closed = true
	if cache.timer != nil {
		cache.timer.Stop()
		cache.timer = nil
	}
	cache.entries = nil
}
func (cache *routingBoardCache) expire() {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	for len(cache.entries) > 0 {
		remaining := time.Until(cache.entries[0].expiry)
		if remaining > 0 {
			cache.timer.Reset(remaining)
			return
		}
		cache.entries[0] = routingBoardEntry{}
		cache.entries = cache.entries[1:]
	}
	cache.timer = nil
}

func (cache *routingBoardCache) remember(view *coreauth.RoutingPreview, generation uint64) string {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	const retention = 90 * time.Second
	const budget = 160000
	if cache.closed || cache.generation.Load() != generation || view.Total > budget {
		return ""
	}
	id := rand.Text()
	size := view.Total
	first := len(cache.entries)
	for first > 0 && len(cache.entries)-first < 3 {
		old := cache.entries[first-1]
		if size+old.view.Total > budget || time.Now().After(old.expiry) {
			break
		}
		size += old.view.Total
		first--
	}
	clear(cache.entries[:first])
	cache.entries = append(cache.entries[first:], routingBoardEntry{id, time.Now().Add(retention), view})
	if cache.timer == nil {
		cache.timer = time.AfterFunc(retention, cache.expire)
	}
	return id
}

// PreviewRouting adds a paged, read-only POST alongside the original GET.
// The model is optional for inventory mode; no credential or client key is sent.
func (h *Handler) PreviewRouting(c *gin.Context) {
	var q *routingBoardRequest
	if !decodeRoutingRequest(c, &q) {
		return
	}
	if q == nil || !q.validate() {
		routingBoardError(c, 400, "invalid_query", "Invalid routing filters or page range.")
		return
	}
	owner := h.routingSnapshot()
	if owner.manager == nil || h.sentinelOnly {
		routingBoardError(c, 503, "unavailable", "Routing is unavailable on this instance.")
		return
	}
	cache := &h.credentialResources().routing
	if q.Snapshot != "" {
		view := cache.lookup(q.Snapshot)
		if view == nil {
			routingBoardError(c, 409, "snapshot_expired", "Refresh the routing overview to continue.")
			return
		}
		c.JSON(200, routingBoardResponse{Snapshot: q.Snapshot, Page: q.page(view)})
		return
	}
	cache.once.Do(func() { cache.build = make(chan struct{}, 1) })
	ctx := c.Request.Context()
	select {
	case cache.build <- struct{}{}:
	case <-ctx.Done():
		return
	}
	epoch := h.settings.configWriteEpoch()
	configBefore := h.currentConfig()
	view, err := func() (*coreauth.RoutingPreview, error) {
		defer func() { <-cache.build }()
		if epoch&1 != 0 || cache.generation.Load() != owner.generation {
			return nil, coreauth.ErrRoutingChanged
		}
		return owner.manager.PreviewRouting(ctx, q.RoutingPreviewQuery, time.Now())
	}()
	switch {
	case errors.Is(err, context.Canceled):
		return
	case errors.Is(err, coreauth.ErrRoutingBinding):
		routingBoardError(c, 409, "binding_changed", "The binding has expired or does not match this model and provider.")
	case errors.Is(err, coreauth.ErrRoutingChanged) || h.settings.configWriteEpoch() != epoch:
		routingBoardError(c, 409, "changed", "Routing changed. Refresh and review the changes.")
	case errors.Is(err, coreauth.ErrRoutingKey):
		routingBoardError(c, 400, "unknown_key", "Select an existing client key.")
	case errors.Is(err, coreauth.ErrRoutingDraft):
		routingBoardError(c, 400, "invalid_changes", "Invalid routing draft.")
	case err != nil:
		routingBoardError(c, 503, "unavailable", "Unable to read routing state.")
	default:
		tag := ""
		if configBefore != nil {
			tag = configBefore.SourceETag
			if current := h.currentConfig(); current == nil || current.SourceETag != tag {
				routingBoardError(c, 409, "changed", "Routing changed. Refresh and review the changes.")
				return
			}
		}
		response := routingBoardResponse{RoutingPreview: view, ConfigETag: tag, Page: q.page(view)}
		if q.Compare {
			response.Before = &routingBoardResponse{RoutingPreview: view.Before, ConfigETag: tag}
		} else {
			response.Snapshot = cache.remember(view, owner.generation)
		}
		if cache.generation.Load() != owner.generation {
			routingBoardError(c, 409, "changed", "The credential manager changed. Refresh routing.")
			return
		}
		c.JSON(200, response)
	}
}
