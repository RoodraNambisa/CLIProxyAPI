package openai

import (
	"container/list"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
)

const maxVideoBindings = 8192

type videoAuthBinding struct {
	key           [32]byte
	authID, model string
	expiresAt     time.Time
}

// Bindings belong to the server that performed the generation. Use a digest
// so the cache never holds the caller's key or a slice of a request payload.
func videoKey(c *gin.Context, id string) [32]byte {
	return sha256.Sum256([]byte(c.GetString("accessProvider") + "\x00" + c.GetString("apiKey") + "\x00" + strings.TrimSpace(id)))
}

type videoAuthBindingStore struct {
	mu      sync.Mutex
	entries map[[32]byte]*list.Element
	order   list.List
}

func (s *videoAuthBindingStore) put(binding videoAuthBinding) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[[32]byte]*list.Element)
	}
	if current := s.entries[binding.key]; current != nil {
		current.Value = binding
		s.order.MoveToFront(current)
		return
	}
	if len(s.entries) >= maxVideoBindings {
		last := s.order.Back()
		delete(s.entries, last.Value.(videoAuthBinding).key)
		s.order.Remove(last)
	}
	s.entries[binding.key] = s.order.PushFront(binding)
}

func (s *videoAuthBindingStore) getBinding(key [32]byte) (videoAuthBinding, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.entries[key]; e != nil {
		entry := e.Value.(videoAuthBinding)
		if time.Now().Before(entry.expiresAt) {
			return entry, true
		}
		delete(s.entries, key)
		s.order.Remove(e)
	}
	return videoAuthBinding{}, false
}

func validVideoID(id string) bool {
	return id != "" && len(id) <= 512 && id != "." && id != ".." && !strings.ContainsAny(id, "/\\\x00\r\n")
}

func (h *OpenAIAPIHandler) bindVideoAuthID(c *gin.Context, id, authID, model string) {
	if !validVideoID(id) || authID == "" {
		return
	}
	h.videoBindings.put(videoAuthBinding{key: videoKey(c, id), authID: strings.Clone(authID), model: strings.Clone(xaiVideosRouteModel(model)), expiresAt: time.Now().Add(h.videoAuthBindingTTL())})
}

func (h *OpenAIAPIHandler) videoRoute(c *gin.Context, ctx context.Context, id, fallback string) (context.Context, string) {
	if binding, ok := h.videoBindings.getBinding(videoKey(c, id)); ok {
		return handlers.WithPinnedAuthID(ctx, binding.authID), binding.model
	}
	return ctx, fallback
}

// Do not accept local addresses or embedded credentials from result payloads.
func validVideoLocation(u *url.URL) bool {
	if u == nil || u.User != nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return false
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return false
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		ip = ip.Unmap()
		return ip.IsGlobalUnicast() && !ip.IsPrivate() && !ip.IsLoopback()
	}
	return true
}

func checkVideoRedirect(next *http.Request, via []*http.Request) error {
	if len(via) >= 5 || !validVideoLocation(next.URL) || (len(via) > 0 && via[0].URL.Scheme == "https" && next.URL.Scheme != "https") {
		return fmt.Errorf("unsupported video download redirect")
	}
	next.Header.Del("Referer")
	return nil
}
