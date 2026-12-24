// Package sentinelservice mounts isolated Sentinel computation on the API listener.
package sentinelservice

import (
	"context"
	"errors"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelconfig"
)

type Snapshot struct {
	Running         bool                                     `json:"running"`
	Address         string                                   `json:"address"`
	AccessPath      string                                   `json:"access_path"`
	RestartRequired bool                                     `json:"restart_required"`
	Runtime         chatgptweb.SentinelComputeServerSnapshot `json:"runtime"`
}

// The HTTP listener owns its mount and graceful shutdown budget. The
// compute node is the sole owner of the credential and worker configuration.
type listenerSettings struct {
	configuredPath string
	enabled        bool
	grace          time.Duration
}

func settingsFor(cfg sentinelconfig.Server) listenerSettings {
	return listenerSettings{configuredPath: cfg.Path(), enabled: cfg.Enabled, grace: time.Duration(cfg.Limits().DrainTimeoutSeconds) * time.Second}
}

type Service struct {
	mu       sync.Mutex
	settings listenerSettings
	path     string
	node     *chatgptweb.SentinelComputeServer
	address  string
	started  bool
	// Allocated under mu when shutdown starts. Only the first caller drains.
	stopDone chan struct{}
	closed   bool
}

func New(cfg sentinelconfig.Server) (*Service, error) {
	node, err := chatgptweb.NewSentinelComputeServer(cfg)
	if err != nil {
		return nil, err
	}
	return &Service{settings: settingsFor(cfg), path: cfg.Path(), node: node}, nil
}

// Start records the parent listener; no additional socket or TLS configuration is used.
func (s *Service) Start(address string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopDone != nil {
		return errors.New("Sentinel service is closed")
	}
	s.address, s.started = address, true
	return nil
}

// Handler dispatches before proxy middleware so challenge bodies, keys and
// private access paths never enter normal proxy request logs or authentication.
func (s *Service) Handler(next http.Handler, checks ...func(http.ResponseWriter, *http.Request) bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		prefix, configured, enabled := s.path, s.settings.configuredPath, s.started && s.settings.enabled && !s.closed
		stopping := s.stopDone != nil
		s.mu.Unlock()
		matches := func(value, base string) bool { return value == base || strings.HasPrefix(value, base+"/") }
		if !matches(r.URL.Path, prefix) && !matches(r.URL.EscapedPath(), prefix) && !matches(r.URL.Path, configured) && !matches(r.URL.EscapedPath(), configured) {
			if stopping {
				w.Header().Set("Cache-Control", "no-store")
				http.Error(w, "service is shutting down", http.StatusServiceUnavailable)
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		if !enabled || !matches(r.URL.Path, prefix) || r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.ForceQuery || path.Clean(r.URL.Path) != r.URL.Path {
			http.NotFound(w, r)
			return
		}
		for _, check := range checks {
			if !check(w, r) {
				return
			}
		}
		forward := r.Clone(r.Context())
		forward.URL.Path = sentinelconfig.DefaultAccessPath + strings.TrimPrefix(r.URL.Path, prefix)
		forward.RequestURI = forward.URL.RequestURI()
		s.node.ServeHTTP(w, forward)
	})
}

func (s *Service) UpdateConfig(cfg sentinelconfig.Server) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopDone != nil {
		return errors.New("Sentinel service is closed")
	}
	if err := s.node.UpdateConfig(cfg); err != nil {
		return err
	}
	s.settings = settingsFor(cfg)
	return nil
}

func (s *Service) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Snapshot{Running: s.started && s.settings.enabled && s.stopDone == nil, Address: s.address, AccessPath: s.path, RestartRequired: s.settings.configuredPath != s.path, Runtime: s.node.Snapshot()}
}

func (s *Service) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	if done := s.stopDone; done != nil {
		s.mu.Unlock()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.stopDone = make(chan struct{})
	grace := s.settings.grace
	s.mu.Unlock()

	// Keep existing session routes reachable until the compute server drains.
	drainCtx, cancel := context.WithTimeout(ctx, grace)
	s.node.Drain(drainCtx)
	cancel()
	s.node.Close()
	s.mu.Lock()
	s.closed = true
	close(s.stopDone)
	s.mu.Unlock()
	return nil
}
