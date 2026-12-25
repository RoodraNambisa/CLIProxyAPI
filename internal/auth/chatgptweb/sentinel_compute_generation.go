package chatgptweb

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcompat"
)

// A configuration generation outlives its owner while existing sessions
// still refer to it. The pool or server mutex guards both refs and retired.
type computeGeneration struct {
	manager *SentinelRuntimeManager
	source  computeSDKSource
	policy  *sentinelcompat.Policy
	rules   sentinelcompat.Config
	sdk     bool
	refs    int
	retired bool
}

func (g *computeGeneration) retireLocked() bool {
	if g == nil || g.retired {
		return false
	}
	g.retired = true
	return g.refs == 0
}

func (g *computeGeneration) releaseLocked() bool {
	g.refs--
	return g.retired && g.refs == 0
}

// Run outside the owner lock. Callers retain ownership of hook fetchers.
func (g *computeGeneration) close() {
	g.manager.Close()
	g.source.close()
}

// computeSDKSource creates a dedicated direct transport only on first use.
// No account headers, cookies or caller transports are stored here.
type computeSDKSource struct {
	mu     sync.Mutex
	client *http.Client
	closed bool
}

func (s *computeSDKSource) acquire() (*http.Client, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, computeError("sdk_unavailable", true, nil)
	}
	if s.client == nil {
		s.client = &http.Client{
			Transport:     &http.Transport{MaxIdleConns: 16, MaxIdleConnsPerHost: 8},
			CheckRedirect: rejectComputeRedirect,
		}
	}
	return s.client, nil
}

func rejectComputeRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func (s *computeSDKSource) close() {
	s.mu.Lock()
	s.closed = true
	client := s.client
	s.client = nil
	s.mu.Unlock()
	if client != nil {
		client.CloseIdleConnections()
	}
}

func (s *computeSDKSource) fetch(ctx context.Context, target string, maxBytes int64) ([]byte, string, string, error) {
	u, err := url.Parse(target)
	if err != nil || validateSentinelSDKURL(u) != nil {
		return nil, "", "", computeError("invalid_input", false, nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, "", "", err
	}
	client, err := s.acquire()
	if err != nil {
		return nil, "", "", err
	}
	response, err := client.Do(req)
	if err != nil {
		return nil, "", "", computeError("sdk_unavailable", true, err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, "", "", computeError("sdk_unavailable", true, nil)
	}
	if maxBytes < 1 || maxBytes > sentinelSDKMaxSourceBytes {
		maxBytes = sentinelSDKMaxSourceBytes
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxBytes+1))
	if err == nil && int64(len(body)) > maxBytes {
		err = computeError("safety_limit", false, nil)
	}
	return body, response.Header.Get("Content-Type"), target, err
}
