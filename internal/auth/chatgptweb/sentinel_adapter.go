package chatgptweb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	sentinelcore "github.com/router-for-me/CLIProxyAPI/v6/internal/sentinel"
)

const defaultSentinelBaseURL = "https://sentinel.openai.com"

// Login consumes a narrow per-attempt interface. The concrete browser
// transport and error mapping stay on this side of the package boundary.
type loginHeaders interface {
	Token(context.Context, string) (string, error)
	Headers(context.Context, string, SentinelObserverStarter) (SentinelHeaders, error)
}

type loginHeaderFactory func(*Client, string, BrowserEnvironmentIdentity) (loginHeaders, error)

// Bind only immutable service settings here. Browser state belongs to the attempt.
func webLoginHeaders(baseURL, authURL string, random io.Reader, now func() time.Time) loginHeaderFactory {
	return func(client *Client, deviceID string, identity BrowserEnvironmentIdentity) (loginHeaders, error) {
		return NewSentinelWithEnvironment(client, baseURL, authURL, deviceID, identity, random, now)
	}
}

type SentinelHeaders = sentinelcore.LoginHeaders
type SentinelObserverHandle = sentinelcore.ObserverHandle
type SentinelObserverStarter = sentinelcore.ObserverStarter

type Sentinel struct {
	session *sentinelcore.LoginSession
}

type sentinelTransport struct {
	client           *Client
	baseURL, authURL string
}

func NewSentinel(client *Client, baseURL, authURL, deviceID string, reader io.Reader, now func() time.Time) (*Sentinel, error) {
	return NewSentinelWithEnvironment(client, baseURL, authURL, deviceID, BrowserEnvironmentIdentity{}, reader, now)
}

func NewSentinelWithEnvironment(client *Client, baseURL, authURL, deviceID string, identity BrowserEnvironmentIdentity, reader io.Reader, now func() time.Time) (*Sentinel, error) {
	if client == nil {
		return nil, fmt.Errorf("sentinel browser client is nil")
	}
	if strings.TrimSpace(baseURL) == "" {
		baseURL = defaultSentinelBaseURL
	}
	transport := &sentinelTransport{client: client, baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"), authURL: strings.TrimRight(strings.TrimSpace(authURL), "/")}
	session, err := sentinelcore.NewLoginSession(transport, loginEnvironment(client, transport.baseURL, deviceID, identity, reader, now))
	if err != nil {
		return nil, err
	}
	return &Sentinel{session: session}, nil
}

func loginEnvironment(client *Client, baseURL, deviceID string, identity BrowserEnvironmentIdentity, reader io.Reader, now func() time.Time) sentinelcore.LoginOptions {
	zone, _ := client.BrowserTimezone()
	return sentinelcore.LoginOptions{
		BaseURL: baseURL, DeviceID: deviceID, Persona: client.Persona(), Identity: identity,
		Locale: client.BrowserLocale(), Timezone: zone, Reader: reader, Now: now,
	}
}

func (s *Sentinel) Token(ctx context.Context, flow string) (string, error) {
	value, err := s.session.Token(ctx, flow)
	return value, sentinelLoginError(err)
}
func (s *Sentinel) Headers(ctx context.Context, flow string, begin SentinelObserverStarter) (SentinelHeaders, error) {
	value, err := s.session.Headers(ctx, flow, begin)
	return value, sentinelLoginError(err)
}
func sentinelLoginError(err error) error {
	failure, ok := err.(*sentinelcore.LoginError)
	if !ok {
		return err
	}
	state := LifecycleLoginPending
	if failure.Interaction {
		state = LifecycleInteractionRequired
	}
	return newAuthError(failure.Code, state, failure.StatusCode, failure.Retryable, !failure.Retryable, failure.Message, failure.Cause)
}

func (sentinel *sentinelTransport) Commit(challenge string) error {
	if sentinel.authURL == "" {
		return nil
	}
	return sentinel.client.SetCookie(sentinel.authURL, "oai-sc", "0"+challenge)
}

func (sentinel *sentinelTransport) Request(ctx context.Context, requestBody map[string]any) (int, []byte, error) {
	response, payload, err := sentinel.client.DoJSON(ctx, true, http.MethodPost,
		sentinel.baseURL+"/backend-api/sentinel/req",
		map[string]string{
			"accept":         "application/json",
			"content-type":   "text/plain;charset=UTF-8",
			"origin":         sentinel.baseURL,
			"referer":        sentinel.baseURL + "/backend-api/sentinel/frame.html",
			"sec-fetch-dest": "empty",
			"sec-fetch-mode": "cors",
			"sec-fetch-site": "same-origin",
		}, requestBody)
	if err != nil {
		return 0, nil, networkAuthError("sentinel_network_error", LifecycleLoginPending, err)
	}
	return response.StatusCode, payload, nil
}

func (sentinel *sentinelTransport) TransportKey() string {
	persona, _ := json.Marshal(sentinel.client.Persona())
	digest := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%t", sentinel.client.ProxyURL(), persona, sentinel.client.TLSOptions().TrustAnchorsEnabled)))
	return fmt.Sprintf("%x", digest[:])
}

func (sentinel *sentinelTransport) SDKFetcher() sentinelcore.SDKFetcher {
	return func(ctx context.Context, targetURL string, maxBytes int64) ([]byte, string, string, error) {
		if maxBytes < 1 {
			return nil, "", "", fmt.Errorf("Sentinel SDK response limit is invalid")
		}
		client, errClient := NewAcquisitionClient(
			sentinel.client.Persona(), sentinel.client.ProxyURL(), nil, sentinel.client.acquisitionTimeout, sentinel.client.TLSOptions(),
		)
		if errClient != nil {
			return nil, "", "", fmt.Errorf("create cookie-free Sentinel SDK client: %w", errClient)
		}
		defer client.CloseIdleConnections()
		defer client.CloseActiveAcquisitionConnections()
		response, errRequest := client.DoSameOriginRedirectStream(ctx, http.MethodGet, targetURL, map[string]string{
			"accept":         "text/javascript,application/javascript;q=0.9,*/*;q=0.1",
			"referer":        sentinel.baseURL + "/",
			"sec-fetch-dest": "script",
			"sec-fetch-mode": "no-cors",
			"sec-fetch-site": "same-origin",
		}, 3)
		if errRequest != nil {
			return nil, "", "", errRequest
		}
		defer func() { _ = response.Body.Close() }()
		if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
			return nil, "", "", fmt.Errorf("Sentinel SDK request returned HTTP %d", response.StatusCode)
		}
		payload, errRead := io.ReadAll(io.LimitReader(response.Body, maxBytes+1))
		if errRead != nil {
			return nil, "", "", fmt.Errorf("read Sentinel SDK response: %w", errRead)
		}
		if int64(len(payload)) > maxBytes {
			return nil, "", "", fmt.Errorf("Sentinel SDK response exceeds limit")
		}
		finalURL := targetURL
		if response.Request != nil && response.Request.URL != nil {
			finalURL = response.Request.URL.String()
		}
		return payload, response.Header.Get("Content-Type"), finalURL, nil
	}
}

const computeUnavailable = "sentinel_compute_unavailable"

// IsLoginInfrastructureError distinguishes unavailable computation from
// evidence about an account. A wrapped timeout must not consume account
// retries or change a credential's lifecycle.
func IsLoginInfrastructureError(err error) bool {
	if err == nil {
		return false
	}
	if auth, ok := AsAuthError(err); ok && auth != nil && auth.Code == computeUnavailable {
		return true
	}
	var failure *sentinelcore.ComputeError
	return errors.As(err, &failure)
}
