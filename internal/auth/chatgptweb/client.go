package chatgptweb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	tls_client "github.com/bogdanfinn/tls-client"
	"github.com/bogdanfinn/tls-client/profiles"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

type Client struct {
	follow             tls_client.HttpClient
	noRedirect         tls_client.HttpClient
	jar                tls_client.CookieJar
	sendSessionCookies bool
	persona            Persona
	tlsOptions         TLSOptions
	proxyURL           string
	acquisitionTimeout time.Duration
	acquisitionTracker *connectionTracker
	pollMu             sync.Mutex
	pollTransport      *pollTransport
	pollGeneration     uint64
	pollCancelGrace    time.Duration
	loginRetry         *loginClientRetry
	beforeRequestMu    sync.RWMutex
	beforeRequest      func()
	beforeRequestOnce  sync.Once
	requestCancelStop  func() bool
	accessTokenGuard   atomic.Pointer[accessTokenExpiryGuard]
	browserTimezone    atomic.Pointer[BrowserTimezone]
	browserLocale      atomic.Pointer[BrowserLocale]
}

const defaultPollCancellationGrace = 2 * time.Second

type pollTransport struct {
	client     tls_client.HttpClient
	tracker    *connectionTracker
	generation uint64
}

type pollRequestControl struct {
	client     *Client
	generation uint64
	grace      time.Duration

	mu       sync.Mutex
	body     io.Closer
	canceled bool
	done     chan struct{}
	doneOnce sync.Once
	stop     func() bool
}

type pollResponseBody struct {
	io.ReadCloser
	control *pollRequestControl
	once    sync.Once
}

// accessTokenCookieJar retains all server-issued cookies but withholds browser
// session cookies from access-token-authenticated requests.
type accessTokenCookieJar struct {
	delegate tls_client.CookieJar
}

func NewClient(persona Persona, proxyURL string, cookies []Cookie, options ...TLSOptions) (*Client, error) {
	return newClient(persona, proxyURL, cookies, 0, options...)
}

// NewRequestClient owns its transports for one cancellable logical request.
// No socket deadline is installed; cancellation closes only this client's sockets.
func NewRequestClient(ctx context.Context, persona Persona, proxyURL string, cookies []Cookie, sendSessionCookies bool, options ...TLSOptions) (*Client, error) {
	if len(options) == 0 {
		options = []TLSOptions{TLSOptionsFromContext(ctx)}
	}
	client, err := newClientWithSessionCookiePolicy(persona, proxyURL, cookies, 0, sendSessionCookies, true, options...)
	if err != nil {
		return nil, err
	}
	client.requestCancelStop = context.AfterFunc(ctx, func() {
		client.CloseActiveAcquisitionConnections()
		client.pollMu.Lock()
		poll := client.pollTransport
		client.pollMu.Unlock()
		if poll != nil {
			client.retirePollTransport(poll.generation)
		}
	})
	return client, nil
}

func NewAcquisitionClient(persona Persona, proxyURL string, cookies []Cookie, timeout time.Duration, options ...TLSOptions) (*Client, error) {
	if timeout <= 0 {
		timeout = DefaultAcquisitionTimeout
	}
	return newClient(persona, proxyURL, cookies, timeout, options...)
}

// NewAccessTokenClient creates a runtime client that authenticates with an
// access token without sending the persisted browser session cookie.
func NewAccessTokenClient(persona Persona, proxyURL string, cookies []Cookie, options ...TLSOptions) (*Client, error) {
	return newClientWithSessionCookiePolicy(persona, proxyURL, cookies, 0, false, false, options...)
}

// NewAccessTokenAcquisitionClient is the bounded-acquisition variant of
// NewAccessTokenClient.
func NewAccessTokenAcquisitionClient(persona Persona, proxyURL string, cookies []Cookie, timeout time.Duration, options ...TLSOptions) (*Client, error) {
	if timeout <= 0 {
		timeout = DefaultAcquisitionTimeout
	}
	return newClientWithSessionCookiePolicy(persona, proxyURL, cookies, timeout, false, false, options...)
}

func newClient(persona Persona, proxyURL string, cookies []Cookie, timeout time.Duration, options ...TLSOptions) (*Client, error) {
	return newClientWithSessionCookiePolicy(persona, proxyURL, cookies, timeout, true, false, options...)
}

func newClientWithSessionCookiePolicy(
	persona Persona,
	proxyURL string,
	cookies []Cookie,
	timeout time.Duration,
	sendSessionCookies bool,
	trackRequest bool,
	options ...TLSOptions,
) (*Client, error) {
	persona = browserprofile.CanonicalPersona(persona)
	proxyURL = strings.TrimSpace(proxyURL)
	cookies, _ = normalizeSessionCookies(cookies)
	tlsOptions := resolvedTLSOptions(options)
	profile, ok := findTLSProfile(persona.Profile, tlsOptions)
	if !ok {
		return nil, fmt.Errorf("unsupported TLS profile %q", persona.Profile)
	}

	baseJar := tls_client.NewCookieJar()
	var jar tls_client.CookieJar = baseJar
	if !sendSessionCookies {
		jar = &accessTokenCookieJar{delegate: baseJar}
	}
	var acquisitionTracker *connectionTracker
	if timeout > 0 || trackRequest {
		acquisitionTracker = newConnectionTracker()
	}
	client := &Client{
		jar:                jar,
		sendSessionCookies: sendSessionCookies,
		persona:            persona,
		tlsOptions:         tlsOptions,
		proxyURL:           proxyURL,
		acquisitionTimeout: timeout,
		acquisitionTracker: acquisitionTracker,
		pollCancelGrace:    defaultPollCancellationGrace,
	}
	newHTTPClient := func(followRedirect bool) (tls_client.HttpClient, error) {
		return newBrowserHTTPClient(profile, jar, proxyURL, timeout, followRedirect, acquisitionTracker, timeout > 0,
			func(request *fhttp.Request, via []*fhttp.Request) error {
				if len(via) >= 10 {
					return errors.New("stopped after 10 redirects")
				}
				return client.checkAccessTokenExpiry(request)
			})
	}

	follow, err := newHTTPClient(true)
	if err != nil {
		return nil, fmt.Errorf("create redirect-following browser client: %w", err)
	}
	noRedirect, err := newHTTPClient(false)
	if err != nil {
		follow.CloseIdleConnections()
		return nil, fmt.Errorf("create no-redirect browser client: %w", err)
	}
	client.follow = follow
	client.noRedirect = noRedirect
	if err := client.RestoreCookies(cookies); err != nil {
		client.CloseIdleConnections()
		return nil, err
	}
	return client, nil
}

func (jar *accessTokenCookieJar) SetCookies(targetURL *url.URL, cookies []*fhttp.Cookie) {
	if jar == nil || jar.delegate == nil {
		return
	}
	jar.delegate.SetCookies(targetURL, cookies)
}

func (jar *accessTokenCookieJar) Cookies(targetURL *url.URL) []*fhttp.Cookie {
	if jar == nil || jar.delegate == nil {
		return nil
	}
	cookies := jar.delegate.Cookies(targetURL)
	filtered := make([]*fhttp.Cookie, 0, len(cookies))
	for _, cookie := range cookies {
		if cookie == nil || isSessionCookieName(cookie.Name) {
			continue
		}
		filtered = append(filtered, cookie)
	}
	return filtered
}

func (jar *accessTokenCookieJar) GetAllCookies() map[string][]*fhttp.Cookie {
	if jar == nil || jar.delegate == nil {
		return nil
	}
	return jar.delegate.GetAllCookies()
}

func findTLSProfile(name string, options ...TLSOptions) (profiles.ClientProfile, bool) {
	if strings.EqualFold(strings.TrimSpace(name), "chrome_146") {
		if resolvedTLSOptions(options).TrustAnchorsEnabled {
			return profiles.Chrome_146, true
		}
		return chatGPTWebChrome146Profile(), true
	}
	return profiles.ClientProfile{}, false
}

func newBrowserHTTPClient(
	profile profiles.ClientProfile,
	jar tls_client.CookieJar,
	proxyURL string,
	timeout time.Duration,
	followRedirect bool,
	tracker *connectionTracker,
	disableKeepAlives bool,
	redirectChecks ...func(*fhttp.Request, []*fhttp.Request) error,
) (tls_client.HttpClient, error) {
	timeoutMilliseconds := 0
	if timeout > 0 {
		timeoutMilliseconds = max(1, int(timeout/time.Millisecond))
	}
	options := []tls_client.HttpClientOption{
		tls_client.WithClientProfile(profile),
		tls_client.WithCookieJar(jar),
		tls_client.WithRandomTLSExtensionOrder(),
		tls_client.WithTimeoutMilliseconds(timeoutMilliseconds),
	}
	if len(redirectChecks) > 0 {
		options = append(options, tls_client.WithCustomRedirectFunc(redirectChecks[0]))
	}
	if tracker != nil {
		options = append(options, tls_client.WithProxyDialerFactory(tracker.dialerFactory(proxyURL)))
		if disableKeepAlives {
			options = append(options, tls_client.WithTransportOptions(&tls_client.TransportOptions{DisableKeepAlives: true}))
		}
	} else if proxyURL != "" {
		parsedProxy, errParse := url.Parse(proxyURL)
		if errParse == nil && (strings.EqualFold(parsedProxy.Scheme, "http") || strings.EqualFold(parsedProxy.Scheme, "https")) {
			// The dependency's CONNECT dialer treats a zero timeout as an
			// immediate deadline. Our shared dialer uses request cancellation.
			options = append(options, tls_client.WithProxyDialerFactory(browserProxyDialerFactory(proxyURL, nil)))
		} else {
			options = append(options, tls_client.WithProxyUrl(proxyURL))
		}
	}
	httpClient, err := tls_client.NewHttpClient(tls_client.NewNoopLogger(), options...)
	if err != nil {
		return nil, err
	}
	httpClient.SetFollowRedirect(followRedirect)
	return httpClient, nil
}

func (client *Client) Persona() Persona {
	if client == nil {
		return Persona{}
	}
	return client.persona
}

func (client *Client) RequestScoped() bool { return client != nil && client.requestCancelStop != nil }

func (client *Client) ProxyURL() string {
	if client == nil {
		return ""
	}
	return client.proxyURL
}

func (client *Client) CloseIdleConnections() {
	if client == nil {
		return
	}
	if client.requestCancelStop != nil {
		client.requestCancelStop()
	}
	if client.follow != nil {
		client.follow.CloseIdleConnections()
	}
	if client.noRedirect != nil {
		client.noRedirect.CloseIdleConnections()
	}
	client.pollMu.Lock()
	poll := client.pollTransport
	client.pollMu.Unlock()
	if poll != nil && poll.client != nil {
		poll.client.CloseIdleConnections()
	}
}

func (client *Client) CloseActiveAcquisitionConnections() {
	if client == nil || client.acquisitionTracker == nil {
		return
	}
	client.acquisitionTracker.closeAll()
}

func (client *Client) DoFollow(ctx context.Context, method, targetURL string, headers map[string]string, body io.Reader) (*fhttp.Response, []byte, error) {
	return client.do(ctx, true, true, method, targetURL, headers, body)
}

// DoFollowOnce executes a redirect-following request without replaying it.
func (client *Client) DoFollowOnce(ctx context.Context, method, targetURL string, headers map[string]string, body io.Reader) (*fhttp.Response, []byte, error) {
	return client.do(ctx, true, false, method, targetURL, headers, body)
}

// DoFollowStream executes a redirect-following request without buffering or
// closing the response body. The caller must close the body.
func (client *Client) DoFollowStream(ctx context.Context, method, targetURL string, headers map[string]string, body io.Reader) (*fhttp.Response, error) {
	return client.doStream(ctx, client.follow, method, targetURL, headers, body)
}

func (client *Client) DoNoRedirect(ctx context.Context, method, targetURL string, headers map[string]string, body io.Reader) (*fhttp.Response, []byte, error) {
	return client.do(ctx, false, true, method, targetURL, headers, body)
}

// DoNoRedirectOnce executes one no-redirect request without replaying it.
func (client *Client) DoNoRedirectOnce(ctx context.Context, method, targetURL string, headers map[string]string, body io.Reader) (*fhttp.Response, []byte, error) {
	return client.do(ctx, false, false, method, targetURL, headers, body)
}

// DoNoRedirectStream executes a request without following redirects, buffering,
// or closing the response body. The caller must close the body.
func (client *Client) DoNoRedirectStream(ctx context.Context, method, targetURL string, headers map[string]string, body io.Reader) (*fhttp.Response, error) {
	return client.doStream(ctx, client.noRedirect, method, targetURL, headers, body)
}

// DoPollNoRedirectStream executes an idempotent image status request on a
// dedicated transport so forced poll cleanup cannot terminate the primary SSE.
func (client *Client) DoPollNoRedirectStream(ctx context.Context, method, targetURL string, headers map[string]string, body io.Reader) (*fhttp.Response, error) {
	if client == nil {
		return nil, fmt.Errorf("browser client is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	poll, errPoll := client.currentPollTransport()
	if errPoll != nil {
		return nil, errPoll
	}
	control := &pollRequestControl{
		client:     client,
		generation: poll.generation,
		grace:      client.pollCancelGrace,
		done:       make(chan struct{}),
	}
	if control.grace <= 0 {
		control.grace = defaultPollCancellationGrace
	}
	control.stop = context.AfterFunc(ctx, control.cancel)
	response, errRequest := client.doStream(ctx, poll.client, method, targetURL, headers, body)
	if errRequest != nil {
		control.finish()
		return nil, errRequest
	}
	if response == nil || response.Body == nil {
		control.finish()
		return response, nil
	}
	control.attach(response.Body)
	response.Body = &pollResponseBody{ReadCloser: response.Body, control: control}
	return response, nil
}

func (client *Client) currentPollTransport() (*pollTransport, error) {
	client.pollMu.Lock()
	defer client.pollMu.Unlock()
	if client.pollTransport != nil {
		return client.pollTransport, nil
	}
	profile, ok := findTLSProfile(client.persona.Profile, client.tlsOptions)
	if !ok {
		return nil, fmt.Errorf("unsupported TLS profile %q", client.persona.Profile)
	}
	tracker := newConnectionTracker()
	httpClient, errClient := newBrowserHTTPClient(profile, client.jar, client.proxyURL, 0, false, tracker, false)
	if errClient != nil {
		tracker.closeAll()
		return nil, fmt.Errorf("create image poll browser client: %w", errClient)
	}
	client.pollGeneration++
	client.pollTransport = &pollTransport{client: httpClient, tracker: tracker, generation: client.pollGeneration}
	return client.pollTransport, nil
}

func (client *Client) retirePollTransport(generation uint64) {
	if client == nil {
		return
	}
	client.pollMu.Lock()
	poll := client.pollTransport
	if poll == nil || poll.generation != generation {
		client.pollMu.Unlock()
		return
	}
	client.pollTransport = nil
	client.pollMu.Unlock()
	if poll.client != nil {
		poll.client.CloseIdleConnections()
	}
	if poll.tracker != nil {
		poll.tracker.closeAll()
	}
}

func (control *pollRequestControl) attach(body io.Closer) {
	if control == nil || body == nil {
		return
	}
	control.mu.Lock()
	control.body = body
	canceled := control.canceled
	control.mu.Unlock()
	if canceled {
		_ = body.Close()
	}
}

func (control *pollRequestControl) cancel() {
	if control == nil {
		return
	}
	control.mu.Lock()
	control.canceled = true
	body := control.body
	control.mu.Unlock()
	// Arm retirement before Close: a broken HTTP/2 body may block in Close too.
	retired := make(chan struct{})
	timer := time.AfterFunc(control.grace, func() {
		select {
		case <-control.done:
		default:
			control.client.retirePollTransport(control.generation)
		}
		close(retired)
	})
	defer timer.Stop()
	if body != nil {
		_ = body.Close()
	}
	select {
	case <-control.done:
	case <-retired:
	}
}

func (control *pollRequestControl) finish() {
	if control == nil {
		return
	}
	control.doneOnce.Do(func() { close(control.done) })
	if control.stop != nil {
		control.stop()
	}
}

func (body *pollResponseBody) Close() error {
	if body == nil {
		return nil
	}
	var errClose error
	body.once.Do(func() {
		if body.ReadCloser != nil {
			errClose = body.ReadCloser.Close()
		}
		body.control.finish()
	})
	return errClose
}

// DoSameOriginRedirectStream follows a bounded redirect chain only while every
// target remains on the exact original origin.
func (client *Client) DoSameOriginRedirectStream(ctx context.Context, method, targetURL string, headers map[string]string, maxRedirects int) (*fhttp.Response, error) {
	if maxRedirects < 0 {
		maxRedirects = 0
	}
	originalURL, err := url.Parse(strings.TrimSpace(targetURL))
	if err != nil || originalURL.Scheme == "" || originalURL.Host == "" {
		return nil, fmt.Errorf("invalid redirect origin %q", targetURL)
	}
	currentURL := originalURL
	for redirects := 0; ; redirects++ {
		response, errRequest := client.DoNoRedirectStream(ctx, method, currentURL.String(), headers, nil)
		if errRequest != nil {
			return nil, errRequest
		}
		if !isChatGPTWebRedirectStatus(response.StatusCode) {
			return response, nil
		}
		location := strings.TrimSpace(response.Header.Get("Location"))
		if location == "" {
			return response, nil
		}
		nextURL, errLocation := currentURL.Parse(location)
		if errLocation != nil || !sameChatGPTWebOrigin(originalURL, nextURL) {
			return response, nil
		}
		if redirects >= maxRedirects {
			_ = response.Body.Close()
			return nil, fmt.Errorf("chatgpt web redirect chain exceeds %d hops", maxRedirects)
		}
		if errClose := response.Body.Close(); errClose != nil {
			return nil, fmt.Errorf("close redirect response body: %w", errClose)
		}
		currentURL = nextURL
		if response.StatusCode == http.StatusSeeOther {
			method = http.MethodGet
		}
	}
}

func isChatGPTWebRedirectStatus(status int) bool {
	switch status {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return true
	default:
		return false
	}
}

func sameChatGPTWebOrigin(left, right *url.URL) bool {
	if left == nil || right == nil {
		return false
	}
	if !strings.EqualFold(left.Scheme, right.Scheme) ||
		!strings.EqualFold(left.Hostname(), right.Hostname()) {
		return false
	}
	return chatGPTWebOriginPort(left) == chatGPTWebOriginPort(right)
}

func chatGPTWebOriginPort(value *url.URL) string {
	if value == nil {
		return ""
	}
	port := value.Port()
	if port == "" {
		switch strings.ToLower(strings.TrimSpace(value.Scheme)) {
		case "http":
			return "80"
		case "https":
			return "443"
		}
		return ""
	}
	if number, errPort := strconv.Atoi(port); errPort == nil {
		return strconv.Itoa(number)
	}
	return port
}

func (client *Client) DoJSON(ctx context.Context, followRedirect bool, method, targetURL string, headers map[string]string, body any) (*fhttp.Response, []byte, error) {
	return client.doJSON(ctx, followRedirect, true, method, targetURL, headers, body)
}

// DoJSONOnce executes one JSON request without replaying it.
func (client *Client) DoJSONOnce(ctx context.Context, followRedirect bool, method, targetURL string, headers map[string]string, body any) (*fhttp.Response, []byte, error) {
	return client.doJSON(ctx, followRedirect, false, method, targetURL, headers, body)
}

func (client *Client) doJSON(ctx context.Context, followRedirect, replayable bool, method, targetURL string, headers map[string]string, body any) (*fhttp.Response, []byte, error) {
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return nil, nil, fmt.Errorf("encode request body: %w", err)
		}
		reader = bytes.NewReader(payload)
	}
	return client.do(ctx, followRedirect, replayable, method, targetURL, headers, reader)
}

// DoJSONStream executes a JSON request without buffering, closing the response
// body, or following redirects. SSE POST bodies and proof headers must not be
// replayed to a redirected origin.
func (client *Client) DoJSONStream(ctx context.Context, method, targetURL string, headers map[string]string, body any) (*fhttp.Response, error) {
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode request body: %w", err)
		}
		reader = bytes.NewReader(payload)
	}
	return client.doStream(ctx, client.noRedirect, method, targetURL, headers, reader)
}
