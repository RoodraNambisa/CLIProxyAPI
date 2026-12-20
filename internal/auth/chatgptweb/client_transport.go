package chatgptweb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	fhttpcookiejar "github.com/bogdanfinn/fhttp/cookiejar"
	tls_client "github.com/bogdanfinn/tls-client"
	log "github.com/sirupsen/logrus"
)

func (client *Client) do(ctx context.Context, followRedirect, replayable bool, method, targetURL string, headers map[string]string, body io.Reader) (*fhttp.Response, []byte, error) {
	if client == nil {
		return nil, nil, fmt.Errorf("browser client is nil")
	}
	var bodyBytes []byte
	if body != nil {
		var errRead error
		bodyBytes, errRead = io.ReadAll(body)
		if errRead != nil {
			return nil, nil, fmt.Errorf("read request body: %w", errRead)
		}
	}
	attempts := 1
	if client.loginRetry != nil && replayable {
		attempts = max(1, client.loginRetry.attempts)
	}
	stage := loginRequestStage(targetURL)
	for attempt := 1; attempt <= attempts; attempt++ {
		var requestBody io.Reader
		if bodyBytes != nil {
			requestBody = bytes.NewReader(bodyBytes)
		}
		httpClient := client.noRedirect
		if followRedirect {
			httpClient = client.follow
		}
		response, errRequest := client.doStream(ctx, httpClient, method, targetURL, headers, requestBody)
		if errRequest != nil {
			if client.loginRetry != nil && replayable && attempt < attempts {
				log.WithFields(loginRequestLogFields(targetURL, stage, 0, attempt, attempts)).
					Warn("chatgpt web login request failed; rotating proxy")
				if errRetry := client.prepareLoginRequestRetry(ctx, attempt); errRetry == nil {
					continue
				} else {
					errRequest = errors.Join(errRequest, errRetry)
				}
			}
			if client.loginRetry != nil {
				return nil, nil, &loginRequestError{
					stage:    stage,
					attempts: attempt,
					cause:    errRequest,
				}
			}
			return nil, nil, errRequest
		}
		payload, errRead := io.ReadAll(response.Body)
		errClose := response.Body.Close()
		if errRead != nil || errClose != nil {
			errResponse := errors.Join(errRead, errClose)
			if client.loginRetry != nil && replayable && attempt < attempts {
				log.WithFields(loginRequestLogFields(targetURL, stage, response.StatusCode, attempt, attempts)).
					Warn("chatgpt web login response failed; rotating proxy")
				if errRetry := client.prepareLoginRequestRetry(ctx, attempt); errRetry == nil {
					continue
				} else {
					errResponse = errors.Join(errResponse, errRetry)
				}
			}
			if client.loginRetry != nil {
				return response, nil, &loginRequestError{
					stage:    stage,
					status:   response.StatusCode,
					attempts: attempt,
					cause:    errResponse,
				}
			}
			return response, nil, fmt.Errorf("read or close response body: %w", errResponse)
		}
		if client.loginRetry != nil && isCloudflareChallenge(response, payload) {
			log.WithFields(loginRequestLogFields(targetURL, stage, response.StatusCode, attempt, attempts)).
				Warn("chatgpt web login request encountered a Cloudflare challenge")
			if replayable && attempt < attempts {
				if errRetry := client.prepareLoginRequestRetry(ctx, attempt); errRetry == nil {
					continue
				} else {
					return response, payload, newLoginChallengeError(targetURL, stage, attempt, response, payload, errRetry)
				}
			}
			return response, payload, newLoginChallengeError(targetURL, stage, attempt, response, payload, nil)
		}
		return response, payload, nil
	}
	return nil, nil, &loginRequestError{stage: stage, attempts: attempts}
}

func (client *Client) prepareLoginRequestRetry(ctx context.Context, retryNumber int) error {
	if client == nil || client.loginRetry == nil || client.loginRetry.selector == nil {
		return nil
	}
	if errDelay := waitLoginRetry(ctx, client.loginRetry.delay, retryNumber); errDelay != nil {
		return errDelay
	}
	proxyURL, errProxy := client.loginRetry.selector.next()
	if errProxy != nil {
		return errProxy
	}
	replacement, errClient := newClientWithSessionCookiePolicy(
		client.persona,
		proxyURL,
		client.ExportCookies(),
		client.acquisitionTimeout,
		client.sendSessionCookies,
		false,
		client.tlsOptions,
	)
	if errClient != nil {
		return errClient
	}
	replacement.accessTokenGuard.Store(client.accessTokenGuard.Load())
	oldFollow := client.follow
	oldNoRedirect := client.noRedirect
	oldTracker := client.acquisitionTracker
	client.follow = replacement.follow
	client.noRedirect = replacement.noRedirect
	client.jar = replacement.jar
	client.proxyURL = replacement.proxyURL
	client.acquisitionTracker = replacement.acquisitionTracker
	replacement.follow = nil
	replacement.noRedirect = nil
	if oldFollow != nil {
		oldFollow.CloseIdleConnections()
	}
	if oldNoRedirect != nil {
		oldNoRedirect.CloseIdleConnections()
	}
	if oldTracker != nil {
		oldTracker.closeAll()
	}
	return nil
}

func (client *Client) doStream(ctx context.Context, httpClient tls_client.HttpClient, method, targetURL string, headers map[string]string, body io.Reader) (*fhttp.Response, error) {
	if client == nil || httpClient == nil {
		return nil, fmt.Errorf("browser client is nil")
	}
	request, err := fhttp.NewRequest(strings.ToUpper(strings.TrimSpace(method)), targetURL, body)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	request = request.WithContext(ctx)
	client.applyHeaders(request, headers)
	if errContext := ctx.Err(); errContext != nil {
		return nil, errContext
	}
	if errExpiry := client.checkAccessTokenExpiry(request); errExpiry != nil {
		return nil, errExpiry
	}
	client.runBeforeRequest()
	return httpClient.Do(request)
}

func (client *Client) runBeforeRequest() {
	client.beforeRequestOnce.Do(func() {
		client.beforeRequestMu.RLock()
		hook := client.beforeRequest
		client.beforeRequestMu.RUnlock()
		if hook != nil {
			hook()
		}
	})
}

// SetBeforeRequestHook installs a one-shot callback invoked immediately before
// this client performs its first upstream HTTP request.
func (client *Client) SetBeforeRequestHook(hook func()) {
	if client != nil {
		client.beforeRequestMu.Lock()
		client.beforeRequest = hook
		client.beforeRequestMu.Unlock()
	}
}

func (client *Client) applyHeaders(request *fhttp.Request, overrides map[string]string) {
	major := chromeMajor(client.persona.UserAgent)
	platform := secCHPlatform(client.persona.Platform)
	// Header.Set canonicalizes override keys. Defaults must use the same form
	// or both values survive and are sent as duplicate HTTP/1 and HTTP/2 fields.
	request.Header = fhttp.Header{
		"Accept":             {"application/json"},
		"Accept-Encoding":    {"gzip, deflate, br"},
		"Accept-Language":    {client.persona.AcceptLanguage},
		"Cache-Control":      {"no-cache"},
		"Dnt":                {"1"},
		"Sec-Ch-Ua":          {fmt.Sprintf(`"Google Chrome";v="%s", "Chromium";v="%s", "Not.A/Brand";v="24"`, major, major)},
		"Sec-Ch-Ua-Mobile":   {"?0"},
		"Sec-Ch-Ua-Platform": {platform},
		"User-Agent":         {client.persona.UserAgent},
		fhttp.HeaderOrderKey: {
			"accept", "content-type", "origin", "referer", "user-agent",
			"sec-ch-ua", "sec-ch-ua-mobile", "sec-ch-ua-platform",
			"sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest",
			"accept-encoding", "accept-language",
		},
	}
	for key, value := range overrides {
		request.Header.Set(key, value)
	}
	if locale := client.browserLocale.Load(); locale != nil && locale.Language != "" {
		request.Header.Set("Accept-Language", locale.AcceptLanguage())
		if request.Header.Get("Oai-Language") != "" {
			request.Header.Set("Oai-Language", locale.Language)
		}
	}
}

func chromeMajor(userAgent string) string {
	const marker = "Chrome/"
	start := strings.Index(userAgent, marker)
	if start < 0 {
		return "146"
	}
	value := userAgent[start+len(marker):]
	end := strings.IndexByte(value, '.')
	if end >= 0 {
		value = value[:end]
	}
	if _, err := strconv.Atoi(value); err != nil {
		return "146"
	}
	return value
}

func secCHPlatform(platform string) string {
	switch strings.ToLower(strings.TrimSpace(platform)) {
	case "macintel", "macos":
		return `"macOS"`
	case "linux", "linux x86_64":
		return `"Linux"`
	default:
		return `"Windows"`
	}
}

func (client *Client) SetCookie(rawURL, name, value string) error {
	if client == nil || client.follow == nil {
		return fmt.Errorf("browser client is nil")
	}
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || parsedURL.Hostname() == "" {
		return fmt.Errorf("invalid cookie URL %q", rawURL)
	}
	client.follow.SetCookies(parsedURL, []*fhttp.Cookie{{
		Name:   name,
		Value:  value,
		Path:   "/",
		Domain: parsedURL.Hostname(),
		Secure: strings.EqualFold(parsedURL.Scheme, "https"),
	}})
	return nil
}

func (client *Client) ExportCookies() []Cookie {
	if client == nil || client.jar == nil {
		return []Cookie{}
	}
	allCookies := client.jar.GetAllCookies()
	hosts := make([]string, 0, len(allCookies))
	for host := range allCookies {
		hosts = append(hosts, host)
	}
	sort.Strings(hosts)

	result := make([]Cookie, 0)
	for _, host := range hosts {
		cookies := allCookies[host]
		sort.SliceStable(cookies, func(left, right int) bool {
			return cookies[left].Name < cookies[right].Name
		})
		for _, cookie := range cookies {
			if cookie == nil || cookie.Name == "" {
				continue
			}
			expires := ""
			if !cookie.Expires.IsZero() {
				expires = cookie.Expires.UTC().Format(time.RFC3339Nano)
			}
			result = append(result, Cookie{
				Name:       cookie.Name,
				Value:      cookie.Value,
				Path:       cookie.Path,
				Domain:     cookie.Domain,
				Host:       host,
				Expires:    expires,
				RawExpires: cookie.RawExpires,
				MaxAge:     cookie.MaxAge,
				Secure:     cookie.Secure,
				HTTPOnly:   cookie.HttpOnly,
				SameSite:   int(cookie.SameSite),
			})
		}
	}
	result, _ = normalizeSessionCookies(result)
	return result
}

func (client *Client) RestoreCookies(cookies []Cookie) error {
	if client == nil || client.follow == nil {
		return fmt.Errorf("browser client is nil")
	}
	return restoreCookies(client.jar, cookies)
}

func restoreCookies(jar fhttp.CookieJar, cookies []Cookie) error {
	if jar == nil {
		return fmt.Errorf("cookie jar is nil")
	}
	for _, persisted := range cookies {
		if strings.TrimSpace(persisted.Name) == "" {
			return fmt.Errorf("cookie name is empty")
		}
		host := strings.TrimPrefix(strings.TrimSpace(persisted.Domain), ".")
		if host == "" {
			host = strings.TrimPrefix(strings.TrimSpace(persisted.Host), ".")
		}
		if host == "" {
			return fmt.Errorf("cookie %q has no host or domain", persisted.Name)
		}
		scheme := "http"
		if persisted.Secure {
			scheme = "https"
		}
		targetURL, err := url.Parse(scheme + "://" + host)
		if err != nil {
			return fmt.Errorf("restore cookie %q: %w", persisted.Name, err)
		}
		expires := time.Time{}
		if persisted.Expires != "" {
			expires, err = time.Parse(time.RFC3339Nano, persisted.Expires)
			if err != nil {
				return fmt.Errorf("restore cookie %q expiration: %w", persisted.Name, err)
			}
		} else if strings.TrimSpace(persisted.RawExpires) != "" {
			if parsedExpiry, parseErr := http.ParseTime(strings.TrimSpace(persisted.RawExpires)); parseErr == nil {
				expires = parsedExpiry
			}
		}
		if !expires.IsZero() && !expires.After(time.Now()) {
			continue
		}
		path := persisted.Path
		if path == "" {
			path = "/"
		}
		jar.SetCookies(targetURL, []*fhttp.Cookie{{
			Name:       persisted.Name,
			Value:      persisted.Value,
			Path:       path,
			Domain:     persisted.Domain,
			Expires:    expires,
			RawExpires: persisted.RawExpires,
			MaxAge:     persisted.MaxAge,
			Secure:     persisted.Secure,
			HttpOnly:   persisted.HTTPOnly,
			SameSite:   fhttp.SameSite(persisted.SameSite),
		}})
	}
	return nil
}

func credentialCookieValueForURL(cookies []Cookie, rawURL, name string) (string, error) {
	targetURL, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || targetURL.Hostname() == "" {
		return "", fmt.Errorf("invalid cookie URL %q", rawURL)
	}
	jar, err := fhttpcookiejar.New(nil)
	if err != nil {
		return "", fmt.Errorf("create scoped cookie jar: %w", err)
	}
	if err = restoreCookies(jar, cookies); err != nil {
		return "", err
	}
	for _, cookie := range jar.Cookies(targetURL) {
		if cookie != nil && cookie.Name == name {
			if value := strings.TrimSpace(cookie.Value); value != "" {
				return value, nil
			}
		}
	}
	return "", nil
}

func (client *Client) CloneWithProxy(proxyURL string) (*Client, error) {
	if client == nil {
		return nil, fmt.Errorf("browser client is nil")
	}
	cloned, err := newClientWithSessionCookiePolicy(
		client.persona,
		proxyURL,
		client.ExportCookies(),
		0,
		client.sendSessionCookies,
		false,
		client.tlsOptions,
	)
	if err == nil {
		cloned.accessTokenGuard.Store(client.accessTokenGuard.Load())
		cloned.browserTimezone.Store(client.browserTimezone.Load())
		cloned.browserLocale.Store(client.browserLocale.Load())
	}
	return cloned, err
}
