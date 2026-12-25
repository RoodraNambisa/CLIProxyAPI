package chatgptweb

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sentinelcore "github.com/router-for-me/CLIProxyAPI/v6/internal/sentinel"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcontract"
)

type zeroReader struct{}

func (zeroReader) Read(buffer []byte) (int, error) {
	clear(buffer)
	return len(buffer), nil
}

type sentinelTestObserver struct {
	token  string
	closed bool
}

func (observer *sentinelTestObserver) Snapshot(context.Context) (string, error) {
	return observer.token, nil
}

func (observer *sentinelTestObserver) Close() {
	observer.closed = true
}

func TestSentinelTokenRequest(t *testing.T) {
	t.Parallel()
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/backend-api/sentinel/req" {
			http.NotFound(response, request)
			return
		}
		if request.Header.Get("Content-Type") != "text/plain;charset=UTF-8" {
			t.Errorf("Content-Type = %q", request.Header.Get("Content-Type"))
		}
		body, _ := io.ReadAll(request.Body)
		var input map[string]any
		if err := json.Unmarshal(body, &input); err != nil {
			t.Errorf("decode sentinel request: %v", err)
		}
		if input["flow"] != "password_verify" || !strings.HasPrefix(stringValue(input["p"]), "gAAAAAC") {
			t.Errorf("sentinel request = %#v", input)
		}
		response.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(response, `{"token":"challenge-token","proofofwork":{"required":true,"seed":"fixture","difficulty":"ffffffff"}}`)
	}))
	defer server.Close()

	client, err := NewClient(DefaultPersona(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	sentinel, err := newTestLoginSession(client, server.URL, server.URL, "00000000-0000-4000-8000-000000000001", zeroReader{}, time.Now, nil)
	if err != nil {
		t.Fatal(err)
	}
	token, err := sentinel.Token(context.Background(), "password_verify")
	if err != nil {
		t.Fatal(err)
	}
	var header map[string]any
	if err := json.Unmarshal([]byte(token), &header); err != nil {
		t.Fatal(err)
	}
	if header["c"] != "challenge-token" || !strings.HasPrefix(stringValue(header["p"]), "gAAAAAB") {
		t.Fatalf("sentinel header = %#v", header)
	}
	foundCookie := false
	for _, cookie := range client.ExportCookies() {
		if cookie.Name == "oai-sc" && cookie.Value == "0challenge-token" {
			foundCookie = true
		}
	}
	if !foundCookie {
		t.Fatal("oai-sc cookie was not persisted")
	}
}

func TestSentinelHeadersIncludeRequiredSessionObserver(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(response, `{
			"token":"challenge-token",
			"proofofwork":{"required":false},
			"so":{"required":true,"collector_dx":"collector","snapshot_dx":"snapshot"}
		}`)
	}))
	defer server.Close()

	client, errClient := NewClient(DefaultPersona(), "", nil)
	if errClient != nil {
		t.Fatal(errClient)
	}
	defer client.CloseIdleConnections()
	deviceID := "00000000-0000-4000-8000-000000000001"
	observer := &sentinelTestObserver{token: `{"so":"snapshot"}`}
	var received sentinelcore.SDKRequest
	start := func(_ context.Context, request sentinelcore.SDKRequest) (sentinelcore.ObserverHandle, error) {
		received = request
		return observer, nil
	}
	sentinel, errSentinel := newTestLoginSession(client, server.URL, server.URL, deviceID, zeroReader{}, time.Now, start)
	if errSentinel != nil {
		t.Fatal(errSentinel)
	}
	headers, errHeaders := sentinel.Headers(t.Context(), "email_otp_validate")
	if errHeaders != nil {
		t.Fatal(errHeaders)
	}
	if headers.Token == "" || headers.SOToken != observer.token {
		t.Fatalf("headers = %#v", headers)
	}
	if !observer.closed {
		t.Fatal("Session Observer was not closed")
	}
	if received.Flow != "email_otp_validate" || received.DeviceID != deviceID ||
		received.SDKURL != sentinelcore.DefaultConversationSentinelSDKResource().URL || received.ExpectedSHA256 != sentinelcore.DefaultConversationSentinelSDKResource().SHA256 ||
		!received.IntegrityRequired || received.Fetcher == nil ||
		received.Environment.DeviceID != deviceID ||
		received.Environment.PageStartedAt.IsZero() {
		t.Fatalf("observer request = %#v", received)
	}
	if received.Environment.Persona.UserAgent != client.Persona().UserAgent {
		t.Fatal("observer and transport personas differ")
	}
}

func TestSentinelHeadersRejectMalformedRequiredSessionObserver(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(response, `{
			"token":"challenge-token",
			"proofofwork":{"required":false},
			"so":{"required":true,"collector_dx":"collector"}
		}`)
	}))
	defer server.Close()

	client, errClient := NewClient(DefaultPersona(), "", nil)
	if errClient != nil {
		t.Fatal(errClient)
	}
	defer client.CloseIdleConnections()
	start := func(context.Context, sentinelcore.SDKRequest) (sentinelcore.ObserverHandle, error) {
		t.Fatal("malformed Observer challenge must not start the runtime")
		return nil, nil
	}
	sentinel, errSentinel := newTestLoginSession(client, server.URL, server.URL, "00000000-0000-4000-8000-000000000001", zeroReader{}, time.Now, start)
	if errSentinel != nil {
		t.Fatal(errSentinel)
	}
	_, errHeaders := sentinel.Headers(t.Context(), "email_otp_validate")
	var authError *AuthError
	if !errors.As(errHeaders, &authError) || authError.Code != "sentinel_session_observer_unavailable" {
		t.Fatalf("error = %#v", errHeaders)
	}
}

func TestSentinelTokenStopsUnsolvablePoWWhenContextCanceled(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(response, `{"token":"challenge-token","proofofwork":{"required":true,"seed":"fixture","difficulty":"!"}}`)
	}))
	defer server.Close()

	client, err := NewClient(DefaultPersona(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	powStarted := make(chan struct{})
	nowCalls := 0
	now := func() time.Time {
		nowCalls++
		if nowCalls == 4 {
			close(powStarted)
		}
		return time.Date(2026, time.July, 16, 12, 30, 0, 0, time.UTC)
	}
	sentinel, err := newTestLoginSession(client, server.URL, server.URL, "00000000-0000-4000-8000-000000000001", zeroReader{}, now, nil)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, tokenErr := sentinel.Token(ctx, "password_verify")
		result <- tokenErr
	}()
	select {
	case <-powStarted:
	case <-time.After(time.Second):
		t.Fatal("Sentinel.Token() did not start proof-of-work")
	}
	cancel()
	select {
	case tokenErr := <-result:
		if !errors.Is(tokenErr, context.Canceled) {
			t.Fatalf("Sentinel.Token() error = %v, want context.Canceled", tokenErr)
		}
	case <-time.After(time.Second):
		t.Fatal("Sentinel.Token() did not stop after context cancellation")
	}
}

func TestSentinelInteractiveChallenges(t *testing.T) {
	t.Parallel()
	for _, challenge := range []struct {
		name string
		body string
		code string
	}{
		{name: "turnstile", body: `{"token":"challenge","turnstile":{"required":true,"sitekey":"site"}}`, code: "turnstile_required"},
		{name: "arkose without challenge token", body: `{"arkose":{"required":true}}`, code: "arkose_required"},
	} {
		t.Run(challenge.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
				response.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(response, challenge.body)
			}))
			defer server.Close()
			client, err := NewClient(DefaultPersona(), "", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseIdleConnections()
			sentinel, err := newTestLoginSession(client, server.URL, server.URL, "00000000-0000-4000-8000-000000000001", zeroReader{}, time.Now, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := sentinel.Token(context.Background(), "password_verify"); err == nil {
				t.Fatal("Token() succeeded for an interactive challenge")
			} else if authError, ok := AsAuthError(err); !ok || authError.Code != challenge.code || authError.State != LifecycleInteractionRequired {
				t.Fatalf("Token() error = %#v", err)
			}
		})
	}
}

func TestSentinelIgnoresDisabledInteractiveChallenges(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(response, `{
			"token":"challenge",
			"turnstile":{"required":false,"sitekey":"unused"},
			"arkose":{"required":false,"metadata":"unused"}
		}`)
	}))
	defer server.Close()
	client, err := NewClient(DefaultPersona(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	sentinel, err := newTestLoginSession(client, server.URL, server.URL, "00000000-0000-4000-8000-000000000001", zeroReader{}, time.Now, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sentinel.Token(context.Background(), "password_verify"); err != nil {
		t.Fatalf("Token() error = %v", err)
	}
}

func TestComputeErrorsDoNotChangeCredentialLifecycle(t *testing.T) {
	cause := &sentinelcore.ComputeError{Code: "unavailable", Retryable: true}
	accounts := credentialLifecycle{now: time.Now}
	for _, relogin := range []bool{false, true} {
		credential := &Credential{LifecycleState: LifecycleActive, LifecycleUpdatedAt: "previous", LifecycleReason: "keep"}
		err := ensureAuthError(errors.Join(cause, context.DeadlineExceeded), LifecycleLoginPending)
		if err.Code != "sentinel_compute_unavailable" || err.Terminal || err.Retryable || !errors.Is(err, cause) {
			t.Fatalf("unexpected infrastructure status: %v", err)
		}
		accounts.applyFailure(credential, err, relogin)
		if credential.LifecycleState != LifecycleActive || credential.LifecycleUpdatedAt != "previous" || credential.LifecycleReason != "keep" {
			t.Fatal("compute failure altered account status")
		}
	}
}

func TestLoginComputeFailureReturnsNoAccountUpdate(t *testing.T) {
	cause := &sentinelcore.ComputeError{Code: "unavailable", Retryable: true}
	service := NewService(Options{Rand: zeroReader{}}, func(sentinelcontract.LoginTransport, sentinelcontract.LoginOptions) (sentinelcontract.LoginSession, error) {
		return nil, errors.Join(cause, context.DeadlineExceeded)
	})
	for _, relogin := range []bool{false, true} {
		current := &Credential{Email: "person@example.com", Password: "fixture", LifecycleState: LifecycleActive, LifecycleReason: "previous", LifecycleUpdatedAt: "original"}
		got, err := service.Login(t.Context(), LoginInput{Credential: current, Relogin: relogin})
		if failure, ok := AsAuthError(err); !ok || failure.Code != "sentinel_compute_unavailable" || !errors.Is(err, cause) {
			t.Fatalf("lost infrastructure failure, relogin=%v", relogin)
		}
		if got != nil {
			t.Errorf("published a %s credential on compute failure", got.LifecycleState)
		}
		if current.LifecycleState != LifecycleActive || current.LifecycleReason != "previous" || current.LifecycleUpdatedAt != "original" {
			t.Fatal("input credential changed")
		}
	}
}

func TestSentinelAdapterPreservesAuthenticationErrors(t *testing.T) {
	for _, tc := range []struct {
		code               string
		interaction, retry bool
		state              LifecycleState
	}{
		{"sentinel_rejected", true, false, LifecycleInteractionRequired},
		{"sentinel_transient_error", false, true, LifecycleLoginPending},
		{"sentinel_generation_failed", false, false, LifecycleLoginPending},
	} {
		cause := errors.New("fixture")
		err := sentinelLoginError(&sentinelcore.LoginError{Code: tc.code, Interaction: tc.interaction, Retryable: tc.retry, StatusCode: 418, Cause: cause})
		detail, ok := AsAuthError(err)
		if !ok || detail.State != tc.state || detail.Code != tc.code || detail.StatusCode != 418 || detail.Terminal == tc.retry || detail.Retryable != tc.retry || !errors.Is(err, cause) {
			t.Fatalf("incorrect adapter mapping for %s", tc.code)
		}
	}
	if sentinelLoginError(context.Canceled) != context.Canceled {
		t.Fatal("cancellation changed")
	}
}
