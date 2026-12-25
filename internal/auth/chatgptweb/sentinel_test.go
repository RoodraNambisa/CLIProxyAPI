package chatgptweb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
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

func TestSentinelRequirementsAndPoW(t *testing.T) {
	t.Parallel()
	fixedNow := time.Date(2026, time.July, 16, 12, 30, 0, 0, time.UTC)
	generator, err := NewSentinelGenerator("00000000-0000-4000-8000-000000000001", DefaultPersona(), zeroReader{}, func() time.Time { return fixedNow })
	if err != nil {
		t.Fatal(err)
	}
	requirements, err := generator.GenerateRequirementsToken()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(requirements, "gAAAAAC") {
		t.Fatalf("requirements token = %q", requirements)
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(requirements, "gAAAAAC"))
	if err != nil {
		t.Fatal(err)
	}
	var configuration []any
	if err := json.Unmarshal(decoded, &configuration); err != nil {
		t.Fatal(err)
	}
	persona := browserprofile.CanonicalPersona(DefaultPersona())
	wantScreen := fmt.Sprintf("%dx%d", persona.ScreenWidth, persona.ScreenHeight)
	if len(configuration) != 18 || configuration[0] != wantScreen || configuration[3] != float64(1) || configuration[4] != persona.UserAgent || configuration[5] != sentinelSDKURL {
		t.Fatalf("requirements configuration = %#v", configuration)
	}
	if got := fnv1a32("hello"); got != "888d766e" {
		t.Fatalf("fnv1a32(hello) = %q, want 888d766e", got)
	}

	proof, err := generator.GenerateProof("fixture-seed", "ffffffff")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(proof, "gAAAAAB") || !strings.HasSuffix(proof, "~S") {
		t.Fatalf("proof token = %q", proof)
	}
	payload := strings.TrimSuffix(strings.TrimPrefix(proof, "gAAAAAB"), "~S")
	if hash := fnv1a32("fixture-seed" + payload); hash > "ffffffff" {
		t.Fatalf("proof hash %q does not satisfy difficulty", hash)
	}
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
	sentinel, err := NewSentinel(client, server.URL, server.URL, "00000000-0000-4000-8000-000000000001", zeroReader{}, time.Now)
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
	sentinel, errSentinel := NewSentinel(client, server.URL, server.URL, deviceID, zeroReader{}, time.Now)
	if errSentinel != nil {
		t.Fatal(errSentinel)
	}
	observer := &sentinelTestObserver{token: `{"so":"snapshot"}`}
	var received SentinelSDKRequest
	headers, errHeaders := sentinel.Headers(t.Context(), "email_otp_validate", func(_ context.Context, request SentinelSDKRequest) (SentinelObserverHandle, error) {
		received = request
		return observer, nil
	})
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
		received.SDKURL != sentinelSDKURL || received.ExpectedSHA256 != sentinelSDKSHA256 ||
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
	sentinel, errSentinel := NewSentinel(
		client,
		server.URL,
		server.URL,
		"00000000-0000-4000-8000-000000000001",
		zeroReader{},
		time.Now,
	)
	if errSentinel != nil {
		t.Fatal(errSentinel)
	}
	_, errHeaders := sentinel.Headers(t.Context(), "email_otp_validate", func(_ context.Context, _ SentinelSDKRequest) (SentinelObserverHandle, error) {
		t.Fatal("malformed Observer challenge must not start the runtime")
		return nil, nil
	})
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
	sentinel, err := NewSentinel(client, server.URL, server.URL, "00000000-0000-4000-8000-000000000001", zeroReader{}, now)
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
			sentinel, err := NewSentinel(client, server.URL, server.URL, "00000000-0000-4000-8000-000000000001", zeroReader{}, time.Now)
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

func TestSentinelShortCircuitsBeforeTurnstileVM(t *testing.T) {
	for _, test := range []struct {
		name     string
		body     string
		wantCode string
	}{
		{
			name:     "missing challenge token",
			body:     `{"turnstile":{"required":true,"dx":"must-not-run"}}`,
			wantCode: "sentinel_token_missing",
		},
		{
			name:     "unsupported Arkose challenge",
			body:     `{"token":"challenge","turnstile":{"required":true,"dx":"must-not-run"},"arkose":{"required":true}}`,
			wantCode: "arkose_required",
		},
		{
			name:     "invalid proof of work",
			body:     `{"token":"challenge","turnstile":{"required":true,"dx":"must-not-run"},"proofofwork":{"required":true}}`,
			wantCode: "sentinel_pow_invalid",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
				response.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(response, test.body)
			}))
			defer server.Close()
			client, err := NewClient(DefaultPersona(), "", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseIdleConnections()
			sentinel, err := NewSentinel(client, server.URL, server.URL, "00000000-0000-4000-8000-000000000001", zeroReader{}, time.Now)
			if err != nil {
				t.Fatal(err)
			}
			vmCalled := false
			sentinel.turnstileSolver = func(context.Context, string, string, ConversationTurnstileEnvironment, io.Reader, func() time.Time) (string, error) {
				vmCalled = true
				return "", errors.New("Turnstile VM must not run")
			}
			_, tokenErr := sentinel.Token(context.Background(), "password_verify")
			authError, ok := AsAuthError(tokenErr)
			if !ok || authError.Code != test.wantCode {
				t.Fatalf("Token() error = %#v, want %s", tokenErr, test.wantCode)
			}
			if vmCalled {
				t.Fatal("Turnstile VM ran before cheap challenge validation")
			}
		})
	}
}

func TestSentinelSolvesTurnstileChallenge(t *testing.T) {
	t.Parallel()
	const deviceID = "00000000-0000-4000-8000-000000000001"
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		var input map[string]any
		if err := json.NewDecoder(request.Body).Decode(&input); err != nil {
			t.Errorf("decode sentinel request: %v", err)
			return
		}
		requirementsToken := stringValue(input["p"])
		dx := encodeConversationTurnstileProgram(t, requirementsToken, []any{
			[]any{2, 40, "turn"},
			[]any{2, 41, "stile"},
			[]any{5, 40, 41},
			[]any{7, 3, 40},
		})
		response.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(response).Encode(map[string]any{
			"token":       "challenge-token",
			"proofofwork": map[string]any{"required": false},
			"turnstile":   map[string]any{"required": true, "dx": dx},
		})
	}))
	defer server.Close()

	client, err := NewClient(DefaultPersona(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	identity := browserprofile.IdentityForSlot(client.Persona(), 17)
	sentinel, err := NewSentinelWithEnvironment(client, server.URL, server.URL, deviceID, identity, zeroReader{}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	originalSolver := sentinel.turnstileSolver
	var solverEnvironment ConversationTurnstileEnvironment
	sentinel.turnstileSolver = func(ctx context.Context, dx, requirementsToken string, environment ConversationTurnstileEnvironment, reader io.Reader, now func() time.Time) (string, error) {
		solverEnvironment = environment
		return originalSolver(ctx, dx, requirementsToken, environment, reader, now)
	}
	token, err := sentinel.Token(context.Background(), "password_verify")
	if err != nil {
		t.Fatal(err)
	}
	var header map[string]any
	if err = json.Unmarshal([]byte(token), &header); err != nil {
		t.Fatal(err)
	}
	wantTurnstile := base64.StdEncoding.EncodeToString([]byte("turnstile"))
	if header["t"] != wantTurnstile || header["c"] != "challenge-token" {
		t.Fatalf("sentinel header turnstile/challenge = %q/%q", header["t"], header["c"])
	}
	if solverEnvironment.Location != server.URL+"/backend-api/sentinel/frame.html?sv="+sentinelSDKVersion {
		t.Fatalf("Turnstile location = %q", solverEnvironment.Location)
	}
	if len(solverEnvironment.ScriptSources) != 1 || solverEnvironment.ScriptSources[0] != sentinelSDKURL {
		t.Fatalf("Turnstile script sources = %#v", solverEnvironment.ScriptSources)
	}
	if solverEnvironment.BrowserEnvironment != identity {
		t.Fatalf("Turnstile browser environment = %#v, want %#v", solverEnvironment.BrowserEnvironment, identity)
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
	sentinel, err := NewSentinel(client, server.URL, server.URL, "00000000-0000-4000-8000-000000000001", zeroReader{}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sentinel.Token(context.Background(), "password_verify"); err != nil {
		t.Fatalf("Token() error = %v", err)
	}
}

func TestSentinelIgnoresTurnstileDXWhenRequiredFlagIsFalse(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(response, `{
			"token":"challenge",
			"turnstile":{"required":false,"dx":"compact-program"}
		}`)
	}))
	defer server.Close()
	client, err := NewClient(DefaultPersona(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	sentinel, err := NewSentinel(client, server.URL, server.URL, "00000000-0000-4000-8000-000000000001", zeroReader{}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	called := false
	sentinel.turnstileSolver = func(_ context.Context, dx, _ string, _ ConversationTurnstileEnvironment, _ io.Reader, _ func() time.Time) (string, error) {
		called = true
		if dx != "compact-program" {
			t.Fatalf("dx = %q", dx)
		}
		return "solved", nil
	}
	token, err := sentinel.Token(context.Background(), "password_verify")
	if err != nil {
		t.Fatalf("Token() error = %v", err)
	}
	if called {
		t.Fatal("Turnstile VM was called for a disabled challenge")
	}
	var header map[string]any
	if err = json.Unmarshal([]byte(token), &header); err != nil {
		t.Fatal(err)
	}
	if header["t"] != "" {
		t.Fatalf("Turnstile token = %#v", header["t"])
	}
}
