package sentinel

import (
	"bytes"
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

// Use a loopback-only transport for testing the core independently of the
// account package. The Web adapter has its own request and cookie checks.
type fixtureLoginTransport struct {
	endpoint *httptest.Server
}

func (f fixtureLoginTransport) Request(ctx context.Context, input map[string]any) (int, []byte, error) {
	if f.endpoint == nil {
		return 0, nil, errors.New("test transport has no endpoint")
	}
	payload, err := json.Marshal(input)
	if err != nil {
		return 0, nil, err
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, f.endpoint.URL, bytes.NewReader(payload))
	if err != nil {
		return 0, nil, err
	}
	res, err := f.endpoint.Client().Do(r)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	return res.StatusCode, body, err
}
func (f fixtureLoginTransport) Commit(string) error    { return nil }
func (f fixtureLoginTransport) TransportKey() string   { return "fixture" }
func (f fixtureLoginTransport) SDKFetcher() SDKFetcher { return nil }

func TestSentinelRequirementsAndPoW(t *testing.T) {
	t.Parallel()
	fixedNow := time.Date(2026, time.July, 16, 12, 30, 0, 0, time.UTC)
	generator, err := NewGenerator("00000000-0000-4000-8000-000000000001", browserprofile.DefaultPersona(), zeroReader{}, func() time.Time { return fixedNow })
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
	persona := browserprofile.CanonicalPersona(browserprofile.DefaultPersona())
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
			sentinel, err := NewLoginSession(fixtureLoginTransport{server}, LoginOptions{BaseURL: server.URL, DeviceID: "00000000-0000-4000-8000-000000000001", Persona: browserprofile.DefaultPersona(), Reader: zeroReader{}, Now: time.Now})
			if err != nil {
				t.Fatal(err)
			}
			vmCalled := false
			sentinel.turnstileSolver = func(context.Context, string, string, ConversationTurnstileEnvironment, io.Reader, func() time.Time) (string, error) {
				vmCalled = true
				return "", errors.New("Turnstile VM must not run")
			}
			_, tokenErr := sentinel.Token(context.Background(), "password_verify")
			authError, ok := tokenErr.(*LoginError)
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

	identity := browserprofile.IdentityForSlot(browserprofile.DefaultPersona(), 17)
	sentinel, err := NewLoginSession(fixtureLoginTransport{server}, LoginOptions{BaseURL: server.URL, DeviceID: deviceID, Identity: identity, Persona: browserprofile.DefaultPersona(), Reader: zeroReader{}, Now: time.Now})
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
	sentinel, err := NewLoginSession(fixtureLoginTransport{server}, LoginOptions{BaseURL: server.URL, DeviceID: "00000000-0000-4000-8000-000000000001", Persona: browserprofile.DefaultPersona(), Reader: zeroReader{}, Now: time.Now})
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
