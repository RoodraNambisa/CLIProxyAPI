package sentinel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

// LoginTransport is provided by the account client. Compute nodes never
// receive a browser client, credential, proxy or cookie jar.
type LoginTransport interface {
	Request(context.Context, map[string]any) (int, []byte, error)
	Commit(string) error
	TransportKey() string
	SDKFetcher() SDKFetcher
}

// LoginOptions describes the immutable browser profile selected for one
// authorization attempt. The caller retains ownership of Reader and Now.
type LoginOptions struct {
	BaseURL  string
	DeviceID string
	Persona  browserprofile.Persona
	Identity browserprofile.EnvironmentIdentity
	Locale   *browserprofile.Locale
	Timezone browserprofile.Timezone
	Reader   io.Reader
	Now      func() time.Time
}

func NewLoginSession(transport LoginTransport, opts LoginOptions) (*LoginSession, error) {
	if transport == nil {
		return nil, errors.New("sentinel login transport is nil")
	}
	generator, err := NewGeneratorWithEnvironment(opts.DeviceID, opts.Persona, opts.Identity, opts.Reader, opts.Now)
	if err != nil {
		return nil, err
	}
	if opts.Locale != nil {
		copy := *opts.Locale
		generator.locale = &copy
	}
	generator.timezone = opts.Timezone
	return &LoginSession{
		transport:       transport,
		baseURL:         opts.BaseURL,
		deviceID:        strings.TrimSpace(opts.DeviceID),
		generator:       generator,
		turnstileSolver: BuildConversationTurnstileTokenWithEnvironment,
	}, nil
}

// LoginError describes a rejected challenge. The account client translates
// it into its own lifecycle and retry vocabulary.
type LoginError struct {
	Code        string
	StatusCode  int
	Retryable   bool
	Interaction bool
	Message     string
	Cause       error
}

func (e *LoginError) Error() string { return e.Message }
func (e *LoginError) Unwrap() error { return e.Cause }
func loginError(code string, interaction bool, status int, retryable bool, message string, cause error) *LoginError {
	return &LoginError{Code: code, Interaction: interaction, StatusCode: status, Retryable: retryable, Message: message, Cause: cause}
}

type LoginSession struct {
	transport LoginTransport
	baseURL   string

	deviceID        string
	generator       *Generator
	turnstileSolver func(context.Context, string, string, ConversationTurnstileEnvironment, io.Reader, func() time.Time) (string, error)
}

// LoginHeaders contains the authentication headers derived from one
// LoginSession challenge. SOToken is present only when the challenge requires a
// Session Observer.
type LoginHeaders struct {
	Token   string
	SOToken string
}

func (sentinel *LoginSession) Token(ctx context.Context, flow string) (string, error) {
	headers, err := sentinel.generateHeaders(ctx, flow, nil, false)
	if err != nil {
		return "", err
	}
	return headers.Token, nil
}

// Headers generates both Sentinel headers for authentication endpoints that
// require a Session Observer. The observer runtime remains executor-owned.
func (sentinel *LoginSession) Headers(ctx context.Context, flow string, beginObserver ObserverStarter) (LoginHeaders, error) {
	return sentinel.generateHeaders(ctx, flow, beginObserver, true)
}

func (sentinel *LoginSession) generateHeaders(
	ctx context.Context,
	flow string,
	beginObserver ObserverStarter,
	requireObserver bool,
) (LoginHeaders, error) {
	var remote *ComputeSession
	var requirementsToken string
	var err error
	pool := computePoolFromContext(ctx)
	if pool.Enabled("login") {
		remote, err = pool.Begin(ctx, "login", ComputeInput{
			Format: "auth", Environment: ComputeEnvironment(sentinel.environment()), GeneratorSID: sentinel.generator.sid,
			Flow: flow, Clock: sentinel.generator.now(), SDKURL: sentinelSDKURL, SDKSHA256: sentinelSDKSHA256, SDKIntegrityRequired: true,
		}, ComputeHooks{Reader: sentinel.generator.random, Now: sentinel.generator.now, Fetcher: sentinel.transport.SDKFetcher()})
		if err != nil {
			return LoginHeaders{}, err
		}
		defer remote.Close()
		requirementsToken = remote.RequirementsToken()
	} else {
		requirementsToken, err = sentinel.generator.GenerateRequirementsToken()
	}
	if err != nil {
		return LoginHeaders{}, loginError("sentinel_generation_failed", false, 0, false, err.Error(), err)
	}
	requestBody := map[string]any{
		"p":    requirementsToken,
		"id":   sentinel.deviceID,
		"flow": flow,
	}
	status, payload, err := sentinel.transport.Request(ctx, requestBody)
	if err != nil {
		return LoginHeaders{}, err
	}
	if status != http.StatusOK {
		if status == http.StatusTooManyRequests || status >= http.StatusInternalServerError {
			return LoginHeaders{}, loginError("sentinel_transient_error", false, status, true, "sentinel request was not accepted", nil)
		}
		return LoginHeaders{}, loginError("sentinel_rejected", true, status, false, "sentinel interaction is required", nil)
	}

	var challenge map[string]any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&challenge); err != nil {
		return LoginHeaders{}, loginError("sentinel_response_invalid", false, status, true, "sentinel returned invalid JSON", err)
	}
	if interaction := sentinelUnsupportedInteraction(challenge); interaction != "" {
		return LoginHeaders{}, loginError(interaction, true, status, false, "interactive challenge is required", nil)
	}
	challengeToken := stringValue(challenge["token"])
	if challengeToken == "" {
		return LoginHeaders{}, loginError("sentinel_token_missing", false, status, true, "sentinel response did not include a challenge token", nil)
	}
	proofOfWork, _ := challenge["proofofwork"].(map[string]any)
	proofRequired := boolValue(proofOfWork["required"])
	proofSeed := stringValue(proofOfWork["seed"])
	if proofRequired && proofSeed == "" {
		return LoginHeaders{}, loginError("sentinel_pow_invalid", false, status, true, "sentinel proof-of-work seed is missing", nil)
	}
	if remote != nil {
		computed, errCompute := remote.Solve(ctx, ComputeChallenge(challenge, requireObserver))
		if errCompute != nil {
			return LoginHeaders{}, errCompute
		}
		headerValue, errEncode := json.Marshal(map[string]any{"p": computed.ProofToken, "t": computed.TurnstileToken, "c": challengeToken, "id": sentinel.deviceID, "flow": flow})
		if errEncode != nil {
			return LoginHeaders{}, errEncode
		}
		if errCookie := sentinel.transport.Commit(challengeToken); errCookie != nil {
			return LoginHeaders{}, errCookie
		}
		result := LoginHeaders{Token: string(headerValue)}
		if requireObserver && sentinelObserverChallengeRequired(challenge) {
			result.SOToken, err = remote.Snapshot(ctx)
		}
		return result, err
	}
	environment := sentinel.environment()
	var observer ObserverHandle
	if requireObserver && sentinelObserverChallengeRequired(challenge) {
		if !ObserverRequired(challenge) {
			return LoginHeaders{}, sentinelObserverAuthError(nil)
		}
		if beginObserver == nil {
			return LoginHeaders{}, sentinelObserverAuthError(nil)
		}
		observer, err = beginObserver(ctx, SDKRequest{
			BaseURL:           sentinel.baseURL,
			SDKURL:            sentinelSDKURL,
			ScriptSources:     []string{sentinelSDKURL},
			ExpectedSHA256:    sentinelSDKSHA256,
			IntegrityRequired: true,
			TransportKey:      sentinel.transport.TransportKey(),
			Challenge:         challenge,
			RequirementsToken: requirementsToken,
			Environment:       environment,
			DeviceID:          sentinel.deviceID,
			Flow:              flow,
			Fetcher:           sentinel.transport.SDKFetcher(),
		})
		if err != nil {
			return LoginHeaders{}, sentinelObserverAuthError(err)
		}
		if observer == nil {
			return LoginHeaders{}, sentinelObserverAuthError(nil)
		}
		defer observer.Close()
	}
	turnstileToken, err := sentinel.solveTurnstile(ctx, challenge, requirementsToken, status, environment)
	if err != nil {
		return LoginHeaders{}, err
	}

	proof := ""
	if proofRequired {
		proof, err = sentinel.generator.GenerateProofContext(ctx, proofSeed, stringValue(proofOfWork["difficulty"]))
	} else {
		proof, err = sentinel.generator.GenerateRequirementsToken()
	}
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return LoginHeaders{}, ctxErr
		}
		return LoginHeaders{}, loginError("sentinel_generation_failed", false, status, false, err.Error(), err)
	}
	headerValue, err := json.Marshal(map[string]any{
		"p":    proof,
		"t":    turnstileToken,
		"c":    challengeToken,
		"id":   sentinel.deviceID,
		"flow": flow,
	})
	if err != nil {
		return LoginHeaders{}, loginError("sentinel_generation_failed", false, status, false, "encode sentinel token", err)
	}
	{
		if err := sentinel.transport.Commit(challengeToken); err != nil {
			return LoginHeaders{}, loginError("sentinel_cookie_failed", false, 0, false, "persist sentinel cookie", err)
		}
	}
	result := LoginHeaders{Token: string(headerValue)}
	if observer != nil {
		result.SOToken, err = observer.Snapshot(ctx)
		if err != nil || strings.TrimSpace(result.SOToken) == "" {
			return LoginHeaders{}, sentinelObserverAuthError(err)
		}
	}
	return result, nil
}

func (sentinel *LoginSession) environment() ConversationTurnstileEnvironment {
	return ConversationTurnstileEnvironment{
		Locale:                sentinel.generator.locale,
		Timezone:              sentinel.generator.timezone.Name,
		TimezoneOffsetMinutes: sentinel.generator.timezone.OffsetMinutes,
		Persona:               sentinel.generator.persona,
		BrowserEnvironment:    sentinel.generator.browserEnvironment,
		DeviceID:              sentinel.deviceID,
		PageStartedAt:         sentinel.generator.now(),
		ScriptSources:         []string{sentinelSDKURL},
		Location:              sentinel.baseURL + "/backend-api/sentinel/frame.html?sv=" + sentinelSDKVersion,
	}
}

func sentinelObserverChallengeRequired(challenge map[string]any) bool {
	observer, _ := challenge["so"].(map[string]any)
	return boolValue(observer["required"])
}

func sentinelObserverAuthError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return loginError(
		"sentinel_session_observer_unavailable",
		false,
		0,
		true,
		"Sentinel Session Observer is unavailable",
		err,
	)
}

func (sentinel *LoginSession) solveTurnstile(
	ctx context.Context,
	challenge map[string]any,
	requirementsToken string,
	status int,
	environment ConversationTurnstileEnvironment,
) (string, error) {
	required, dx := sentinelTurnstileChallenge(challenge["turnstile"])
	if !required {
		return "", nil
	}
	if dx == "" {
		return "", loginError("turnstile_required", true, status, false, "interactive challenge is required", nil)
	}
	solver := sentinel.turnstileSolver
	if solver == nil {
		solver = BuildConversationTurnstileTokenWithEnvironment
	}
	token, err := solver(
		ctx,
		dx,
		requirementsToken,
		environment,
		sentinel.generator.random,
		sentinel.generator.now,
	)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		return "", loginError("turnstile_required", true, status, false, "sentinel Turnstile challenge could not be solved", err)
	}
	return token, nil
}

func sentinelTurnstileChallenge(value any) (bool, string) {
	switch typed := value.(type) {
	case bool:
		return typed, ""
	case map[string]any:
		required := len(typed) > 0
		if configured, exists := typed["required"]; exists {
			required = boolValue(configured)
		}
		return required, stringValue(typed["dx"])
	case string:
		return strings.TrimSpace(typed) != "", ""
	default:
		return false, ""
	}
}

func sentinelUnsupportedInteraction(challenge map[string]any) string {
	for _, candidate := range []struct {
		key  string
		code string
	}{
		{key: "arkose", code: "arkose_required"},
		{key: "arkose_labs", code: "arkose_required"},
	} {
		value, ok := challenge[candidate.key]
		if !ok || value == nil {
			continue
		}
		switch typed := value.(type) {
		case bool:
			if typed {
				return candidate.code
			}
		case map[string]any:
			if required, exists := typed["required"]; exists {
				if !boolValue(required) {
					continue
				}
				return candidate.code
			}
			if len(typed) > 0 {
				return candidate.code
			}
		case string:
			if strings.TrimSpace(typed) != "" {
				return candidate.code
			}
		}
	}
	return ""
}

func stringValue(value any) string {
	text, _ := value.(string)
	return strings.TrimSpace(text)
}

func boolValue(value any) bool {
	result, _ := value.(bool)
	return result
}
