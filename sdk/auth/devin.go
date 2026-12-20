package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	devinauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/devin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/browser"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// DevinAuthenticator implements OAuth and headless authentication for Devin / Cognition.
type DevinAuthenticator struct {
	CallbackPort int
	AuthService  *devinauth.DevinAuthService
}

// NewDevinAuthenticator constructs a new Devin authenticator instance.
func NewDevinAuthenticator() *DevinAuthenticator {
	return &DevinAuthenticator{
		CallbackPort: 0, // Bind to any available ephemeral port by default
	}
}

// Provider returns the unique provider identifier for Devin.
func (a *DevinAuthenticator) Provider() string {
	return "devin"
}

// RefreshLead returns nil since Devin OAuth tokens are permanent session tokens.
func (a *DevinAuthenticator) RefreshLead() *time.Duration {
	return nil
}

// Login executes the interactive browser-based or headless manual authentication flow for Devin.
func (a *DevinAuthenticator) Login(ctx context.Context, cfg *config.Config, opts *LoginOptions) (*coreauth.Auth, error) {
	if cfg == nil {
		return nil, fmt.Errorf("cliproxy auth: configuration is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if opts == nil {
		opts = &LoginOptions{}
	}

	pkceCodes, errPKCE := devinauth.GeneratePKCECodes()
	if errPKCE != nil {
		return nil, fmt.Errorf("devin pkce generation failed: %w", errPKCE)
	}

	state, errState := misc.GenerateRandomState()
	if errState != nil {
		return nil, fmt.Errorf("devin state generation failed: %w", errState)
	}

	authSvc := a.AuthService
	if authSvc == nil {
		authSvc = devinauth.NewDevinAuthService(util.SetProxy(&cfg.SDKConfig, &http.Client{Timeout: 30 * time.Second}))
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var code, pasted string
	var err error
	if opts.NoBrowser {
		code, pasted, err = devinHeadlessInput(ctx, opts, authSvc, pkceCodes.CodeChallenge, state)
	} else {
		code, pasted, err = a.devinBrowserInput(ctx, opts, authSvc, pkceCodes.CodeChallenge, state)
	}
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var sessionToken string
	if pasted != "" {
		sessionToken = devinauth.FormatSessionToken(pasted)
	} else if code != "" {
		token, errExchange := authSvc.ExchangeCodeForToken(ctx, code, pkceCodes.CodeVerifier)
		if errExchange != nil {
			return nil, fmt.Errorf("failed to exchange devin authorization code: %w", errExchange)
		}
		sessionToken = devinauth.FormatSessionToken(token)
	} else {
		return nil, fmt.Errorf("no authorization code or token received")
	}

	return authSvc.CreateAuthRecord(ctx, sessionToken)
}

func devinHeadlessInput(ctx context.Context, opts *LoginOptions, authSvc *devinauth.DevinAuthService, challenge, state string) (string, string, error) {
	if opts.Prompt == nil {
		return "", "", fmt.Errorf("devin authentication in no-browser mode requires an interactive prompt")
	}

	authURL := authSvc.BuildAuthorizationURL("", challenge, state)
	fmt.Printf("Visit the following URL to continue Devin authentication:\n%s\n\n", authURL)

	promptMsg := "Paste the Devin authorization code or session token directly: "
	inputCh, errCh := misc.AsyncPrompt(opts.Prompt, promptMsg)
	select {
	case <-ctx.Done():
		return "", "", ctx.Err()
	case errInput := <-errCh:
		return "", "", fmt.Errorf("failed to read devin input: %w", errInput)
	case input := <-inputCh:
		code, token, err := parseDevinManualPaste(input, state)
		if err == nil && code == "" && token == "" {
			err = errors.New("devin authentication canceled: empty input received")
		}
		return code, token, err
	}
}

func (a *DevinAuthenticator) devinBrowserInput(ctx context.Context, opts *LoginOptions, authSvc *devinauth.DevinAuthService, challenge, state string) (string, string, error) {
	callbackPort := a.CallbackPort
	if opts.CallbackPort > 0 {
		callbackPort = opts.CallbackPort
	}

	oauthServer := devinauth.NewOAuthServer(callbackPort)
	actualPort, errStart := oauthServer.Start()
	if errStart != nil {
		return "", "", fmt.Errorf("failed to start devin oauth callback server: %w", errStart)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := oauthServer.Stop(stopCtx); err != nil {
			log.WithError(err).Warn("stop Devin callback server")
		}
	}()

	redirectURI := fmt.Sprintf("http://127.0.0.1:%d/callback", actualPort)
	authURL := authSvc.BuildAuthorizationURL(redirectURI, challenge, state)

	fmt.Println("Opening browser for Devin authentication...")
	if !browser.IsAvailable() {
		log.Warn("No browser available; please open the URL manually")
		util.PrintSSHTunnelInstructions(actualPort)
		fmt.Printf("Visit the following URL to continue authentication:\n%s\n", authURL)
	} else if errOpen := browser.OpenURL(authURL); errOpen != nil {
		log.Warnf("Failed to open browser automatically: %v", errOpen)
		util.PrintSSHTunnelInstructions(actualPort)
		fmt.Printf("Visit the following URL to continue authentication:\n%s\n", authURL)
	}

	fmt.Println("Waiting for Devin authentication callback...")

	return waitForDevinInput(ctx, opts.Prompt, state, oauthServer.WaitForCallbackWithContext)
}

type devinCallback struct {
	result *devinauth.OAuthResult
	err    error
}

func (c devinCallback) validate(state string) (string, string, error) {
	if c.err != nil {
		return "", "", fmt.Errorf("devin oauth callback failed: %w", c.err)
	}
	if c.result == nil {
		return "", "", errors.New("devin oauth callback missing result")
	}
	if c.result.Error != "" {
		return "", "", fmt.Errorf("devin oauth error: %s", c.result.Error)
	}
	if state != "" && c.result.State != state {
		return "", "", errors.New("devin oauth state mismatch (possible CSRF)")
	}
	return c.result.Code, "", nil
}

// The callback and manual prompt compete for a single result. A manual
// result must cancel the callback waiter even if the login context lives on.
func waitForDevinInput(ctx context.Context, prompt func(string) (string, error), state string, wait func(context.Context, time.Duration) (*devinauth.OAuthResult, error)) (string, string, error) {
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	callback := make(chan devinCallback, 1)
	go func() {
		result, err := wait(waitCtx, 5*time.Minute)
		callback <- devinCallback{result, err}
	}()

	var ask <-chan time.Time
	if prompt != nil {
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		ask = timer.C
	}
	var inputCh <-chan string
	var errCh <-chan error
	for {
		select {
		case <-ctx.Done():
			return "", "", ctx.Err()
		case event := <-callback:
			return event.validate(state)
		case <-ask:
			ask = nil
			select {
			case event := <-callback:
				return event.validate(state)
			default:
			}
			inputCh, errCh = misc.AsyncPrompt(prompt, "Paste the Devin callback URL, authorization code, or session token directly (or press Enter to keep waiting): ")
		case input := <-inputCh:
			inputCh, errCh = nil, nil
			code, token, err := parseDevinManualPaste(input, state)
			if errors.Is(err, errDevinUnrecognizedPaste) || (err == nil && token == "" && code == "") {
				continue
			}
			return code, token, err
		case errInput := <-errCh:
			inputCh, errCh = nil, nil
			if errInput != nil {
				log.Debugf("manual input prompt error: %v", errInput)
			}
		}
	}
}

var errDevinUnrecognizedPaste = errors.New("unrecognized devin authorization code or token format")

// parseDevinManualPaste classifies a pasted authorization code, callback URL, or session token.
// Empty input returns empty values with a nil error; callers decide whether to abort or keep waiting.
func parseDevinManualPaste(input, expectedState string) (authCode, rawToken string, err error) {
	trimmed := strings.TrimSpace(input)
	trimmed = strings.Trim(trimmed, "\"'")
	trimmed = strings.TrimSpace(trimmed)
	if trimmed == "" {
		return "", "", nil
	}

	// Direct manual session token paste (supports Devin --force-manual-token-flow).
	if strings.HasPrefix(trimmed, "devin-session-token$") || strings.HasPrefix(trimmed, "eyJ") {
		return "", trimmed, nil
	}

	if parsed, errParse := misc.ParseOAuthCallback(trimmed); errParse == nil && parsed != nil {
		if errMsg := strings.TrimSpace(parsed.Error); errMsg != "" {
			if desc := strings.TrimSpace(parsed.ErrorDescription); desc != "" {
				errMsg = fmt.Sprintf("%s: %s", errMsg, desc)
			}
			return "", "", fmt.Errorf("devin oauth error: %s", errMsg)
		}
		if parsed.Code != "" {
			// If state is present in the pasted URL, it must match. PKCE still protects
			// a code pasted without state.
			if expectedState != "" && parsed.State != "" && parsed.State != expectedState {
				return "", "", fmt.Errorf("devin oauth state mismatch (possible CSRF)")
			}
			return parsed.Code, "", nil
		}
	}

	if !strings.ContainsAny(trimmed, " \t\r\n/?#=") {
		return trimmed, "", nil
	}
	return "", "", errDevinUnrecognizedPaste
}
