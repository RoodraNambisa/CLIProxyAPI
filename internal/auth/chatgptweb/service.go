package chatgptweb

import (
	"context"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb/loginflow"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcontract"
)

// Service exposes login and refresh operations. Protocol steps never hold
// a reference to this facade or to the full Options value.
type Service struct {
	login   loginCoordinator
	refresh credentialRefresh
}

type LoginService = Service

func normalizeServiceOptions(options Options) Options {
	if strings.TrimSpace(options.AuthBaseURL) == "" {
		options.AuthBaseURL = AuthBaseURL
	}
	if strings.TrimSpace(options.SessionBaseURL) == "" {
		options.SessionBaseURL = SessionBaseURL
	}
	if strings.TrimSpace(options.SentinelBaseURL) == "" {
		options.SentinelBaseURL = defaultSentinelBaseURL
	}
	if strings.TrimSpace(options.RedirectURL) == "" {
		options.RedirectURL = RedirectURL
	}
	if strings.TrimSpace(options.ClientID) == "" {
		options.ClientID = OAuthClientID
	}
	if strings.TrimSpace(options.Audience) == "" {
		options.Audience = AudienceURL
	}
	if options.AcquisitionTimeout == 0 {
		options.AcquisitionTimeout = DefaultAcquisitionTimeout
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.API798AcquisitionTimeout < DefaultAPI798AcquisitionTimeout {
		options.API798AcquisitionTimeout = DefaultAPI798AcquisitionTimeout
	}
	options.Rand = randomReader(options.Rand)
	options.Persona = browserprofile.NormalizePersona(options.Persona)
	options.AuthBaseURL = strings.TrimRight(strings.TrimSpace(options.AuthBaseURL), "/")
	options.SessionBaseURL = strings.TrimRight(strings.TrimSpace(options.SessionBaseURL), "/")
	options.SentinelBaseURL = strings.TrimRight(strings.TrimSpace(options.SentinelBaseURL), "/")

	return options
}

// NewService binds the default computation provider. Each call to Login
// creates an independent session. Refreshes do not use the provider.
func NewService(options Options, sessions sentinelcontract.LoginFactory) *Service {
	options = normalizeServiceOptions(options)
	accounts := &credentialLifecycle{persona: options.Persona, now: options.Now}
	browser := loginBrowser{
		authURL: options.AuthBaseURL, sessionURL: options.SessionBaseURL,
		random: options.Rand, resolve: options.ResolveBrowserRegion,
	}
	source := loginSessionSource{
		baseURL: options.SentinelBaseURL, authURL: browser.authURL, random: options.Rand, now: options.Now, create: sessions,
	}
	protocol := oauthProtocol{
		authURL: browser.authURL, redirectURL: options.RedirectURL, clientID: options.ClientID,
		audience: options.Audience, random: options.Rand,
	}
	flow := authorizationFlow{
		protocol: protocol,
		checks:   verificationClient{authURL: browser.authURL, now: options.Now},
	}
	passkeys := passkeyLogin{
		protocol: passkeyProtocol{authURL: browser.authURL, sessionURL: browser.sessionURL, random: options.Rand},
		accounts: accounts,
	}
	return &Service{
		login: loginCoordinator{
			accounts: accounts, browser: browser, passkeys: passkeys, sessions: source,
			limits: loginflow.Limits{Timeout: options.AcquisitionTimeout, MailboxMinimum: options.API798AcquisitionTimeout},
			oauth:  oauthLogin{mailbox: newAPI798Mailbox(options), accounts: accounts, flow: flow},
		},
		refresh: credentialRefresh{
			accounts: accounts, random: options.Rand, resolve: options.ResolveBrowserRegion, timeout: options.AcquisitionTimeout,
			token:   refreshTokenClient{baseURL: browser.authURL, clientID: options.ClientID},
			session: sessionTokenClient{baseURL: browser.sessionURL, now: options.Now},
		},
	}
}

func NewLoginService(options Options, sessions sentinelcontract.LoginFactory) *LoginService {
	return NewService(options, sessions)
}

func (s *Service) Login(ctx context.Context, input LoginInput) (*Credential, error) {
	return s.login.run(ctx, input)
}

// LoginAcquisitionTimeout returns the complete-flow timeout required by input.
func (s *Service) LoginAcquisitionTimeout(input LoginInput) time.Duration {
	return s.login.plan(input).Timeout
}

func (s *Service) Refresh(ctx context.Context, credential Credential, proxyURL string) (*Credential, error) {
	return s.refresh.refreshToken(ctx, &credential, proxyURL)
}

// RefreshSession exchanges a persisted ChatGPT session cookie for a current
// access token without changing the browser identity or proxy.
func (s *Service) RefreshSession(ctx context.Context, credential Credential, proxyURL string) (*Credential, error) {
	return s.refresh.refreshSession(ctx, &credential, proxyURL)
}
