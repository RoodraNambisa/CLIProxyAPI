package antigravity

import (
	"errors"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"golang.org/x/oauth2"
)

const (
	envClient        = "CPA_ANTIGRAVITY_OAUTH_CLIENT"
	envUnifiedID     = "CPA_ANTIGRAVITY_UNIFIED_CLIENT_ID"
	envUnifiedSecret = "CPA_ANTIGRAVITY_UNIFIED_CLIENT_SECRET"
	envTrack         = "CPA_ANTIGRAVITY_ACCOUNT_TRACK"
	codeScope        = "https://www.googleapis.com/auth/aicode"
)

// One immutable profile per authorization. Never pick a different client
// in response to an OAuth error, or read a client secret from an upload.
type oauthProfile struct {
	id, secret, track string
	reduced           bool
}

func clientName(metadata map[string]any) string {
	name, _ := metadata["oauth_client"].(string)
	return strings.ToLower(strings.TrimSpace(name))
}

func isUnified(metadata map[string]any) bool {
	switch clientName(metadata) {
	case "unified", "enterprise", "gcp", "workspace":
		return true
	case "legacy", "consumer":
		return false
	}
	if unified, _ := metadata["unified"].(bool); unified {
		return true
	}
	id, _ := metadata["client_id"].(string)
	return id != "" && id == strings.TrimSpace(os.Getenv(envUnifiedID))
}

func accountTrack(metadata map[string]any) string {
	if !isUnified(metadata) {
		return ""
	}
	value, _ := metadata["account_track"].(string)
	if strings.EqualFold(strings.TrimSpace(value), "business") {
		return "business"
	}
	return "consumer"
}

func profileFor(metadata map[string]any) (oauthProfile, error) {
	if !isUnified(metadata) {
		if id, _ := metadata["client_id"].(string); id != "" && id != ClientID {
			return oauthProfile{}, errors.New("antigravity: unknown OAuth client ID")
		}
		return oauthProfile{id: ClientID, secret: ClientSecret}, nil
	}
	id := strings.TrimSpace(os.Getenv(envUnifiedID))
	if id == "" || id == ClientID {
		return oauthProfile{}, errors.New("antigravity: Unified OAuth needs a dedicated client ID")
	}
	if stored, _ := metadata["client_id"].(string); stored != "" && stored != id {
		return oauthProfile{}, errors.New("antigravity: Unified OAuth client changed, sign in again")
	}
	track := accountTrack(metadata)
	granted, known := metadata["aicode_scope_granted"].(bool)
	return oauthProfile{id: id, secret: strings.TrimSpace(os.Getenv(envUnifiedSecret)), track: track, reduced: track == "business" || known && !granted}, nil
}

func (p oauthProfile) scope() string {
	s := strings.Join(Scopes, " ")
	if p.track != "" && !p.reduced {
		s += " " + codeScope
	}
	return s
}

func (p oauthProfile) clientValues(form url.Values) {
	form.Set("client_id", p.id)
	if p.secret != "" {
		form.Set("client_secret", p.secret)
	}
}

// NewLogin binds login-specific settings before the browser is opened.
// The default applies only to new logins. Existing records select their
// own profile at refresh time, independently of this environment setting.
func NewLogin(cfg *config.Config, client *http.Client) (*AntigravityAuth, error) {
	mode := strings.ToLower(strings.TrimSpace(os.Getenv(envClient)))
	switch mode {
	case "", "legacy", "consumer":
		return NewAntigravityAuth(cfg, client), nil
	case "unified":
	default:
		return nil, errors.New("antigravity: unknown OAuth client mode")
	}
	track := strings.ToLower(strings.TrimSpace(os.Getenv(envTrack)))
	if track != "" && track != "consumer" && track != "business" {
		return nil, errors.New("antigravity: unknown account track")
	}
	metadata := map[string]any{"oauth_client": mode, "account_track": track}
	profile, err := profileFor(metadata)
	if err != nil {
		return nil, err
	}
	svc := NewAntigravityAuth(cfg, client)
	svc.profile = profile
	svc.verifier = oauth2.GenerateVerifier()
	svc.httpClient = ClientForAccount(svc.httpClient, metadata)
	return svc, nil
}

func (o *AntigravityAuth) oauthClient() oauthProfile {
	if o.profile.id != "" {
		return o.profile
	}
	return oauthProfile{id: ClientID, secret: ClientSecret}
}

// RefreshPartition distinguishes simultaneous exchanges even when an
// operator has changed a record's profile but kept its credential ID.
func RefreshPartition(metadata map[string]any) string {
	if !isUnified(metadata) {
		return "consumer"
	}
	id, _ := metadata["client_id"].(string)
	scope := "full"
	if granted, ok := metadata["aicode_scope_granted"].(bool); ok && !granted {
		scope = "reduced"
	}
	return "unified:" + accountTrack(metadata) + ":" + id + ":" + strings.TrimSpace(os.Getenv(envUnifiedID)) + ":" + scope
}

func (p oauthProfile) confirmGrant(t *TokenResponse) error {
	if p.track == "" {
		return nil
	}
	raw := strings.TrimSpace(t.Scope)
	if raw == "" {
		raw = p.scope()
	}
	scopes := strings.Fields(raw)
	if !slices.Contains(scopes, "https://www.googleapis.com/auth/cloud-platform") || !slices.Contains(scopes, "https://www.googleapis.com/auth/userinfo.email") {
		return errors.New("antigravity: Unified OAuth grant lacks project or email access")
	}
	t.clientID = p.id
	t.track = p.track
	t.codeGranted = slices.Contains(scopes, codeScope)
	return nil
}

// ApplyProfile persists only non-secret client selection and scope state.
func (t *TokenResponse) ApplyProfile(metadata map[string]any) {
	if t.track == "" || metadata == nil {
		return
	}
	metadata["oauth_client"] = "unified"
	metadata["account_track"] = t.track
	metadata["client_id"] = t.clientID
	metadata["aicode_scope_granted"] = t.codeGranted
}
