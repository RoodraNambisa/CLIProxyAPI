package management

import (
	"context"
	"errors"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

var errLoginReplacement = errors.New("credential changed during login")

// commitLogin is the cancellation boundary for ordinary management logins.
// The provider owns the write, while the session owns admission and the
// terminal receipt. No session lock is held across the write. Codex uses its
// own structured result to report installation and runtime verification.
func (s *oauthSessionStore) commitLogin(ctx context.Context, state, provider string, save func(context.Context) error) {
	if ctx.Err() != nil || !s.BeginSave(state, provider) {
		return
	}
	if err := save(context.WithoutCancel(ctx)); err != nil {
		s.SetError(state, loginSaveMessage(provider, err))
		return
	}
	s.Complete(state)
}

// A storage failure can carry paths, account information or provider data.
// Only expose the outcome that the caller can act on.
func loginSaveMessage(provider string, err error) string {
	switch {
	case errors.Is(err, errLoginReplacement):
		return "Credential changed during login or could not be saved; retry login"
	case provider == "copilot" && errors.Is(err, errChannelLoginIdentity):
		return "Conflicting credential file"
	case provider == "google-ultra":
		return "Failed to save Google AI Ultra credential"
	case provider == "antigravity" || provider == "xai":
		return "Failed to save token to file"
	default:
		return "Failed to save authentication tokens"
	}
}

// saveNewLogin persists providers that create a new file. Providers with
// merge rules supply their own writer to commitLogin.
func (h *Handler) saveNewLogin(ctx context.Context, state, provider string, record *coreauth.Auth) {
	h.oauth.commitLogin(ctx, state, provider, func(commit context.Context) error {
		_, err := h.saveTokenRecord(commit, record)
		return err
	})
}
