package chatgptweb

import (
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

// credentialLifecycle updates the working copy only. Persistence is owned
// by the caller after it has rechecked the identity and storage version.
type credentialLifecycle struct {
	persona Persona
	now     func() time.Time
}

func (a *credentialLifecycle) loginCredential(input LoginInput) *Credential {
	credential := input.Credential.Clone()
	if credential == nil {
		credential = &Credential{}
	}
	credential.Type = Provider
	credential.Email, credential.Password = input.loginFields(credential)
	if strings.TrimSpace(input.TOTPSecret) != "" {
		credential.TOTPSecret = strings.TrimSpace(input.TOTPSecret)
	}
	if strings.TrimSpace(credential.Persona.Profile) == "" {
		credential.Persona = a.persona
	}
	credential.Persona = browserprofile.NormalizePersona(credential.Persona)
	if credential.Cookies == nil {
		credential.Cookies = []Cookie{}
	}
	return credential
}

func (a *credentialLifecycle) loginFailure(credential *Credential, relogin bool, authError *AuthError) (*Credential, error) {
	a.applyFailure(credential, authError, relogin)
	return credential, authError
}

func (a *credentialLifecycle) applyFailure(credential *Credential, authError *AuthError, relogin bool) {
	if credential == nil || authError == nil || IsLoginInfrastructureError(authError) {
		return
	}
	state := authError.State
	if relogin && state == LifecycleLoginPending {
		state = LifecycleReloginPending
		authError.State = state
		authError.LifecycleState = state
	}
	a.updateLifecycle(credential, state, authError.Code)
	credential.RecordLifecycleFailure(authError)
}

func (a *credentialLifecycle) updateLifecycle(credential *Credential, state LifecycleState, reason string) {
	credential.LifecycleState = state
	credential.LifecycleReason = reason
	credential.LifecycleUpdatedAt = a.timestamp()
	credential.RecordLifecycleFailure(nil)
}

func (a *credentialLifecycle) timestamp() string {
	return a.now().UTC().Format(time.RFC3339)
}
