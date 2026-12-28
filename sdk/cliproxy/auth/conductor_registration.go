package auth

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
)

// ErrAuthAlreadyExists reports a conditional registration conflict.
var ErrAuthAlreadyExists = errors.New("auth already exists")

// ErrChatGPTWebEmailAlreadyExists reports a duplicate ChatGPT Web account.
// The legacy name is retained for compatibility; strong identities may share
// an email when they belong to different workspaces.
var ErrChatGPTWebEmailAlreadyExists = errors.New("chatgpt web email already exists")

// ErrChatGPTWebEmailImmutable reports an attempt to change a persisted account identity.
var ErrChatGPTWebEmailImmutable = errors.New("chatgpt web email cannot be changed")

// ErrAuthMutationIdentityChanged reports reuse of a mutation lock for another identity.
var ErrAuthMutationIdentityChanged = errors.New("auth mutation identity changed while locked")

// Register inserts or replaces an auth entry in the manager.
func (m *Manager) Register(ctx context.Context, auth *Auth) (*Auth, error) {
	return m.writeCredential(ctx, auth, registerCredential)
}

// RegisterIfAbsent serializes both the existence check and creation with
// all writes for the ID, including other registrations.
func (m *Manager) RegisterIfAbsent(ctx context.Context, auth *Auth) (*Auth, error) {
	return m.writeCredential(ctx, auth, createCredential)
}

// Update preserves the SDK's upsert semantics and never mutates its input.
func (m *Manager) Update(ctx context.Context, auth *Auth) (*Auth, error) {
	return m.writeCredential(ctx, auth, updateCredential)
}

type credentialOperation uint8

const (
	registerCredential credentialOperation = iota
	createCredential
	updateCredential
)

// writeCredential keeps application callbacks outside both mutation locks.
// Only a successfully installed credential can notify observers.
func (m *Manager) writeCredential(ctx context.Context, a *Auth, op credentialOperation) (*Auth, error) {
	if a == nil || op == updateCredential && strings.TrimSpace(a.ID) == "" {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateAuthWeight(a); err != nil {
		return nil, err
	}
	if op == updateCredential {
		a = a.Clone()
	}
	if err := prepareAuthSettings(a); err != nil {
		return nil, err
	}
	a.LastRefreshedAt = a.refreshTime()
	a.requestRefreshFamilyID = ""
	a.ID = strings.TrimSpace(a.ID)
	if a.ID == "" {
		a.ID = uuid.NewString()
	}
	if op == updateCredential {
		clearRuntimeProxy(a)
	}
	if IsRetiredGeminiCLIAuth(a) {
		WarnRetiredGeminiCLIAuthIgnored()
		return nil, retiredGeminiCLIAuthError()
	}

	change, err := m.persistAndInstall(ctx, a, op)
	if err != nil {
		return nil, err
	}
	defer m.NotifyRegionConsumer(change.installed.ID)
	m.finishCredentialChange(change)
	return change.installed, nil
}

func (m *Manager) persistAndInstall(ctx context.Context, a *Auth, op credentialOperation) (credentialChange, error) {
	ctx, releaseDependencies, err := m.lockChatGPTWebDependencyMutationContext(ctx, a.ID, a, false)
	if err != nil {
		return credentialChange{}, err
	}
	defer releaseDependencies()

	canonical := m.canonicalizeNewChatGPTWebAuth(ctx, a)
	ctx, releaseMutation, err := m.lockCanonicalAuthMutation(ctx, a)
	if err != nil {
		return credentialChange{}, err
	}
	defer releaseMutation()
	if canonical && op == registerCredential {
		if _, ok := m.storage.backend.(ConditionalCreateStore); ok {
			op = createCredential
		}
	}
	ctx, err = m.validateCredentialOwner(ctx, a, op == createCredential)
	if err != nil {
		return credentialChange{}, err
	}

	change := newCredentialChange(ctx, op)
	m.mu.RLock()
	existing := m.credentials.get(a.ID)
	change.prepareIdentity(existing, a)
	prepareAuthReplacement(existing, a, change.skipCarry)
	m.mu.RUnlock()

	saved, err := m.writeCredentialStore(ctx, a, op == createCredential)
	if err != nil {
		return credentialChange{}, err
	}
	if existing == nil && !change.skipCarry {
		m.restoreCooldownStatus(a)
	}
	m.publishCredential(&change, a, saved)
	return change, nil
}

// The ID and identity mutation locks cover the gap between validation,
// storage and publication. Never wait for a store while holding Manager.mu.
func (m *Manager) validateCredentialOwner(ctx context.Context, a *Auth, createOnly bool) (context.Context, error) {
	checkIdentity := chatGPTWebRegistrationEmail(a) != ""
	m.mu.RLock()
	existing := m.credentials.get(a.ID)
	identityChanged := chatGPTWebEmailChanged(existing, a)
	conflict := checkIdentity && m.credentials.chatGPTWebCredentialConflictLocked(a.ID, a)
	complete := m.credentials.identitiesComplete()
	m.mu.RUnlock()
	if createOnly && existing != nil {
		return ctx, ErrAuthAlreadyExists
	}
	if identityChanged && m.shouldPersistAuth(ctx, a) {
		return ctx, ErrChatGPTWebEmailImmutable
	}
	if conflict {
		return ctx, ErrChatGPTWebEmailAlreadyExists
	}
	if !checkIdentity || !createOnly {
		return ctx, nil
	}
	if m.shouldPersistAuth(ctx, a) && !complete {
		stored, err := m.chatGPTWebStoredCredentialConflict(ctx, a.ID, a)
		if err != nil {
			return ctx, fmt.Errorf("inspect persisted chatgpt web credentials: %w", err)
		}
		if stored {
			return ctx, ErrChatGPTWebEmailAlreadyExists
		}
		m.mu.RLock()
		complete = m.credentials.identitiesComplete()
		m.mu.RUnlock()
	}
	if complete {
		ctx = authfileguard.WithManagerValidatedChatGPTWebIdentity(ctx)
	}
	return ctx, nil
}

func chatGPTWebRegistrationEmail(auth *Auth) string {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		return ""
	}
	return strings.ToLower(chatGPTWebIdentityMetadataString(auth.Metadata, "email"))
}

func chatGPTWebEmailChanged(existing, updated *Auth) bool {
	if existing == nil || updated == nil ||
		!strings.EqualFold(strings.TrimSpace(existing.Provider), chatgptwebauth.Provider) ||
		!strings.EqualFold(strings.TrimSpace(updated.Provider), chatgptwebauth.Provider) {
		return false
	}
	return chatGPTWebRegistrationEmail(existing) != chatGPTWebRegistrationEmail(updated)
}

func (m *Manager) canonicalizeNewChatGPTWebAuth(ctx context.Context, auth *Auth) bool {
	if m == nil || auth == nil {
		return false
	}
	email := chatGPTWebRegistrationEmail(auth)
	if email == "" {
		return false
	}
	authID := strings.TrimSpace(auth.ID)
	m.mu.RLock()
	_, exists := m.credentials.lookup(authID)
	persist := m.shouldPersistAuth(ctx, auth)
	m.mu.RUnlock()
	if exists || !persist {
		return false
	}
	fileName := chatgptwebauth.CredentialFileName(email)
	requestedFileName := strings.TrimSpace(auth.FileName)
	if requestedFileName != "" && filepath.Base(requestedFileName) == requestedFileName &&
		!strings.ContainsAny(requestedFileName, "/\\") && !strings.ContainsRune(requestedFileName, 0) &&
		strings.HasSuffix(strings.ToLower(requestedFileName), ".json") && requestedFileName == authID &&
		!strings.EqualFold(requestedFileName, fileName) {
		return false
	}
	auth.ID = fileName
	auth.FileName = fileName
	if auth.Attributes != nil {
		delete(auth.Attributes, "path")
	}
	return true
}

func (d *credentialDirectory) chatGPTWebCredentialConflictLocked(authID string, auth *Auth) bool {
	candidateIDs := make(map[string]struct{})
	for _, key := range chatGPTWebIdentityIndexKeys(auth) {
		for id := range d.indexes.relations.identityOwners[key] {
			if id != authID {
				candidateIDs[id] = struct{}{}
			}
		}
	}
	for id := range candidateIDs {
		candidate := d.records[id]
		if candidate == nil {
			candidate = d.indexes.relations.persisted[id]
		}
		if candidate != nil && ChatGPTWebCredentialIdentityConflict(candidate, auth) {
			return true
		}
	}
	return false
}

func (m *Manager) chatGPTWebStoredCredentialConflict(ctx context.Context, authID string, auth *Auth) (bool, error) {
	if m == nil || m.storage.backend == nil || auth == nil {
		return false, nil
	}
	auths, errList := m.PersistedAuthSnapshot(ctx)
	if errList != nil {
		return false, errList
	}
	for _, candidate := range auths {
		if candidate == nil || candidate.ID == authID {
			continue
		}
		if ChatGPTWebCredentialIdentityConflict(candidate, auth) {
			return true, nil
		}
	}
	return false, nil
}
