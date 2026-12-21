package auth

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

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
	if auth != nil {
		defer m.NotifyRegionConsumer(auth.ID)
	}
	return m.register(ctx, auth, false)
}

// RegisterIfAbsent inserts an auth entry only when the ID is still unused.
// The existence check and persistence are serialized with all writes for the ID.
func (m *Manager) RegisterIfAbsent(ctx context.Context, auth *Auth) (*Auth, error) {
	return m.register(ctx, auth, true)
}

func (m *Manager) register(ctx context.Context, auth *Auth, requireAbsent bool) (*Auth, error) {
	if auth == nil {
		return nil, nil
	}
	if errWeight := ValidateAuthWeight(auth); errWeight != nil {
		return nil, errWeight
	}
	if errRules := prepareAuthSettings(auth); errRules != nil {
		return nil, errRules
	}
	auth.requestRefreshFamilyID = ""
	auth.ID = strings.TrimSpace(auth.ID)
	if auth.ID == "" {
		auth.ID = uuid.NewString()
	}
	if IsRetiredGeminiCLIAuth(auth) {
		WarnRetiredGeminiCLIAuthIgnored()
		return nil, retiredGeminiCLIAuthError()
	}
	lockedDependencyCtx, unlockDependency, errDependency := m.lockChatGPTWebDependencyMutationContext(ctx, auth.ID, auth, false)
	if errDependency != nil {
		return nil, errDependency
	}
	ctx = lockedDependencyCtx
	dependencyLocked := true
	defer func() {
		if dependencyLocked {
			unlockDependency()
		}
	}()
	if m.canonicalizeNewChatGPTWebAuth(ctx, auth) && !requireAbsent {
		_, requireAbsent = m.store.(ConditionalCreateStore)
	}
	lockedCtx, unlockPersist, errLock := m.lockAuthMutationContext(ctx, auth)
	if errLock != nil {
		return nil, errLock
	}
	ctx = lockedCtx
	if requireAbsent {
		m.mu.RLock()
		_, exists := m.credentials.lookup(auth.ID)
		m.mu.RUnlock()
		if exists {
			unlockPersist()
			return nil, ErrAuthAlreadyExists
		}
	}
	m.mu.RLock()
	existingIdentity := m.credentials.get(auth.ID)
	identityChanged := chatGPTWebEmailChanged(existingIdentity, auth)
	m.mu.RUnlock()
	if identityChanged && m.shouldPersistAuth(ctx, auth) {
		unlockPersist()
		return nil, ErrChatGPTWebEmailImmutable
	}
	if chatGPTWebRegistrationEmail(auth) != "" {
		m.mu.RLock()
		conflict := m.credentials.chatGPTWebCredentialConflictLocked(auth.ID, auth)
		identityIndexComplete := m.credentials.identitiesComplete()
		m.mu.RUnlock()
		if conflict {
			unlockPersist()
			return nil, ErrChatGPTWebEmailAlreadyExists
		}
		if requireAbsent && m.shouldPersistAuth(ctx, auth) && !identityIndexComplete {
			storedConflict, errStored := m.chatGPTWebStoredCredentialConflict(ctx, auth.ID, auth)
			if errStored != nil {
				unlockPersist()
				return nil, fmt.Errorf("inspect persisted chatgpt web credentials: %w", errStored)
			}
			if storedConflict {
				unlockPersist()
				return nil, ErrChatGPTWebEmailAlreadyExists
			}
			m.mu.RLock()
			identityIndexComplete = m.credentials.identitiesComplete()
			m.mu.RUnlock()
		}
		if requireAbsent && identityIndexComplete {
			ctx = authfileguard.WithManagerValidatedChatGPTWebIdentity(ctx)
		}
	}
	skipStateCarryForward := shouldSkipStateCarryForward(ctx)
	forceRuntimeReplacement := shouldForceRuntimeReplacement(ctx)
	replacementNow := time.Now()
	m.mu.RLock()
	existingBeforePersist := m.credentials.get(auth.ID)
	credentialChanged := prepareChatGPTWebCredentialReplacement(existingBeforePersist, auth, replacementNow)
	if credentialChanged {
		skipStateCarryForward = true
		forceRuntimeReplacement = true
	}
	prepareAuthReplacement(existingBeforePersist, auth, skipStateCarryForward)
	m.mu.RUnlock()
	var errPersist error
	if requireAbsent {
		errPersist = m.persistNewWithoutLock(ctx, auth)
	} else {
		errPersist = m.persistWithoutLock(ctx, auth, false)
	}
	if errPersist != nil {
		unlockPersist()
		return nil, errPersist
	}
	if existingBeforePersist == nil && !skipStateCarryForward {
		m.restoreCooldownStatus(auth)
	}
	var replaced *Auth
	m.mu.Lock()
	if m.shouldPersistAuth(ctx, auth) {
		m.credentials.rememberPersistedLocked(auth)
	}
	existing := m.credentials.get(auth.ID)
	credentialChanged = prepareChatGPTWebCredentialReplacement(existing, auth, replacementNow)
	if credentialChanged {
		skipStateCarryForward = true
		forceRuntimeReplacement = true
	}
	instanceID := ""
	var instanceState *authInstanceState
	if existing != nil && !forceRuntimeReplacement && authRuntimeInstanceEquivalent(existing, auth) {
		instanceID = existing.instanceID
		instanceState = existing.instanceState
		prepareAuthReplacement(existing, auth, skipStateCarryForward)
	} else if existing != nil {
		m.beginAuthInstanceCleanupLocked(auth.ID)
		replaced = existing.Clone()
	}
	if instanceID == "" {
		instanceID = uuid.NewString()
	}
	if instanceState == nil {
		instanceState = &authInstanceState{imageCatalog: m.models}
		instanceState.bindExecutorOwner(m.executors[executorKeyFromAuth(auth)])
	}
	auth.EnsureIndex()
	authClone := auth.Clone()
	authClone.installationID = uuid.NewString()
	authClone.requestRefreshFamilyID = uuid.NewString()
	authClone.instanceID = instanceID
	authClone.instanceState = instanceState
	m.publishingSelections.Add(1)
	m.installAuthLocked(auth.ID, authClone)
	cleanupPending := m.authSelectionBlockedLocked(auth.ID)
	installed := authClone.Clone()
	if isAPIKeyAuth(existingBeforePersist) || isAPIKeyAuth(auth) {
		m.rebuildAPIKeyModelAliasLocked(m.currentConfig())
	}
	m.mu.Unlock()
	if m.scheduler != nil {
		m.scheduler.upsertAuth(installed.Clone())
	}
	m.publishingSelections.Add(-1)
	m.syncCooldownStatus(installed.ID)
	if !cleanupPending {
		m.queueRefreshReschedule(auth.ID)
	}
	unlockPersist()
	unlockDependency()
	dependencyLocked = false
	hookCtx := withoutChatGPTWebCredentialUpdateMarkers(ctx)
	if credentialChanged {
		hookCtx = withChatGPTWebCredentialReplacement(hookCtx)
	}
	notifyRegistered := func() {
		if !m.readCredentials().authInstallationCurrent(authClone) {
			return
		}
		m.Hook().OnAuthRegistered(hookCtx, installed.Clone())
	}
	if replaced != nil {
		m.finishAuthSessionCleanup(auth.ID, replaced, "auth_replaced", notifyRegistered)
	} else {
		notifyRegistered()
	}
	return installed, nil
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
	if auth == nil || !m.shouldPersistAuth(ctx, auth) {
		return false
	}
	email := chatGPTWebRegistrationEmail(auth)
	if email == "" {
		return false
	}
	authID := strings.TrimSpace(auth.ID)
	m.mu.RLock()
	_, exists := m.credentials.lookup(authID)
	m.mu.RUnlock()
	if exists {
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
	if m == nil || m.store == nil || auth == nil {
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

// Update replaces an existing auth entry and notifies hooks.
func (m *Manager) Update(ctx context.Context, auth *Auth) (*Auth, error) {
	if auth != nil {
		defer m.NotifyRegionConsumer(auth.ID)
	}
	if auth == nil || strings.TrimSpace(auth.ID) == "" {
		return nil, nil
	}
	if errWeight := ValidateAuthWeight(auth); errWeight != nil {
		return nil, errWeight
	}
	auth = auth.Clone()
	if errRules := prepareAuthSettings(auth); errRules != nil {
		return nil, errRules
	}
	auth.ID = strings.TrimSpace(auth.ID)
	clearRuntimeProxy(auth)
	auth.requestRefreshFamilyID = ""
	if IsRetiredGeminiCLIAuth(auth) {
		WarnRetiredGeminiCLIAuthIgnored()
		return nil, retiredGeminiCLIAuthError()
	}
	lockedDependencyCtx, unlockDependency, errDependency := m.lockChatGPTWebDependencyMutationContext(ctx, auth.ID, auth, false)
	if errDependency != nil {
		return nil, errDependency
	}
	ctx = lockedDependencyCtx
	dependencyLocked := true
	defer func() {
		if dependencyLocked {
			unlockDependency()
		}
	}()
	m.canonicalizeNewChatGPTWebAuth(ctx, auth)
	lockedCtx, unlockPersist, errLock := m.lockAuthMutationContext(ctx, auth)
	if errLock != nil {
		return nil, errLock
	}
	ctx = lockedCtx
	m.mu.RLock()
	existingIdentity := m.credentials.get(auth.ID)
	identityChanged := chatGPTWebEmailChanged(existingIdentity, auth)
	m.mu.RUnlock()
	if identityChanged && m.shouldPersistAuth(ctx, auth) {
		unlockPersist()
		return nil, ErrChatGPTWebEmailImmutable
	}
	if chatGPTWebRegistrationEmail(auth) != "" {
		m.mu.RLock()
		conflict := m.credentials.chatGPTWebCredentialConflictLocked(auth.ID, auth)
		m.mu.RUnlock()
		if conflict {
			unlockPersist()
			return nil, ErrChatGPTWebEmailAlreadyExists
		}
	}
	skipStateCarryForward := shouldSkipStateCarryForward(ctx)
	forceRuntimeReplacement := shouldForceRuntimeReplacement(ctx)
	replacementNow := time.Now()
	m.mu.RLock()
	existingBeforePersist := m.credentials.get(auth.ID)
	credentialChanged := prepareChatGPTWebCredentialReplacement(existingBeforePersist, auth, replacementNow)
	if credentialChanged {
		skipStateCarryForward = true
		forceRuntimeReplacement = true
	}
	prepareAuthReplacement(existingBeforePersist, auth, skipStateCarryForward)
	m.mu.RUnlock()
	if err := m.persistWithoutLock(ctx, auth, false); err != nil {
		unlockPersist()
		return nil, err
	}
	if existingBeforePersist == nil && !skipStateCarryForward {
		m.restoreCooldownStatus(auth)
	}
	var replaced *Auth
	var drainReplacement bool
	m.mu.Lock()
	if m.shouldPersistAuth(ctx, auth) {
		m.credentials.rememberPersistedLocked(auth)
	}
	existing := m.credentials.get(auth.ID)
	credentialChanged = prepareChatGPTWebCredentialReplacement(existing, auth, replacementNow)
	if credentialChanged {
		skipStateCarryForward = true
		forceRuntimeReplacement = true
	}
	instanceID := ""
	var instanceState *authInstanceState
	if existing != nil && !forceRuntimeReplacement && authRuntimeInstanceEquivalent(existing, auth) {
		instanceID = existing.instanceID
		instanceState = existing.instanceState
		prepareAuthReplacement(existing, auth, skipStateCarryForward)
	} else if existing != nil {
		if managedAPIAuth(existing) && managedAPIAuth(auth) {
			drainReplacement = true
			existing.beginManagedAPIDrain()
		} else {
			m.beginAuthInstanceCleanupLocked(auth.ID)
		}
		replaced = existing.Clone()
	}
	if instanceID == "" {
		instanceID = uuid.NewString()
	}
	if instanceState == nil {
		instanceState = &authInstanceState{imageCatalog: m.models}
		instanceState.bindExecutorOwner(m.executors[executorKeyFromAuth(auth)])
	}
	auth.EnsureIndex()
	authClone := auth.Clone()
	authClone.installationID = uuid.NewString()
	authClone.requestRefreshFamilyID = uuid.NewString()
	authClone.instanceID = instanceID
	authClone.instanceState = instanceState
	m.publishingSelections.Add(1)
	m.installAuthLocked(auth.ID, authClone)
	cleanupPending := m.authSelectionBlockedLocked(auth.ID)
	installed := authClone.Clone()
	if isAPIKeyAuth(existingBeforePersist) || isAPIKeyAuth(auth) {
		m.rebuildAPIKeyModelAliasLocked(m.currentConfig())
	}
	m.mu.Unlock()
	if m.scheduler != nil {
		m.scheduler.upsertAuth(installed.Clone())
	}
	m.publishingSelections.Add(-1)
	m.syncCooldownStatus(installed.ID)
	if !cleanupPending {
		m.queueRefreshReschedule(auth.ID)
	}
	unlockPersist()
	unlockDependency()
	dependencyLocked = false
	hookCtx := withoutChatGPTWebCredentialUpdateMarkers(ctx)
	if credentialChanged {
		hookCtx = withChatGPTWebCredentialReplacement(hookCtx)
	}
	notifyUpdated := func() {
		if !m.readCredentials().authInstallationCurrent(authClone) {
			return
		}
		m.Hook().OnAuthUpdated(hookCtx, installed.Clone())
	}
	if drainReplacement {
		m.finishManagedAPIReplacement(replaced, notifyUpdated)
	} else if replaced != nil {
		m.finishAuthSessionCleanup(auth.ID, replaced, "auth_replaced", notifyUpdated)
	} else {
		notifyUpdated()
	}
	return installed, nil
}
