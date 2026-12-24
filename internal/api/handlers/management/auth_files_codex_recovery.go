package management

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	sdkauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type codexRecoveryRequest struct {
	name, index, model string
	verify             bool
}

// Decode the four scalar fields explicitly. A duplicate name or verify flag
// must never silently change the target or authorize a billable probe.
func parseCodexRecoveryRequest(body io.Reader) (codexRecoveryRequest, bool) {
	var req codexRecoveryRequest
	d := json.NewDecoder(body)
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return req, false
	}
	seen := make(map[string]bool, 4)
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || seen[name] {
			return req, false
		}
		seen[name] = true
		value, err := d.Token()
		if err != nil {
			return req, false
		}
		if name == "verify" {
			req.verify, ok = value.(bool)
			if !ok {
				return req, false
			}
			continue
		}
		text, ok := value.(string)
		if !ok || strings.ContainsAny(text, "\r\n\x00") {
			return req, false
		}
		switch name {
		case "name":
			req.name = strings.TrimSpace(text)
		case "auth_index":
			req.index = strings.TrimSpace(text)
		case "verify_model":
			req.model = strings.TrimSpace(text)
		default:
			return req, false
		}
	}
	if token, err := d.Token(); err != nil || token != json.Delim('}') || d.Decode(new(any)) != io.EOF {
		return req, false
	}
	return req, seen["name"] != seen["auth_index"] && (req.name == "") != (req.index == "") && len(req.name) <= 512 && len(req.index) <= 128 && len(req.model) <= 256
}

type codexRecoveryTarget struct {
	manager                                *coreauth.Manager
	storeRevision                          uint64
	credentialID, installation, sourceHash string
	path, name, digest                     string
	file                                   os.FileInfo
	verify                                 bool
	model                                  string
}

type codexOAuthExchange func(context.Context, string, *codex.PKCECodes) (*codex.CodexAuthBundle, error)

// ReauthorizeCodexCredential starts PKCE for exactly one existing local file.
func (h *Handler) ReauthorizeCodexCredential(c *gin.Context) {
	h.reauthorizeCodexCredential(c, nil)
}

func (h *Handler) reauthorizeCodexCredential(c *gin.Context, exchange codexOAuthExchange) {
	c.Header("Cache-Control", "no-store")
	view := h.loginRequest(c)
	req, valid := parseCodexRecoveryRequest(http.MaxBytesReader(c.Writer, c.Request.Body, 8192))
	if !valid {
		writeOAuthFailure(c, http.StatusBadRequest, "invalid_request", "Invalid reauthorization request. Select one credential by name or auth_index.", false)
		return
	}
	manager := view.manager
	if manager == nil || view.config == nil {
		writeOAuthFailure(c, http.StatusServiceUnavailable, "credential_manager_unavailable", "Credential manager unavailable.", true)
		return
	}
	var auth *coreauth.Auth
	if req.index != "" {
		auth, _ = manager.GetByAuthIndex(req.index)
	} else {
		name, err := normalizeManagedAuthFileName(req.name)
		if err != nil || name != req.name || strings.Contains(name, "\\") {
			writeOAuthFailure(c, http.StatusBadRequest, "invalid_credential_name", "Invalid credential name.", false)
			return
		}
		auth = h.credentialFiles().findManagedFileAuthWithManager(name, manager)
	}
	if auth == nil {
		writeOAuthFailure(c, http.StatusNotFound, "credential_not_found", "Credential not found.", false)
		return
	}
	target, failure := h.codexRecoveryTarget(manager, auth)
	if failure != nil {
		c.JSON(failure.status, failure.response())
		return
	}
	if req.name != "" && !managedAuthNameEqual(req.name, target.name) {
		c.JSON(errCodexRecoveryChanged.status, errCodexRecoveryChanged.response())
		return
	}
	proxy, err := manager.ResolveProxyForProbe(c.Request.Context(), auth)
	if err != nil {
		writeOAuthFailure(c, http.StatusServiceUnavailable, "proxy_unavailable", "Credential proxy unavailable.", true)
		return
	}
	target.verify, target.model = req.verify, req.model
	h.startCodexOAuth(c, target, proxy.URL, exchange)
}

func codexRecoverySource(manager *coreauth.Manager, auth *coreauth.Auth) (uint64, bool) {
	if !coreauth.IsCodexOAuthCredential(auth) || coreauth.ChatGPTWebAuthRetainedForDependents(auth) ||
		!strings.EqualFold(stringValue(auth.Metadata, "type"), "codex") || !filepath.IsAbs(auth.Attributes["path"]) {
		return 0, false
	}
	switch auth.LifecycleState() {
	case "", coreauth.LifecycleStateActive, coreauth.LifecycleStateReauthRequired:
	default:
		return 0, false
	}
	store, revision, current := manager.CodexRecoverySource(auth)
	local, ok := store.(*sdkauth.FileTokenStore)
	return revision, current && ok && local != nil
}

// Capture a stable, symlink-free file generation. Only the opaque identifiers,
// file identity and hashes are kept while the operator is signing in.
func (h *Handler) codexRecoveryTarget(manager *coreauth.Manager, auth *coreauth.Auth) (*codexRecoveryTarget, *codexRecoveryFailure) {
	revision, supported := codexRecoverySource(manager, auth)
	if !supported {
		return nil, errCodexRecoveryUnsupported
	}
	identity, validIdentity := codex.RecoveryIdentityFromMetadata(auth.Metadata)
	if !validIdentity {
		return nil, errCodexRecoveryIdentity
	}
	root, lexical, dir, err := h.credentialFiles().openManagedAuthRootSnapshot()
	if err != nil {
		return nil, errCodexRecoveryChanged
	}
	defer closeManagedAuthRoot(root)
	name, managed := managedAuthBackingFileNameAtRoot(root, lexical, dir, auth)
	if !managed {
		return nil, errCodexRecoveryUnsupported
	}
	path := filepath.Join(dir, filepath.FromSlash(name))
	if authfileguard.IsQuarantined(path) || authfileguard.IsRetired(path) {
		return nil, errCodexRecoveryChanged
	}
	auths := manager.AuthsForBackingPath(path)
	if len(auths) != 1 || auths[0].ID != auth.ID {
		return nil, errCodexRecoveryChanged
	}
	file, err := captureManagedAuthFileSnapshotAtRoot(root, filepath.FromSlash(name))
	hash := auth.Attributes[coreauth.SourceHashAttributeKey]
	if err != nil || !coreauth.SourceHashMatchesBytes(hash, file.data) {
		return nil, errCodexRecoveryChanged
	}
	var disk map[string]any
	if json.Unmarshal(file.data, &disk) != nil || !coreauth.IsCodexOAuthCredential(&coreauth.Auth{Provider: "codex", Metadata: disk}) ||
		!strings.EqualFold(stringValue(disk, "type"), "codex") || codexRefreshTokenFromMetadata(disk) != codexRefreshTokenFromMetadata(auth.Metadata) ||
		codexAccessTokenFromMetadata(disk) != codexAccessTokenFromMetadata(auth.Metadata) {
		return nil, errCodexRecoveryChanged
	}
	if stored, valid := codex.RecoveryIdentityFromMetadata(disk); !valid || stored != identity {
		return nil, errCodexRecoveryChanged
	}
	disabled, validFlag := disk["disabled"].(bool)
	if !validFlag && disk["disabled"] != nil || disabled != auth.Disabled || (auth.Status == coreauth.StatusDisabled && !disabled) {
		return nil, errCodexRecoveryChanged
	}
	return &codexRecoveryTarget{
		manager: manager, storeRevision: revision, credentialID: auth.ID,
		installation: auth.RuntimeInstallationID(), sourceHash: hash,
		path: path, name: name, digest: coreauth.SourceHashFromBytes(file.data), file: file.info,
	}, nil
}

func (target *codexRecoveryTarget) matches(other *codexRecoveryTarget) bool {
	return other != nil && target.manager == other.manager && target.storeRevision == other.storeRevision &&
		target.credentialID == other.credentialID && target.installation == other.installation &&
		target.sourceHash == other.sourceHash && target.digest == other.digest && target.path == other.path &&
		os.SameFile(target.file, other.file) && target.file.ModTime().Equal(other.file.ModTime())
}

func (h *Handler) currentCodexRecoveryAuth(target *codexRecoveryTarget) (*coreauth.Auth, bool) {
	if h.coreAuthRuntimeManager() != target.manager {
		return nil, false
	}
	current, ok := target.manager.GetByID(target.credentialID)
	if !ok || current.RuntimeInstallationID() != target.installation {
		return nil, false
	}
	snapshot, failure := h.codexRecoveryTarget(target.manager, current)
	return current, failure == nil && target.matches(snapshot)
}

// Serialize with refresh, management mutations and the local store's conditional
// save. Do not hold any of these locks while waiting for OAuth or probing.
func (h *Handler) saveCodexRecovery(ctx context.Context, state string, target *codexRecoveryTarget, token *codex.CodexTokenStorage) (*coreauth.Auth, *coreauth.Auth, *codexRecoveryFailure) {
	manager := target.manager
	unlockRefresh, err := manager.LockCredentialRefresh(ctx, target.credentialID)
	if err != nil {
		return nil, nil, errCodexRecoveryExpired
	}
	defer unlockRefresh()
	auth, ok := manager.GetByID(target.credentialID)
	if !ok || auth.RuntimeInstallationID() != target.installation {
		return nil, nil, errCodexRecoveryChanged
	}
	locked, unlock, err := manager.LockAuthMutation(ctx, auth)
	if err != nil {
		return nil, nil, errCodexRecoveryChanged
	}
	defer unlock()
	unlockFile, err := lockManagedAuthFileOperationContext(locked, target.path)
	if err != nil {
		return nil, nil, errCodexRecoveryExpired
	}
	defer unlockFile()
	current, ok := h.currentCodexRecoveryAuth(target)
	if !ok {
		return nil, nil, errCodexRecoveryChanged
	}
	candidate, matched := codexReauthorizedAuth(current, token, time.Now())
	if !matched {
		return nil, nil, errCodexRecoveryMismatch
	}
	if ctx.Err() != nil || h.oauth.beginSave(state, "codex") != nil {
		return nil, nil, errCodexRecoveryExpired
	}
	commit := coreauth.WithForceRuntimeReplacement(context.WithoutCancel(locked))
	installed, applied, err := manager.UpdateIfCurrentSourceHash(commit, current, candidate)
	if err != nil {
		if errors.Is(err, authfileguard.ErrPersistGenerationStale) {
			return nil, nil, errCodexRecoveryChanged
		}
		if outcome, explicit := coreauth.SaveOutcomeFromError(err); explicit && outcome == coreauth.SaveOutcomeUncertain {
			return nil, nil, errCodexRecoveryUncertain
		}
		return nil, nil, errCodexRecoverySave
	}
	if !applied || installed == nil {
		return nil, nil, errCodexRecoveryChanged
	}
	return current, installed, nil
}

// An untargeted login has no trusted snapshot of an existing credential. It
// can create a new record, but it cannot replace one that another login,
// watcher or refresh has installed while the browser was open.
func (h *Handler) createCodexLogin(ctx context.Context, manager *coreauth.Manager, revision uint64, dir string, record *coreauth.Auth) *codexRecoveryFailure {
	validTarget := func() bool {
		return record != nil && record.ID != "" && record.FileName == record.ID && filepath.Base(record.ID) == record.ID &&
			!strings.ContainsAny(record.ID, "\\\r\n\x00") && coreauth.IsCodexOAuthCredential(record)
	}
	if h.validateLoginOwner(ctx) != nil {
		return errCodexRecoveryChanged
	}
	if !validTarget() {
		return errCodexRecoverySave
	}
	if err := h.prepareTokenRecord(ctx, record); err != nil || !validTarget() || !validCodexLoginRecord(record) {
		return errCodexRecoverySave
	}
	locked, unlock, err := manager.LockAuthMutation(ctx, record)
	if err != nil {
		return errCodexRecoverySave
	}
	defer unlock()
	currentRevision, persistent := manager.CodexLoginStoreVersion()
	if h.validateLoginOwner(ctx) != nil || h.coreAuthRuntimeManager() != manager || currentRevision != revision || h.configuredAuthDirSnapshot() != dir {
		return errCodexRecoveryChanged
	}
	if manager != nil {
		if _, exists := manager.GetByID(record.ID); exists {
			return errCodexLoginExists
		}
	}
	if !persistent {
		// Standalone handlers have no manager store. Require atomic creation
		// here as well, including for a disk-only or remote credential.
		err = h.tokenDestination().use(nil, func(store coreauth.Store) error {
			if err := h.validateLoginOwner(ctx); err != nil {
				return err
			}
			if err := setFallbackStoreDirectory(store, nil, dir); err != nil {
				return err
			}
			creator, ok := store.(coreauth.ConditionalCreateStore)
			if !ok {
				return errors.New("conditional credential creation unavailable")
			}
			_, errCreate := creator.SaveIfAbsent(locked, record)
			return errCreate
		})
		locked = coreauth.WithSkipPersist(locked)
	}
	if err == nil && manager != nil {
		_, err = manager.RegisterIfAbsent(locked, record)
	}
	if err == nil {
		return nil
	}
	if outcome, known := coreauth.SaveOutcomeFromError(err); known && outcome == coreauth.SaveOutcomeUncertain {
		return errCodexRecoveryUncertain
	}
	if credentialOwnerChanged(err) {
		return errCodexRecoveryChanged
	}
	if errors.Is(err, coreauth.ErrAuthAlreadyExists) {
		return errCodexLoginExists
	}
	return errCodexRecoverySave
}
