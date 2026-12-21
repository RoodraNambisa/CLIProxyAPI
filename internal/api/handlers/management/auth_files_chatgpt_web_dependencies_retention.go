package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

func (op credentialOperation) retainCodexAuthAtRoot(ctx context.Context, root *os.Root, authDir, name string, expected *coreauth.Auth) (string, *coreauth.Auth, int, error) {
	targetPath, displayName, errResolve := resolveManagedAuthFilePathAtRoot(root, authDir, name)
	if errResolve != nil {
		return "", nil, managedAuthPathErrorStatus(errResolve), errResolve
	}
	actualName, errActual := actualManagedAuthFileNameAtRoot(root, displayName)
	if errActual != nil {
		return "", nil, http.StatusInternalServerError, errActual
	}
	displayName = actualName
	targetPath = filepath.Join(authDir, filepath.FromSlash(displayName))
	lockedCtx, unlockAuthMutation, errLockAuth := op.owner.manager.LockAuthMutation(ctx, expected)
	if errLockAuth != nil {
		return displayName, nil, http.StatusInternalServerError, errLockAuth
	}
	defer unlockAuthMutation()
	unlockOperation, errOperationLock := lockManagedAuthFileOperationContext(lockedCtx, targetPath)
	if errOperationLock != nil {
		return displayName, nil, http.StatusRequestTimeout, errOperationLock
	}
	defer unlockOperation()
	snapshot, errRead := captureManagedAuthFileSnapshotAtRoot(root, filepath.FromSlash(displayName))
	if errRead != nil {
		if errors.Is(errRead, fs.ErrNotExist) {
			return displayName, nil, http.StatusNotFound, errAuthFileNotFound
		}
		return displayName, nil, http.StatusInternalServerError, errRead
	}
	if errAccess := validateExplicitManagedAuthFileAccess(displayName, snapshot.data); errAccess != nil {
		return displayName, nil, http.StatusBadRequest, errAccess
	}
	if expected == nil || !strings.EqualFold(strings.TrimSpace(expected.Provider), "codex") {
		return displayName, nil, http.StatusBadRequest, errors.New("only Codex credentials can be retained for Web dependents")
	}
	if expectedHash := strings.TrimSpace(expected.Attributes[coreauth.SourceHashAttributeKey]); expectedHash != "" && !coreauth.SourceHashMatchesBytes(expectedHash, snapshot.data) {
		return displayName, nil, http.StatusConflict, errors.New("credential changed before retention")
	}
	updated := coreauth.RetainCodexAuthForChatGPTWebDependents(expected, time.Now().UTC())
	installed, current, errUpdate := op.owner.manager.UpdateIfCurrentSourceHash(coreauth.WithSkipStateCarryForward(lockedCtx), expected, updated)
	if errUpdate != nil {
		if errors.Is(errUpdate, authfileguard.ErrPersistGenerationStale) {
			return displayName, nil, http.StatusConflict, errors.New("credential changed before retention")
		}
		return displayName, nil, http.StatusInternalServerError, errUpdate
	}
	if !current || installed == nil {
		return displayName, nil, http.StatusConflict, errors.New("credential changed before retention")
	}
	return displayName, installed, http.StatusAccepted, nil
}

func (op credentialOperation) managedAuthForNameAtRoot(root *os.Root, lexicalAuthDir, authDir, name string) *coreauth.Auth {
	if op.resources == nil {
		return nil
	}
	if op.owner.manager != nil {
		_, displayName, errResolve := resolveManagedAuthFilePathAtRoot(root, authDir, name)
		if errResolve == nil {
			if actualName, errActual := actualManagedAuthFileNameAtRoot(root, displayName); errActual == nil {
				displayName = actualName
			}
			targetPath := filepath.Join(authDir, filepath.FromSlash(displayName))
			for _, auth := range op.owner.manager.AuthsForBackingPath(targetPath) {
				if auth == nil || isRuntimeOnlyAuth(auth) {
					continue
				}
				managedName, managed := managedAuthBackingFileNameAtRoot(root, lexicalAuthDir, authDir, auth)
				if managed && managedAuthNameEqual(managedName, name) {
					return auth
				}
			}
		}
	}
	data, _, path, errRead := readManagedAuthFileAtRoot(root, authDir, name)
	if errRead == nil && !coreauth.IsRetiredGeminiCLIAuthFileData(data) {
		if auth, errBuild := op.buildAuthFromFileData(path, data); errBuild == nil {
			coreauth.SetSourceHashAttribute(auth, data)
			return auth
		}
	}
	return nil
}

func (files credentialFiles) managedAuthNameForAuthAtRoot(root *os.Root, lexicalAuthDir, authDir string, auth *coreauth.Auth) (string, bool) {
	if auth == nil || isRuntimeOnlyAuth(auth) {
		return "", false
	}
	name, managed := managedAuthBackingFileNameAtRoot(root, lexicalAuthDir, authDir, auth)
	return name, managed && name != ""
}

// RestoreAuthFile restores a Codex credential retained for linked Web credentials.
func (h *Handler) RestoreAuthFile(c *gin.Context) {
	h.credentialOperation().restoreAuthFile(c)
}

func (op credentialOperation) restoreAuthFile(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)
	var request struct {
		Revision credentialRevision `json:"credential_revision"`
		Name     string             `json:"name"`
	}
	if errBind := c.ShouldBindJSON(&request); errBind != nil {
		var maxBytesError *http.MaxBytesError
		if errors.As(errBind, &maxBytesError) {
			c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "request body is too large"})
			return
		}
		c.JSON(http.StatusBadRequest, gin.H{"error": "name is required"})
		return
	}
	if strings.TrimSpace(request.Name) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "name is required"})
		return
	}
	if op.resources == nil || op.owner.manager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "auth manager unavailable"})
		return
	}
	unlockDependency, errDependencyLock := op.resources.dependencies.lock(c.Request.Context())
	if errDependencyLock != nil {
		c.JSON(http.StatusRequestTimeout, gin.H{"error": fmt.Sprintf("failed to lock credential dependencies: %v", errDependencyLock)})
		return
	}
	defer unlockDependency()
	root, lexicalAuthDir, authDir, errRoot := op.openManagedAuthRootSnapshot()
	if errRoot != nil {
		status := http.StatusInternalServerError
		if errors.Is(errRoot, fs.ErrNotExist) {
			status = http.StatusNotFound
		}
		c.JSON(status, gin.H{"error": errRoot.Error()})
		return
	}
	defer closeManagedAuthRoot(root)
	names, errNames := op.canonicalAuthFileNamesAtRoot(root, lexicalAuthDir, authDir, []string{request.Name})
	if errNames != nil || len(names) != 1 {
		c.JSON(managedAuthPathErrorStatus(errNames), gin.H{"error": "invalid auth file name"})
		return
	}
	name := names[0]
	auth := op.managedAuthForNameAtRoot(root, lexicalAuthDir, authDir, name)
	if auth == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "auth file not found"})
		return
	}
	if !op.current() || !matchesEditTarget(auth, "", string(request.Revision)) {
		c.JSON(http.StatusConflict, describeCredentialProblem(errEditConflict))
		return
	}
	installed, status, errRestore := op.restoreCodexAuthAtRoot(op.writeContext(c.Request.Context()), root, authDir, name, auth)
	if errRestore != nil {
		if credentialOwnerChanged(errRestore) {
			status = http.StatusConflict
		}
		c.JSON(status, describeCredentialProblem(errRestore))
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ok", "name": name, "disabled": installed.Disabled})
}

func (op credentialOperation) restoreCodexAuthAtRoot(ctx context.Context, root *os.Root, authDir, name string, expected *coreauth.Auth) (*coreauth.Auth, int, error) {
	targetPath, displayName, errResolve := resolveManagedAuthFilePathAtRoot(root, authDir, name)
	if errResolve != nil {
		return nil, managedAuthPathErrorStatus(errResolve), errResolve
	}
	actualName, errActual := actualManagedAuthFileNameAtRoot(root, displayName)
	if errActual != nil {
		return nil, http.StatusInternalServerError, errActual
	}
	displayName = actualName
	targetPath = filepath.Join(authDir, filepath.FromSlash(displayName))
	lockedCtx, unlockAuthMutation, errLockAuth := op.owner.manager.LockAuthMutation(ctx, expected)
	if errLockAuth != nil {
		return nil, http.StatusInternalServerError, errLockAuth
	}
	defer unlockAuthMutation()
	currentAuth, installedNow := op.owner.manager.CurrentAuthInstallation(expected)
	if !installedNow || !op.current() || !matchesEditTarget(currentAuth, expected.ManagementEditRevision(), "") {
		return nil, http.StatusConflict, errEditConflict
	}
	expected = currentAuth
	unlockOperation, errOperationLock := lockManagedAuthFileOperationContext(lockedCtx, targetPath)
	if errOperationLock != nil {
		return nil, http.StatusRequestTimeout, errOperationLock
	}
	defer unlockOperation()
	snapshot, errRead := captureManagedAuthFileSnapshotAtRoot(root, filepath.FromSlash(displayName))
	if errRead != nil {
		if errors.Is(errRead, fs.ErrNotExist) {
			return nil, http.StatusNotFound, errAuthFileNotFound
		}
		return nil, http.StatusInternalServerError, errRead
	}
	if errAccess := validateExplicitManagedAuthFileAccess(displayName, snapshot.data); errAccess != nil {
		return nil, http.StatusBadRequest, errAccess
	}
	if expected == nil || !coreauth.ChatGPTWebAuthRetainedForDependents(expected) {
		return nil, http.StatusConflict, errors.New("credential is not retained for Web dependents")
	}
	if expectedHash := strings.TrimSpace(expected.Attributes[coreauth.SourceHashAttributeKey]); expectedHash != "" && !coreauth.SourceHashMatchesBytes(expectedHash, snapshot.data) {
		return nil, http.StatusConflict, staleCredentialEdit("credential changed before restore")
	}
	updated, retained := coreauth.RestoreCodexAuthFromChatGPTWebRetention(expected, time.Now().UTC())
	if !retained {
		return nil, http.StatusConflict, errors.New("credential is not retained for Web dependents")
	}
	installed, current, errUpdate := op.owner.manager.UpdateIfCurrentSourceHash(coreauth.WithSkipStateCarryForward(lockedCtx), expected, updated)
	if errUpdate != nil {
		if errors.Is(errUpdate, authfileguard.ErrPersistGenerationStale) {
			return nil, http.StatusConflict, staleCredentialEdit("credential changed before restore")
		}
		return nil, http.StatusInternalServerError, errUpdate
	}
	if !current || installed == nil {
		return nil, http.StatusConflict, staleCredentialEdit("credential changed before restore")
	}
	return installed, http.StatusOK, nil
}

func (op credentialOperation) cleanupRetainedCodexSource(ctx context.Context, sourceUID string) {
	sourceUID = strings.TrimSpace(sourceUID)
	if op.resources == nil || op.owner.manager == nil || sourceUID == "" {
		return
	}
	unlockDependency, errDependencyLock := op.resources.dependencies.lock(ctx)
	if errDependencyLock != nil {
		log.WithError(errDependencyLock).WithField("source_uid", sourceUID).Debug("credential dependency cleanup canceled")
		return
	}
	defer unlockDependency()
	deleted, errReconcile := op.reconcileChatGPTWebDependencies(ctx, "management")
	if errReconcile != nil {
		log.WithError(errReconcile).WithField("source_uid", sourceUID).Warn("failed to reconcile retained Codex source")
		return
	}
	if len(deleted) > 0 {
		log.WithField("source_uid", sourceUID).Debug("removed retained Codex source without dependents")
	}
}

func (op credentialOperation) reconcileChatGPTWebDependencies(ctx context.Context, reason string) ([]string, error) {
	if op.resources == nil || op.owner.manager == nil {
		return nil, nil
	}
	if hook := op.hooks.reconcile; hook != nil {
		return hook(ctx, reason)
	}
	return op.owner.manager.ReconcileChatGPTWebDependencies(ctx)
}

func linkedSourceUID(auth *coreauth.Auth) string {
	return coreauth.ChatGPTWebLinkedSourceUID(auth)
}

func dependencySourceHash(auth *coreauth.Auth) string {
	if auth == nil || auth.Attributes == nil {
		return ""
	}
	return strings.TrimSpace(auth.Attributes[coreauth.SourceHashAttributeKey])
}

func managedCodexSourceUIDMatches(data []byte, expectedSourceUID string) bool {
	expectedSourceUID = strings.TrimSpace(expectedSourceUID)
	if expectedSourceUID == "" {
		return false
	}
	var envelope struct {
		Type          string `json:"type"`
		CredentialUID string `json:"credential_uid"`
	}
	if errDecode := json.Unmarshal(data, &envelope); errDecode != nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(envelope.Type), "codex") && strings.TrimSpace(envelope.CredentialUID) == expectedSourceUID
}

func retainedDeletionRequestedAt(auth *coreauth.Auth) string {
	if auth == nil {
		return ""
	}
	return strings.TrimSpace(stringValue(auth.Metadata, "deletion_requested_at"))
}

func retainedSourceMissing(auth *coreauth.Auth, graph *coreauth.ChatGPTWebDependencyGraph) bool {
	uid := coreauth.ChatGPTWebLinkedSourceUID(auth)
	if uid == "" || graph == nil {
		return false
	}
	source, ambiguous := graph.SourceByUID(uid)
	return source == nil || ambiguous || !coreauth.ChatGPTWebLinkedSourceMatches(auth, source)
}

func dependencyNames(dependents []*coreauth.Auth) []string {
	names := make([]string, 0, len(dependents))
	for _, dependent := range dependents {
		if dependent == nil {
			continue
		}
		name := strings.TrimSpace(dependent.FileName)
		if name == "" {
			name = dependent.ID
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func retainedDependencySummary(auth *coreauth.Auth, graph *coreauth.ChatGPTWebDependencyGraph) (int, []string, bool) {
	if auth == nil || graph == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		return 0, nil, false
	}
	dependents, ambiguous := graph.DependentsForSource(auth)
	return len(dependents), dependencyNames(dependents), ambiguous
}

func dependencyAction(c *gin.Context, all bool) (string, error) {
	if all {
		return "cascade", nil
	}
	action := strings.ToLower(strings.TrimSpace(c.Query("dependency_action")))
	if action == "" {
		action = "retain"
	}
	if action != "retain" && action != "cascade" {
		return "", fmt.Errorf("dependency_action must be retain or cascade")
	}
	return action, nil
}
