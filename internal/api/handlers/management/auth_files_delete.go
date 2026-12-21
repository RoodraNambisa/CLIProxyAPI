package management

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	internalstore "github.com/router-for-me/CLIProxyAPI/v6/internal/store"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

// Delete auth files: single by name or all
func (h *Handler) DeleteAuthFile(c *gin.Context) {
	h.credentialOperation().deleteAuthFile(c)
}

func (op credentialOperation) deleteAuthFile(c *gin.Context) {
	ctx := c.Request.Context()
	all := c.Query("all") == "true" || c.Query("all") == "1" || c.Query("all") == "*"
	action, errAction := dependencyAction(c, all)
	if errAction != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errAction.Error()})
		return
	}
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
	var names []string
	if all {
		var err error
		names, err = listAllManageableAuthFileNamesAtRoot(root, authDir)
		if err != nil {
			c.JSON(500, gin.H{"error": fmt.Sprintf("failed to read auth dir: %v", err)})
			return
		}
	} else {
		var errNames error
		names, errNames = requestedAuthFileNamesForDelete(c)
		if errNames != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errNames.Error()})
			return
		}
		if len(names) == 0 {
			c.JSON(400, gin.H{"error": "invalid name"})
			return
		}
		names, errNames = op.canonicalAuthFileNamesAtRoot(root, lexicalAuthDir, authDir, names)
		if errNames != nil {
			c.JSON(managedAuthPathErrorStatus(errNames), gin.H{"error": errNames.Error()})
			return
		}
	}

	result := op.deleteAuthFilesWithDependencies(ctx, root, lexicalAuthDir, authDir, names, action == "cascade", all)
	if len(names) == 1 && len(result.failed) == 1 && len(result.deleted) == 0 && len(result.retained) == 0 {
		status, _ := result.failed[0]["status"].(int)
		message, _ := result.failed[0]["error"].(string)
		c.JSON(status, gin.H{"error": message})
		return
	}
	if len(names) == 1 && len(result.retained) == 1 && len(result.failed) == 0 && len(result.deleted) == 0 {
		retained := result.retained[0]
		c.JSON(http.StatusAccepted, gin.H{
			"status":          "retained",
			"deleted":         false,
			"retained":        true,
			"name":            retained.Name,
			"dependent_count": retained.DependentCount,
			"dependent_names": retained.DependentNames,
		})
		return
	}
	status := http.StatusOK
	responseStatus := "ok"
	if len(result.failed) > 0 {
		status = http.StatusMultiStatus
		responseStatus = "partial"
	}
	payload := gin.H{
		"status":         responseStatus,
		"deleted":        len(result.deleted),
		"files":          result.deleted,
		"retained":       len(result.retained),
		"retained_files": result.retained,
	}
	if len(result.failed) > 0 {
		payload["failed"] = result.failed
	}
	c.JSON(status, payload)
}

func requestedAuthFileNamesForDelete(c *gin.Context) ([]string, error) {
	if c == nil {
		return nil, nil
	}
	names := uniqueAuthFileNames(c.QueryArray("name"))
	if len(names) > 0 {
		return names, nil
	}

	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read body")
	}
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return nil, nil
	}

	var objectBody struct {
		Name  string   `json:"name"`
		Names []string `json:"names"`
	}
	if body[0] == '[' {
		var arrayBody []string
		if err := json.Unmarshal(body, &arrayBody); err != nil {
			return nil, fmt.Errorf("invalid request body")
		}
		return uniqueAuthFileNames(arrayBody), nil
	}
	if err := json.Unmarshal(body, &objectBody); err != nil {
		return nil, fmt.Errorf("invalid request body")
	}

	out := make([]string, 0, len(objectBody.Names)+1)
	if strings.TrimSpace(objectBody.Name) != "" {
		out = append(out, objectBody.Name)
	}
	out = append(out, objectBody.Names...)
	return uniqueAuthFileNames(out), nil
}

func uniqueAuthFileNames(names []string) []string {
	if len(names) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(names))
	out := make([]string, 0, len(names))
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out
}

func (op credentialOperation) canonicalAuthFileNames(names []string) ([]string, error) {
	root, lexicalAuthDir, authDir, errRoot := op.openManagedAuthRootSnapshot()
	if errRoot != nil {
		return nil, errRoot
	}
	defer closeManagedAuthRoot(root)
	return op.canonicalAuthFileNamesAtRoot(root, lexicalAuthDir, authDir, names)
}

func (op credentialOperation) canonicalAuthFileNamesAtRoot(root *os.Root, lexicalAuthDir, authDir string, names []string) ([]string, error) {
	seen := make(map[string]struct{}, len(names))
	out := make([]string, 0, len(names))
	for _, name := range names {
		candidate := name
		diskFileExists, errPresence := managedAuthFileExistsAtRoot(root, authDir, name)
		if errPresence != nil {
			return nil, errPresence
		}
		if !diskFileExists && op.owner.manager != nil {
			lookupName := strings.TrimSpace(name)
			auth, ok := op.owner.manager.GetByID(lookupName)
			if !ok && runtime.GOOS == "windows" {
				auth, ok = op.owner.manager.GetByID(strings.ToLower(lookupName))
			}
			if ok && auth != nil && !isRuntimeOnlyAuth(auth) {
				if backingName, managed := managedAuthBackingFileNameAtRoot(root, lexicalAuthDir, authDir, auth); managed {
					candidate = backingName
				}
			}
		}
		_, canonicalName, errResolve := resolveManagedAuthFilePathAtRoot(root, authDir, candidate)
		if errResolve != nil {
			return nil, errResolve
		}
		key := managedAuthNameKey(canonicalName)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, canonicalName)
	}
	return out, nil
}

func (files credentialFiles) managedAuthFileExists(name string) (bool, error) {
	root, _, authDir, errRoot := files.openManagedAuthRootSnapshot()
	if errRoot != nil {
		return false, errRoot
	}
	defer closeManagedAuthRoot(root)
	return managedAuthFileExistsAtRoot(root, authDir, name)
}

func managedAuthFileExistsAtRoot(root *os.Root, authDir, name string) (bool, error) {
	_, normalizedName, errNormalize := resolveManagedAuthFilePathAtRoot(root, authDir, name)
	if errNormalize != nil {
		if errors.Is(errNormalize, errInvalidAuthFileName) {
			return false, nil
		}
		return false, errNormalize
	}
	_, errStat := root.Lstat(filepath.FromSlash(normalizedName))
	if errStat == nil {
		return true, nil
	}
	if os.IsNotExist(errStat) {
		return false, nil
	}
	return false, fmt.Errorf("inspect auth file: %w", errStat)
}

func (op credentialOperation) deleteAuthFileByName(ctx context.Context, name string) (string, int, error) {
	name = strings.TrimSpace(name)
	root, lexicalAuthDir, authDir, errRoot := op.openManagedAuthRootSnapshot()
	if errRoot != nil {
		if errors.Is(errRoot, fs.ErrNotExist) {
			return "", http.StatusNotFound, errAuthFileNotFound
		}
		return "", http.StatusInternalServerError, errRoot
	}
	defer closeManagedAuthRoot(root)
	return op.deleteAuthFileByNameAtRoot(ctx, root, lexicalAuthDir, authDir, name)
}

func (op credentialOperation) deleteAuthFileByNameAtRoot(ctx context.Context, root *os.Root, lexicalAuthDir, authDir, name string) (string, int, error) {
	deletedAuthsByID := make(map[string]*coreauth.Auth)
	deletedName, status, errDelete := op.deleteAuthFileByNameAtRootExpected(ctx, root, lexicalAuthDir, authDir, name, nil, false, "", "", deletedAuthsByID)
	if errDelete == nil {
		op.hooks.notifyManagedAuthDeleted(context.WithoutCancel(ctx), deletedAuthsByID)
	}
	return deletedName, status, errDelete
}

func (op credentialOperation) deleteAuthFileByNameAtRootExpected(ctx context.Context, root *os.Root, lexicalAuthDir, authDir, name string, targetAuth *coreauth.Auth, runtimeAuthResolved bool, expectedSourceHash, expectedSourceUID string, deletedAuthsByID map[string]*coreauth.Auth) (string, int, error) {
	targetPath, displayName, errResolve := resolveManagedAuthFilePathAtRoot(root, authDir, name)
	if errResolve != nil {
		return "", managedAuthPathErrorStatus(errResolve), errResolve
	}
	actualName, errActualName := actualManagedAuthFileNameAtRoot(root, displayName)
	if errActualName != nil {
		return "", http.StatusInternalServerError, fmt.Errorf("resolve auth file name: %w", errActualName)
	}
	displayName = actualName
	targetPath = filepath.Join(authDir, filepath.FromSlash(displayName))
	if targetAuth != nil {
		managedName, managed := managedAuthBackingFileNameAtRoot(root, lexicalAuthDir, authDir, targetAuth)
		if isRuntimeOnlyAuth(targetAuth) || !managed || !managedAuthNameEqual(managedName, displayName) {
			targetAuth = nil
		}
	}
	runtimeAuths := make([]*coreauth.Auth, 0, 1)
	if op.owner.manager != nil {
		for _, auth := range op.owner.manager.AuthsForBackingPath(targetPath) {
			if auth == nil || isRuntimeOnlyAuth(auth) {
				continue
			}
			managedName, managed := managedAuthBackingFileNameAtRoot(root, lexicalAuthDir, authDir, auth)
			if !managed || !managedAuthNameEqual(managedName, displayName) {
				continue
			}
			runtimeAuths = append(runtimeAuths, auth)
		}
	}
	if targetAuth == nil && !runtimeAuthResolved && op.owner.manager != nil {
		if len(runtimeAuths) > 0 {
			targetAuth = runtimeAuths[0]
		}
	}
	lockedCtx := ctx
	unlockAuthMutation := func() {}
	if targetAuth != nil && op.owner.manager != nil {
		var errLock error
		lockedCtx, unlockAuthMutation, errLock = op.owner.manager.LockAuthMutation(ctx, targetAuth)
		if errLock != nil {
			return displayName, http.StatusInternalServerError, fmt.Errorf("lock auth deletion: %w", errLock)
		}
	}
	defer unlockAuthMutation()
	if !op.current() {
		return displayName, http.StatusConflict, errCredentialOwnerChanged
	}
	unlockOperation, errOperationLock := lockManagedAuthFileOperationContext(lockedCtx, targetPath)
	if errOperationLock != nil {
		return displayName, http.StatusRequestTimeout, fmt.Errorf("lock auth deletion operation: %w", errOperationLock)
	}
	defer unlockOperation()
	relativePath := filepath.FromSlash(displayName)
	originalSnapshot, errRead := captureManagedAuthFileSnapshotAtRoot(root, relativePath)
	if errRead != nil {
		if errors.Is(errRead, fs.ErrNotExist) {
			return displayName, http.StatusNotFound, errAuthFileNotFound
		}
		return displayName, http.StatusInternalServerError, fmt.Errorf("inspect auth file before deletion: %w", errRead)
	}
	data := originalSnapshot.data
	if errAccess := validateExplicitManagedAuthFileAccess(displayName, data); errAccess != nil {
		return displayName, http.StatusBadRequest, errAccess
	}
	if expectedSourceHash != "" {
		if !coreauth.SourceHashMatchesBytes(expectedSourceHash, data) ||
			(strings.TrimSpace(expectedSourceUID) != "" && !managedCodexSourceUIDMatches(data, expectedSourceUID)) {
			return displayName, http.StatusConflict, authfileguard.ErrPersistGenerationStale
		}
	}
	if coreauth.IsRetiredGeminiCLIAuthFileData(data) {
		authfileguard.MarkRetired(targetPath)
	}
	retiredSnapshot := authfileguard.CaptureRetired(targetPath)
	targetID := ""
	if targetAuth != nil {
		targetID = strings.TrimSpace(targetAuth.ID)
	}
	storeID := targetID
	if storeID == "" {
		storeID = op.authIDForPath(targetPath)
	}
	deleteStore := func(operationCtx context.Context) error {
		owned, _ := op.owner.manager.CredentialStoreSnapshot()
		return op.tokens.use(owned, func(store coreauth.Store) error {
			if !op.current() {
				return errCredentialOwnerChanged
			}
			switch builtin := store.(type) {
			case *sdkAuth.FileTokenStore:
				return op.deleteLocalAuthFileDurably(operationCtx, builtin, root, authDir, filepath.FromSlash(displayName), expectedSourceHash)
			case *internalstore.GitTokenStore:
				if expectedSourceHash != "" {
					return builtin.DeleteAuthFileAtRootIfSourceHashMatches(operationCtx, authDir, root, filepath.FromSlash(displayName), expectedSourceHash)
				}
				return builtin.DeleteAuthFileAtRoot(operationCtx, authDir, root, filepath.FromSlash(displayName))
			case *internalstore.ObjectTokenStore:
				if expectedSourceHash != "" {
					return builtin.DeleteAuthFileAtRootIfSourceHashMatches(operationCtx, root, filepath.FromSlash(displayName), expectedSourceHash)
				}
				return builtin.DeleteAuthFileAtRoot(operationCtx, root, filepath.FromSlash(displayName))
			case *internalstore.PostgresStore:
				if expectedSourceHash != "" {
					return builtin.DeleteAuthFileAtRootIfSourceHashMatches(operationCtx, root, filepath.FromSlash(displayName), expectedSourceHash)
				}
				return builtin.DeleteAuthFileAtRoot(operationCtx, root, filepath.FromSlash(displayName))
			}
			setFallbackStoreDirectory(store, owned, lexicalAuthDir)
			conditionalStore, supportsConditionalDelete := store.(coreauth.SourceConditionalDeleteStore)
			if !supportsConditionalDelete {
				return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeRolledBack, errors.New("custom auth store does not support source-conditional deletion"))
			}
			if storeID == "" {
				return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeRolledBack, errors.New("managed auth store identifier is empty"))
			}
			return op.deleteCustomAuthFileDurably(operationCtx, conditionalStore, storeID, root, authDir, relativePath, targetPath, originalSnapshot, expectedSourceHash)
		})
	}
	var errDelete error
	if targetID != "" && op.owner.manager != nil {
		if expectedSourceHash != "" {
			errDelete = op.owner.manager.DeleteWithOperation(lockedCtx, targetID, deleteStore)
		} else {
			errDelete = op.owner.manager.DeleteWithOperationFailClosed(lockedCtx, targetID, deleteStore)
		}
	} else {
		errDelete = deleteStore(ctx)
		if outcome, ok := coreauth.DeleteOutcomeFromError(errDelete); ok && outcome == coreauth.DeleteOutcomeCommitted {
			errDelete = nil
		}
	}
	if errDelete != nil {
		if errors.Is(errDelete, errAuthFileNotFound) || errors.Is(errDelete, fs.ErrNotExist) {
			return displayName, http.StatusNotFound, errAuthFileNotFound
		}
		if errors.Is(errDelete, errCredentialOwnerChanged) || (expectedSourceHash != "" && errors.Is(errDelete, authfileguard.ErrPersistGenerationStale)) {
			return displayName, http.StatusConflict, errDelete
		}
		return displayName, http.StatusInternalServerError, errDelete
	}
	authfileguard.ClearRetiredSnapshot(retiredSnapshot)
	if targetAuth != nil && strings.TrimSpace(targetAuth.ID) != "" {
		deletedAuthsByID[targetAuth.ID] = targetAuth.Clone()
	}
	for _, auth := range runtimeAuths {
		if auth != nil && strings.TrimSpace(auth.ID) != "" {
			deletedAuthsByID[auth.ID] = auth.Clone()
		}
	}
	if op.owner.manager != nil {
		remainingByID := make(map[string]*coreauth.Auth, len(runtimeAuths))
		for _, auth := range runtimeAuths {
			if auth != nil {
				remainingByID[auth.ID] = auth
			}
		}
		for _, auth := range op.owner.manager.AuthsForBackingPath(targetPath) {
			if auth != nil {
				remainingByID[auth.ID] = auth
			}
		}
		for _, auth := range remainingByID {
			if auth == nil || auth.ID == targetID {
				continue
			}
			expectedInstallationID := auth.RuntimeInstallationID()
			deletedRuntime, errRuntimeDelete := op.owner.manager.DeleteIf(coreauth.WithSkipPersist(ctx), auth.ID, func(current *coreauth.Auth) bool {
				return current != nil && current.RuntimeInstallationID() == expectedInstallationID && authBackedByManagedPath(current, targetPath, authDir)
			})
			if errRuntimeDelete != nil {
				return displayName, http.StatusInternalServerError, fmt.Errorf("remove deleted auth from runtime: %w", errRuntimeDelete)
			}
			if !deletedRuntime {
				if current, exists := op.owner.manager.GetByID(auth.ID); exists && authBackedByManagedPath(current, targetPath, authDir) {
					return displayName, http.StatusConflict, errors.New("auth runtime changed while its backing file was deleted")
				}
			}
		}
	}
	return displayName, http.StatusOK, nil
}

func (callbacks credentialCallbacks) notifyManagedAuthDeleted(ctx context.Context, authsByID map[string]*coreauth.Auth) {
	hook := callbacks.deleted
	if hook == nil || len(authsByID) == 0 {
		return
	}
	auths := make([]*coreauth.Auth, 0, len(authsByID))
	for _, auth := range authsByID {
		if auth != nil {
			auths = append(auths, auth.Clone())
		}
	}
	if len(auths) == 0 {
		return
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			log.Errorf("managed auth delete cleanup hook panicked: %v", recovered)
		}
	}()
	hook(ctx, auths)
}

func managedAuthFileProviderAtRoot(root *os.Root, authDir, name string) string {
	if root == nil {
		return ""
	}
	_, displayName, errResolve := resolveManagedAuthFilePathAtRoot(root, authDir, name)
	if errResolve != nil {
		return ""
	}
	actualName, errActual := actualManagedAuthFileNameAtRoot(root, displayName)
	if errActual != nil {
		return ""
	}
	data, errRead := root.ReadFile(filepath.FromSlash(actualName))
	if errRead != nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(gjson.GetBytes(data, "type").String()))
}

func removeManagedAuthFileSnapshot(ctx context.Context, root *os.Root, relativePath string, original managedAuthFileSnapshot) (resultErr error) {
	unlockTarget, errLock := authfileguard.LockRootTargetContext(ctx, root, relativePath)
	if errLock != nil {
		return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, fmt.Errorf("lock auth file after store deletion: %w", errLock))
	}
	defer func() {
		resultErr = joinManagedAuthRemovalUnlock(resultErr, unlockTarget())
	}()
	parentRoot, leaf, closeParent, errParent := openManagedAuthSnapshotParent(root, relativePath)
	if errParent != nil {
		return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, fmt.Errorf("open auth parent after store deletion: %w", errParent))
	}
	defer func() {
		if errClose := closeParent(); errClose != nil {
			outcome := coreauth.DeleteOutcomeCommitted
			if resultErr != nil {
				if current, explicit := coreauth.DeleteOutcomeFromError(resultErr); explicit {
					outcome = current
				} else {
					outcome = coreauth.DeleteOutcomeUncertain
				}
			}
			resultErr = coreauth.NewDeleteOutcomeError(outcome, errors.Join(resultErr, fmt.Errorf("close auth parent after store deletion: %w", errClose)))
		}
	}()
	return removeManagedAuthFileSnapshotAtParentLocked(parentRoot, leaf, original)
}

func removeManagedAuthFileSnapshotAtParent(ctx context.Context, parentRoot *os.Root, leaf string, original managedAuthFileSnapshot) (resultErr error) {
	unlockTarget, errLock := authfileguard.LockRootTargetContext(ctx, parentRoot, leaf)
	if errLock != nil {
		return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, fmt.Errorf("lock auth file after store deletion: %w", errLock))
	}
	defer func() { resultErr = joinManagedAuthRemovalUnlock(resultErr, unlockTarget()) }()
	return removeManagedAuthFileSnapshotAtParentLocked(parentRoot, leaf, original)
}

func removeManagedAuthFileSnapshotAtParentLocked(parentRoot *os.Root, leaf string, original managedAuthFileSnapshot) error {
	current, errCurrent := captureManagedAuthFileSnapshotAtRoot(parentRoot, leaf)
	if errCurrent != nil {
		if errors.Is(errCurrent, fs.ErrNotExist) {
			return nil
		}
		return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, fmt.Errorf("revalidate auth file after store deletion: %w", errCurrent))
	}
	if !sameManagedAuthFileSnapshot(current, original) {
		return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, authfileguard.ErrPersistGenerationStale)
	}
	if errRemove := parentRoot.Remove(leaf); errRemove != nil {
		if os.IsNotExist(errRemove) {
			return nil
		}
		return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, fmt.Errorf("failed to remove file: %w", errRemove))
	}
	if errSync := syncManagedAuthDirectory(parentRoot, "."); errSync != nil {
		return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, fmt.Errorf("sync removed auth file: %w", errSync))
	}
	return nil
}

func joinManagedAuthRemovalUnlock(resultErr, errUnlock error) error {
	if errUnlock == nil {
		return resultErr
	}
	outcome := coreauth.DeleteOutcomeCommitted
	if resultErr != nil {
		if current, explicit := coreauth.DeleteOutcomeFromError(resultErr); explicit {
			outcome = current
		} else {
			outcome = coreauth.DeleteOutcomeUncertain
		}
	}
	return coreauth.NewDeleteOutcomeError(outcome, errors.Join(resultErr, fmt.Errorf("unlock auth file after store deletion: %w", errUnlock)))
}

func (files credentialFiles) deleteCustomAuthFileDurably(ctx context.Context, store coreauth.SourceConditionalDeleteStore, storeID string, root *os.Root, authDir, relativePath, targetPath string, original managedAuthFileSnapshot, expectedHash string) error {
	if expectedHash == "" {
		expectedHash = coreauth.SourceHashFromBytes(original.data)
	}
	generation := authfileguard.NewDeleteGeneration(expectedHash)
	if errPersist := watcher.PersistAuthDeleteQuarantine(files.configPath, authDir, targetPath, generation); errPersist != nil {
		return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeRolledBack, fmt.Errorf("persist custom store delete quarantine: %w", errPersist))
	}

	deleteCtx := authfileguard.WithDeleteGeneration(ctx, generation)
	errDelete := store.DeleteIfSourceHashMatches(deleteCtx, storeID, expectedHash)
	if errDelete != nil {
		outcome, explicit := coreauth.DeleteOutcomeFromError(errDelete)
		if !explicit || outcome == coreauth.DeleteOutcomeUncertain {
			return errDelete
		}
		if outcome == coreauth.DeleteOutcomeRolledBack {
			if errClear := watcher.ClearAuthDeleteQuarantine(files.configPath, authDir, targetPath, generation); errClear != nil {
				return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, errors.Join(errDelete, fmt.Errorf("clear rolled-back custom store delete quarantine: %w", errClear)))
			}
			return errDelete
		}
	}

	if errRemove := removeManagedAuthFileSnapshot(ctx, root, relativePath, original); errRemove != nil {
		outcome, explicit := coreauth.DeleteOutcomeFromError(errRemove)
		if !explicit {
			outcome = coreauth.DeleteOutcomeUncertain
		}
		return coreauth.NewDeleteOutcomeError(outcome, errors.Join(errDelete, errRemove))
	}
	if errClear := watcher.ClearAuthDeleteQuarantine(files.configPath, authDir, targetPath, generation); errClear != nil {
		return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeCommitted, errors.Join(errDelete, fmt.Errorf("clear committed custom store delete quarantine: %w", errClear)))
	}
	return errDelete
}

func (files credentialFiles) deleteLocalAuthFileDurably(ctx context.Context, store *sdkAuth.FileTokenStore, root *os.Root, authDir, name, expectedSourceHash string) error {
	if store == nil {
		return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeRolledBack, errors.New("auth filestore is nil"))
	}
	preparedPath := ""
	var deleteGeneration *authfileguard.DeleteGeneration
	errDelete := store.DeleteAuthFileAtRootPreparedContext(ctx, authDir, root, name, func(_ string, data []byte) error {
		if expectedSourceHash != "" && !coreauth.SourceHashMatchesBytes(expectedSourceHash, data) {
			return authfileguard.ErrPersistGenerationStale
		}
		generation := authfileguard.NewDeleteGeneration(coreauth.SourceHashFromBytes(data))
		path := filepath.Join(authDir, name)
		if errPersist := watcher.PersistAuthDeleteQuarantine(files.configPath, authDir, path, generation); errPersist != nil {
			return errPersist
		}
		preparedPath = path
		deleteGeneration = generation
		return nil
	})
	if errDelete != nil || preparedPath == "" {
		return errDelete
	}
	if errClear := watcher.ClearAuthDeleteQuarantine(files.configPath, authDir, preparedPath, deleteGeneration); errClear != nil {
		return coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeCommitted, fmt.Errorf("clear local auth deletion quarantine: %w", errClear))
	}
	return nil
}
