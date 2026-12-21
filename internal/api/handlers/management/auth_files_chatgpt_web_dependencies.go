package management

import (
	"context"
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
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type retainedCodexAuthResult struct {
	Name           string   `json:"name"`
	DependentCount int      `json:"dependent_count"`
	DependentNames []string `json:"dependent_names"`
}

type authDependencyDeleteResult struct {
	deleted  []string
	retained []retainedCodexAuthResult
	failed   []gin.H
}

type authDependencyDeleteContext struct {
	revisions               credentialRevisions
	files                   credentialOperation
	ctx                     context.Context
	root                    *os.Root
	lexicalAuthDir          string
	authDir                 string
	requested               map[string]struct{}
	forceCascade            bool
	suppressCleanup         map[string]struct{}
	processed               map[string]struct{}
	result                  authDependencyDeleteResult
	ignoreMissingFile       bool
	runtimeByID             map[string]*coreauth.Auth
	runtimeByName           map[string]*coreauth.Auth
	runtimeLookupDone       map[string]struct{}
	authByName              map[string]*coreauth.Auth
	authLookupDone          map[string]struct{}
	dependencyByID          map[string]*coreauth.Auth
	dependencyNameIDs       map[string]string
	cachedGraph             *coreauth.ChatGPTWebDependencyGraph
	dependencyLoaded        bool
	dependencyIndexed       bool
	dependencyAuthoritative bool
	dependencyDirty         bool
	dependencyErr           error
	deletedAuthsByID        map[string]*coreauth.Auth
}

func (op credentialOperation) deleteAuthFilesWithDependencies(ctx context.Context, root *os.Root, lexicalAuthDir, authDir string, plan authFileDeletePlan) authDependencyDeleteResult {
	names := plan.names
	operation := &authDependencyDeleteContext{
		revisions:         plan.revisions,
		files:             op,
		ctx:               ctx,
		root:              root,
		lexicalAuthDir:    lexicalAuthDir,
		authDir:           authDir,
		requested:         make(map[string]struct{}, len(names)),
		forceCascade:      plan.cascade,
		suppressCleanup:   make(map[string]struct{}),
		processed:         make(map[string]struct{}),
		ignoreMissingFile: plan.all,
		deletedAuthsByID:  make(map[string]*coreauth.Auth),
	}
	if op.resources != nil {
		defer func() {
			op.hooks.notifyManagedAuthDeleted(context.WithoutCancel(ctx), operation.deletedAuthsByID)
		}()
	}
	run := func(lockedCtx context.Context) error {
		operation.ctx = lockedCtx
		if !operation.selectionCurrent(names) {
			return nil
		}
		for _, name := range names {
			operation.requested[managedAuthNameKey(name)] = struct{}{}
			if auth := operation.managedAuth(name); auth != nil && strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
				if uid := coreauth.ChatGPTWebCredentialUID(auth); uid != "" {
					operation.suppressCleanup[uid] = struct{}{}
				}
			}
		}
		ordered := append([]string(nil), names...)
		sort.SliceStable(ordered, func(i, j int) bool {
			return operation.deleteOrder(ordered[i]) < operation.deleteOrder(ordered[j])
		})
		for _, name := range ordered {
			operation.delete(name, false)
		}
		return nil
	}
	if op.resources == nil {
		for _, name := range names {
			operation.fail(name, http.StatusServiceUnavailable, errors.New("management handler is unavailable"))
		}
		return operation.result
	}
	if op.owner.manager == nil {
		for _, name := range names {
			provider := managedAuthFileProviderAtRoot(root, authDir, name)
			if provider == "codex" || provider == "chatgpt-web" {
				operation.processed[managedAuthNameKey(name)] = struct{}{}
				operation.fail(name, http.StatusServiceUnavailable, errors.New("dependency-aware auth manager is unavailable"))
			}
		}
		_ = run(ctx)
	} else {
		dependencySensitive := false
		for _, name := range names {
			auth := operation.managedAuth(name)
			provider := ""
			if auth != nil {
				provider = strings.ToLower(strings.TrimSpace(auth.Provider))
			}
			if provider == "codex" || coreauth.ChatGPTWebLinkedSourceUID(auth) != "" {
				dependencySensitive = true
				break
			}
		}
		if !dependencySensitive {
			_ = run(ctx)
		} else {
			unlockDependency, errDependencyLock := op.resources.dependencies.lock(ctx)
			if errDependencyLock != nil {
				operation.fail("", http.StatusRequestTimeout, errDependencyLock)
				return operation.result
			}
			errMutation := op.owner.manager.WithChatGPTWebDependencyMutation(ctx, run)
			unlockDependency()
			if errMutation != nil {
				operation.fail("", http.StatusInternalServerError, errMutation)
			}
		}
	}
	return operation.result
}

func (operation *authDependencyDeleteContext) indexRuntimeAuths() {
	if operation == nil || operation.runtimeByName != nil {
		return
	}
	operation.runtimeByName = make(map[string]*coreauth.Auth)
	operation.runtimeByID = make(map[string]*coreauth.Auth)
	operation.authByName = make(map[string]*coreauth.Auth)
	operation.authLookupDone = make(map[string]struct{})
	operation.runtimeLookupDone = make(map[string]struct{})
}

func (operation *authDependencyDeleteContext) indexRuntimeAuthForName(name string) {
	operation.indexRuntimeAuths()
	key := managedAuthNameKey(name)
	if _, done := operation.runtimeLookupDone[key]; done {
		return
	}
	operation.runtimeLookupDone[key] = struct{}{}
	if operation.files.resources == nil || operation.files.owner.manager == nil {
		return
	}
	_, displayName, errResolve := resolveManagedAuthFilePathAtRoot(operation.root, operation.authDir, name)
	if errResolve != nil {
		return
	}
	actualName, errActual := actualManagedAuthFileNameAtRoot(operation.root, displayName)
	if errActual == nil {
		displayName = actualName
	}
	targetPath := filepath.Join(operation.authDir, filepath.FromSlash(displayName))
	for _, auth := range operation.files.owner.manager.AuthsForBackingPath(targetPath) {
		if auth == nil {
			continue
		}
		if id := strings.TrimSpace(auth.ID); id != "" {
			operation.runtimeByID[id] = auth
		}
		if isRuntimeOnlyAuth(auth) {
			continue
		}
		managedName, managed := operation.files.managedAuthNameForAuthAtRoot(operation.root, operation.lexicalAuthDir, operation.authDir, auth)
		if !managed || !managedAuthNameEqual(managedName, displayName) {
			continue
		}
		if _, exists := operation.runtimeByName[key]; exists {
			continue
		}
		operation.runtimeByName[key] = auth
		operation.authByName[key] = auth
		operation.authLookupDone[key] = struct{}{}
	}
}

func (operation *authDependencyDeleteContext) managedAuth(name string) *coreauth.Auth {
	if operation == nil || operation.files.resources == nil {
		return nil
	}
	operation.indexRuntimeAuths()
	key := managedAuthNameKey(name)
	if _, done := operation.authLookupDone[key]; done {
		return operation.authByName[key]
	}
	operation.indexRuntimeAuthForName(name)
	if auth := operation.runtimeByName[key]; auth != nil {
		operation.authByName[key] = auth
		operation.authLookupDone[key] = struct{}{}
		return auth
	}
	operation.authLookupDone[key] = struct{}{}
	data, _, path, errRead := readManagedAuthFileAtRoot(operation.root, operation.authDir, name)
	if errRead != nil || coreauth.IsRetiredGeminiCLIAuthFileData(data) {
		return nil
	}
	auth, errBuild := operation.files.buildAuthFromFileData(path, data)
	if errBuild != nil {
		return nil
	}
	coreauth.SetSourceHashAttribute(auth, data)
	operation.authByName[key] = auth
	return auth
}

func (operation *authDependencyDeleteContext) currentRuntimeAuth(name string) *coreauth.Auth {
	if operation == nil || operation.files.resources == nil || operation.files.owner.manager == nil {
		return nil
	}
	operation.indexRuntimeAuths()
	operation.indexRuntimeAuthForName(name)
	expected := operation.runtimeByName[managedAuthNameKey(name)]
	if expected == nil {
		return nil
	}
	current, ok := operation.files.owner.manager.GetByID(expected.ID)
	if !ok || current == nil || isRuntimeOnlyAuth(current) {
		return nil
	}
	currentName, managed := operation.files.managedAuthNameForAuthAtRoot(operation.root, operation.lexicalAuthDir, operation.authDir, current)
	if !managed || !managedAuthNameEqual(currentName, name) {
		return nil
	}
	return current
}

func (operation *authDependencyDeleteContext) deleteOrder(name string) int {
	auth := operation.managedAuth(name)
	if auth == nil {
		return 1
	}
	switch strings.ToLower(strings.TrimSpace(auth.Provider)) {
	case "chatgpt-web":
		return 0
	case "codex":
		return 2
	default:
		return 1
	}
}

func (operation *authDependencyDeleteContext) delete(name string, dependencyDelete bool) {
	key := managedAuthNameKey(name)
	if _, done := operation.processed[key]; done {
		return
	}
	operation.processed[key] = struct{}{}
	auth := operation.managedAuth(name)
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		operation.deletePhysical(name, auth, dependencyDelete)
		return
	}
	if errSnapshot := operation.ensureAuthoritativeDependencySnapshot(); errSnapshot != nil {
		operation.fail(name, http.StatusConflict, fmt.Errorf("cannot verify credential dependencies: %w", errSnapshot))
		return
	}

	dependents, ambiguous, errGraph := operation.dependentsForSource(auth)
	if errGraph != nil {
		operation.fail(name, http.StatusConflict, fmt.Errorf("cannot verify credential dependencies: %w", errGraph))
		return
	}
	if ambiguous {
		operation.fail(name, http.StatusConflict, errors.New("codex credential UID is duplicated; dependency deletion is ambiguous"))
		return
	}
	reservationSource := auth
	if uid := coreauth.ChatGPTWebCredentialUID(auth); uid != "" {
		persistedSource, sourceAmbiguous, errSource := operation.sourceByUID(uid)
		if errSource != nil {
			operation.fail(name, http.StatusConflict, fmt.Errorf("cannot verify credential source: %w", errSource))
			return
		}
		if sourceAmbiguous {
			operation.fail(name, http.StatusConflict, errors.New("codex credential UID is duplicated; dependency deletion is ambiguous"))
			return
		}
		if persistedSource != nil && persistedSource.ID == auth.ID {
			reservationSource = persistedSource
		}
	}
	if len(coreauth.ChatGPTWebActiveDependencyReservations(reservationSource, time.Now())) > 0 {
		operation.fail(name, http.StatusConflict, errors.New("Codex credential has an in-flight Web conversion; retry deletion after it finishes"))
		return
	}
	if len(dependents) == 0 {
		operation.deletePhysicalExpected(name, auth, dependencyDelete, coreauth.ChatGPTWebCredentialUID(auth), dependencySourceHash(auth))
		return
	}
	cascade := operation.forceCascade || operation.allDependentsRequested(dependents)
	if !cascade {
		operation.retain(name, auth, dependents)
		return
	}
	uid := coreauth.ChatGPTWebCredentialUID(auth)
	expectedHash := dependencySourceHash(auth)
	if uid == "" || expectedHash == "" {
		operation.fail(name, http.StatusConflict, errors.New("Codex credential has no stable dependency generation"))
		return
	}
	if errCurrent := operation.validateSourceDecision(name, uid, expectedHash); errCurrent != nil {
		operation.fail(name, http.StatusConflict, errCurrent)
		return
	}
	if uid != "" {
		operation.suppressCleanup[uid] = struct{}{}
	}
	failuresBeforeCascade := len(operation.result.failed)
	for _, dependent := range dependents {
		dependentName, ok := operation.files.managedAuthNameForAuthAtRoot(operation.root, operation.lexicalAuthDir, operation.authDir, dependent)
		if !ok {
			operation.fail(dependent.ID, http.StatusConflict, errors.New("linked Web credential is not backed by a managed auth file"))
			continue
		}
		operation.deleteExpected(dependentName, dependent, true, dependencySourceHash(dependent))
	}

	current, ok := operation.files.owner.manager.GetByID(auth.ID)
	if !ok || current == nil {
		if len(operation.result.failed) > failuresBeforeCascade {
			operation.fail(name, http.StatusConflict, errors.New("Codex credential disappeared after a dependent deletion failed"))
		}
		return
	}
	if coreauth.ChatGPTWebCredentialUID(current) != uid || dependencySourceHash(current) != expectedHash {
		operation.fail(name, http.StatusConflict, errors.New("Codex credential changed during cascade deletion"))
		return
	}
	operation.updateManagedAuth(name, current)
	if len(operation.result.failed) > failuresBeforeCascade {
		remaining, stillAmbiguous, errGraph := operation.dependentsForSource(current)
		if errGraph != nil {
			operation.fail(name, http.StatusConflict, fmt.Errorf("cannot verify remaining dependencies: %w", errGraph))
			return
		}
		if stillAmbiguous {
			operation.fail(name, http.StatusConflict, errors.New("codex credential UID became ambiguous during cascade deletion"))
			return
		}
		operation.retain(name, current, remaining)
		return
	}
	remaining, stillAmbiguous, errGraph := operation.dependentsForSource(current)
	if errGraph != nil {
		operation.fail(name, http.StatusConflict, fmt.Errorf("cannot verify remaining dependencies: %w", errGraph))
		return
	}
	if stillAmbiguous || len(remaining) > 0 {
		operation.retain(name, current, remaining)
		return
	}
	operation.deletePhysicalExpected(name, current, dependencyDelete, uid, expectedHash)
}

func (operation *authDependencyDeleteContext) allDependentsRequested(dependents []*coreauth.Auth) bool {
	if len(dependents) == 0 {
		return true
	}
	for _, dependent := range dependents {
		name, ok := operation.files.managedAuthNameForAuthAtRoot(operation.root, operation.lexicalAuthDir, operation.authDir, dependent)
		if !ok {
			return false
		}
		if _, requested := operation.requested[managedAuthNameKey(name)]; !requested {
			return false
		}
	}
	return true
}

func (operation *authDependencyDeleteContext) deletePhysical(name string, auth *coreauth.Auth, dependencyDelete bool) {
	expectedSourceHash := ""
	if coreauth.ChatGPTWebLinkedSourceUID(auth) != "" {
		expectedSourceHash = dependencySourceHash(auth)
	}
	operation.deletePhysicalExpected(name, auth, dependencyDelete, "", expectedSourceHash)
}

func (operation *authDependencyDeleteContext) deleteExpected(name string, auth *coreauth.Auth, dependencyDelete bool, expectedSourceHash string) {
	key := managedAuthNameKey(name)
	if _, done := operation.processed[key]; done {
		return
	}
	operation.processed[key] = struct{}{}
	operation.deletePhysicalExpected(name, auth, dependencyDelete, "", expectedSourceHash)
}

func (operation *authDependencyDeleteContext) deletePhysicalExpected(name string, auth *coreauth.Auth, dependencyDelete bool, expectedSourceUID, expectedSourceHash string) {
	linkedSourceUID := coreauth.ChatGPTWebLinkedSourceUID(auth)
	targetAuth := operation.currentRuntimeAuth(name)
	if targetAuth == nil {
		targetAuth = auth
	}
	if !operation.checkDeleteTarget(name, auth, targetAuth) {
		return
	}
	if operation.revisions[name] != "" && expectedSourceHash == "" {
		expectedSourceHash = dependencySourceHash(targetAuth)
	}
	if currentLinkedSourceUID := coreauth.ChatGPTWebLinkedSourceUID(targetAuth); currentLinkedSourceUID != linkedSourceUID {
		operation.fail(name, http.StatusConflict, errors.New("ChatGPT Web credential dependency changed during deletion"))
		return
	}
	deletedName, status, errDelete := operation.files.deleteAuthFileByNameAtRootExpected(
		operation.ctx,
		operation.root,
		operation.lexicalAuthDir,
		operation.authDir,
		name,
		targetAuth,
		true,
		expectedSourceHash,
		expectedSourceUID,
		operation.deletedAuthsByID,
	)
	if errDelete != nil {
		if operation.ignoreMissingFile && (errors.Is(errDelete, errAuthFileNotFound) || errors.Is(errDelete, fs.ErrNotExist)) {
			return
		}
		operation.fail(name, status, errDelete)
		return
	}
	operation.result.deleted = append(operation.result.deleted, deletedName)
	operation.recordDeletedAuth(deletedName, auth)
	if linkedSourceUID == "" {
		return
	}
	if _, suppressed := operation.suppressCleanup[linkedSourceUID]; suppressed || dependencyDelete {
		return
	}
	operation.cleanupRetainedSource(linkedSourceUID)
}

func (operation *authDependencyDeleteContext) validateSourceDecision(name, expectedSourceUID, expectedSourceHash string) error {
	_, displayName, errResolve := resolveManagedAuthFilePathAtRoot(operation.root, operation.authDir, name)
	if errResolve != nil {
		return errResolve
	}
	actualName, errActual := actualManagedAuthFileNameAtRoot(operation.root, displayName)
	if errActual != nil {
		return errActual
	}
	snapshot, errRead := captureManagedAuthFileSnapshotAtRoot(operation.root, filepath.FromSlash(actualName))
	if errRead != nil {
		return errRead
	}
	if !coreauth.SourceHashMatchesBytes(expectedSourceHash, snapshot.data) || !managedCodexSourceUIDMatches(snapshot.data, expectedSourceUID) {
		return errors.New("Codex credential changed before cascade deletion")
	}
	return nil
}

func (operation *authDependencyDeleteContext) cleanupRetainedSource(sourceUID string) {
	source, ambiguous, errGraph := operation.sourceByUID(sourceUID)
	if errGraph != nil {
		operation.fail("", http.StatusConflict, fmt.Errorf("cannot verify credential dependencies: %w", errGraph))
		return
	}
	if ambiguous || source == nil || !coreauth.ChatGPTWebAuthRetainedForDependents(source) {
		return
	}
	dependents, dependentAmbiguous, errDependents := operation.dependentsForSource(source)
	if errDependents != nil {
		operation.fail("", http.StatusConflict, fmt.Errorf("cannot verify credential dependencies: %w", errDependents))
		return
	}
	if dependentAmbiguous || len(dependents) != 0 {
		return
	}
	name, ok := operation.files.managedAuthNameForAuthAtRoot(operation.root, operation.lexicalAuthDir, operation.authDir, source)
	if !ok {
		operation.fail(source.ID, http.StatusConflict, errors.New("retained Codex credential is not backed by a managed auth file"))
		return
	}
	deletedIDs, errReconcile := operation.files.reconcileChatGPTWebDependencies(operation.ctx, "management-delete")
	for _, deletedID := range deletedIDs {
		operation.removeDependencyAuthByID(deletedID)
		if deletedID == source.ID {
			operation.recordDeletedAuth(name, source)
			operation.result.deleted = append(operation.result.deleted, name)
			return
		}
	}
	if errReconcile != nil {
		operation.fail(name, http.StatusInternalServerError, errReconcile)
	}
}
