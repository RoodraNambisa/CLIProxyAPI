package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/protocol/packp"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsonsemantic"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// SaveIfAbsent persists auth only when neither the remote branch nor local mirror contains it.
func (s *GitTokenStore) SaveIfAbsent(ctx context.Context, auth *cliproxyauth.Auth) (string, error) {
	return s.save(ctx, auth, true, "")
}

// SaveIfSourceHashMatches persists auth only when local and remote generations match.
func (s *GitTokenStore) SaveIfSourceHashMatches(ctx context.Context, auth *cliproxyauth.Auth, expectedSourceHash string) (string, error) {
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return "", cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errors.New("git token store: expected source hash is empty"))
	}
	return s.save(ctx, auth, false, expectedSourceHash)
}

func (s *GitTokenStore) save(ctx context.Context, auth *cliproxyauth.Auth, requireAbsent bool, expectedSourceHash string) (savedPath string, resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return "", errContext
	}
	if auth == nil {
		return "", fmt.Errorf("auth filestore: auth is nil")
	}
	if errWeight := cliproxyauth.ValidateAuthWeight(auth); errWeight != nil {
		return "", errWeight
	}
	if cliproxyauth.IsRetiredGeminiCLIAuth(auth) {
		cliproxyauth.WarnRetiredGeminiCLIAuthIgnored()
		return "", fmt.Errorf("auth filestore: %w", cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly)
	}
	s.bindingMu.RLock()
	defer s.bindingMu.RUnlock()

	path, err := s.resolveAuthPath(auth)
	if err != nil {
		return "", err
	}
	if path == "" {
		return "", fmt.Errorf("auth filestore: missing file path attribute for %s", auth.ID)
	}
	if errValidate := validateGitAuthDirectoryTree(s.repoDirSnapshot(), s.baseDirSnapshot(), true); errValidate != nil {
		return "", errValidate
	}

	if err = s.ensureRepositoryLockedWithRemoteSync(ctx, expectedSourceHash == ""); err != nil {
		return "", err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if errContext := ctx.Err(); errContext != nil {
		return "", errContext
	}
	unlockRepository, errRepositoryLock := lockGitRepository(s.repoDirSnapshot())
	if errRepositoryLock != nil {
		return "", errRepositoryLock
	}
	target := gitAuthSaveTarget{path: path}
	defer func() {
		resultErr = joinAuthSaveCleanupError(resultErr, unlockRepository(), target.committed)
	}()
	repoDir := s.repoDirSnapshot()
	baseDir := s.baseDirSnapshot()
	relExisting, errRelExisting := s.relativeToRepo(path)
	if errRelExisting != nil {
		return "", errRelExisting
	}
	if _, errTarget := authFileNameAtBaseDir(baseDir, path); errTarget != nil {
		return "", fmt.Errorf("%w: %v", errUnsafeGitAuthPath, errTarget)
	}
	targetPath := filepath.FromSlash(relExisting)
	root, errRoot := os.OpenRoot(repoDir)
	if errRoot != nil {
		return "", fmt.Errorf("git token store: open repository root for save: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("git token store: close repository root after save")
		}
	}()
	authRoot, errAuthRoot := os.OpenRoot(baseDir)
	if errAuthRoot != nil {
		return "", fmt.Errorf("git token store: open auth root for save: %w", errAuthRoot)
	}
	defer func() {
		if errClose := authRoot.Close(); errClose != nil {
			log.WithError(errClose).Error("git token store: close auth root after save")
		}
	}()
	unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, authRoot)
	if errMutationLock != nil {
		return "", fmt.Errorf("git token store: lock auth root for save: %w", errMutationLock)
	}
	defer func() {
		resultErr = joinAuthSaveCleanupError(resultErr, unlockRootMutation(), target.committed)
	}()
	unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
	if errPathLock != nil {
		return "", fmt.Errorf("git token store: lock auth path for save: %w", errPathLock)
	}
	defer unlockPath()
	if errValidate := validateGitAuthDirectoryTree(repoDir, baseDir, false); errValidate != nil {
		return "", errValidate
	}
	if errValidate := validateGitAuthFilesystemPath(repoDir, baseDir, false, true); errValidate != nil {
		return "", errValidate
	}
	if errValidate := validateGitAuthFilesystemPath(repoDir, path, true, false); errValidate != nil {
		return "", errValidate
	}
	if err = os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", fmt.Errorf("auth filestore: create dir failed: %w", err)
	}
	if errValidate := validateGitAuthFilesystemPath(repoDir, filepath.Dir(path), false, true); errValidate != nil {
		return "", errValidate
	}
	unlockTarget, errTargetLock := authfileguard.LockRootTargetContext(ctx, root, targetPath)
	if errTargetLock != nil {
		return "", fmt.Errorf("git token store: lock persistent auth target for save: %w", errTargetLock)
	}
	defer func() {
		resultErr = joinAuthSaveCleanupError(resultErr, unlockTarget(), target.committed)
	}()
	target.root, target.repoDir = root, repoDir
	target.relative, target.native = relExisting, targetPath
	return s.saveAuthTargetLocked(ctx, auth, &target, requireAbsent, expectedSourceHash)
}

// The caller owns the root and all locks until the save and any rollback finish.
type gitAuthSaveTarget struct {
	root             *os.Root
	repoDir, path    string
	relative, native string
	committed        bool
}

func (s *GitTokenStore) saveAuthTargetLocked(ctx context.Context, auth *cliproxyauth.Auth, target *gitAuthSaveTarget, requireAbsent bool, expectedSourceHash string) (string, error) {
	path, root, repoDir := target.path, target.root, target.repoDir
	relExisting, targetPath := target.relative, target.native
	if auth.Disabled && !requireAbsent && expectedSourceHash == "" {
		if _, statErr := os.Lstat(path); errors.Is(statErr, fs.ErrNotExist) {
			return "", nil
		} else if statErr != nil {
			return "", fmt.Errorf("auth filestore: inspect disabled auth path: %w", statErr)
		}
	}
	if authfileguard.IsRetired(path) {
		return "", fmt.Errorf("auth filestore: %w", cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly)
	}
	if authfileguard.IsQuarantined(path) {
		return "", fmt.Errorf("auth filestore: auth deletion is still pending: %w", authfileguard.ErrDeleteGenerationUncertain)
	}

	if existing, errRead := os.ReadFile(path); errRead == nil {
		if requireAbsent {
			return "", cliproxyauth.ErrAuthAlreadyExists
		}
		if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(existing); errRetired != nil {
			if errors.Is(errRetired, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
				authfileguard.MarkRetired(path)
			}
			return "", fmt.Errorf("auth filestore: %w", errRetired)
		}
	} else if !os.IsNotExist(errRead) {
		return "", fmt.Errorf("auth filestore: read existing failed: %w", errRead)
	}
	remoteState, errRemote := s.remoteBranchPreconditionLocked(ctx)
	if errRemote != nil {
		return "", errRemote
	}
	var expectedRemoteBlob gitRemoteAuthBlob
	if expectedSourceHash != "" {
		expectedRemoteBlob, errRemote = readGitRemoteAuthBlob(s.repoDirSnapshot(), remoteState, relExisting)
		if errRemote != nil {
			return "", errRemote
		}
		if !expectedRemoteBlob.exists || !cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, expectedRemoteBlob.data) {
			return "", cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, authfileguard.ErrPersistGenerationStale)
		}
	}
	if requireAbsent {
		remoteBlob, errBlob := readGitRemoteAuthBlob(s.repoDirSnapshot(), remoteState, relExisting)
		if errBlob != nil {
			return "", errBlob
		}
		if remoteBlob.exists {
			return "", cliproxyauth.ErrAuthAlreadyExists
		}
	}
	localHead, errLocalHead := captureGitLocalHead(s.repoDirSnapshot())
	if errLocalHead != nil {
		return "", errLocalHead
	}
	if errRetired := rejectRetiredGeminiCLIAuthGitRemoteMutation(s.repoDirSnapshot(), remoteState, relExisting); errRetired != nil {
		if errors.Is(errRetired, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
			authfileguard.MarkRetired(path)
		}
		return "", errRetired
	}

	if s.beforeAuthLocalSnapshot != nil {
		s.beforeAuthLocalSnapshot(path)
	}
	localSnapshot, errSnapshot := captureAuthFileSnapshotAtPath(path)
	if errSnapshot != nil {
		return "", errSnapshot
	}
	if requireAbsent && localSnapshot.exists {
		return "", cliproxyauth.ErrAuthAlreadyExists
	}
	if errRetired := localSnapshot.rejectRetiredGeminiCLIAuthPersistence(); errRetired != nil {
		authfileguard.MarkRetired(path)
		return "", errRetired
	}
	if expectedSourceHash != "" && (!localSnapshot.exists || !cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, localSnapshot.data)) {
		return "", cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, authfileguard.ErrPersistGenerationStale)
	}
	runtimeSnapshot := captureAuthRuntimeSnapshot(auth)

	var persistedData []byte
	installedSnapshot := localSnapshot
	defer func() {
		if target.committed {
			markProxyBindingMemoryPersistence(ctx, auth, path, installedSnapshot.data)
		}
	}()
	switch {
	case auth.Storage != nil:
		data, errData := prepareAuthStorageData(auth, runtimeSnapshot)
		if errData != nil {
			return "", fmt.Errorf("auth filestore: produce storage auth failed: %w", errData)
		}
		writtenSnapshot, errWrite := writeAuthFileAtomicallyAtRootWithReceiptTransactionTargetLockedContext(ctx, root, targetPath, data, &localSnapshot)
		if errWrite != nil {
			errWrite = rollBackCommittedAuthFileWriteAtRootTransactionTargetLockedContext(authRollbackContext(ctx), root, targetPath, writtenSnapshot, localSnapshot, errWrite)
			runtimeSnapshot.restore(auth)
			errWrite = mapAuthCreateGenerationConflict(requireAbsent, errWrite)
			return "", errWrite
		}
		installedSnapshot = writtenSnapshot
		persistedData = data
		if errSync := cliproxyauth.SyncPersistedMetadataAndSourceHash(auth, data); errSync != nil {
			errSync = rollBackCommittedAuthFileWriteAtRootTransactionTargetLockedContext(
				authRollbackContext(ctx),
				root,
				targetPath,
				installedSnapshot,
				localSnapshot,
				cliproxyauth.NewSaveOutcomeError(
					cliproxyauth.SaveOutcomeCommitted,
					fmt.Errorf("auth filestore: sync persisted storage auth failed: %w", errSync),
				),
			)
			runtimeSnapshot.restore(auth)
			return "", errSync
		}
	case auth.Metadata != nil:
		raw, errMarshal := cliproxyauth.CanonicalMetadataBytes(auth)
		if errMarshal != nil {
			return "", fmt.Errorf("auth filestore: canonicalize metadata failed: %w", errMarshal)
		}
		writeLocal := true
		persistedData = raw
		if existing, errRead := os.ReadFile(path); errRead == nil {
			if jsonsemantic.Equal(existing, raw) {
				if !localSnapshot.exists || !bytes.Equal(existing, localSnapshot.data) {
					return "", mapAuthCreateGenerationConflict(requireAbsent, authfileguard.ErrPersistGenerationStale)
				}
				writeLocal = false
				persistedData = localSnapshot.data
			}
		} else if !os.IsNotExist(errRead) {
			return "", fmt.Errorf("auth filestore: read existing failed: %w", errRead)
		}
		if writeLocal {
			writtenSnapshot, errWrite := writeAuthFileAtomicallyAtRootWithReceiptTransactionTargetLockedContext(ctx, root, targetPath, raw, &localSnapshot)
			if errWrite != nil {
				errWrite = rollBackCommittedAuthFileWriteAtRootTransactionTargetLockedContext(authRollbackContext(ctx), root, targetPath, writtenSnapshot, localSnapshot, errWrite)
				runtimeSnapshot.restore(auth)
				errWrite = mapAuthCreateGenerationConflict(requireAbsent, errWrite)
				return "", errWrite
			}
			installedSnapshot = writtenSnapshot
		}
		if errValidate := validateGitAuthFilesystemPath(repoDir, path, false, false); errValidate != nil {
			return "", errValidate
		}
		cliproxyauth.SetSourceHashAttribute(auth, raw)
	default:
		return "", fmt.Errorf("auth filestore: nothing to persist for %s", auth.ID)
	}

	if auth.Attributes == nil {
		auth.Attributes = make(map[string]string)
	}
	auth.Attributes["path"] = path

	if strings.TrimSpace(auth.FileName) == "" {
		auth.FileName = auth.ID
	}

	relPath, errRel := s.relativeToRepo(path)
	if errRel != nil {
		return "", errRel
	}
	messageID := auth.ID
	if strings.TrimSpace(messageID) == "" {
		messageID = filepath.Base(path)
	}
	if s.beforeAuthCommit != nil {
		s.beforeAuthCommit(path)
	}
	snapshots := map[string]authFileSnapshot{relPath: installedSnapshot}
	if errCommit := s.commitAndPushAgainstRemoteWithSnapshotsLocked(
		ctx,
		fmt.Sprintf("Update auth %s", strings.TrimSpace(messageID)),
		remoteState,
		snapshots,
		relPath,
	); errCommit != nil {
		probe := s.inspectFailedAuthPushLocked(ctx, errCommit, relPath, persistedData, requireAbsent)
		if probe.committed {
			target.committed = true
			return path, nil
		}
		errRollback := restoreAuthFileSnapshotAtRootTransactionTargetLockedContext(authRollbackContext(ctx), root, targetPath, installedSnapshot, localSnapshot)
		errReset := s.resetGitWorkspaceAfterFailedSaveLocked(remoteState, localHead, relPath)
		runtimeSnapshot.restore(auth)
		errResult := errors.Join(
			probe.conflict,
			errCommit,
			wrapOptionalError("git token store: verify auth after push failure", probe.branchErr),
			wrapOptionalError("git token store: inspect auth after push failure", probe.latestErr),
			wrapOptionalError("git token store: roll back local auth after push failure", errRollback),
			wrapOptionalError("git token store: reset local repository after push failure", errReset),
		)
		outcome := cliproxyauth.SaveOutcomeUncertain
		if probe.remoteKnown && probe.branchErr == nil && probe.latestErr == nil && authFileRollbackCompleted(errRollback) && errReset == nil {
			outcome = cliproxyauth.SaveOutcomeRolledBack
		}
		return "", cliproxyauth.NewSaveOutcomeError(outcome, errResult)
	}

	target.committed = true
	return path, nil
}

type gitAuthPushProbe struct {
	committed, remoteKnown         bool
	branchErr, latestErr, conflict error
}

// A transport error may arrive after the remote accepted the commit.
func (s *GitTokenStore) inspectFailedAuthPushLocked(ctx context.Context, errCommit error, relPath string, persistedData []byte, requireAbsent bool) (probe gitAuthPushProbe) {
	pushAttempt, pushAttempted := gitPushAttemptFromError(errCommit)
	probe.remoteKnown = !pushAttempted
	var latestState gitRemotePrecondition
	latestKnown := false
	if pushAttempted {
		latestState, probe.branchErr = s.remoteBranchPreconditionLocked(authRollbackContext(ctx))
		latestKnown = probe.branchErr == nil
		if latestKnown && latestState.exists &&
			latestState.branch == pushAttempt.branch &&
			latestState.hash == pushAttempt.hash {
			probe.committed = true
			return probe
		}
		if latestKnown && pushAttempt.rejected {
			probe.remoteKnown = true
		}
	}
	switch {
	case requireAbsent && pushAttempted && latestKnown && pushAttempt.rejected:
		latestBlob, errBlob := readGitRemoteAuthBlob(s.repoDirSnapshot(), latestState, relPath)
		if errBlob == nil {
			probe.remoteKnown = true
			if latestBlob.exists {
				probe.conflict = cliproxyauth.ErrAuthAlreadyExists
			}
		} else {
			probe.latestErr = errBlob
		}
	case pushAttempted && latestKnown && latestState.exists &&
		latestState.branch == pushAttempt.branch:
		writtenInRemoteHistory, errHistory := gitCommitIsAncestor(
			s.repoDirSnapshot(),
			pushAttempt.hash,
			latestState.hash,
		)
		if errHistory != nil {
			probe.latestErr = errHistory
			break
		}
		if writtenInRemoteHistory {
			latestBlob, errBlob := readGitRemoteAuthBlob(s.repoDirSnapshot(), latestState, relPath)
			if errBlob != nil {
				probe.latestErr = errBlob
				break
			}
			if latestBlob.exists && jsonsemantic.Equal(latestBlob.data, persistedData) {
				probe.committed = true
				return probe
			}
			probe.latestErr = errors.New("git token store: committed auth was replaced after push")
		}
	case pushAttempted && !latestKnown:
		probe.latestErr = probe.branchErr
	}
	return probe
}

func gitPushAttemptFromError(err error) (*gitPushAttemptError, bool) {
	var attempt *gitPushAttemptError
	if !errors.As(err, &attempt) || attempt == nil {
		return nil, false
	}
	return attempt, true
}

func isGitPushDefinitelyRejected(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, git.ErrNonFastForwardUpdate) {
		return true
	}
	var commandStatusErr packp.CommandStatusErr
	if errors.As(err, &commandStatusErr) {
		return true
	}
	var unpackStatusErr packp.UnpackStatusErr
	if errors.As(err, &unpackStatusErr) {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "non-fast-forward update")
}

func rollBackCommittedGitAuthFileWrite(path string, installed, original authFileSnapshot, writeErr error) error {
	outcome, explicit := cliproxyauth.SaveOutcomeFromError(writeErr)
	if !explicit || outcome != cliproxyauth.SaveOutcomeCommitted {
		return writeErr
	}
	errRollback := restoreAuthFileSnapshotAtPath(path, installed, original)
	errResult := errors.Join(writeErr, wrapOptionalError("git token store: roll back committed local auth write", errRollback))
	if authFileRollbackCompleted(errRollback) {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errResult)
	}
	return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeUncertain, errResult)
}
