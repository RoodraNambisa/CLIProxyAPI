package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/google/uuid"
	internalauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/sirupsen/logrus"
)

// FileTokenStore persists token records and auth metadata using the filesystem as backing storage.
type FileTokenStore struct {
	operationOnce       sync.Once
	operationToken      chan struct{}
	dirLock             sync.RWMutex
	baseDir             string
	lastResolvedBaseDir string
	syncDirectory       func(*os.Root, string) error
	lockTarget          func(context.Context, *os.Root, string) (func() error, error)
}

type fileTokenSnapshot struct {
	data   []byte
	mode   fs.FileMode
	info   fs.FileInfo
	exists bool
}

var fetchAntigravityProjectID = FetchAntigravityProjectID

func resolveFileTokenBaseDir(baseDir string, create bool) (string, string, error) {
	baseDir = strings.TrimSpace(baseDir)
	if baseDir == "" {
		return "", "", nil
	}
	lexicalBaseDir, errAbs := filepath.Abs(baseDir)
	if errAbs != nil {
		return "", "", fmt.Errorf("auth filestore: resolve base dir: %w", errAbs)
	}
	lexicalBaseDir = filepath.Clean(lexicalBaseDir)
	if create {
		if errMkdir := createFileTokenBaseDir(lexicalBaseDir); errMkdir != nil {
			return "", "", fmt.Errorf("auth filestore: create base dir: %w", errMkdir)
		}
	}
	resolvedBaseDir := lexicalBaseDir
	if resolved, errEval := filepath.EvalSymlinks(lexicalBaseDir); errEval == nil {
		resolvedBaseDir = filepath.Clean(resolved)
	} else if !os.IsNotExist(errEval) || !create {
		return lexicalBaseDir, resolvedBaseDir, fmt.Errorf("auth filestore: resolve base dir: %w", errEval)
	}
	return lexicalBaseDir, resolvedBaseDir, nil
}

func createFileTokenBaseDir(path string) error {
	if info, errStat := os.Stat(path); errStat == nil {
		if !info.IsDir() {
			return fmt.Errorf("path is not a directory")
		}
		return nil
	} else if !os.IsNotExist(errStat) {
		return errStat
	}
	root, relativePath, _, errRoot := openRootForPath(path, "")
	if errRoot != nil {
		return errRoot
	}
	defer closeFileTokenRoot(root)
	return mkdirAllRootAndSync(root, relativePath, 0o700)
}

func mkdirAllRootAndSync(root *os.Root, relativePath string, mode fs.FileMode) error {
	if errMkdir := root.MkdirAll(relativePath, mode); errMkdir != nil {
		return errMkdir
	}
	clean := filepath.Clean(relativePath)
	if clean == "." {
		return nil
	}
	parent := "."
	for _, component := range strings.Split(clean, string(filepath.Separator)) {
		if component == "" || component == "." {
			continue
		}
		if errSync := syncAuthRootDirectory(root, parent); errSync != nil {
			return errSync
		}
		parent = filepath.Join(parent, component)
	}
	return nil
}

func openRootForPath(path, resolvedBaseDir string) (*os.Root, string, bool, error) {
	if resolvedBaseDir != "" {
		if relativePath, inside := relativePathWithin(resolvedBaseDir, path); inside {
			root, errOpen := os.OpenRoot(resolvedBaseDir)
			if errOpen != nil {
				return nil, "", false, fmt.Errorf("auth filestore: open base dir: %w", errOpen)
			}
			return root, relativePath, true, nil
		}
		if relativePath, inside := physicalRelativePathWithin(resolvedBaseDir, path); inside {
			root, errOpen := os.OpenRoot(resolvedBaseDir)
			if errOpen != nil {
				return nil, "", false, fmt.Errorf("auth filestore: open base dir: %w", errOpen)
			}
			return root, relativePath, true, nil
		}
	}

	existingAncestor := filepath.Dir(path)
	for {
		info, errStat := os.Stat(existingAncestor)
		if errStat == nil {
			if !info.IsDir() {
				return nil, "", false, fmt.Errorf("auth filestore: path ancestor is not a directory: %s", existingAncestor)
			}
			break
		}
		if !os.IsNotExist(errStat) {
			return nil, "", false, fmt.Errorf("auth filestore: inspect path ancestor: %w", errStat)
		}
		parent := filepath.Dir(existingAncestor)
		if parent == existingAncestor {
			return nil, "", false, fmt.Errorf("auth filestore: no existing path ancestor for %s", path)
		}
		existingAncestor = parent
	}
	resolvedAncestor, errEval := filepath.EvalSymlinks(existingAncestor)
	if errEval != nil {
		return nil, "", false, fmt.Errorf("auth filestore: resolve path ancestor: %w", errEval)
	}
	root, errOpen := os.OpenRoot(resolvedAncestor)
	if errOpen != nil {
		return nil, "", false, fmt.Errorf("auth filestore: open path ancestor: %w", errOpen)
	}
	relativePath, errRel := filepath.Rel(existingAncestor, path)
	if errRel != nil || relativePath == "." || filepath.IsAbs(relativePath) || relativePath == ".." || strings.HasPrefix(relativePath, ".."+string(filepath.Separator)) {
		closeFileTokenRoot(root)
		return nil, "", false, fmt.Errorf("auth filestore: invalid path below ancestor")
	}
	return root, relativePath, false, nil
}

func closeFileTokenRoot(root *os.Root) {
	if root != nil {
		if errClose := root.Close(); errClose != nil {
			logrus.WithError(errClose).Error("auth filestore: close filesystem root failed")
		}
	}
}

func writeRootFileAtomically(ctx context.Context, root *os.Root, relativePath string, data []byte) (err error) {
	return writeRootFileAtomicallyForSnapshot(ctx, root, relativePath, data, nil, "", nil)
}

func lockRootAuthTarget(ctx context.Context, root *os.Root, relativePath string) (func() error, error) {
	return authfileguard.LockRootTargetContext(ctx, root, relativePath)
}

func writeRootFileAtomicallyForSnapshot(ctx context.Context, root *os.Root, relativePath string, data []byte, expected *fileTokenSnapshot, absolutePath string, syncDirectory func(*os.Root, string) error) (err error) {
	unlockTarget, errLock := lockRootAuthTarget(ctx, root, relativePath)
	if errLock != nil {
		return fmt.Errorf("lock auth target: %w", errLock)
	}
	err = writeRootFileAtomicallyForSnapshotTargetLocked(ctx, root, relativePath, data, expected, absolutePath, syncDirectory)
	committed := err == nil || fileTokenSaveCommitted(err)
	return joinFileTokenSaveCleanupError(err, unlockTarget(), committed)
}

func writeRootFileAtomicallyForSnapshotTargetLocked(ctx context.Context, root *os.Root, relativePath string, data []byte, expected *fileTokenSnapshot, absolutePath string, syncDirectory func(*os.Root, string) error) (err error) {
	if root == nil {
		return fmt.Errorf("auth filestore: root is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	if syncDirectory == nil {
		syncDirectory = syncAuthRootDirectory
	}
	committed := false
	var installCleanupWarning error
	tempPath := filepath.Join(filepath.Dir(relativePath), ".auth-save-"+uuid.NewString())
	stagingOwned := true
	defer func() {
		if !stagingOwned {
			return
		}
		if errRemove := root.Remove(tempPath); errRemove == nil {
			err = joinFileTokenSaveCleanupError(err, syncDirectory(root, filepath.Dir(relativePath)), committed)
		} else if !os.IsNotExist(errRemove) {
			err = joinFileTokenSaveCleanupError(err, fmt.Errorf("remove temporary auth file: %w", errRemove), committed)
		}
	}()
	if errStage := stageRootAuthFile(root, tempPath, data, 0o600); errStage != nil {
		return errStage
	}
	stagedSnapshot, errStaged := captureFileTokenSnapshot(root, tempPath)
	if errStaged != nil {
		return fmt.Errorf("inspect staged auth file: %w", errStaged)
	}
	if expected != nil {
		if errValidate := expected.validate(root, relativePath, absolutePath); errValidate != nil {
			return errValidate
		}
	}
	var displacedOriginal string
	if expected != nil && !expected.exists {
		cleanupWarning, errInstall := authfileguard.InstallStagedFileNoReplace(root, tempPath, relativePath)
		if errInstall != nil {
			return errInstall
		}
		if cleanupWarning != nil {
			installCleanupWarning = cleanupWarning
		}
		stagingOwned = errors.Is(cleanupWarning, authfileguard.ErrStagedFileCleanupRequired)
	} else if expected != nil {
		var errExchange error
		displacedOriginal, errExchange = exchangeExpectedFileTokenSnapshot(root, tempPath, relativePath, *expected, syncDirectory)
		rollbackConfirmed := fileTokenExchangeRollbackConfirmed(errExchange)
		if displacedOriginal != "" && !rollbackConfirmed {
			stagingOwned = false
		}
		if errExchange != nil {
			if rollbackConfirmed {
				// Cleanup-required does not prove that the displaced path still names
				// the expected generation. Keep it and only remove our staged path.
				return cliproxyauth.NewSaveOutcomeError(
					cliproxyauth.SaveOutcomeRolledBack,
					fmt.Errorf("auth filestore: exchange auth generation: %w", errExchange),
				)
			}
			if displacedOriginal != "" || errors.Is(errExchange, authfileguard.ErrExchangeOutcomeUncertain) {
				return cliproxyauth.NewSaveOutcomeError(
					cliproxyauth.SaveOutcomeUncertain,
					fmt.Errorf("auth filestore: exchange auth generation: %w", errExchange),
				)
			}
			return fmt.Errorf("auth filestore: exchange auth generation: %w", errExchange)
		}
	} else if errReplace := replaceRootFile(root, tempPath, relativePath); errReplace != nil {
		return errReplace
	} else {
		stagingOwned = false
	}
	installedSnapshot, errInstalled := captureFileTokenSnapshot(root, relativePath)
	if errInstalled != nil || !sameFileTokenGeneration(installedSnapshot, stagedSnapshot) {
		return cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeUncertain,
			errors.Join(errInstalled, errors.New("auth filestore: installed auth generation changed before directory sync")),
		)
	}
	if errSync := syncDirectory(root, filepath.Dir(relativePath)); errSync != nil {
		errRootIdentity := revalidateFileTokenRootIdentity(root)
		if displacedOriginal != "" {
			errSync = errors.Join(errSync, discardFileTokenSnapshot(root, displacedOriginal, syncDirectory))
		}
		return cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeUncertain,
			errors.Join(errSync, errRootIdentity),
		)
	}
	if errRootIdentity := revalidateFileTokenRootIdentity(root); errRootIdentity != nil {
		if displacedOriginal != "" {
			errRootIdentity = errors.Join(errRootIdentity, discardFileTokenSnapshot(root, displacedOriginal, syncDirectory))
		}
		return cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeUncertain,
			fmt.Errorf("auth filestore: auth parent changed during directory sync: %w", errRootIdentity),
		)
	}
	committed = true
	if displacedOriginal != "" {
		if errCleanup := discardFileTokenSnapshot(root, displacedOriginal, syncDirectory); errCleanup != nil {
			return cliproxyauth.NewSaveOutcomeError(
				cliproxyauth.SaveOutcomeCommitted,
				fmt.Errorf("auth filestore: remove previous auth generation: %w", errCleanup),
			)
		}
	}
	if installCleanupWarning != nil {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeCommitted, installCleanupWarning)
	}
	return nil
}

func revalidateFileTokenRootIdentity(root *os.Root) (err error) {
	if root == nil {
		return authfileguard.ErrPersistGenerationStale
	}
	openedInfo, errOpened := root.Stat(".")
	live, errLive := os.OpenRoot(root.Name())
	if errOpened != nil || errLive != nil {
		return errors.Join(errOpened, errLive, authfileguard.ErrPersistGenerationStale)
	}
	defer func() { err = errors.Join(err, live.Close()) }()
	liveInfo, errLiveInfo := live.Stat(".")
	if errLiveInfo != nil || !os.SameFile(openedInfo, liveInfo) {
		return errors.Join(errLiveInfo, authfileguard.ErrPersistGenerationStale)
	}
	return nil
}

func revalidateFileTokenParent(root *os.Root, relativePath string, openedParent *os.Root) (err error) {
	if root == nil || openedParent == nil {
		return authfileguard.ErrPersistGenerationStale
	}
	if errRoot := revalidateFileTokenRootIdentity(root); errRoot != nil {
		return errRoot
	}
	liveParent, _, closeLiveParent, errOpen := openFileTokenParent(root, relativePath)
	if errOpen != nil {
		return errors.Join(errOpen, authfileguard.ErrPersistGenerationStale)
	}
	defer closeLiveParent()
	openedInfo, errOpened := openedParent.Stat(".")
	liveInfo, errLive := liveParent.Stat(".")
	if errOpened != nil || errLive != nil || !os.SameFile(openedInfo, liveInfo) {
		return errors.Join(errOpened, errLive, authfileguard.ErrPersistGenerationStale)
	}
	return revalidateFileTokenRootIdentity(root)
}

func joinFileTokenSaveCleanupError(resultErr, cleanupErr error, committed bool) error {
	if cleanupErr == nil {
		return resultErr
	}
	joined := errors.Join(resultErr, cleanupErr)
	if committed {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeCommitted, joined)
	}
	if outcome, explicit := cliproxyauth.SaveOutcomeFromError(resultErr); explicit {
		return cliproxyauth.NewSaveOutcomeError(outcome, joined)
	}
	return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, joined)
}

func stageRootAuthFile(root *os.Root, relativePath string, data []byte, mode fs.FileMode) (err error) {
	file, errOpen := root.OpenFile(relativePath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode.Perm())
	if errOpen != nil {
		return errOpen
	}
	closed := false
	defer func() {
		if !closed {
			err = errors.Join(err, file.Close())
		}
	}()
	if _, errWrite := file.Write(data); errWrite != nil {
		return errWrite
	}
	if errChmod := file.Chmod(mode.Perm()); errChmod != nil {
		return errChmod
	}
	if errSync := file.Sync(); errSync != nil {
		return errSync
	}
	if errClose := file.Close(); errClose != nil {
		closed = true
		return errClose
	}
	closed = true
	return nil
}

func sameFileTokenGeneration(current, expected fileTokenSnapshot) bool {
	if current.exists != expected.exists {
		return false
	}
	if !current.exists {
		return true
	}
	return current.info != nil &&
		expected.info != nil &&
		os.SameFile(current.info, expected.info) &&
		current.mode.Perm() == expected.mode.Perm() &&
		bytes.Equal(current.data, expected.data)
}

func exchangeExpectedFileTokenSnapshot(root *os.Root, stagedPath, targetPath string, expected fileTokenSnapshot, syncDirectory func(*os.Root, string) error) (string, error) {
	stagedInfo, errStaged := root.Lstat(stagedPath)
	if errStaged != nil {
		return "", errStaged
	}
	if stagedInfo.Mode()&os.ModeSymlink != 0 || !stagedInfo.Mode().IsRegular() {
		return "", errors.New("auth filestore: staged auth generation is not a regular file")
	}
	displacedPath, errExchange := authfileguard.ExchangeStagedFile(root, stagedPath, targetPath)
	if errExchange != nil {
		return displacedPath, errExchange
	}
	displaced, errDisplaced := captureFileTokenSnapshot(root, displacedPath)
	if errDisplaced == nil && sameFileTokenGeneration(displaced, expected) {
		return displacedPath, nil
	}
	restoredPath, errRestore := authfileguard.ExchangeStagedFile(root, displacedPath, targetPath)
	if errRestore != nil {
		return displacedPath, cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeUncertain,
			errors.Join(errDisplaced, authfileguard.ErrPersistGenerationStale, errRestore),
		)
	}
	restoredInfo, errRestored := root.Lstat(restoredPath)
	if errRestored != nil || !os.SameFile(restoredInfo, stagedInfo) {
		return restoredPath, cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeUncertain,
			errors.Join(errDisplaced, errRestored, authfileguard.ErrPersistGenerationStale),
		)
	}
	errCleanup := discardFileTokenSnapshot(root, restoredPath, syncDirectory)
	if errCleanup != nil {
		return restoredPath, cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeUncertain,
			errors.Join(errDisplaced, authfileguard.ErrPersistGenerationStale, errCleanup),
		)
	}
	return "", errors.Join(errDisplaced, authfileguard.ErrPersistGenerationStale)
}

func discardFileTokenSnapshot(root *os.Root, relativePath string, syncDirectory func(*os.Root, string) error) error {
	errRemove := root.Remove(relativePath)
	if os.IsNotExist(errRemove) {
		errRemove = nil
	}
	return errors.Join(errRemove, syncDirectory(root, filepath.Dir(relativePath)))
}

func (s fileTokenSnapshot) validate(root *os.Root, leaf, absolutePath string) error {
	current, errRead := captureFileTokenSnapshot(root, leaf)
	currentExists := current.exists
	if errRead != nil && !os.IsNotExist(errRead) {
		return errRead
	}
	if currentExists {
		if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(current.data); errRetired != nil {
			authfileguard.MarkRetired(absolutePath)
			return errRetired
		}
	}
	if currentExists != s.exists || !bytes.Equal(current.data, s.data) {
		return authfileguard.ErrPersistGenerationStale
	}
	if currentExists && (current.info == nil || s.info == nil || !os.SameFile(current.info, s.info)) {
		return authfileguard.ErrPersistGenerationStale
	}
	if currentExists && current.mode.Perm() != s.mode.Perm() {
		return authfileguard.ErrPersistGenerationStale
	}
	return nil
}

func validatePersistedAuthData(data []byte) error {
	if len(data) == 0 {
		return fmt.Errorf("persisted auth is empty")
	}
	var metadata map[string]any
	if errUnmarshal := json.Unmarshal(data, &metadata); errUnmarshal != nil {
		return errUnmarshal
	}
	if metadata == nil {
		return fmt.Errorf("persisted auth must be a JSON object")
	}
	return nil
}

func openFileTokenParent(root *os.Root, relativePath string) (*os.Root, string, func(), error) {
	clean := filepath.Clean(filepath.FromSlash(strings.TrimSpace(relativePath)))
	if clean == "." || clean == ".." || filepath.IsAbs(clean) || filepath.VolumeName(clean) != "" || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) {
		return nil, "", nil, fmt.Errorf("auth filestore: invalid root-relative auth path %q", relativePath)
	}
	parts := strings.Split(clean, string(os.PathSeparator))
	current := root
	owned := false
	closeCurrent := func() {
		if owned {
			closeFileTokenRoot(current)
		}
	}
	for _, component := range parts[:len(parts)-1] {
		before, errBefore := current.Lstat(component)
		if errBefore != nil {
			closeCurrent()
			return nil, "", nil, errBefore
		}
		if before.Mode()&os.ModeSymlink != 0 || !before.IsDir() {
			closeCurrent()
			return nil, "", nil, fmt.Errorf("auth filestore: auth path component %s is not a stable directory", component)
		}
		next, errOpen := current.OpenRoot(component)
		if errOpen != nil {
			closeCurrent()
			return nil, "", nil, errOpen
		}
		opened, errOpened := next.Stat(".")
		after, errAfter := current.Lstat(component)
		if errOpened != nil || errAfter != nil || after.Mode()&os.ModeSymlink != 0 || !after.IsDir() || !os.SameFile(before, opened) || !os.SameFile(after, opened) {
			closeFileTokenRoot(next)
			closeCurrent()
			return nil, "", nil, errors.Join(errOpened, errAfter, fmt.Errorf("auth filestore: auth path component %s changed while opening", component))
		}
		closeCurrent()
		current = next
		owned = true
	}
	closeParent := func() {}
	if owned {
		closeParent = func() { closeFileTokenRoot(current) }
	}
	return current, parts[len(parts)-1], closeParent, nil
}

func readFileTokenData(root *os.Root, leaf string) ([]byte, error) {
	snapshot, errSnapshot := captureFileTokenSnapshot(root, leaf)
	return snapshot.data, errSnapshot
}

func captureFileTokenSnapshot(root *os.Root, leaf string) (fileTokenSnapshot, error) {
	before, errBefore := root.Lstat(leaf)
	if errBefore != nil {
		return fileTokenSnapshot{}, errBefore
	}
	if before.Mode()&os.ModeSymlink != 0 || !before.Mode().IsRegular() {
		return fileTokenSnapshot{}, fmt.Errorf("auth filestore: auth path is not a regular file")
	}
	file, errOpen := openFileTokenSnapshotFile(root, leaf)
	if errOpen != nil {
		return fileTokenSnapshot{}, errOpen
	}
	defer func() {
		if errClose := file.Close(); errClose != nil {
			logrus.WithError(errClose).Error("auth filestore: close auth file failed")
		}
	}()
	opened, errOpened := file.Stat()
	after, errAfter := root.Lstat(leaf)
	if errOpened != nil || errAfter != nil || after.Mode()&os.ModeSymlink != 0 || !after.Mode().IsRegular() || !os.SameFile(before, opened) || !os.SameFile(after, opened) {
		return fileTokenSnapshot{}, errors.Join(errOpened, errAfter, fmt.Errorf("auth filestore: auth path changed while opening"))
	}
	data, errRead := io.ReadAll(file)
	if errRead != nil {
		return fileTokenSnapshot{}, errRead
	}
	opened, errOpened = authfileguard.HardenChatGPTWebCredentialFile(file, opened, data)
	if errOpened != nil {
		return fileTokenSnapshot{}, errOpened
	}
	return fileTokenSnapshot{data: data, mode: opened.Mode().Perm(), info: opened, exists: true}, nil
}

// ReadAuthFileSnapshot reads an auth file through a stable parent and file
// handle, rejecting symlink and replacement races at the leaf path.
func ReadAuthFileSnapshot(path string) ([]byte, error) {
	if path == "" {
		return nil, fmt.Errorf("auth filestore: auth path is empty")
	}
	path = filepath.Clean(path)
	root, errRoot := os.OpenRoot(filepath.Dir(path))
	if errRoot != nil {
		return nil, errRoot
	}
	defer closeFileTokenRoot(root)
	return readFileTokenData(root, filepath.Base(path))
}

func marshalTokenStorageData(storage internalauth.TokenStorage) ([]byte, error) {
	if marshaler, ok := storage.(internalauth.TokenDataMarshaler); ok {
		data, errMarshal := marshaler.MarshalTokenData()
		if errMarshal != nil {
			return nil, errMarshal
		}
		return data, nil
	}
	return marshalLegacyTokenStorageData(storage)
}

func marshalLegacyTokenStorageData(storage internalauth.TokenStorage) (data []byte, err error) {
	tempDir := os.TempDir()
	resolvedTempDir, errEval := filepath.EvalSymlinks(tempDir)
	if errEval != nil {
		return nil, fmt.Errorf("resolve storage sandbox root: %w", errEval)
	}
	tempDir = filepath.Clean(resolvedTempDir)
	tempRoot, errOpen := os.OpenRoot(tempDir)
	if errOpen != nil {
		return nil, fmt.Errorf("open storage sandbox root: %w", errOpen)
	}
	defer func() {
		if errClose := tempRoot.Close(); errClose != nil {
			err = errors.Join(err, fmt.Errorf("close storage sandbox root: %w", errClose))
		}
	}()
	sandboxName := ".cli-proxy-auth-storage-" + uuid.NewString()
	if errMkdir := tempRoot.Mkdir(sandboxName, 0o700); errMkdir != nil {
		return nil, fmt.Errorf("create storage sandbox: %w", errMkdir)
	}
	defer func() {
		if errRemove := tempRoot.RemoveAll(sandboxName); errRemove != nil && !os.IsNotExist(errRemove) {
			err = errors.Join(err, fmt.Errorf("remove storage sandbox: %w", errRemove))
		}
	}()
	sandboxRoot, errSandbox := tempRoot.OpenRoot(sandboxName)
	if errSandbox != nil {
		return nil, fmt.Errorf("open storage sandbox: %w", errSandbox)
	}
	defer func() {
		if errClose := sandboxRoot.Close(); errClose != nil {
			err = errors.Join(err, fmt.Errorf("close storage sandbox: %w", errClose))
		}
	}()

	const outputName = "token.json"
	outputFile, errCreate := sandboxRoot.OpenFile(outputName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errCreate != nil {
		return nil, fmt.Errorf("create storage sandbox output: %w", errCreate)
	}
	if errClose := outputFile.Close(); errClose != nil {
		return nil, fmt.Errorf("close storage sandbox output: %w", errClose)
	}
	outputPath := filepath.Join(tempDir, sandboxName, outputName)
	if errSave := storage.SaveTokenToFile(outputPath); errSave != nil {
		return nil, errSave
	}
	data, errRead := readFileTokenData(sandboxRoot, outputName)
	if errRead != nil {
		return nil, fmt.Errorf("read storage sandbox output: %w", errRead)
	}
	return data, nil
}

// NewFileTokenStore creates a token store that saves credentials to disk through the
// TokenStorage implementation embedded in the token record.
func NewFileTokenStore() *FileTokenStore {
	return &FileTokenStore{}
}

// RefreshPersistenceConcurrency reports that file mutations share one
// process-wide operation token and must enter refresh persistence serially.
func (*FileTokenStore) RefreshPersistenceConcurrency() int {
	return 1
}

func (s *FileTokenStore) lockOperation(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.operationOnce.Do(func() {
		s.operationToken = make(chan struct{}, 1)
		s.operationToken <- struct{}{}
	})
	select {
	case <-s.operationToken:
		var once sync.Once
		return func() {
			once.Do(func() { s.operationToken <- struct{}{} })
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *FileTokenStore) syncRootDirectory(root *os.Root, relativePath string) error {
	if s != nil && s.syncDirectory != nil {
		return s.syncDirectory(root, relativePath)
	}
	return syncAuthRootDirectory(root, relativePath)
}

// SetBaseDir updates the default directory used for auth JSON persistence when no explicit path is provided.
func (s *FileTokenStore) SetBaseDir(dir string) {
	dir = strings.TrimSpace(dir)
	s.dirLock.Lock()
	if s.baseDir != dir {
		s.lastResolvedBaseDir = ""
	}
	s.baseDir = dir
	s.dirLock.Unlock()
}
