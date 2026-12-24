package store

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/client"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	"github.com/go-git/go-git/v6/plumbing/format/gitignore"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// gcInterval defines minimum time between garbage collection runs.
const gcInterval = 5 * time.Minute

const (
	gitRefreshPersistenceAdmissionConcurrency = 32
	gitRefreshBatchLimit                      = 64
	gitRefreshBatchWindow                     = 5 * time.Millisecond
	gitRefreshBatchTransactionTimeout         = 30 * time.Second
	gitRefreshBatchVerificationTimeout        = 10 * time.Second
)

// GitTokenStore persists token records and auth metadata using git as the backing storage.
type GitTokenStore struct {
	mu              sync.Mutex
	bindingMu       sync.RWMutex
	dirLock         sync.RWMutex
	baseDir         string
	repoDir         string
	configDir       string
	configBase      gitConfigBase
	remote          string
	branch          string
	username        string
	password        string
	lastGC          time.Time
	pushRepo        func(*git.Repository, *git.PushOptions) error
	pushRepoContext func(context.Context, *git.Repository, *git.PushOptions) error

	beforeAuthLocalSnapshot func(string)
	beforeAuthCommit        func(string)

	refreshBatchMu                  sync.Mutex
	refreshBatchPending             []*gitRefreshSaveRequest
	refreshBatchByAuthID            map[string]*gitRefreshSaveRequest
	refreshBatchRunning             bool
	refreshBatchActiveAt            time.Time
	refreshBatchWindow              time.Duration
	refreshBatchVerificationTimeout time.Duration
	refreshBatchMetrics             cliproxyauth.RefreshPersistenceStoreMetricsSnapshot
}

type gitRefreshSaveRequest struct {
	ctx                context.Context
	auth               *cliproxyauth.Auth
	expectedSourceHash string
	targetIdentity     string
	info               cliproxyauth.RefreshPersistenceBatchInfo
	enqueuedAt         time.Time
	result             chan gitRefreshSaveResult
	state              gitRefreshSaveState
}

type gitRefreshSaveState uint8

const (
	gitRefreshSavePending gitRefreshSaveState = iota
	gitRefreshSaveActive
	gitRefreshSaveDone
)

type gitRefreshSaveResult struct {
	path string
	err  error
}

type gitPushAttemptObserverContextKey struct{}

type gitPushAttemptObserver struct {
	attempted bool
	duration  time.Duration
}

type resolvedRemoteBranch struct {
	name plumbing.ReferenceName
	hash plumbing.Hash
}

type gitRemotePrecondition struct {
	branch plumbing.ReferenceName
	hash   plumbing.Hash
	exists bool
}

type gitLocalHeadSnapshot struct {
	name   plumbing.ReferenceName
	hash   plumbing.Hash
	exists bool
}

type gitRemoteAuthBlob struct {
	data   []byte
	mode   filemode.FileMode
	exists bool
}

type gitPushAttemptError struct {
	branch   plumbing.ReferenceName
	hash     plumbing.Hash
	rejected bool
	err      error
}

func (e *gitPushAttemptError) Error() string {
	if e == nil || e.err == nil {
		return "git token store: push failed"
	}
	return e.err.Error()
}

func (e *gitPushAttemptError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

var errUnsafeGitAuthPath = errors.New("git token store: unsafe auth path")

func lockGitRepository(repoDir string) (func() error, error) {
	repoDir = filepath.Clean(strings.TrimSpace(repoDir))
	if repoDir == "" || repoDir == "." {
		return nil, errors.New("git token store: repository path not configured")
	}
	parentDir := filepath.Dir(repoDir)
	if errMkdir := os.MkdirAll(parentDir, 0o700); errMkdir != nil {
		return nil, fmt.Errorf("git token store: create repository parent: %w", errMkdir)
	}
	root, errRoot := os.OpenRoot(parentDir)
	if errRoot != nil {
		return nil, fmt.Errorf("git token store: open repository parent: %w", errRoot)
	}
	lockName := "." + filepath.Base(repoDir) + ".cliproxy-git-store.lock"
	before, errBefore := root.Lstat(lockName)
	if errBefore != nil && !errors.Is(errBefore, fs.ErrNotExist) {
		_ = root.Close()
		return nil, fmt.Errorf("git token store: inspect repository lock: %w", errBefore)
	}
	if errBefore == nil && (before.Mode()&os.ModeSymlink != 0 || !before.Mode().IsRegular()) {
		_ = root.Close()
		return nil, errors.New("git token store: repository lock is not a regular file")
	}
	file, errOpen := root.OpenFile(lockName, os.O_RDWR|os.O_CREATE, 0o600)
	if errOpen != nil {
		_ = root.Close()
		return nil, fmt.Errorf("git token store: open repository lock: %w", errOpen)
	}
	opened, errOpened := file.Stat()
	after, errAfter := root.Lstat(lockName)
	if errOpened != nil || errAfter != nil || after.Mode()&os.ModeSymlink != 0 || !after.Mode().IsRegular() || !os.SameFile(opened, after) || (errBefore == nil && !os.SameFile(before, opened)) {
		_ = file.Close()
		_ = root.Close()
		return nil, errors.Join(errOpened, errAfter, errors.New("git token store: repository lock changed while opening"))
	}
	unlockFile, errLock := acquireStoreFileLock(file)
	if errLock != nil {
		_ = file.Close()
		_ = root.Close()
		return nil, fmt.Errorf("git token store: lock repository: %w", errLock)
	}
	return func() error {
		return errors.Join(unlockFile(), file.Close(), root.Close())
	}, nil
}

// NewGitTokenStore creates a token store that saves credentials to disk through the
// TokenStorage implementation embedded in the token record.
// When branch is non-empty, clone/pull/push operations target that branch instead of the remote default.
func NewGitTokenStore(remote, username, password, branch string) *GitTokenStore {
	return &GitTokenStore{
		remote:   remote,
		branch:   strings.TrimSpace(branch),
		username: username,
		password: password,
	}
}

// RefreshPersistenceConcurrency reports that auth file mutations are serialized.
func (*GitTokenStore) RefreshPersistenceConcurrency() int {
	return 1
}

// RefreshPersistenceAdmissionConcurrency bounds refresh exchanges separately
// from the single serialized git transaction worker.
func (*GitTokenStore) RefreshPersistenceAdmissionConcurrency() int {
	return gitRefreshPersistenceAdmissionConcurrency
}

// RefreshPersistenceStoreMetrics reports batching pressure without auth data.
func (s *GitTokenStore) RefreshPersistenceStoreMetrics() cliproxyauth.RefreshPersistenceStoreMetricsSnapshot {
	if s == nil {
		return cliproxyauth.RefreshPersistenceStoreMetricsSnapshot{}
	}
	s.refreshBatchMu.Lock()
	defer s.refreshBatchMu.Unlock()
	snapshot := s.refreshBatchMetrics
	now := time.Now()
	oldest := s.refreshBatchActiveAt
	for _, request := range s.refreshBatchPending {
		if request == nil || request.state != gitRefreshSavePending ||
			s.refreshBatchByAuthID[request.info.AuthID] != request || request.enqueuedAt.IsZero() {
			continue
		}
		if oldest.IsZero() || request.enqueuedAt.Before(oldest) {
			oldest = request.enqueuedAt
		}
	}
	if !oldest.IsZero() {
		snapshot.OldestWaitNanos = int64(max(now.Sub(oldest), 0))
	}
	return snapshot
}

// BindAuthDirectory binds an unconfigured mirror once. Concurrent login and
// service startup must not redirect an already initialized repository.
func (s *GitTokenStore) BindAuthDirectory(dir string) error {
	s.bindingMu.Lock()
	defer s.bindingMu.Unlock()
	if current := s.baseDirSnapshot(); current != "" {
		return authfileguard.CheckMirror(current, dir)
	}
	s.setBaseDirLocked(dir)
	return nil
}

// SetBaseDir updates the default directory used for auth JSON persistence when no explicit path is provided.
func (s *GitTokenStore) SetBaseDir(dir string) {
	s.bindingMu.Lock()
	defer s.bindingMu.Unlock()
	s.setBaseDirLocked(dir)
}

func (s *GitTokenStore) setBaseDirLocked(dir string) {
	clean := strings.TrimSpace(dir)
	if clean == "" {
		s.dirLock.Lock()
		s.baseDir = ""
		s.repoDir = ""
		s.configDir = ""
		s.dirLock.Unlock()
		return
	}
	if abs, err := filepath.Abs(clean); err == nil {
		clean = abs
	}
	repoDir := filepath.Dir(clean)
	if repoDir == "" || repoDir == "." {
		repoDir = clean
	}
	configDir := filepath.Join(repoDir, "config")
	s.dirLock.Lock()
	s.baseDir = clean
	s.repoDir = repoDir
	s.configDir = configDir
	s.dirLock.Unlock()
}

// AuthDir returns the directory used for auth persistence.
func (s *GitTokenStore) AuthDir() string {
	return s.baseDirSnapshot()
}

// ConfigPath returns the managed config file path.
func (s *GitTokenStore) ConfigPath() string {
	s.dirLock.RLock()
	defer s.dirLock.RUnlock()
	if s.configDir == "" {
		return ""
	}
	return filepath.Join(s.configDir, "config.yaml")
}

// EnsureRepository prepares the local git working tree by cloning or opening the repository.
func (s *GitTokenStore) EnsureRepository() error {
	s.bindingMu.RLock()
	defer s.bindingMu.RUnlock()
	return s.prepareRepositoryLocked(context.Background(), true, true)
}

func (s *GitTokenStore) ensureRepositoryLocked(ctx context.Context) (resultErr error) {
	return s.ensureRepositoryLockedWithRemoteSync(ctx, true)
}

func (s *GitTokenStore) ensureRepositoryLockedWithRemoteSync(ctx context.Context, syncRemote bool) error {
	return s.prepareRepositoryLocked(ctx, syncRemote, false)
}

func (s *GitTokenStore) prepareRepositoryLocked(ctx context.Context, syncRemote, bootstrapConfig bool) (resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}

	var ws gitPreparedWorkspace
	defer func() {
		if ws.release != nil {
			resultErr = errors.Join(resultErr, ws.release())
		}
	}()
	if err := s.prepareGitWorkspace(ctx, &ws, syncRemote, bootstrapConfig); err != nil {
		return err
	}
	if bootstrapConfig {
		if errConfig := s.bootstrapGitConfig(ctx, ws.repoDir, ws.before, ws.oldHead, ws.checkoutDiverged); errConfig != nil {
			return errConfig
		}
	} else if ws.checkpoint.Branch == "" {
		// SDK callers may start with List or Save. Capture the checkout
		// before a credential-only mixed reset can advance its HEAD.
		head, errHead := gitHeadConfig(ws.repoDir)
		if errHead != nil {
			return errHead
		}
		if errConfig := s.reconcileGitConfig(ctx, ws.repoDir, head, false); errConfig != nil {
			return errConfig
		}
	}
	if len(ws.initPaths) > 0 {
		err := s.commitAndPushLocked(ctx, "Initialize git token store", ws.initPaths...)
		if err != nil {
			return err
		}
	}
	return nil
}

// The repository lock covers both checkout and config reconciliation. The
// directory lock must be released before config callbacks take new snapshots.
type gitPreparedWorkspace struct {
	repoDir          string
	release          func() error
	before, oldHead  []byte
	checkoutDiverged bool
	checkpoint       gitConfigCheckpoint
	initPaths        []string
}

func (s *GitTokenStore) prepareGitWorkspace(ctx context.Context, ws *gitPreparedWorkspace, syncRemote, bootstrapConfig bool) error {
	s.dirLock.Lock()
	defer s.dirLock.Unlock()
	if s.remote == "" {
		return fmt.Errorf("git token store: remote not configured")
	}
	if s.baseDir == "" {
		return fmt.Errorf("git token store: base directory not configured")
	}
	repoDir := s.repoDir
	if repoDir == "" {
		repoDir = filepath.Dir(s.baseDir)
		if repoDir == "" || repoDir == "." {
			repoDir = s.baseDir
		}
		s.repoDir = repoDir
	}
	if s.configDir == "" {
		s.configDir = filepath.Join(repoDir, "config")
	}
	if errPrepare := prepareGitRepositoryDirectory(repoDir); errPrepare != nil {
		return errPrepare
	}
	unlockRepository, errRepositoryLock := lockGitRepository(repoDir)
	if errRepositoryLock != nil {
		return errRepositoryLock
	}

	ws.repoDir, ws.release = repoDir, unlockRepository
	if bootstrapConfig {
		var errRead error
		ws.before, errRead = readGitConfigFile(ctx, repoDir)
		if errRead != nil {
			return errRead
		}
	}

	if err := s.prepareGitCheckout(ctx, ws, syncRemote, bootstrapConfig); err != nil {
		return err
	}
	if err := validateGitAuthFilesystemPath(repoDir, s.baseDir, true, true); err != nil {
		return err
	}
	if err := os.MkdirAll(s.baseDir, 0o700); err != nil {
		return fmt.Errorf("git token store: create auth dir: %w", err)
	}
	if err := validateGitAuthFilesystemPath(repoDir, s.baseDir, false, true); err != nil {
		return err
	}
	if bootstrapConfig {
		if err := validateGitAuthFilesystemPath(repoDir, filepath.Join(s.configDir, "config.yaml"), true, false); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(s.configDir, 0o700); err != nil {
		return fmt.Errorf("git token store: create config dir: %w", err)
	}
	if errExclude := ensureGitLocalAuthLockExclusion(repoDir); errExclude != nil {
		return errExclude
	}
	if errTrackedLocks := rejectTrackedGitAuthLockFiles(repoDir, s.baseDir); errTrackedLocks != nil {
		return errTrackedLocks
	}

	return nil
}

func (s *GitTokenStore) prepareGitCheckout(ctx context.Context, ws *gitPreparedWorkspace, syncRemote, bootstrapConfig bool) error {
	repoDir := ws.repoDir
	gitDir := filepath.Join(repoDir, ".git")
	if gitInfo, err := os.Lstat(gitDir); errors.Is(err, fs.ErrNotExist) {
		return s.cloneGitCheckout(ctx, ws)
	} else if err != nil {
		return fmt.Errorf("git token store: stat repo: %w", err)
	} else if gitInfo.Mode()&os.ModeSymlink != 0 || !gitInfo.IsDir() {
		return fmt.Errorf("%w: git metadata path is not a stable directory", errUnsafeGitAuthPath)
	} else if ws.checkpoint, err = readGitConfigCheckpoint(repoDir, s.remote); err != nil {
		// Check the binding before any checkout, even if origin was also edited.
		return err
	} else if syncRemote {
		if bootstrapConfig && ws.before != nil {
			var errRead error
			ws.oldHead, errRead = gitHeadConfig(repoDir)
			if errRead != nil {
				return errRead
			}
		}
		repo, errOpen := git.PlainOpen(repoDir)
		if errOpen != nil {
			return fmt.Errorf("git token store: open repo: %w", errOpen)
		}
		origin, errOrigin := repo.Remote("origin")
		if errOrigin != nil || s.checkGitOrigin(origin) != nil {
			// A previously bound mirror may still serve its current default
			// branch offline. Never contact or publish to the changed origin.
			head, errHead := repo.Head()
			if s.branch != "" || errHead != nil || ws.checkpoint.Branch != head.Name() {
				return errGitOriginChanged
			}
		} else {
			ws.checkoutDiverged, err = s.syncGitCheckout(ctx, repo, s.gitClientOptions())
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func (s *GitTokenStore) cloneGitCheckout(ctx context.Context, ws *gitPreparedWorkspace) error {
	repoDir := ws.repoDir
	clientOptions := s.gitClientOptions()
	cloneOpts := &git.CloneOptions{ClientOptions: clientOptions, URL: s.remote}
	if s.branch != "" {
		cloneOpts.ReferenceName = plumbing.NewBranchReferenceName(s.branch)
	}
	if _, errClone := git.PlainCloneContext(ctx, repoDir, cloneOpts); errClone != nil {
		if errors.Is(errClone, transport.ErrEmptyRemoteRepository) ||
			errors.Is(errClone, plumbing.ErrReferenceNotFound) && s.branch == "" && s.onlyRefreshRefs(ctx) {
			return s.initializeEmptyCheckout(ws)
		}
		return fmt.Errorf("git token store: clone remote: %w", errClone)
	}
	return nil
}

func (s *GitTokenStore) initializeEmptyCheckout(ws *gitPreparedWorkspace) error {
	repoDir := ws.repoDir
	authDir := filepath.Join(repoDir, "auths")
	configDir := filepath.Join(repoDir, "config")
	if errClear := os.RemoveAll(filepath.Join(repoDir, ".git")); errClear != nil {
		return fmt.Errorf("git token store: clean incomplete clone: %w", errClear)
	}
	repo, errInit := git.PlainInit(repoDir, false)
	if errInit != nil {
		return fmt.Errorf("git token store: init empty repo: %w", errInit)
	}
	if s.branch != "" {
		headRef := plumbing.NewSymbolicReference(plumbing.HEAD, plumbing.NewBranchReferenceName(s.branch))
		if errHead := repo.Storer.SetReference(headRef); errHead != nil {
			return fmt.Errorf("git token store: set head to branch %s: %w", s.branch, errHead)
		}
	}
	if _, errRemote := repo.Remote("origin"); errRemote != nil {
		if _, errCreate := repo.CreateRemote(&config.RemoteConfig{
			Name: "origin",
			URLs: []string{s.remote},
		}); errCreate != nil && !errors.Is(errCreate, git.ErrRemoteExists) {
			return fmt.Errorf("git token store: configure remote: %w", errCreate)
		}
	}
	if err := validateGitAuthFilesystemPath(repoDir, authDir, true, true); err != nil {
		return err
	}
	if err := os.MkdirAll(authDir, 0o700); err != nil {
		return fmt.Errorf("git token store: create auth dir: %w", err)
	}
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		return fmt.Errorf("git token store: create config dir: %w", err)
	}
	if err := ensureEmptyFile(filepath.Join(authDir, ".gitkeep")); err != nil {
		return fmt.Errorf("git token store: create auth placeholder: %w", err)
	}
	if err := ensureEmptyFile(filepath.Join(configDir, ".gitkeep")); err != nil {
		return fmt.Errorf("git token store: create config placeholder: %w", err)
	}
	ws.initPaths = []string{
		filepath.Join("auths", ".gitkeep"),
		filepath.Join("config", ".gitkeep"),
	}

	return nil
}

func (s *GitTokenStore) syncGitCheckout(ctx context.Context, repo *git.Repository, clientOptions []client.Option) (diverged bool, err error) {
	worktree, errWorktree := repo.Worktree()
	if errWorktree != nil {
		return false, fmt.Errorf("git token store: worktree: %w", errWorktree)
	}
	if s.branch != "" {
		if errCheckout := s.checkoutConfiguredBranch(ctx, repo, worktree, clientOptions); errCheckout != nil {
			return false, errCheckout
		}
	} else {
		// When branch is unset, ensure the working tree follows the remote default branch
		if err := checkoutRemoteDefaultBranch(ctx, repo, worktree, clientOptions); err != nil {
			if !shouldFallbackToCurrentBranch(repo, err) {
				return false, fmt.Errorf("git token store: checkout remote default: %w", err)
			}
		}
	}
	pullOpts := &git.PullOptions{ClientOptions: clientOptions, RemoteName: "origin"}
	if s.branch != "" {
		pullOpts.ReferenceName = plumbing.NewBranchReferenceName(s.branch)
	}
	if errPull := worktree.PullContext(ctx, pullOpts); errPull != nil {
		switch {
		case errors.Is(errPull, git.NoErrAlreadyUpToDate):
		case errors.Is(errPull, git.ErrUnstagedChanges), errors.Is(errPull, git.ErrNonFastForwardUpdate):
			// A peer can publish a parentless commit. Leave the checkout
			// intact and reconcile config independently during bootstrap.
			return true, nil
		case errors.Is(errPull, transport.ErrAuthenticationRequired),
			errors.Is(errPull, transport.ErrEmptyRemoteRepository):
			// Ignore authentication prompts and empty remote references on initial sync.
		case errors.Is(errPull, plumbing.ErrReferenceNotFound):
			if s.branch != "" {
				return false, fmt.Errorf("git token store: pull: %w", errPull)
			}
			// Ignore missing references only when following the remote default branch.
		default:
			return false, fmt.Errorf("git token store: pull: %w", errPull)
		}
	}
	return false, nil
}

func prepareGitRepositoryDirectory(repoDir string) error {
	repoDir = filepath.Clean(strings.TrimSpace(repoDir))
	if repoDir == "." || !filepath.IsAbs(repoDir) {
		return fmt.Errorf("%w: repository path must be absolute", errUnsafeGitAuthPath)
	}
	info, errInfo := os.Lstat(repoDir)
	if errors.Is(errInfo, fs.ErrNotExist) {
		if errMkdir := os.MkdirAll(repoDir, 0o700); errMkdir != nil {
			return fmt.Errorf("git token store: create repository directory: %w", errMkdir)
		}
		info, errInfo = os.Lstat(repoDir)
	}
	if errInfo != nil {
		return fmt.Errorf("git token store: inspect repository directory: %w", errInfo)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: repository path is not a stable directory", errUnsafeGitAuthPath)
	}
	gitDir := filepath.Join(repoDir, ".git")
	gitInfo, errGit := os.Lstat(gitDir)
	if errors.Is(errGit, fs.ErrNotExist) {
		return nil
	}
	if errGit != nil {
		return fmt.Errorf("git token store: inspect git directory: %w", errGit)
	}
	if gitInfo.Mode()&os.ModeSymlink != 0 || !gitInfo.IsDir() {
		return fmt.Errorf("%w: git metadata path is not a stable directory", errUnsafeGitAuthPath)
	}
	return nil
}

var gitLocalAuthLockPatterns = [...]string{".auth-lock-*", ".auth-root-lock"}

// go-git protects .git from worktree reads, including .git/info/exclude.
// Apply the same lock patterns to status without modifying the caller's worktree.
func gitStoreWorktreeStatus(worktree *git.Worktree) (git.Status, error) {
	view := *worktree
	view.Excludes = slices.Clone(worktree.Excludes)
	for _, pattern := range gitLocalAuthLockPatterns {
		view.Excludes = append(view.Excludes, gitignore.ParsePattern(pattern, nil))
	}
	return view.Status()
}

func ensureGitLocalAuthLockExclusion(repoDir string) (err error) {
	patterns := gitLocalAuthLockPatterns[:]
	root, errRoot := os.OpenRoot(repoDir)
	if errRoot != nil {
		return fmt.Errorf("git token store: open repository root for local excludes: %w", errRoot)
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	if gitInfo, errInfo := root.Lstat(".git"); errInfo != nil || gitInfo.Mode()&os.ModeSymlink != 0 || !gitInfo.IsDir() {
		return fmt.Errorf("git token store: unsafe local git directory")
	}
	if errMkdir := root.MkdirAll(filepath.Join(".git", "info"), 0o700); errMkdir != nil {
		return fmt.Errorf("git token store: create local exclude directory: %w", errMkdir)
	}
	if info, errInfo := root.Lstat(filepath.Join(".git", "info")); errInfo != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("git token store: unsafe local exclude directory")
	}
	path := filepath.Join(".git", "info", "exclude")
	if info, errInfo := root.Lstat(path); errInfo == nil && info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("git token store: local exclude file is a symlink")
	} else if errInfo != nil && !errors.Is(errInfo, fs.ErrNotExist) {
		return fmt.Errorf("git token store: inspect local excludes: %w", errInfo)
	}
	data, errRead := root.ReadFile(path)
	if errRead != nil && !errors.Is(errRead, fs.ErrNotExist) {
		return fmt.Errorf("git token store: read local excludes: %w", errRead)
	}
	existing := make(map[string]struct{})
	for _, line := range strings.Split(string(data), "\n") {
		existing[strings.TrimSpace(line)] = struct{}{}
	}
	missing := make([]string, 0, len(patterns))
	for _, pattern := range patterns {
		if _, ok := existing[pattern]; !ok {
			missing = append(missing, pattern)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	file, errOpen := root.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if errOpen != nil {
		return fmt.Errorf("git token store: open local excludes: %w", errOpen)
	}
	defer func() {
		err = errors.Join(err, file.Close())
	}()
	if len(data) > 0 && data[len(data)-1] != '\n' {
		if _, errWrite := file.WriteString("\n"); errWrite != nil {
			return fmt.Errorf("git token store: separate local exclude: %w", errWrite)
		}
	}
	for _, pattern := range missing {
		if _, errWrite := file.WriteString(pattern + "\n"); errWrite != nil {
			return fmt.Errorf("git token store: write local exclude: %w", errWrite)
		}
	}
	if errSync := file.Sync(); errSync != nil {
		return fmt.Errorf("git token store: sync local excludes: %w", errSync)
	}
	return nil
}

// Save persists token storage and metadata to the resolved auth file path.
func (s *GitTokenStore) Save(ctx context.Context, auth *cliproxyauth.Auth) (string, error) {
	expectedSourceHash, _ := cliproxyauth.SourceHashSavePrecondition(ctx)
	if info, batched := cliproxyauth.RefreshPersistenceBatchInfoFromContext(ctx); batched && expectedSourceHash != "" {
		return s.enqueueRefreshSave(ctx, auth, expectedSourceHash, info)
	}
	return s.save(ctx, auth, false, expectedSourceHash)
}
