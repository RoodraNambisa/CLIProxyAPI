package store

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
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/client"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	"github.com/go-git/go-git/v6/plumbing/format/gitignore"
	"github.com/go-git/go-git/v6/plumbing/format/index"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/plumbing/protocol/packp"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/plumbing/transport/http"
	"github.com/google/uuid"
	internalcodex "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialweight"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsonsemantic"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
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
	s.dirLock.Lock()
	if s.remote == "" {
		s.dirLock.Unlock()
		return fmt.Errorf("git token store: remote not configured")
	}
	if s.baseDir == "" {
		s.dirLock.Unlock()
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
		s.dirLock.Unlock()
		return errPrepare
	}
	unlockRepository, errRepositoryLock := lockGitRepository(repoDir)
	if errRepositoryLock != nil {
		s.dirLock.Unlock()
		return errRepositoryLock
	}
	defer func() {
		resultErr = errors.Join(resultErr, unlockRepository())
	}()
	authDir := filepath.Join(repoDir, "auths")
	configDir := filepath.Join(repoDir, "config")
	gitDir := filepath.Join(repoDir, ".git")
	var before, oldHead []byte
	var checkoutDiverged bool
	var checkpoint gitConfigCheckpoint
	if bootstrapConfig {
		var errRead error
		before, errRead = readGitConfigFile(ctx, repoDir)
		if errRead != nil {
			s.dirLock.Unlock()
			return errRead
		}
	}
	clientOptions := s.gitClientOptions()
	var initPaths []string
	if gitInfo, err := os.Lstat(gitDir); errors.Is(err, fs.ErrNotExist) {
		cloneOpts := &git.CloneOptions{ClientOptions: clientOptions, URL: s.remote}
		if s.branch != "" {
			cloneOpts.ReferenceName = plumbing.NewBranchReferenceName(s.branch)
		}
		if _, errClone := git.PlainCloneContext(ctx, repoDir, cloneOpts); errClone != nil {
			if errors.Is(errClone, transport.ErrEmptyRemoteRepository) ||
				errors.Is(errClone, plumbing.ErrReferenceNotFound) && s.branch == "" && s.onlyRefreshRefs(ctx) {
				_ = os.RemoveAll(gitDir)
				repo, errInit := git.PlainInit(repoDir, false)
				if errInit != nil {
					s.dirLock.Unlock()
					return fmt.Errorf("git token store: init empty repo: %w", errInit)
				}
				if s.branch != "" {
					headRef := plumbing.NewSymbolicReference(plumbing.HEAD, plumbing.NewBranchReferenceName(s.branch))
					if errHead := repo.Storer.SetReference(headRef); errHead != nil {
						s.dirLock.Unlock()
						return fmt.Errorf("git token store: set head to branch %s: %w", s.branch, errHead)
					}
				}
				if _, errRemote := repo.Remote("origin"); errRemote != nil {
					if _, errCreate := repo.CreateRemote(&config.RemoteConfig{
						Name: "origin",
						URLs: []string{s.remote},
					}); errCreate != nil && !errors.Is(errCreate, git.ErrRemoteExists) {
						s.dirLock.Unlock()
						return fmt.Errorf("git token store: configure remote: %w", errCreate)
					}
				}
				if err := validateGitAuthFilesystemPath(repoDir, authDir, true, true); err != nil {
					s.dirLock.Unlock()
					return err
				}
				if err := os.MkdirAll(authDir, 0o700); err != nil {
					s.dirLock.Unlock()
					return fmt.Errorf("git token store: create auth dir: %w", err)
				}
				if err := os.MkdirAll(configDir, 0o700); err != nil {
					s.dirLock.Unlock()
					return fmt.Errorf("git token store: create config dir: %w", err)
				}
				if err := ensureEmptyFile(filepath.Join(authDir, ".gitkeep")); err != nil {
					s.dirLock.Unlock()
					return fmt.Errorf("git token store: create auth placeholder: %w", err)
				}
				if err := ensureEmptyFile(filepath.Join(configDir, ".gitkeep")); err != nil {
					s.dirLock.Unlock()
					return fmt.Errorf("git token store: create config placeholder: %w", err)
				}
				initPaths = []string{
					filepath.Join("auths", ".gitkeep"),
					filepath.Join("config", ".gitkeep"),
				}
			} else {
				s.dirLock.Unlock()
				return fmt.Errorf("git token store: clone remote: %w", errClone)
			}
		}
	} else if err != nil {
		s.dirLock.Unlock()
		return fmt.Errorf("git token store: stat repo: %w", err)
	} else if gitInfo.Mode()&os.ModeSymlink != 0 || !gitInfo.IsDir() {
		s.dirLock.Unlock()
		return fmt.Errorf("%w: git metadata path is not a stable directory", errUnsafeGitAuthPath)
	} else if checkpoint, err = readGitConfigCheckpoint(repoDir, s.remote); err != nil {
		// Check the binding before any checkout, even if origin was also edited.
		s.dirLock.Unlock()
		return err
	} else if syncRemote {
		if bootstrapConfig && before != nil {
			var errRead error
			oldHead, errRead = gitHeadConfig(repoDir)
			if errRead != nil {
				s.dirLock.Unlock()
				return errRead
			}
		}
		repo, errOpen := git.PlainOpen(repoDir)
		if errOpen != nil {
			s.dirLock.Unlock()
			return fmt.Errorf("git token store: open repo: %w", errOpen)
		}
		origin, errOrigin := repo.Remote("origin")
		if errOrigin != nil || s.checkGitOrigin(origin) != nil {
			// A previously bound mirror may still serve its current default
			// branch offline. Never contact or publish to the changed origin.
			head, errHead := repo.Head()
			if s.branch != "" || errHead != nil || checkpoint.Branch != head.Name() {
				s.dirLock.Unlock()
				return errGitOriginChanged
			}
		} else {
			checkoutDiverged, err = s.syncGitCheckout(ctx, repo, clientOptions)
			if err != nil {
				s.dirLock.Unlock()
				return err
			}
		}
	}
	if err := validateGitAuthFilesystemPath(repoDir, s.baseDir, true, true); err != nil {
		s.dirLock.Unlock()
		return err
	}
	if err := os.MkdirAll(s.baseDir, 0o700); err != nil {
		s.dirLock.Unlock()
		return fmt.Errorf("git token store: create auth dir: %w", err)
	}
	if err := validateGitAuthFilesystemPath(repoDir, s.baseDir, false, true); err != nil {
		s.dirLock.Unlock()
		return err
	}
	if bootstrapConfig {
		if err := validateGitAuthFilesystemPath(repoDir, filepath.Join(s.configDir, "config.yaml"), true, false); err != nil {
			s.dirLock.Unlock()
			return err
		}
	}
	if err := os.MkdirAll(s.configDir, 0o700); err != nil {
		s.dirLock.Unlock()
		return fmt.Errorf("git token store: create config dir: %w", err)
	}
	if errExclude := ensureGitLocalAuthLockExclusion(repoDir); errExclude != nil {
		s.dirLock.Unlock()
		return errExclude
	}
	if errTrackedLocks := rejectTrackedGitAuthLockFiles(repoDir, s.baseDir); errTrackedLocks != nil {
		s.dirLock.Unlock()
		return errTrackedLocks
	}
	s.dirLock.Unlock()
	if bootstrapConfig {
		if errConfig := s.bootstrapGitConfig(ctx, repoDir, before, oldHead, checkoutDiverged); errConfig != nil {
			return errConfig
		}
	} else if checkpoint.Branch == "" {
		// SDK callers may start with List or Save. Capture the checkout
		// before a credential-only mixed reset can advance its HEAD.
		head, errHead := gitHeadConfig(repoDir)
		if errHead != nil {
			return errHead
		}
		if errConfig := s.reconcileGitConfig(ctx, repoDir, head, false); errConfig != nil {
			return errConfig
		}
	}
	if len(initPaths) > 0 {
		err := s.commitAndPushLocked(ctx, "Initialize git token store", initPaths...)
		if err != nil {
			return err
		}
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

func (s *GitTokenStore) enqueueRefreshSave(
	ctx context.Context,
	auth *cliproxyauth.Auth,
	expectedSourceHash string,
	info cliproxyauth.RefreshPersistenceBatchInfo,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return "", errContext
	}
	if auth == nil {
		return "", errors.New("auth filestore: auth is nil")
	}
	if errWeight := cliproxyauth.ValidateAuthWeight(auth); errWeight != nil {
		return "", errWeight
	}
	targetIdentity, errIdentity := s.refreshSaveTargetIdentity(auth, info)
	if errIdentity != nil {
		return "", errIdentity
	}
	request := &gitRefreshSaveRequest{
		ctx:                ctx,
		auth:               auth,
		expectedSourceHash: strings.TrimSpace(expectedSourceHash),
		targetIdentity:     targetIdentity,
		info:               info,
		enqueuedAt:         time.Now(),
		result:             make(chan gitRefreshSaveResult, 1),
		state:              gitRefreshSavePending,
	}
	startWorker := false
	s.refreshBatchMu.Lock()
	if s.refreshBatchByAuthID == nil {
		s.refreshBatchByAuthID = make(map[string]*gitRefreshSaveRequest)
	}
	if existing := s.refreshBatchByAuthID[info.AuthID]; existing != nil {
		sameSourceGeneration := existing.expectedSourceHash == request.expectedSourceHash &&
			existing.targetIdentity == request.targetIdentity
		if !sameSourceGeneration {
			request.state = gitRefreshSaveDone
			request.result <- gitRefreshSaveResult{err: gitRefreshIdentityMismatch(
				"refresh ticket source generation or target changed while another save is pending",
			)}
		} else if existing.info.Generation < info.Generation {
			s.refreshBatchByAuthID[info.AuthID] = request
			s.refreshBatchPending = append(s.refreshBatchPending, request)
			s.refreshBatchMetrics.Coalesced++
			existing.state = gitRefreshSaveDone
			existing.result <- gitRefreshSaveResult{err: cliproxyauth.NewSaveOutcomeError(
				cliproxyauth.SaveOutcomeRolledBack,
				cliproxyauth.ErrRefreshPersistenceSuperseded,
			)}
		} else {
			s.refreshBatchMetrics.Coalesced++
			request.state = gitRefreshSaveDone
			request.result <- gitRefreshSaveResult{err: cliproxyauth.NewSaveOutcomeError(
				cliproxyauth.SaveOutcomeRolledBack,
				cliproxyauth.ErrRefreshPersistenceSuperseded,
			)}
		}
	} else {
		s.refreshBatchByAuthID[info.AuthID] = request
		s.refreshBatchPending = append(s.refreshBatchPending, request)
	}
	if !s.refreshBatchRunning {
		s.refreshBatchRunning = true
		startWorker = true
	}
	s.refreshBatchMu.Unlock()
	if startWorker {
		go s.runRefreshSaveBatches()
	}
	select {
	case result := <-request.result:
		return result.path, result.err
	case <-ctx.Done():
		s.refreshBatchMu.Lock()
		if request.state == gitRefreshSavePending && s.refreshBatchByAuthID[info.AuthID] == request {
			delete(s.refreshBatchByAuthID, info.AuthID)
			request.state = gitRefreshSaveDone
			s.refreshBatchMu.Unlock()
			return "", ctx.Err()
		}
		s.refreshBatchMu.Unlock()
		// Once a transaction has claimed the item, wait for a durable outcome;
		// returning only the caller deadline would make an eventual push ambiguous.
		result := <-request.result
		return result.path, result.err
	}
}

func (s *GitTokenStore) refreshSaveTargetIdentity(auth *cliproxyauth.Auth, info cliproxyauth.RefreshPersistenceBatchInfo) (string, error) {
	if auth == nil || strings.TrimSpace(auth.ID) == "" || strings.TrimSpace(auth.ID) != strings.TrimSpace(info.AuthID) {
		return "", gitRefreshIdentityMismatch("refresh ticket auth identity does not match the credential")
	}
	baseDir := s.baseDirSnapshot()
	if strings.TrimSpace(baseDir) == "" {
		return "", gitRefreshIdentityMismatch("refresh ticket store directory is not configured")
	}
	path, errPath := s.resolveAuthPath(auth)
	if errPath != nil {
		return "", gitRefreshIdentityMismatch("refresh ticket target could not be resolved")
	}
	targetIdentity, errTarget := authFileNameAtBaseDir(baseDir, path)
	if errTarget != nil {
		return "", gitRefreshIdentityMismatch("refresh ticket target is outside the auth directory")
	}
	authIdentity, errAuthID := authFileNameAtBaseDir(baseDir, info.AuthID)
	if errAuthID != nil || filepath.Clean(targetIdentity) != filepath.Clean(authIdentity) {
		return "", gitRefreshIdentityMismatch("refresh ticket auth identity does not match the target file")
	}
	return filepath.Clean(targetIdentity), nil
}

func gitRefreshIdentityMismatch(message string) error {
	return cliproxyauth.NewSaveOutcomeError(
		cliproxyauth.SaveOutcomeRolledBack,
		fmt.Errorf("%w: %s", cliproxyauth.ErrAuthMutationIdentityChanged, message),
	)
}

func (s *GitTokenStore) runRefreshSaveBatches() {
	window := s.refreshBatchWindow
	if window <= 0 {
		window = gitRefreshBatchWindow
	}
	timer := time.NewTimer(window)
	defer timer.Stop()
	<-timer.C
	for {
		batch := s.takeRefreshSaveBatch()
		if len(batch) == 0 {
			return
		}
		results := s.saveRefreshBatch(batch)
		for index, request := range batch {
			result := gitRefreshSaveResult{err: errors.New("git token store: missing refresh batch result")}
			if index < len(results) {
				result = results[index]
			}
			s.refreshBatchMu.Lock()
			request.state = gitRefreshSaveDone
			s.refreshBatchMu.Unlock()
			request.result <- result
		}
		s.refreshBatchMu.Lock()
		s.refreshBatchActiveAt = time.Time{}
		empty := len(s.refreshBatchByAuthID) == 0
		if empty {
			s.refreshBatchRunning = false
		}
		s.refreshBatchMu.Unlock()
		if empty {
			return
		}
	}
}

func (s *GitTokenStore) takeRefreshSaveBatch() []*gitRefreshSaveRequest {
	s.refreshBatchMu.Lock()
	defer s.refreshBatchMu.Unlock()
	if len(s.refreshBatchPending) == 0 {
		s.refreshBatchRunning = false
		return nil
	}
	sort.SliceStable(s.refreshBatchPending, func(first, second int) bool {
		left := s.refreshBatchPending[first]
		right := s.refreshBatchPending[second]
		if left == nil || right == nil {
			return right == nil
		}
		if left.info.Priority != right.info.Priority {
			return left.info.Priority > right.info.Priority
		}
		return left.enqueuedAt.Before(right.enqueuedAt)
	})
	batch := make([]*gitRefreshSaveRequest, 0, min(gitRefreshBatchLimit, len(s.refreshBatchPending)))
	remaining := make([]*gitRefreshSaveRequest, 0, len(s.refreshBatchPending))
	for _, request := range s.refreshBatchPending {
		if request == nil || s.refreshBatchByAuthID[request.info.AuthID] != request {
			continue
		}
		if len(batch) >= gitRefreshBatchLimit {
			remaining = append(remaining, request)
			continue
		}
		delete(s.refreshBatchByAuthID, request.info.AuthID)
		request.state = gitRefreshSaveActive
		batch = append(batch, request)
	}
	s.refreshBatchPending = remaining
	if len(batch) == 0 && len(s.refreshBatchByAuthID) == 0 {
		s.refreshBatchRunning = false
	}
	if len(batch) > 0 {
		s.refreshBatchActiveAt = batch[0].enqueuedAt
		for _, request := range batch[1:] {
			if request.enqueuedAt.Before(s.refreshBatchActiveAt) {
				s.refreshBatchActiveAt = request.enqueuedAt
			}
		}
		s.refreshBatchMetrics.Batches++
		s.refreshBatchMetrics.BatchItems += uint64(len(batch))
	}
	return batch
}

type gitRefreshBatchCandidate struct {
	requestIndex int
	request      *gitRefreshSaveRequest
	path         string
	rel          string
	target       string
	local        authFileSnapshot
	runtime      authRuntimeSnapshot
	data         []byte
	remoteData   []byte
	remoteExists bool
}

type gitRefreshCandidatePushOutcome uint8

const (
	gitRefreshPushUnknown gitRefreshCandidatePushOutcome = iota
	gitRefreshPushCommitted
	gitRefreshPushSuperseded
)

func (s *GitTokenStore) saveRefreshBatch(requests []*gitRefreshSaveRequest) []gitRefreshSaveResult {
	results := make([]gitRefreshSaveResult, len(requests))
	completed := make([]bool, len(requests))
	complete := func(index int, path string, err error) {
		if index < 0 || index >= len(results) || completed[index] {
			return
		}
		results[index] = gitRefreshSaveResult{path: path, err: err}
		completed[index] = true
	}
	completeRemaining := func(err error) {
		for index := range results {
			complete(index, "", err)
		}
	}
	if len(requests) == 0 {
		return results
	}

	s.bindingMu.RLock()
	defer s.bindingMu.RUnlock()
	baseDir := s.baseDirSnapshot()
	repoDir := s.repoDirSnapshot()
	candidates := s.collectRefreshBatchCandidates(requests, baseDir, complete)
	if len(candidates) == 0 {
		return results
	}

	batchCtx, cancelBatch := gitRefreshBatchContext(candidates)
	defer cancelBatch()
	pushObserver := &gitPushAttemptObserver{}
	batchCtx = context.WithValue(batchCtx, gitPushAttemptObserverContextKey{}, pushObserver)
	if errEnsure := s.ensureRepositoryLockedWithRemoteSync(batchCtx, false); errEnsure != nil {
		completeRemaining(errEnsure)
		return results
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if errContext := batchCtx.Err(); errContext != nil {
		completeRemaining(errContext)
		return results
	}
	unlockRepository, errRepositoryLock := lockGitRepository(repoDir)
	if errRepositoryLock != nil {
		completeRemaining(errRepositoryLock)
		return results
	}
	defer func() {
		if errUnlock := unlockRepository(); errUnlock != nil {
			log.WithError(errUnlock).Error("git token store: unlock repository after refresh batch")
		}
	}()
	if errValidate := validateGitAuthDirectoryTree(repoDir, baseDir, false); errValidate != nil {
		completeRemaining(errValidate)
		return results
	}
	root, errRoot := os.OpenRoot(repoDir)
	if errRoot != nil {
		completeRemaining(fmt.Errorf("git token store: open repository root for refresh batch: %w", errRoot))
		return results
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("git token store: close repository root after refresh batch")
		}
	}()
	authRoot, errAuthRoot := os.OpenRoot(baseDir)
	if errAuthRoot != nil {
		completeRemaining(fmt.Errorf("git token store: open auth root for refresh batch: %w", errAuthRoot))
		return results
	}
	defer func() {
		if errClose := authRoot.Close(); errClose != nil {
			log.WithError(errClose).Error("git token store: close auth root after refresh batch")
		}
	}()
	unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(batchCtx, authRoot)
	if errMutationLock != nil {
		completeRemaining(fmt.Errorf("git token store: lock auth root for refresh batch: %w", errMutationLock))
		return results
	}
	defer func() {
		if errUnlock := unlockRootMutation(); errUnlock != nil {
			log.WithError(errUnlock).Error("git token store: unlock auth root after refresh batch")
		}
	}()
	relativePaths := make([]string, 0, len(candidates))
	for _, candidate := range candidates {
		relativePaths = append(relativePaths, candidate.rel)
	}
	pathLockTargets, persistentLockTargets, errLockTargets := gitAuthPersistenceLockTargets(root, repoDir, relativePaths)
	if errLockTargets != nil {
		completeRemaining(errLockTargets)
		return results
	}
	pathUnlocks := make([]func(), 0, len(pathLockTargets))
	targetUnlocks := make([]func() error, 0, len(persistentLockTargets))
	defer func() {
		for index := len(targetUnlocks) - 1; index >= 0; index-- {
			if errUnlock := targetUnlocks[index](); errUnlock != nil {
				log.WithError(errUnlock).Error("git token store: unlock refresh batch target")
			}
		}
		for index := len(pathUnlocks) - 1; index >= 0; index-- {
			pathUnlocks[index]()
		}
	}()
	for _, path := range pathLockTargets {
		unlockPath, errPathLock := authfileguard.LockContext(batchCtx, path)
		if errPathLock != nil {
			completeRemaining(fmt.Errorf("git token store: lock refresh batch auth path: %w", errPathLock))
			return results
		}
		pathUnlocks = append(pathUnlocks, unlockPath)
	}
	for _, target := range persistentLockTargets {
		if errMkdir := mkdirAuthDirectoriesAtRoot(root, filepath.Dir(target), 0o700); errMkdir != nil {
			completeRemaining(fmt.Errorf("git token store: create refresh batch target parent: %w", errMkdir))
			return results
		}
		unlockTarget, errTargetLock := authfileguard.LockRootTargetContext(batchCtx, root, target)
		if errTargetLock != nil {
			completeRemaining(fmt.Errorf("git token store: lock refresh batch target: %w", errTargetLock))
			return results
		}
		targetUnlocks = append(targetUnlocks, unlockTarget)
	}

	remoteState, errRemote := s.remoteBranchPreconditionLocked(batchCtx)
	if errRemote != nil {
		completeRemaining(errRemote)
		return results
	}
	localHead, errLocalHead := captureGitLocalHead(repoDir)
	if errLocalHead != nil {
		completeRemaining(errLocalHead)
		return results
	}
	eligible, snapshots, commitPaths := s.stageRefreshBatchLocked(candidates, repoDir, remoteState, complete)
	if len(eligible) == 0 {
		return results
	}
	for _, candidate := range eligible {
		if s.beforeAuthCommit != nil {
			s.beforeAuthCommit(candidate.path)
		}
	}
	errCommit := s.commitAndPushAgainstRemoteWithSnapshotsLocked(
		batchCtx,
		fmt.Sprintf("Refresh %d auth credentials", len(eligible)),
		remoteState,
		snapshots,
		commitPaths...,
	)
	s.recordRefreshBatchPush(pushObserver.duration, pushObserver.attempted)
	pushOutcomes := make(map[*gitRefreshBatchCandidate]gitRefreshCandidatePushOutcome, len(eligible))
	if errCommit == nil {
		for _, candidate := range eligible {
			pushOutcomes[candidate] = gitRefreshPushCommitted
		}
	}
	remoteOutcomeKnown := errCommit == nil
	var errProbe error
	if errCommit != nil {
		verificationTimeout := s.refreshBatchVerificationTimeout
		if verificationTimeout <= 0 {
			verificationTimeout = gitRefreshBatchVerificationTimeout
		}
		verificationCtx, cancelVerification := context.WithTimeout(
			context.WithoutCancel(batchCtx),
			verificationTimeout,
		)
		pushOutcomes, remoteOutcomeKnown, errProbe = s.refreshBatchPushOutcomes(
			verificationCtx,
			errCommit,
			eligible,
		)
		cancelVerification()
	}
	resolved := false
	for _, outcome := range pushOutcomes {
		if outcome != gitRefreshPushUnknown {
			resolved = true
			break
		}
	}
	if !resolved {
		errReset := s.resetGitWorkspaceAfterFailedSaveLocked(remoteState, localHead, commitPaths...)
		outcome := cliproxyauth.SaveOutcomeUncertain
		if remoteOutcomeKnown && errProbe == nil && errReset == nil {
			outcome = cliproxyauth.SaveOutcomeRolledBack
		}
		batchErr := cliproxyauth.NewSaveOutcomeError(outcome, errors.Join(
			errCommit,
			wrapOptionalError("git token store: verify refresh batch after push failure", errProbe),
			wrapOptionalError("git token store: reset refresh batch after push failure", errReset),
		))
		for _, candidate := range eligible {
			candidate.runtime.restore(candidate.request.auth)
			complete(candidate.requestIndex, "", batchErr)
		}
		return results
	}

	for _, candidate := range eligible {
		switch pushOutcomes[candidate] {
		case gitRefreshPushSuperseded:
			candidate.runtime.restore(candidate.request.auth)
			var errMirror error
			if candidate.remoteExists {
				_, errMirror = writeAuthFileAtomicallyAtRootWithReceiptTransactionTargetLockedContext(
					authRollbackContext(batchCtx),
					root,
					candidate.target,
					candidate.remoteData,
					&candidate.local,
				)
			} else {
				errMirror = removeAuthFileAtRootTransactionTargetLockedContext(
					authRollbackContext(batchCtx),
					root,
					candidate.target,
				)
			}
			if errMirror != nil {
				complete(candidate.requestIndex, "", cliproxyauth.NewSaveOutcomeError(
					cliproxyauth.SaveOutcomeUncertain,
					fmt.Errorf("git token store: superseded refresh local mirror could not be reconciled: %w", errMirror),
				))
				continue
			}
			complete(candidate.requestIndex, "", gitRefreshRolledBack(cliproxyauth.ErrRefreshPersistenceSuperseded))
			continue
		case gitRefreshPushUnknown:
			candidate.runtime.restore(candidate.request.auth)
			complete(candidate.requestIndex, "", cliproxyauth.NewSaveOutcomeError(
				cliproxyauth.SaveOutcomeUncertain,
				errors.Join(
					errCommit,
					wrapOptionalError("git token store: verify refresh item after push failure", errProbe),
				),
			))
			continue
		}
		_, errWrite := writeAuthFileAtomicallyAtRootWithReceiptTransactionTargetLockedContext(
			authRollbackContext(batchCtx),
			root,
			candidate.target,
			candidate.data,
			&candidate.local,
		)
		if errWrite != nil {
			complete(candidate.requestIndex, candidate.path, cliproxyauth.NewSaveOutcomeError(
				cliproxyauth.SaveOutcomeCommitted,
				fmt.Errorf("git token store: refresh batch committed but local mirror update failed: %w", errWrite),
			))
			continue
		}
		markProxyBindingMemoryPersistence(candidate.request.ctx, candidate.request.auth, candidate.path, candidate.data)
		complete(candidate.requestIndex, candidate.path, nil)
	}
	return results
}

type gitRefreshCompletion func(index int, path string, err error)

// collectRefreshBatchCandidates rejects conflicting paths before acquiring the repository lock.
func (s *GitTokenStore) collectRefreshBatchCandidates(requests []*gitRefreshSaveRequest, baseDir string, complete gitRefreshCompletion) []*gitRefreshBatchCandidate {
	candidates := make([]*gitRefreshBatchCandidate, 0, len(requests))
	byRelativePath := make(map[string]*gitRefreshBatchCandidate, len(requests))
	for index, request := range requests {
		if request == nil || request.auth == nil {
			complete(index, "", cliproxyauth.NewSaveOutcomeError(
				cliproxyauth.SaveOutcomeRolledBack,
				errors.New("auth filestore: auth is nil"),
			))
			continue
		}
		if errContext := request.ctx.Err(); errContext != nil {
			complete(index, "", errContext)
			continue
		}
		if cliproxyauth.IsRetiredGeminiCLIAuth(request.auth) {
			complete(index, "", cliproxyauth.NewSaveOutcomeError(
				cliproxyauth.SaveOutcomeRolledBack,
				cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly,
			))
			continue
		}
		path, errPath := s.resolveAuthPath(request.auth)
		if errPath != nil {
			complete(index, "", cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errPath))
			continue
		}
		rel, errRel := s.relativeToRepo(path)
		if errRel != nil {
			complete(index, "", cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errRel))
			continue
		}
		if _, errTarget := authFileNameAtBaseDir(baseDir, path); errTarget != nil {
			complete(index, "", cliproxyauth.NewSaveOutcomeError(
				cliproxyauth.SaveOutcomeRolledBack,
				fmt.Errorf("%w: %v", errUnsafeGitAuthPath, errTarget),
			))
			continue
		}
		targetIdentity, errTargetIdentity := authFileNameAtBaseDir(baseDir, path)
		if errTargetIdentity != nil || filepath.Clean(targetIdentity) != request.targetIdentity {
			complete(index, "", gitRefreshIdentityMismatch("refresh ticket target changed before the batch transaction"))
			continue
		}
		candidate := &gitRefreshBatchCandidate{
			requestIndex: index,
			request:      request,
			path:         path,
			rel:          rel,
			target:       filepath.FromSlash(rel),
		}
		if existing := byRelativePath[rel]; existing != nil {
			complete(index, "", gitRefreshIdentityMismatch(
				"multiple refresh identities resolved to the same target file",
			))
			continue
		}
		byRelativePath[rel] = candidate
		candidates = append(candidates, candidate)
	}
	return candidates
}

// stageRefreshBatchLocked verifies each generation under the target locks. Only successful
// candidates contribute snapshots and paths to the shared commit.
func (s *GitTokenStore) stageRefreshBatchLocked(candidates []*gitRefreshBatchCandidate, repoDir string, remoteState gitRemotePrecondition, complete gitRefreshCompletion) ([]*gitRefreshBatchCandidate, map[string]authFileSnapshot, []string) {
	eligible := make([]*gitRefreshBatchCandidate, 0, len(candidates))
	snapshots := make(map[string]authFileSnapshot, len(candidates))
	commitPaths := make([]string, 0, len(candidates))
	for _, candidate := range candidates {
		request := candidate.request
		if errContext := request.ctx.Err(); errContext != nil {
			complete(candidate.requestIndex, "", errContext)
			continue
		}
		if authfileguard.IsRetired(candidate.path) {
			complete(candidate.requestIndex, "", gitRefreshRolledBack(cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly))
			continue
		}
		if authfileguard.IsQuarantined(candidate.path) {
			complete(candidate.requestIndex, "", gitRefreshRolledBack(authfileguard.ErrDeleteGenerationUncertain))
			continue
		}
		if s.beforeAuthLocalSnapshot != nil {
			s.beforeAuthLocalSnapshot(candidate.path)
		}
		localSnapshot, errSnapshot := captureAuthFileSnapshotAtPath(candidate.path)
		if errSnapshot != nil {
			complete(candidate.requestIndex, "", gitRefreshRolledBack(errSnapshot))
			continue
		}
		if errRetired := localSnapshot.rejectRetiredGeminiCLIAuthPersistence(); errRetired != nil {
			authfileguard.MarkRetired(candidate.path)
			complete(candidate.requestIndex, "", gitRefreshRolledBack(errRetired))
			continue
		}
		if !localSnapshot.exists || !cliproxyauth.SourceHashMatchesBytes(request.expectedSourceHash, localSnapshot.data) {
			complete(candidate.requestIndex, "", gitRefreshRolledBack(authfileguard.ErrPersistGenerationStale))
			continue
		}
		remoteBlob, errBlob := readGitRemoteAuthBlob(repoDir, remoteState, candidate.rel)
		if errBlob != nil {
			complete(candidate.requestIndex, "", gitRefreshRolledBack(errBlob))
			continue
		}
		if !remoteBlob.exists || !cliproxyauth.SourceHashMatchesBytes(request.expectedSourceHash, remoteBlob.data) {
			complete(candidate.requestIndex, "", gitRefreshRolledBack(authfileguard.ErrPersistGenerationStale))
			continue
		}
		if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(remoteBlob.data); errRetired != nil {
			authfileguard.MarkRetired(candidate.path)
			complete(candidate.requestIndex, "", gitRefreshRolledBack(errRetired))
			continue
		}
		candidate.local = localSnapshot
		candidate.runtime = captureAuthRuntimeSnapshot(request.auth)
		data, errData := gitRefreshAuthData(request.auth, candidate.runtime)
		if errData != nil {
			complete(candidate.requestIndex, "", gitRefreshRolledBack(errData))
			continue
		}
		candidate.data = data
		if request.auth.Attributes == nil {
			request.auth.Attributes = make(map[string]string)
		}
		request.auth.Attributes["path"] = candidate.path
		if strings.TrimSpace(request.auth.FileName) == "" {
			request.auth.FileName = request.auth.ID
		}
		if request.auth.Storage != nil {
			if errSync := cliproxyauth.SyncPersistedMetadataAndSourceHash(request.auth, data); errSync != nil {
				candidate.runtime.restore(request.auth)
				complete(candidate.requestIndex, "", gitRefreshRolledBack(fmt.Errorf("auth filestore: sync refreshed storage auth: %w", errSync)))
				continue
			}
		} else {
			cliproxyauth.SetSourceHashAttribute(request.auth, data)
		}
		snapshots[candidate.rel] = authFileSnapshot{data: append([]byte(nil), data...), mode: 0o600, exists: true}
		commitPaths = append(commitPaths, candidate.rel)
		eligible = append(eligible, candidate)
	}
	return eligible, snapshots, commitPaths
}

func gitRefreshBatchContext(candidates []*gitRefreshBatchCandidate) (context.Context, context.CancelFunc) {
	maximum := time.Now().Add(gitRefreshBatchTransactionTimeout)
	var latest time.Time
	for _, candidate := range candidates {
		if candidate == nil || candidate.request == nil || candidate.request.ctx == nil {
			latest = maximum
			break
		}
		deadline, hasDeadline := candidate.request.ctx.Deadline()
		if !hasDeadline {
			latest = maximum
			break
		}
		if hasDeadline && deadline.After(latest) {
			latest = deadline
		}
	}
	if latest.IsZero() || latest.After(maximum) {
		latest = maximum
	}
	return context.WithDeadline(context.Background(), latest)
}

func gitRefreshAuthData(auth *cliproxyauth.Auth, runtime authRuntimeSnapshot) ([]byte, error) {
	if auth == nil {
		return nil, errors.New("auth filestore: auth is nil")
	}
	if auth.Storage != nil {
		data, errData := prepareAuthStorageData(auth, runtime)
		if errData != nil {
			return nil, fmt.Errorf("auth filestore: produce refreshed storage auth: %w", errData)
		}
		return data, nil
	}
	if auth.Metadata == nil {
		return nil, fmt.Errorf("auth filestore: nothing to persist for %s", auth.ID)
	}
	raw, errMarshal := cliproxyauth.CanonicalMetadataBytes(auth)
	if errMarshal != nil {
		return nil, fmt.Errorf("auth filestore: canonicalize refreshed metadata: %w", errMarshal)
	}
	return raw, nil
}

func gitRefreshRolledBack(err error) error {
	if err == nil {
		return nil
	}
	if _, explicit := cliproxyauth.SaveOutcomeFromError(err); explicit {
		return err
	}
	return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, err)
}

func (s *GitTokenStore) recordRefreshBatchPush(duration time.Duration, attempted bool) {
	s.refreshBatchMu.Lock()
	defer s.refreshBatchMu.Unlock()
	if !attempted {
		return
	}
	s.refreshBatchMetrics.Pushes++
	s.refreshBatchMetrics.PushDurationNanos += uint64(max(duration, 0))
}

func (s *GitTokenStore) refreshBatchPushOutcomes(
	ctx context.Context,
	errCommit error,
	candidates []*gitRefreshBatchCandidate,
) (outcomes map[*gitRefreshBatchCandidate]gitRefreshCandidatePushOutcome, remoteOutcomeKnown bool, errProbe error) {
	outcomes = make(map[*gitRefreshBatchCandidate]gitRefreshCandidatePushOutcome, len(candidates))
	pushAttempt, pushAttempted := gitPushAttemptFromError(errCommit)
	if !pushAttempted {
		return outcomes, true, nil
	}
	latestState, errLatest := s.remoteBranchPreconditionLocked(ctx)
	if errLatest != nil {
		return outcomes, false, errLatest
	}
	if latestState.exists && latestState.branch == pushAttempt.branch && latestState.hash == pushAttempt.hash {
		for _, candidate := range candidates {
			outcomes[candidate] = gitRefreshPushCommitted
		}
		return outcomes, true, nil
	}
	remoteOutcomeKnown = pushAttempt.rejected
	if latestState.branch != pushAttempt.branch {
		return outcomes, remoteOutcomeKnown, nil
	}
	// GitTokenStore intentionally squashes each published tree into a parentless
	// commit, so ancestry cannot prove whether a lost acknowledgement reached
	// the remote. The latest blob itself is the durable per-item authority.
	remoteOutcomeKnown = true
	var probeErrors []error
	for _, candidate := range candidates {
		blob, errBlob := readGitRemoteAuthBlob(s.repoDirSnapshot(), latestState, candidate.rel)
		if errBlob != nil {
			probeErrors = append(probeErrors, fmt.Errorf("inspect %s: %w", candidate.rel, errBlob))
			continue
		}
		if blob.exists && jsonEqual(blob.data, candidate.data) {
			outcomes[candidate] = gitRefreshPushCommitted
		} else {
			candidate.remoteExists = blob.exists
			candidate.remoteData = append([]byte(nil), blob.data...)
			outcomes[candidate] = gitRefreshPushSuperseded
		}
	}
	return outcomes, remoteOutcomeKnown, errors.Join(probeErrors...)
}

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
			if jsonEqual(existing, raw) {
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
			if latestBlob.exists && jsonEqual(latestBlob.data, persistedData) {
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

// List enumerates all auth JSON files under the configured directory.
func (s *GitTokenStore) List(ctx context.Context) ([]*cliproxyauth.Auth, error) {
	entries, _, err := s.ListWithReport(ctx)
	return entries, err
}

// ListWithReport reports individual credential files skipped during a Git
// workspace scan while preserving fatal repository and path validation errors.
func (s *GitTokenStore) ListWithReport(ctx context.Context) ([]*cliproxyauth.Auth, cliproxyauth.StoreLoadReport, error) {
	report := cliproxyauth.StoreLoadReport{}
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return nil, report, errContext
	}
	s.bindingMu.RLock()
	defer s.bindingMu.RUnlock()
	if repoDir, baseDir := s.repoDirSnapshot(), s.baseDirSnapshot(); repoDir != "" && baseDir != "" {
		if errValidate := validateGitAuthDirectoryTree(repoDir, baseDir, true); errValidate != nil {
			return nil, report, errValidate
		}
	}
	if err := s.ensureRepositoryLocked(ctx); err != nil {
		return nil, report, err
	}
	dir := s.baseDirSnapshot()
	if dir == "" {
		return nil, report, fmt.Errorf("auth filestore: directory not configured")
	}
	if errValidate := validateGitAuthFilesystemPath(s.repoDirSnapshot(), dir, false, true); errValidate != nil {
		return nil, report, errValidate
	}
	entries := make([]*cliproxyauth.Auth, 0)
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, errInfo := d.Info()
		if errInfo != nil {
			return errInfo
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: %s is a symbolic link", errUnsafeGitAuthPath, path)
		}
		if d.IsDir() {
			return nil
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: %s is not a regular file", errUnsafeGitAuthPath, path)
		}
		if !strings.HasSuffix(strings.ToLower(d.Name()), ".json") {
			return nil
		}
		report.Scanned++
		auth, err := s.readAuthFile(path, dir)
		if err != nil {
			if errors.Is(err, errUnsafeGitAuthPath) {
				return err
			}
			report.Skipped++
			return nil
		}
		if auth != nil {
			entries = append(entries, auth)
			report.Loaded++
		} else {
			report.Skipped++
		}
		return nil
	})
	if err != nil {
		return nil, report, err
	}
	return entries, report, nil
}

// Delete removes the auth file.
func (s *GitTokenStore) Delete(ctx context.Context, id string) error {
	baseDir := s.baseDirSnapshot()
	if strings.TrimSpace(baseDir) == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: directory not configured"))
	}
	return s.authFileDeletionAtBaseDir(ctx, baseDir, nil, id, true, "")
}

// DeleteIfSourceHashMatches deletes an auth only when its persisted source generation matches.
func (s *GitTokenStore) DeleteIfSourceHashMatches(ctx context.Context, id, expectedSourceHash string) error {
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("git token store: expected source hash is empty"))
	}
	baseDir := s.baseDirSnapshot()
	if strings.TrimSpace(baseDir) == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: directory not configured"))
	}
	return s.authFileDeletionAtBaseDir(ctx, baseDir, nil, id, true, expectedSourceHash)
}

// FinalizeAuthFileDeletionAtBaseDir commits and pushes a deletion using an immutable auth directory snapshot.
func (s *GitTokenStore) FinalizeAuthFileDeletionAtBaseDir(ctx context.Context, baseDir string, id string) error {
	return s.authFileDeletionAtBaseDir(ctx, baseDir, nil, id, false, "")
}

// DeleteAuthFileAtRoot removes, commits, and pushes one auth file while holding
// the store binding lock against concurrent saves and preserving root safety.
func (s *GitTokenStore) DeleteAuthFileAtRoot(ctx context.Context, baseDir string, root *os.Root, id string) error {
	if root == nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: root is nil"))
	}
	return s.authFileDeletionAtBaseDir(ctx, baseDir, root, id, true, "")
}

// DeleteAuthFileAtRootIfSourceHashMatches removes a managed auth only when its generation matches.
func (s *GitTokenStore) DeleteAuthFileAtRootIfSourceHashMatches(ctx context.Context, baseDir string, root *os.Root, id, expectedSourceHash string) error {
	if root == nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: root is nil"))
	}
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("git token store: expected source hash is empty"))
	}
	return s.authFileDeletionAtBaseDir(ctx, baseDir, root, id, true, expectedSourceHash)
}

func (s *GitTokenStore) authFileDeletionAtBaseDir(ctx context.Context, baseDir string, root *os.Root, id string, remove bool, expectedSourceHash string) (resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errContext)
	}
	s.bindingMu.Lock()
	defer s.bindingMu.Unlock()
	cleanID, errID := authFileNameAtBaseDir(baseDir, id)
	if errID != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errID)
	}
	previousBaseDir := s.baseDirSnapshot()
	s.setBaseDirLocked(baseDir)
	defer s.setBaseDirLocked(previousBaseDir)
	if err := s.ensureRepositoryLocked(ctx); err != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, err)
	}
	path := filepath.Join(s.baseDirSnapshot(), cleanID)
	rel, errRel := s.relativeToRepo(path)
	if errRel != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRel)
	}
	if remove && root == nil {
		var errRoot error
		root, errRoot = os.OpenRoot(s.baseDirSnapshot())
		if errRoot != nil {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: open auth root: %w", errRoot))
		}
		defer func() {
			if errClose := root.Close(); errClose != nil {
				log.WithError(errClose).Error("git token store: close auth root after deletion")
			}
		}()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if errContext := ctx.Err(); errContext != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errContext)
	}
	unlockRepository, errRepositoryLock := lockGitRepository(s.repoDirSnapshot())
	if errRepositoryLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRepositoryLock)
	}
	defer func() {
		resultErr = joinAuthDeleteParentClose(resultErr, unlockRepository())
	}()
	if remove {
		unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
		if errMutationLock != nil {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("git token store: lock auth root for deletion: %w", errMutationLock))
		}
		defer func() {
			resultErr = joinAuthDeleteParentClose(resultErr, unlockRootMutation())
		}()
	}
	unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
	if errPathLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("git token store: lock auth path for deletion: %w", errPathLock))
	}
	defer unlockPath()
	retiredSnapshot := authfileguard.CaptureRetired(path)
	remoteState, errRemote := s.remoteBranchPreconditionLocked(ctx)
	if errRemote != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRemote)
	}
	originalRemoteBlob, errBlob := readGitRemoteAuthBlob(s.repoDirSnapshot(), remoteState, rel)
	if errBlob != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errBlob)
	}
	if !remove {
		return s.finalizeRetiredAuthDeletionAgainstRemoteLocked(ctx, path, rel, remoteState, retiredSnapshot)
	}
	remoteIdentity := "missing"
	if remoteState.exists {
		remoteIdentity = remoteState.branch.String() + "@" + remoteState.hash.String()
	}
	localSnapshot, errLocalSnapshot := captureAuthFileSnapshot(root, cleanID)
	if errLocalSnapshot != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errLocalSnapshot)
	}
	if expectedSourceHash != "" {
		if !cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, localSnapshot.data) ||
			!originalRemoteBlob.exists ||
			!cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, originalRemoteBlob.data) {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, authfileguard.ErrPersistGenerationStale)
		}
	}
	deleteCtx, prepareDelete, clearDelete := durableAuthDelete(
		ctx,
		s.ConfigPath(),
		s.baseDirSnapshot(),
		path,
		localSnapshot.data,
		"git:"+filepath.ToSlash(rel),
		remoteIdentity,
		true,
		originalRemoteBlob.exists,
		originalRemoteBlob.data,
	)
	deleteRemote := func() error {
		return s.commitAndPushAgainstRemoteWithSnapshotsLocked(
			deleteCtx,
			fmt.Sprintf("Delete auth %s", filepath.ToSlash(rel)),
			remoteState,
			map[string]authFileSnapshot{rel: {}},
			rel,
		)
	}
	errDelete := deleteAuthFileTransactionLockedContext(deleteCtx, root, cleanID, func(original authFileSnapshot) error {
		if !sameAuthFileGeneration(original, localSnapshot) {
			return authfileguard.ErrPersistGenerationStale
		}
		return prepareDelete()
	}, deleteRemote, func() (authDeleteProbeState, error) {
		return s.remoteAuthBlobDeleteStateLocked(authRollbackContext(deleteCtx), rel, originalRemoteBlob)
	})
	errDelete = finishDurableAuthDelete(errDelete, clearDelete)
	if deleteOutcomeIsCommitted(errDelete) {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
	}
	return errDelete
}

func (s *GitTokenStore) finalizeRetiredAuthDeletionAgainstRemoteLocked(ctx context.Context, path, rel string, remoteState gitRemotePrecondition, retiredSnapshot authfileguard.RetiredSnapshot) error {
	remoteBlob, errBlob := readGitRemoteAuthBlob(s.repoDirSnapshot(), remoteState, rel)
	if errBlob != nil {
		return errBlob
	}
	if !remoteBlob.exists || !cliproxyauth.IsRetiredGeminiCLIAuthFileData(remoteBlob.data) {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
		return nil
	}
	remoteIdentity := "missing"
	if remoteState.exists {
		remoteIdentity = remoteState.branch.String() + "@" + remoteState.hash.String()
	}
	switch matchExpectedAuthDeleteGeneration(ctx, "git:"+filepath.ToSlash(rel), remoteIdentity, true, remoteBlob.data) {
	case authDeleteGenerationUncertain, authDeleteGenerationReplaced:
		return authfileguard.ErrDeleteGenerationUncertain
	}
	errDelete := s.commitAndPushAgainstRemoteWithSnapshotsLocked(
		ctx,
		fmt.Sprintf("Delete auth %s", filepath.ToSlash(rel)),
		remoteState,
		map[string]authFileSnapshot{rel: {}},
		rel,
	)
	if errDelete == nil {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
		return nil
	}
	remoteDeleteState, errProbe := s.remoteAuthBlobDeleteStateLocked(authRollbackContext(ctx), rel, remoteBlob)
	if errProbe != nil {
		return cliproxyauth.NewDeleteOutcomeError(
			cliproxyauth.DeleteOutcomeUncertain,
			errors.Join(errDelete, fmt.Errorf("git token store: verify retired auth deletion: %w", errProbe)),
		)
	}
	if remoteDeleteState == authDeleteProbeAbsent {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
		return nil
	}
	return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeUncertain, errDelete)
}

func authFileNameAtBaseDir(baseDir, id string) (string, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return "", fmt.Errorf("auth filestore: id is empty")
	}
	cleanID := filepath.Clean(filepath.FromSlash(id))
	if filepath.IsAbs(cleanID) {
		rel, errRel := filepath.Rel(filepath.Clean(baseDir), cleanID)
		if errRel != nil {
			return "", fmt.Errorf("auth filestore: resolve auth identifier %s: %w", id, errRel)
		}
		cleanID = rel
	}
	if cleanID == "." || cleanID == ".." || strings.HasPrefix(cleanID, ".."+string(os.PathSeparator)) || filepath.IsAbs(cleanID) {
		return "", fmt.Errorf("auth filestore: invalid auth identifier %s", id)
	}
	if errReserved := rejectReservedAuthLockPath(cleanID); errReserved != nil {
		return "", fmt.Errorf("auth filestore: %w", errReserved)
	}
	return cleanID, nil
}

func (s *GitTokenStore) remoteAuthBlobDeleteStateLocked(ctx context.Context, rel string, original gitRemoteAuthBlob) (authDeleteProbeState, error) {
	remoteState, errRemoteState := s.remoteBranchPreconditionLocked(ctx)
	if errRemoteState != nil {
		return authDeleteProbeOriginal, fmt.Errorf("git token store: refresh remote for delete verification: %w", errRemoteState)
	}
	current, errBlob := readGitRemoteAuthBlob(s.repoDirSnapshot(), remoteState, rel)
	if errBlob != nil {
		return authDeleteProbeOriginal, fmt.Errorf("git token store: inspect remote auth during delete verification: %w", errBlob)
	}
	if !current.exists {
		return authDeleteProbeAbsent, nil
	}
	if original.exists && current.mode == original.mode && bytes.Equal(current.data, original.data) {
		return authDeleteProbeOriginal, nil
	}
	return authDeleteProbeReplaced, nil
}

func (s *GitTokenStore) remoteBranchMatchesLocalHeadLocked(ctx context.Context) (bool, error) {
	localHead, errLocalHead := captureGitLocalHead(s.repoDirSnapshot())
	if errLocalHead != nil {
		return false, errLocalHead
	}
	remoteState, errRemoteState := s.remoteBranchPreconditionLocked(ctx)
	if errRemoteState != nil {
		return false, fmt.Errorf("git token store: refresh remote for save verification: %w", errRemoteState)
	}
	return localHead.exists && remoteState.exists && localHead.name == remoteState.branch && localHead.hash == remoteState.hash, nil
}

// PersistAuthFiles commits and pushes the provided paths to the remote repository.
// It no-ops when the store is not fully configured or when there are no paths.
func (s *GitTokenStore) PersistAuthFiles(ctx context.Context, message string, paths ...string) (resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	if len(paths) == 0 {
		return nil
	}
	s.bindingMu.RLock()
	defer s.bindingMu.RUnlock()
	if err := s.ensureRepositoryLocked(ctx); err != nil {
		return err
	}

	filtered := make([]string, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		rel, err := s.relativeToRepo(trimmed)
		if err != nil {
			return err
		}
		rel = filepath.Clean(rel)
		if errReserved := rejectReservedAuthLockPath(rel); errReserved != nil {
			return fmt.Errorf("git token store: %w", errReserved)
		}
		if _, exists := seen[rel]; exists {
			continue
		}
		seen[rel] = struct{}{}
		filtered = append(filtered, rel)
	}
	if len(filtered) == 0 {
		return nil
	}
	sort.Strings(filtered)

	s.mu.Lock()
	defer s.mu.Unlock()
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	unlockRepository, errRepositoryLock := lockGitRepository(s.repoDirSnapshot())
	if errRepositoryLock != nil {
		return errRepositoryLock
	}
	defer func() {
		if errUnlock := unlockRepository(); errUnlock != nil {
			log.WithError(errUnlock).Error("git token store: unlock repository after auth persistence")
		}
	}()
	repoDir := s.repoDirSnapshot()
	baseDir := s.baseDirSnapshot()
	root, errRoot := os.OpenRoot(repoDir)
	if errRoot != nil {
		return fmt.Errorf("git token store: open repository root for auth persistence: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("git token store: close repository root after auth persistence")
		}
	}()
	pathLockTargets, persistentLockTargets, errLockTargets := gitAuthPersistenceLockTargets(root, repoDir, filtered)
	if errLockTargets != nil {
		return errLockTargets
	}
	authRoot, errAuthRoot := os.OpenRoot(baseDir)
	if errAuthRoot != nil {
		return fmt.Errorf("git token store: open auth root for persistence: %w", errAuthRoot)
	}
	defer func() {
		resultErr = errors.Join(resultErr, authRoot.Close())
	}()
	unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, authRoot)
	if errMutationLock != nil {
		return fmt.Errorf("git token store: lock auth root for persistence: %w", errMutationLock)
	}
	defer func() {
		if errUnlock := unlockRootMutation(); errUnlock != nil {
			log.WithError(errUnlock).Error("git token store: unlock auth root after persistence")
		}
	}()
	pathUnlocks := make([]func(), 0, len(pathLockTargets))
	targetUnlocks := make([]func() error, 0, len(persistentLockTargets))
	defer func() {
		for i := len(targetUnlocks) - 1; i >= 0; i-- {
			resultErr = errors.Join(resultErr, targetUnlocks[i]())
		}
		for i := len(pathUnlocks) - 1; i >= 0; i-- {
			pathUnlocks[i]()
		}
	}()
	for _, path := range pathLockTargets {
		unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
		if errPathLock != nil {
			return fmt.Errorf("git token store: lock auth path for persistence: %w", errPathLock)
		}
		pathUnlocks = append(pathUnlocks, unlockPath)
	}
	for _, targetPath := range persistentLockTargets {
		if errMkdir := mkdirAuthDirectoriesAtRoot(root, filepath.Dir(targetPath), 0o700); errMkdir != nil {
			return fmt.Errorf("git token store: create auth target parent for persistence: %w", errMkdir)
		}
		unlockTarget, errTargetLock := authfileguard.LockRootTargetContext(ctx, root, targetPath)
		if errTargetLock != nil {
			return fmt.Errorf("git token store: lock persistent auth target for persistence: %w", errTargetLock)
		}
		targetUnlocks = append(targetUnlocks, unlockTarget)
	}

	remoteState, errRemote := s.remoteBranchPreconditionLocked(ctx)
	if errRemote != nil {
		return errRemote
	}
	snapshots := make(map[string]authFileSnapshot, len(filtered))
	pathsByRel := make(map[string]string, len(filtered))
	replacementPaths := make([]string, 0, len(filtered))
	persistPaths := make([]string, 0, len(filtered))
	for _, rel := range filtered {
		path := filepath.Join(repoDir, filepath.FromSlash(rel))
		snapshot, errSnapshot := captureAuthFileSnapshot(root, filepath.FromSlash(rel))
		if errSnapshot == nil {
			errSnapshot = authfileguard.ValidatePersistSnapshot(ctx, snapshot.data, snapshot.exists)
		}
		if errSnapshot == nil {
			errSnapshot = snapshot.rejectRetiredGeminiCLIAuthPersistence()
		}
		if errors.Is(errSnapshot, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
			authfileguard.MarkRetired(path)
			remoteBlob, errBlob := readGitRemoteAuthBlob(repoDir, remoteState, rel)
			if errBlob != nil {
				return errBlob
			}
			if remoteBlob.exists && !cliproxyauth.IsRetiredGeminiCLIAuthFileData(remoteBlob.data) {
				errSnapshot = removeAuthFileAtRootTransactionTargetLockedContext(ctx, root, filepath.FromSlash(rel))
				if errSnapshot != nil {
					return errSnapshot
				}
				continue
			}
		}
		if errSnapshot != nil {
			return errSnapshot
		}
		if !snapshot.exists {
			if authfileguard.DeleteGenerationFromContext(ctx) != nil {
				remoteBlob, errBlob := readGitRemoteAuthBlob(repoDir, remoteState, rel)
				if errBlob != nil {
					return errBlob
				}
				if !remoteBlob.exists {
					continue
				}
				identity := "missing"
				if remoteState.exists {
					identity = remoteState.branch.String() + "@" + remoteState.hash.String()
				}
				switch matchExpectedAuthDeleteGeneration(ctx, "git:"+filepath.ToSlash(rel), identity, true, remoteBlob.data) {
				case authDeleteGenerationUncertain:
					return authfileguard.ErrDeleteGenerationUncertain
				case authDeleteGenerationReplaced:
					if !remoteBlob.exists {
						continue
					}
					errRestore := writeAuthFileAtomicallyAtRootTransactionTargetLockedContext(ctx, root, filepath.FromSlash(rel), remoteBlob.data, &snapshot)
					if errRestore != nil {
						return fmt.Errorf("git token store: restore remote auth replacement %s: %w", rel, errRestore)
					}
					continue
				}
			}
		}
		snapshots[rel] = snapshot
		persistPaths = append(persistPaths, rel)
		pathsByRel[rel] = path
		if snapshot.exists {
			replacementPaths = append(replacementPaths, rel)
		}
	}
	if len(persistPaths) == 0 {
		return nil
	}
	for _, rel := range replacementPaths {
		if errRetired := rejectRetiredGeminiCLIAuthGitRemoteMutation(repoDir, remoteState, rel); errRetired != nil {
			if errors.Is(errRetired, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
				authfileguard.MarkRetired(pathsByRel[rel])
			}
			return errRetired
		}
	}

	if strings.TrimSpace(message) == "" {
		message = "Sync watcher updates"
	}
	return s.commitAndPushAgainstRemoteWithSnapshotsLocked(ctx, message, remoteState, snapshots, persistPaths...)
}

func gitAuthPersistenceLockTargets(root *os.Root, repoDir string, relativePaths []string) ([]string, []string, error) {
	if root == nil {
		return nil, nil, errors.New("git token store: auth root is nil")
	}
	pathsByIdentity := make(map[string]string, len(relativePaths))
	targetsByIdentity := make(map[string]string, len(relativePaths))
	for _, relativePath := range relativePaths {
		targetPath := filepath.FromSlash(relativePath)
		path := filepath.Join(repoDir, targetPath)
		pathIdentity := authfileguard.PathIdentity(path)
		if pathIdentity == "" {
			return nil, nil, fmt.Errorf("git token store: empty auth path identity for %q", relativePath)
		}
		if _, exists := pathsByIdentity[pathIdentity]; !exists {
			pathsByIdentity[pathIdentity] = path
		}
		targetIdentity, errIdentity := authfileguard.RootTargetLockIdentity(root, targetPath)
		if errIdentity != nil {
			return nil, nil, fmt.Errorf("git token store: resolve persistent auth target identity: %w", errIdentity)
		}
		if _, exists := targetsByIdentity[targetIdentity]; !exists {
			targetsByIdentity[targetIdentity] = targetPath
		}
	}
	pathIdentities := make([]string, 0, len(pathsByIdentity))
	for identity := range pathsByIdentity {
		pathIdentities = append(pathIdentities, identity)
	}
	sort.Strings(pathIdentities)
	pathTargets := make([]string, 0, len(pathIdentities))
	for _, identity := range pathIdentities {
		pathTargets = append(pathTargets, pathsByIdentity[identity])
	}
	targetIdentities := make([]string, 0, len(targetsByIdentity))
	for identity := range targetsByIdentity {
		targetIdentities = append(targetIdentities, identity)
	}
	sort.Strings(targetIdentities)
	targetTargets := make([]string, 0, len(targetIdentities))
	for _, identity := range targetIdentities {
		targetTargets = append(targetTargets, targetsByIdentity[identity])
	}
	return pathTargets, targetTargets, nil
}

func rejectRetiredGeminiCLIAuthGitRemoteMutation(repoDir string, remoteState gitRemotePrecondition, rel string) error {
	remoteBlob, errBlob := readGitRemoteAuthBlob(repoDir, remoteState, rel)
	if errBlob != nil {
		return errBlob
	}
	if !remoteBlob.exists {
		return nil
	}
	if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(remoteBlob.data); errRetired != nil {
		return fmt.Errorf("git token store: %w", errRetired)
	}
	return nil
}

func readGitRemoteAuthBlob(repoDir string, remoteState gitRemotePrecondition, rel string) (gitRemoteAuthBlob, error) {
	if !remoteState.exists {
		return gitRemoteAuthBlob{}, nil
	}
	repo, errOpen := git.PlainOpen(repoDir)
	if errOpen != nil {
		return gitRemoteAuthBlob{}, fmt.Errorf("git token store: inspect existing auth: %w", errOpen)
	}
	commit, errCommit := repo.CommitObject(remoteState.hash)
	if errCommit != nil {
		return gitRemoteAuthBlob{}, fmt.Errorf("git token store: inspect remote auth commit: %w", errCommit)
	}
	tree, errTree := commit.Tree()
	if errTree != nil {
		return gitRemoteAuthBlob{}, fmt.Errorf("git token store: inspect remote auth tree: %w", errTree)
	}
	entry, exists, errEntry := findGitTreeEntry(tree, filepath.ToSlash(rel))
	if errEntry != nil {
		return gitRemoteAuthBlob{}, errEntry
	}
	if !exists {
		return gitRemoteAuthBlob{}, nil
	}
	if !isGitRegularBlobMode(entry.Mode) {
		return gitRemoteAuthBlob{}, fmt.Errorf("%w: remote %s has mode %s", errUnsafeGitAuthPath, filepath.ToSlash(rel), entry.Mode)
	}
	file, errFile := tree.TreeEntryFile(entry)
	if errFile != nil {
		return gitRemoteAuthBlob{}, fmt.Errorf("git token store: open remote auth path: %w", errFile)
	}
	contents, errContents := file.Contents()
	if errContents != nil {
		return gitRemoteAuthBlob{}, fmt.Errorf("git token store: read remote auth path: %w", errContents)
	}
	return gitRemoteAuthBlob{data: []byte(contents), mode: entry.Mode, exists: true}, nil
}

func findGitTreeEntry(tree *object.Tree, rel string) (*object.TreeEntry, bool, error) {
	if tree == nil {
		return nil, false, fmt.Errorf("git token store: remote auth tree is nil")
	}
	clean := strings.Trim(filepath.ToSlash(rel), "/")
	if clean == "" {
		return nil, false, fmt.Errorf("%w: remote auth path is empty", errUnsafeGitAuthPath)
	}
	parts := strings.Split(clean, "/")
	current := tree
	for indexPart, part := range parts {
		if part == "" || part == "." || part == ".." {
			return nil, false, fmt.Errorf("%w: invalid remote auth path %s", errUnsafeGitAuthPath, rel)
		}
		var entry *object.TreeEntry
		for indexEntry := range current.Entries {
			if current.Entries[indexEntry].Name == part {
				entryCopy := current.Entries[indexEntry]
				entry = &entryCopy
				break
			}
		}
		if entry == nil {
			return nil, false, nil
		}
		if indexPart == len(parts)-1 {
			return entry, true, nil
		}
		if entry.Mode != filemode.Dir {
			return nil, false, fmt.Errorf("%w: remote path component %s has mode %s", errUnsafeGitAuthPath, part, entry.Mode)
		}
		next, errNext := current.Tree(part)
		if errNext != nil {
			return nil, false, fmt.Errorf("git token store: read remote auth directory %s: %w", part, errNext)
		}
		current = next
	}
	return nil, false, nil
}

func isGitRegularBlobMode(mode filemode.FileMode) bool {
	return mode.IsRegular() || mode == filemode.Executable
}

func validateGitAuthFilesystemPath(repoDir, target string, allowMissing, wantDirectory bool) error {
	repoDir = filepath.Clean(repoDir)
	target = filepath.Clean(target)
	if repoDir == "." || target == "." || !filepath.IsAbs(repoDir) || !filepath.IsAbs(target) {
		return fmt.Errorf("%w: repository and auth paths must be absolute", errUnsafeGitAuthPath)
	}
	rel, errRel := filepath.Rel(repoDir, target)
	if errRel != nil {
		return fmt.Errorf("%w: resolve %s against repository: %v", errUnsafeGitAuthPath, target, errRel)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
		return fmt.Errorf("%w: %s is outside repository %s", errUnsafeGitAuthPath, target, repoDir)
	}

	components := []string{repoDir}
	if rel != "." {
		current := repoDir
		for _, component := range strings.Split(rel, string(os.PathSeparator)) {
			current = filepath.Join(current, component)
			components = append(components, current)
		}
	}
	for index, component := range components {
		info, errInfo := os.Lstat(component)
		if errInfo != nil {
			if allowMissing && errors.Is(errInfo, fs.ErrNotExist) {
				return nil
			}
			return fmt.Errorf("git token store: inspect auth path component %s: %w", component, errInfo)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: %s is a symbolic link", errUnsafeGitAuthPath, component)
		}
		leaf := index == len(components)-1
		if !leaf || wantDirectory {
			if !info.IsDir() {
				return fmt.Errorf("%w: %s is not a directory", errUnsafeGitAuthPath, component)
			}
			continue
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: %s is not a regular file", errUnsafeGitAuthPath, component)
		}
	}
	return nil
}

func validateGitAuthDirectoryTree(repoDir, authDir string, allowMissing bool) error {
	if errValidate := validateGitAuthFilesystemPath(repoDir, authDir, allowMissing, true); errValidate != nil {
		return errValidate
	}
	errWalk := filepath.WalkDir(authDir, func(path string, entry fs.DirEntry, errWalk error) error {
		if errWalk != nil {
			return errWalk
		}
		info, errInfo := entry.Info()
		if errInfo != nil {
			return errInfo
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: %s is a symbolic link", errUnsafeGitAuthPath, path)
		}
		if entry.IsDir() || info.Mode().IsRegular() {
			return nil
		}
		return fmt.Errorf("%w: %s is not a regular file", errUnsafeGitAuthPath, path)
	})
	if allowMissing && errors.Is(errWalk, fs.ErrNotExist) {
		return nil
	}
	return errWalk
}

func rejectTrackedGitAuthLockFiles(repoDir, authDir string) error {
	if _, errIndexFile := os.Stat(filepath.Join(repoDir, ".git", "index")); errors.Is(errIndexFile, fs.ErrNotExist) {
		return nil
	} else if errIndexFile != nil {
		return fmt.Errorf("git token store: inspect repository index: %w", errIndexFile)
	}
	repo, errRepo := git.PlainOpen(repoDir)
	if errRepo != nil {
		return fmt.Errorf("git token store: open repository for auth lock validation: %w", errRepo)
	}
	idx, errIndex := repo.Storer.Index()
	if errIndex != nil {
		return fmt.Errorf("git token store: load repository index for auth lock validation: %w", errIndex)
	}
	authRelative, errRelative := filepath.Rel(repoDir, authDir)
	if errRelative != nil || authRelative == "." || authRelative == ".." || strings.HasPrefix(authRelative, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: auth directory is outside repository", errUnsafeGitAuthPath)
	}
	for _, entry := range idx.Entries {
		entryPath := filepath.Clean(filepath.FromSlash(entry.Name))
		relativePath, errRel := filepath.Rel(authRelative, entryPath)
		if errRel != nil || relativePath == "." || relativePath == ".." || strings.HasPrefix(relativePath, ".."+string(filepath.Separator)) {
			continue
		}
		if errReserved := rejectReservedAuthLockPath(relativePath); errReserved != nil {
			return fmt.Errorf("%w: tracked auth lock path %s", errUnsafeGitAuthPath, entry.Name)
		}
	}
	return nil
}

func (s *GitTokenStore) readAuthFile(path, baseDir string) (*cliproxyauth.Auth, error) {
	unlockPath := authfileguard.Lock(path)
	defer unlockPath()
	repoDir := s.repoDirSnapshot()
	if repoDir == "" {
		repoDir = filepath.Dir(filepath.Clean(baseDir))
	}
	if _, errTarget := authFileNameAtBaseDir(baseDir, path); errTarget != nil {
		return nil, fmt.Errorf("%w: %v", errUnsafeGitAuthPath, errTarget)
	}
	if errValidate := validateGitAuthFilesystemPath(repoDir, baseDir, false, true); errValidate != nil {
		return nil, errValidate
	}
	if errValidate := validateGitAuthFilesystemPath(repoDir, path, false, false); errValidate != nil {
		return nil, errValidate
	}
	data, info, err := readGitAuthFileSnapshot(path)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, nil
	}
	if cliproxyauth.IsRetiredGeminiCLIAuthFileData(data) {
		authfileguard.MarkRetired(path)
	}
	metadata := make(map[string]any)
	if err = json.Unmarshal(data, &metadata); err != nil {
		return nil, fmt.Errorf("unmarshal auth json: %w", err)
	}
	if errWeight := credentialweight.ValidateMetadataJSON(data); errWeight != nil {
		return nil, errWeight
	}
	provider, _ := metadata["type"].(string)
	if provider == "" {
		provider = "unknown"
	}
	id := s.idFor(path, baseDir)
	disabled, _ := metadata["disabled"].(bool)
	status := cliproxyauth.StatusActive
	if disabled {
		status = cliproxyauth.StatusDisabled
	}
	auth := &cliproxyauth.Auth{
		ID:               id,
		Provider:         provider,
		FileName:         id,
		Label:            s.labelFor(metadata),
		Status:           status,
		Disabled:         disabled,
		Attributes:       map[string]string{"path": path},
		Metadata:         metadata,
		CreatedAt:        info.ModTime(),
		UpdatedAt:        info.ModTime(),
		LastRefreshedAt:  time.Time{},
		NextRefreshAfter: time.Time{},
	}
	cliproxyauth.ApplyLifecycleRuntimeState(auth)
	cliproxyauth.ApplyFileBackedGeminiAPIKey(auth)
	if strings.EqualFold(strings.TrimSpace(provider), "codex") {
		if planType := internalcodex.EffectivePlanType(metadata); planType != "" {
			auth.Attributes["plan_type"] = planType
		}
	}
	if errHash := cliproxyauth.SetCanonicalSourceHashAttribute(auth); errHash != nil {
		return nil, fmt.Errorf("canonicalize auth metadata: %w", errHash)
	}
	if email, ok := metadata["email"].(string); ok && email != "" {
		auth.Attributes["email"] = email
	}
	cliproxyauth.ApplyCustomHeadersFromMetadata(auth)
	return auth, nil
}

func readGitAuthFileSnapshot(path string) ([]byte, fs.FileInfo, error) {
	before, errBefore := os.Lstat(path)
	if errBefore != nil {
		return nil, nil, fmt.Errorf("stat file: %w", errBefore)
	}
	if before.Mode()&os.ModeSymlink != 0 || !before.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%w: auth path is not a regular file", errUnsafeGitAuthPath)
	}
	file, errOpen := os.Open(path)
	if errOpen != nil {
		return nil, nil, fmt.Errorf("open file: %w", errOpen)
	}
	defer func() {
		if errClose := file.Close(); errClose != nil {
			log.WithError(errClose).Error("git token store: close auth file failed")
		}
	}()
	opened, errOpened := file.Stat()
	after, errAfter := os.Lstat(path)
	if errOpened != nil || errAfter != nil || after.Mode()&os.ModeSymlink != 0 || !after.Mode().IsRegular() ||
		!os.SameFile(before, opened) || !os.SameFile(after, opened) {
		return nil, nil, errors.Join(errOpened, errAfter, fmt.Errorf("%w: auth path changed while opening", errUnsafeGitAuthPath))
	}
	data, errRead := io.ReadAll(file)
	if errRead != nil {
		return nil, nil, fmt.Errorf("read file: %w", errRead)
	}
	opened, errOpened = authfileguard.HardenChatGPTWebCredentialFile(file, opened, data)
	if errOpened != nil {
		return nil, nil, errOpened
	}
	return data, opened, nil
}

func (s *GitTokenStore) idFor(path, baseDir string) string {
	if baseDir == "" {
		return path
	}
	rel, err := filepath.Rel(baseDir, path)
	if err != nil {
		return path
	}
	return rel
}

func (s *GitTokenStore) resolveAuthPath(auth *cliproxyauth.Auth) (string, error) {
	if auth == nil {
		return "", fmt.Errorf("auth filestore: auth is nil")
	}
	if auth.Attributes != nil {
		if p := strings.TrimSpace(auth.Attributes["path"]); p != "" {
			return p, nil
		}
	}
	if fileName := strings.TrimSpace(auth.FileName); fileName != "" {
		if filepath.IsAbs(fileName) {
			return fileName, nil
		}
		if dir := s.baseDirSnapshot(); dir != "" {
			return filepath.Join(dir, fileName), nil
		}
		return fileName, nil
	}
	if auth.ID == "" {
		return "", fmt.Errorf("auth filestore: missing id")
	}
	if filepath.IsAbs(auth.ID) {
		return auth.ID, nil
	}
	dir := s.baseDirSnapshot()
	if dir == "" {
		return "", fmt.Errorf("auth filestore: directory not configured")
	}
	return filepath.Join(dir, auth.ID), nil
}

func (s *GitTokenStore) labelFor(metadata map[string]any) string {
	if metadata == nil {
		return ""
	}
	if v, ok := metadata["label"].(string); ok && v != "" {
		return v
	}
	if v, ok := metadata["email"].(string); ok && v != "" {
		return v
	}
	if project, ok := metadata["project_id"].(string); ok && project != "" {
		return project
	}
	return ""
}

func (s *GitTokenStore) baseDirSnapshot() string {
	s.dirLock.RLock()
	defer s.dirLock.RUnlock()
	return s.baseDir
}

func (s *GitTokenStore) repoDirSnapshot() string {
	s.dirLock.RLock()
	defer s.dirLock.RUnlock()
	return s.repoDir
}

func (s *GitTokenStore) gitClientOptions() []client.Option {
	options := []client.Option{client.WithLoader(gitStoreFileLoader{})}
	if s.username == "" && s.password == "" {
		return options
	}
	user := s.username
	if user == "" {
		user = "git"
	}
	return append(options, client.WithHTTPAuth(&http.BasicAuth{Username: user, Password: s.password}))
}

func (s *GitTokenStore) relativeToRepo(path string) (string, error) {
	repoDir := s.repoDirSnapshot()
	if repoDir == "" {
		return "", fmt.Errorf("git token store: repository path not configured")
	}
	absRepo := repoDir
	if abs, err := filepath.Abs(repoDir); err == nil {
		absRepo = abs
	}
	cleanPath := path
	if abs, err := filepath.Abs(path); err == nil {
		cleanPath = abs
	}
	rel, err := filepath.Rel(absRepo, cleanPath)
	if err != nil {
		return "", fmt.Errorf("git token store: relative path: %w", err)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("git token store: path outside repository")
	}
	return rel, nil
}

func (s *GitTokenStore) checkoutConfiguredBranch(ctx context.Context, repo *git.Repository, worktree *git.Worktree, clientOptions []client.Option) error {
	branchRefName := plumbing.NewBranchReferenceName(s.branch)
	headRef, errHead := repo.Head()
	switch {
	case errHead == nil && headRef.Name() == branchRefName:
		return nil
	case errHead != nil && !errors.Is(errHead, plumbing.ErrReferenceNotFound):
		return fmt.Errorf("git token store: get head: %w", errHead)
	}

	if err := worktree.Checkout(&git.CheckoutOptions{Branch: branchRefName}); err == nil {
		return nil
	} else if _, errRef := repo.Reference(branchRefName, true); errRef == nil {
		return fmt.Errorf("git token store: checkout branch %s: %w", s.branch, err)
	} else if !errors.Is(errRef, plumbing.ErrReferenceNotFound) {
		return fmt.Errorf("git token store: inspect branch %s: %w", s.branch, errRef)
	} else if err := s.checkoutConfiguredRemoteTrackingBranch(ctx, repo, worktree, branchRefName, clientOptions); err != nil {
		return fmt.Errorf("git token store: checkout branch %s: %w", s.branch, err)
	}

	return nil
}

func (s *GitTokenStore) checkoutConfiguredRemoteTrackingBranch(ctx context.Context, repo *git.Repository, worktree *git.Worktree, branchRefName plumbing.ReferenceName, clientOptions []client.Option) error {
	remoteRefName := plumbing.ReferenceName("refs/remotes/origin/" + s.branch)
	remoteRef, err := repo.Reference(remoteRefName, true)
	if errors.Is(err, plumbing.ErrReferenceNotFound) {
		if errSync := syncRemoteReferences(ctx, repo, clientOptions); errSync != nil {
			return fmt.Errorf("sync remote refs: %w", errSync)
		}
		remoteRef, err = repo.Reference(remoteRefName, true)
	}
	if err != nil {
		return err
	}
	if err := worktree.Checkout(&git.CheckoutOptions{Branch: branchRefName, Create: true, Hash: remoteRef.Hash()}); err != nil {
		return err
	}

	cfg, err := repo.Config()
	if err != nil {
		return fmt.Errorf("git token store: repo config: %w", err)
	}
	if _, ok := cfg.Branches[s.branch]; !ok {
		cfg.Branches[s.branch] = &config.Branch{Name: s.branch}
	}
	cfg.Branches[s.branch].Remote = "origin"
	cfg.Branches[s.branch].Merge = branchRefName
	if err := repo.SetConfig(cfg); err != nil {
		return fmt.Errorf("git token store: set branch config: %w", err)
	}
	return nil
}

func syncRemoteReferences(ctx context.Context, repo *git.Repository, clientOptions []client.Option) error {
	if err := repo.FetchContext(ctx, &git.FetchOptions{ClientOptions: clientOptions, RemoteName: "origin"}); err != nil && !errors.Is(err, git.NoErrAlreadyUpToDate) {
		return err
	}
	return nil
}

// resolveRemoteDefaultBranch queries the origin remote to determine the remote's default branch
// (the target of HEAD) and returns the corresponding local branch reference name (e.g. refs/heads/master).
func resolveRemoteDefaultBranch(ctx context.Context, repo *git.Repository, clientOptions []client.Option) (resolvedRemoteBranch, error) {
	if err := syncRemoteReferences(ctx, repo, clientOptions); err != nil {
		return resolvedRemoteBranch{}, fmt.Errorf("resolve remote default: sync remote refs: %w", err)
	}
	remote, err := repo.Remote("origin")
	if err != nil {
		return resolvedRemoteBranch{}, fmt.Errorf("resolve remote default: get remote: %w", err)
	}
	refs, err := remote.ListContext(ctx, &git.ListOptions{ClientOptions: clientOptions})
	if err != nil {
		if resolved, ok := resolveRemoteDefaultBranchFromLocal(repo); ok {
			return resolved, nil
		}
		return resolvedRemoteBranch{}, fmt.Errorf("resolve remote default: list remote refs: %w", err)
	}
	for _, r := range refs {
		if r.Name() == plumbing.HEAD {
			if r.Type() == plumbing.SymbolicReference {
				if target, ok := normalizeRemoteBranchReference(r.Target()); ok {
					return resolvedRemoteBranch{name: target}, nil
				}
			}
			s := r.String()
			if idx := strings.Index(s, "->"); idx != -1 {
				if target, ok := normalizeRemoteBranchReference(plumbing.ReferenceName(strings.TrimSpace(s[idx+2:]))); ok {
					return resolvedRemoteBranch{name: target}, nil
				}
			}
		}
	}
	if resolved, ok := resolveRemoteDefaultBranchFromLocal(repo); ok {
		return resolved, nil
	}
	for _, r := range refs {
		if normalized, ok := normalizeRemoteBranchReference(r.Name()); ok {
			return resolvedRemoteBranch{name: normalized, hash: r.Hash()}, nil
		}
	}
	return resolvedRemoteBranch{}, fmt.Errorf("resolve remote default: remote default branch not found")
}

func resolveRemoteDefaultBranchFromLocal(repo *git.Repository) (resolvedRemoteBranch, bool) {
	ref, err := repo.Reference(plumbing.ReferenceName("refs/remotes/origin/HEAD"), true)
	if err != nil || ref.Type() != plumbing.SymbolicReference {
		return resolvedRemoteBranch{}, false
	}
	target, ok := normalizeRemoteBranchReference(ref.Target())
	if !ok {
		return resolvedRemoteBranch{}, false
	}
	return resolvedRemoteBranch{name: target}, true
}

func normalizeRemoteBranchReference(name plumbing.ReferenceName) (plumbing.ReferenceName, bool) {
	switch {
	case strings.HasPrefix(name.String(), "refs/heads/"):
		return name, true
	case strings.HasPrefix(name.String(), "refs/remotes/origin/"):
		return plumbing.NewBranchReferenceName(strings.TrimPrefix(name.String(), "refs/remotes/origin/")), true
	default:
		return "", false
	}
}

func shouldFallbackToCurrentBranch(repo *git.Repository, err error) bool {
	if !errors.Is(err, transport.ErrAuthenticationRequired) && !errors.Is(err, transport.ErrEmptyRemoteRepository) {
		return false
	}
	_, headErr := repo.Head()
	return headErr == nil
}

// checkoutRemoteDefaultBranch ensures the working tree is checked out to the remote's default branch
// (the branch target of origin/HEAD). If the local branch does not exist it will be created to track
// the remote branch.
func checkoutRemoteDefaultBranch(ctx context.Context, repo *git.Repository, worktree *git.Worktree, clientOptions []client.Option) error {
	resolved, err := resolveRemoteDefaultBranch(ctx, repo, clientOptions)
	if err != nil {
		return err
	}
	branchRefName := resolved.name
	// If HEAD already points to the desired branch, nothing to do.
	headRef, errHead := repo.Head()
	if errHead == nil && headRef.Name() == branchRefName {
		return nil
	}
	// If local branch exists, attempt a checkout
	if _, err := repo.Reference(branchRefName, true); err == nil {
		if err := worktree.Checkout(&git.CheckoutOptions{Branch: branchRefName}); err != nil {
			return fmt.Errorf("checkout branch %s: %w", branchRefName.String(), err)
		}
		return nil
	}
	// Try to find the corresponding remote tracking ref (refs/remotes/origin/<name>)
	branchShort := strings.TrimPrefix(branchRefName.String(), "refs/heads/")
	remoteRefName := plumbing.ReferenceName("refs/remotes/origin/" + branchShort)
	hash := resolved.hash
	if remoteRef, err := repo.Reference(remoteRefName, true); err == nil {
		hash = remoteRef.Hash()
	} else if err != nil && !errors.Is(err, plumbing.ErrReferenceNotFound) {
		return fmt.Errorf("checkout remote default: remote ref %s: %w", remoteRefName.String(), err)
	}
	if hash == plumbing.ZeroHash {
		return fmt.Errorf("checkout remote default: remote ref %s not found", remoteRefName.String())
	}
	if err := worktree.Checkout(&git.CheckoutOptions{Branch: branchRefName, Create: true, Hash: hash}); err != nil {
		return fmt.Errorf("checkout create branch %s: %w", branchRefName.String(), err)
	}
	cfg, err := repo.Config()
	if err != nil {
		return fmt.Errorf("git token store: repo config: %w", err)
	}
	if _, ok := cfg.Branches[branchShort]; !ok {
		cfg.Branches[branchShort] = &config.Branch{Name: branchShort}
	}
	cfg.Branches[branchShort].Remote = "origin"
	cfg.Branches[branchShort].Merge = branchRefName
	if err := repo.SetConfig(cfg); err != nil {
		return fmt.Errorf("git token store: set branch config: %w", err)
	}
	return nil
}

func (s *GitTokenStore) remoteBranchPreconditionLocked(ctx context.Context) (gitRemotePrecondition, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return gitRemotePrecondition{}, errContext
	}
	repoDir := s.repoDirSnapshot()
	if repoDir == "" {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: repository path not configured")
	}
	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: open repo for remote check: %w", err)
	}
	branch := plumbing.ReferenceName("")
	if s.branch != "" {
		branch = plumbing.NewBranchReferenceName(s.branch)
	} else {
		head, errHead := repo.Reference(plumbing.HEAD, false)
		if errHead != nil {
			return gitRemotePrecondition{}, fmt.Errorf("git token store: resolve target branch: %w", errHead)
		}
		if head.Type() == plumbing.SymbolicReference {
			branch = head.Target()
		} else {
			branch = head.Name()
		}
	}
	if !branch.IsBranch() {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: target reference %s is not a branch", branch)
	}
	state := gitRemotePrecondition{branch: branch}
	remote, errRemote := repo.Remote("origin")
	if errRemote != nil {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: open origin for remote check: %w", errRemote)
	}
	if err := s.checkGitOrigin(remote); err != nil {
		return gitRemotePrecondition{}, err
	}
	refs, errList := remote.ListContext(ctx, &git.ListOptions{ClientOptions: s.gitClientOptions()})
	if errList != nil {
		if errors.Is(errList, transport.ErrEmptyRemoteRepository) {
			return state, nil
		}
		return gitRemotePrecondition{}, fmt.Errorf("git token store: list origin for remote check: %w", errList)
	}
	found := false
	for _, ref := range refs {
		if ref != nil && ref.Name() == branch {
			found = true
			break
		}
	}
	if !found {
		return state, nil
	}

	remoteRef := plumbing.ReferenceName("refs/remotes/origin/" + strings.TrimPrefix(branch.String(), "refs/heads/"))
	refSpec := config.RefSpec("+" + branch.String() + ":" + remoteRef.String())
	errFetch := repo.FetchContext(ctx, &git.FetchOptions{
		ClientOptions: s.gitClientOptions(),
		RemoteName:    "origin",
		RefSpecs:      []config.RefSpec{refSpec},
		Force:         true,
		Tags:          plumbing.NoTags,
	})
	if errFetch != nil && !errors.Is(errFetch, git.NoErrAlreadyUpToDate) {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: fetch target branch %s: %w", branch, errFetch)
	}
	fetched, errReference := repo.Reference(remoteRef, true)
	if errReference != nil {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: resolve fetched target branch %s: %w", branch, errReference)
	}
	if fetched.Hash() == plumbing.ZeroHash {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: fetched target branch %s has no commit", branch)
	}
	state.hash = fetched.Hash()
	state.exists = true
	return state, nil
}

func captureGitLocalHead(repoDir string) (gitLocalHeadSnapshot, error) {
	repo, errOpen := git.PlainOpen(repoDir)
	if errOpen != nil {
		return gitLocalHeadSnapshot{}, fmt.Errorf("git token store: open repo before save: %w", errOpen)
	}
	head, errHead := repo.Head()
	if errors.Is(errHead, plumbing.ErrReferenceNotFound) {
		return gitLocalHeadSnapshot{}, nil
	}
	if errHead != nil {
		return gitLocalHeadSnapshot{}, fmt.Errorf("git token store: resolve local head before save: %w", errHead)
	}
	return gitLocalHeadSnapshot{name: head.Name(), hash: head.Hash(), exists: true}, nil
}

func gitCommitIsAncestor(repoDir string, ancestorHash, descendantHash plumbing.Hash) (bool, error) {
	repo, errOpen := git.PlainOpen(repoDir)
	if errOpen != nil {
		return false, fmt.Errorf("git token store: open repo for commit ancestry: %w", errOpen)
	}
	ancestor, errAncestor := repo.CommitObject(ancestorHash)
	if errAncestor != nil {
		return false, fmt.Errorf("git token store: resolve written commit: %w", errAncestor)
	}
	descendant, errDescendant := repo.CommitObject(descendantHash)
	if errDescendant != nil {
		return false, fmt.Errorf("git token store: resolve remote commit: %w", errDescendant)
	}
	isAncestor, errCheck := ancestor.IsAncestor(descendant)
	if errCheck != nil {
		return false, fmt.Errorf("git token store: inspect remote commit ancestry: %w", errCheck)
	}
	return isAncestor, nil
}

func (s *GitTokenStore) resetGitWorkspaceAfterFailedSaveLocked(remote gitRemotePrecondition, local gitLocalHeadSnapshot, relPaths ...string) error {
	repo, errOpen := git.PlainOpen(s.repoDirSnapshot())
	if errOpen != nil {
		return fmt.Errorf("open repo: %w", errOpen)
	}
	worktree, errWorktree := repo.Worktree()
	if errWorktree != nil {
		return fmt.Errorf("open worktree: %w", errWorktree)
	}

	targetName := remote.branch
	targetHash := remote.hash
	targetExists := remote.exists
	if !targetExists && local.exists {
		targetName = local.name
		targetHash = local.hash
		targetExists = true
	}
	if targetExists {
		if errReference := repo.Storer.SetReference(plumbing.NewHashReference(targetName, targetHash)); errReference != nil {
			return fmt.Errorf("restore branch reference: %w", errReference)
		}
		if errReset := worktree.Reset(&git.ResetOptions{Commit: targetHash, Mode: git.MixedReset}); errReset != nil {
			return fmt.Errorf("reset index: %w", errReset)
		}
		return nil
	}

	if targetName != "" {
		if errRemove := repo.Storer.RemoveReference(targetName); errRemove != nil && !errors.Is(errRemove, plumbing.ErrReferenceNotFound) {
			return fmt.Errorf("remove failed branch reference: %w", errRemove)
		}
	}
	idx, errIndex := repo.Storer.Index()
	if errIndex != nil {
		return fmt.Errorf("load index: %w", errIndex)
	}
	for _, relPath := range relPaths {
		if _, errRemove := idx.Remove(relPath); errRemove != nil && !errors.Is(errRemove, index.ErrEntryNotFound) {
			return fmt.Errorf("remove %s from index: %w", relPath, errRemove)
		}
	}
	idx.Cache = nil
	if errStore := repo.Storer.SetIndex(idx); errStore != nil {
		return fmt.Errorf("store restored index: %w", errStore)
	}
	return nil
}

func wrapOptionalError(message string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", message, err)
}

func (s *GitTokenStore) commitAndPushLocked(ctx context.Context, message string, relPaths ...string) error {
	remoteState, errRemote := s.remoteBranchPreconditionLocked(ctx)
	if errRemote != nil {
		return errRemote
	}
	return s.commitAndPushAgainstRemoteLocked(ctx, message, remoteState, relPaths...)
}

func (s *GitTokenStore) commitAndPushAgainstRemoteLocked(ctx context.Context, message string, remoteState gitRemotePrecondition, relPaths ...string) error {
	return s.commitAndPushAgainstRemoteWithSnapshotsLocked(ctx, message, remoteState, nil, relPaths...)
}

func (s *GitTokenStore) commitAndPushAgainstRemoteWithSnapshotsLocked(ctx context.Context, message string, remoteState gitRemotePrecondition, snapshots map[string]authFileSnapshot, relPaths ...string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	repoDir := s.repoDirSnapshot()
	if repoDir == "" {
		return fmt.Errorf("git token store: repository path not configured")
	}
	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		return fmt.Errorf("git token store: open repo: %w", err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		return fmt.Errorf("git token store: worktree: %w", err)
	}
	if remoteState.exists {
		head, errHead := repo.Head()
		if errHead != nil {
			return fmt.Errorf("git token store: resolve local branch before remote reset: %w", errHead)
		}
		if head.Name() != remoteState.branch {
			return fmt.Errorf("git token store: local branch %s does not match target branch %s", head.Name(), remoteState.branch)
		}
		if errReset := worktree.Reset(&git.ResetOptions{Commit: remoteState.hash, Mode: git.MixedReset}); errReset != nil {
			return fmt.Errorf("git token store: reset index to checked remote %s: %w", remoteState.hash, errReset)
		}
	}
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	added := false
	hasExistingSnapshot := false
	if snapshots != nil {
		// Stage captured bytes directly so a later working-tree change cannot replace validated content.
		idx, errIndex := repo.Storer.Index()
		if errIndex != nil {
			return fmt.Errorf("git token store: load index for auth snapshots: %w", errIndex)
		}
		for _, rel := range relPaths {
			if strings.TrimSpace(rel) == "" {
				continue
			}
			snapshot, ok := snapshots[rel]
			if !ok {
				return fmt.Errorf("git token store: missing immutable snapshot for %s", rel)
			}
			if !snapshot.exists {
				if _, errRemove := idx.Remove(rel); errRemove != nil && !errors.Is(errRemove, index.ErrEntryNotFound) {
					return fmt.Errorf("git token store: remove %s from index: %w", rel, errRemove)
				}
				added = true
				continue
			}
			hasExistingSnapshot = true

			blob := &plumbing.MemoryObject{}
			blob.SetType(plumbing.BlobObject)
			if _, errWrite := blob.Write(snapshot.data); errWrite != nil {
				return fmt.Errorf("git token store: encode auth snapshot %s: %w", rel, errWrite)
			}
			hash, errStore := repo.Storer.SetEncodedObject(blob)
			if errStore != nil {
				return fmt.Errorf("git token store: store auth snapshot %s: %w", rel, errStore)
			}
			entry, errEntry := idx.Entry(rel)
			if errors.Is(errEntry, index.ErrEntryNotFound) {
				entry, errEntry = idx.Add(rel)
				if errEntry != nil {
					return fmt.Errorf("git token store: add auth snapshot %s to index: %w", rel, errEntry)
				}
			} else if errEntry != nil {
				return fmt.Errorf("git token store: find auth snapshot %s in index: %w", rel, errEntry)
			}
			entry.Hash = hash
			entry.Size = uint32(len(snapshot.data))
			entry.Mode = filemode.Regular
			added = true
		}
		idx.Cache = nil
		if added {
			if errIndex := repo.Storer.SetIndex(idx); errIndex != nil {
				return fmt.Errorf("git token store: store auth snapshot index: %w", errIndex)
			}
		}
	} else {
		for _, rel := range relPaths {
			if strings.TrimSpace(rel) == "" {
				continue
			}
			if _, err = worktree.Add(rel); err != nil {
				if errors.Is(err, os.ErrNotExist) {
					if _, errRemove := worktree.Remove(rel); errRemove != nil && !errors.Is(errRemove, os.ErrNotExist) {
						return fmt.Errorf("git token store: remove %s: %w", rel, errRemove)
					}
				} else {
					return fmt.Errorf("git token store: add %s: %w", rel, err)
				}
			}
			added = true
		}
	}
	if !added {
		return nil
	}
	publishExistingHead := !remoteState.exists && (snapshots == nil || hasExistingSnapshot)
	if snapshots == nil {
		status, errStatus := gitStoreWorktreeStatus(worktree)
		if errStatus != nil {
			return fmt.Errorf("git token store: status: %w", errStatus)
		}
		if status.IsClean() && !publishExistingHead {
			return nil
		}
	}
	if strings.TrimSpace(message) == "" {
		message = "Update auth store"
	}
	message = gitCommitMessageWithReceipt(message)
	signature := &object.Signature{
		Name:  "CLIProxyAPI",
		Email: "cliproxy@local",
		When:  time.Now(),
	}
	commitHash, err := worktree.Commit(message, &git.CommitOptions{
		Author: signature,
		// Config publication can deliberately advance a lease on rollback.
		// Unchanged, confirmed configurations never enter this function.
		AllowEmptyCommits: snapshots != nil && len(relPaths) == 1 && relPaths[0] == gitConfigPath,
	})
	if err != nil {
		if errors.Is(err, git.ErrEmptyCommit) {
			if !publishExistingHead {
				return nil
			}
		} else {
			return fmt.Errorf("git token store: commit: %w", err)
		}
	}
	headRef, errHead := repo.Head()
	if errHead != nil {
		return fmt.Errorf("git token store: get head: %w", errHead)
	}
	if headRef.Name() != remoteState.branch {
		return fmt.Errorf("git token store: committed branch %s does not match target branch %s", headRef.Name(), remoteState.branch)
	}
	sourceHash := commitHash
	if err != nil {
		sourceHash = headRef.Hash()
	}
	if errRewrite := s.rewriteHeadAsSingleCommit(repo, headRef.Name(), sourceHash, message, signature); errRewrite != nil {
		return errRewrite
	}
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	pushHead, errPushHead := repo.Head()
	if errPushHead != nil {
		return fmt.Errorf("git token store: get candidate head before push: %w", errPushHead)
	}
	if pushHead.Name() != remoteState.branch {
		return fmt.Errorf("git token store: candidate branch %s does not match target branch %s", pushHead.Name(), remoteState.branch)
	}
	pushOpts := &git.PushOptions{
		RemoteURL:     s.remote,
		ClientOptions: append(s.gitClientOptions(), client.WithLoader(gitStoreFileLoader{ctx: ctx, expected: remoteState})),
		RefSpecs:      []config.RefSpec{config.RefSpec(remoteState.branch.String() + ":" + remoteState.branch.String())},
	}
	if remoteState.exists {
		pushOpts.ForceWithLease = &git.ForceWithLease{
			RefName: remoteState.branch,
			Hash:    remoteState.hash,
		}
	}
	observer, _ := ctx.Value(gitPushAttemptObserverContextKey{}).(*gitPushAttemptObserver)
	var pushStarted time.Time
	observePushStart := func() {
		pushStarted = time.Now()
		if observer != nil {
			observer.attempted = true
		}
	}
	switch {
	case s.pushRepoContext != nil:
		observePushStart()
		err = s.pushRepoContext(ctx, repo, pushOpts)
	case s.pushRepo != nil:
		if errContext := ctx.Err(); errContext != nil {
			return errContext
		}
		observePushStart()
		err = s.pushRepo(repo, pushOpts)
	default:
		observePushStart()
		err = repo.PushContext(ctx, pushOpts)
	}
	if observer != nil && !pushStarted.IsZero() {
		observer.duration += time.Since(pushStarted)
	}
	if err != nil {
		if errors.Is(err, git.NoErrAlreadyUpToDate) {
			s.maybeRunGC(repo)
			return nil
		}
		return &gitPushAttemptError{
			branch:   pushHead.Name(),
			hash:     pushHead.Hash(),
			rejected: isGitPushDefinitelyRejected(err),
			err:      fmt.Errorf("git token store: push: %w", err),
		}
	}
	s.maybeRunGC(repo)
	return nil
}

func gitCommitMessageWithReceipt(message string) string {
	return strings.TrimSpace(message) + "\n\nCLIProxy-Write-ID: " + uuid.NewString()
}

// rewriteHeadAsSingleCommit rewrites the current branch tip to a single-parentless commit and leaves history squashed.
func (s *GitTokenStore) rewriteHeadAsSingleCommit(repo *git.Repository, branch plumbing.ReferenceName, commitHash plumbing.Hash, message string, signature *object.Signature) error {
	commitObj, err := repo.CommitObject(commitHash)
	if err != nil {
		return fmt.Errorf("git token store: inspect head commit: %w", err)
	}
	squashed := &object.Commit{
		Author:       *signature,
		Committer:    *signature,
		Message:      message,
		TreeHash:     commitObj.TreeHash,
		ParentHashes: nil,
		Encoding:     commitObj.Encoding,
		ExtraHeaders: commitObj.ExtraHeaders,
	}
	mem := &plumbing.MemoryObject{}
	mem.SetType(plumbing.CommitObject)
	if err := squashed.Encode(mem); err != nil {
		return fmt.Errorf("git token store: encode squashed commit: %w", err)
	}
	newHash, err := repo.Storer.SetEncodedObject(mem)
	if err != nil {
		return fmt.Errorf("git token store: write squashed commit: %w", err)
	}
	if err := repo.Storer.SetReference(plumbing.NewHashReference(branch, newHash)); err != nil {
		return fmt.Errorf("git token store: update branch reference: %w", err)
	}
	return nil
}

func (s *GitTokenStore) maybeRunGC(repo *git.Repository) {
	now := time.Now()
	if now.Sub(s.lastGC) < gcInterval {
		return
	}
	s.lastGC = now

	pruneOpts := git.PruneOptions{
		OnlyObjectsOlderThan: now,
		Handler:              repo.DeleteObject,
	}
	if err := repo.Prune(pruneOpts); err != nil && !errors.Is(err, git.ErrLooseObjectsNotSupported) {
		return
	}
	_ = repo.RepackObjects(&git.RepackConfig{})
}

func ensureEmptyFile(path string) error {
	if _, err := os.Stat(path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return os.WriteFile(path, []byte{}, 0o600)
		}
		return err
	}
	return nil
}

func writeAuthFileAtomically(path string, data []byte) error {
	return writeAuthFileAtomicallyForSnapshot(path, data, nil)
}

func writeAuthFileAtomicallyForSnapshot(path string, data []byte, expected *authFileSnapshot) error {
	_, err := writeAuthFileAtomicallyForSnapshotWithReceipt(path, data, expected)
	return err
}

func writeAuthFileAtomicallyForSnapshotWithReceipt(path string, data []byte, expected *authFileSnapshot) (authFileSnapshot, error) {
	root, errRoot := os.OpenRoot(filepath.Dir(path))
	if errRoot != nil {
		return authFileSnapshot{}, fmt.Errorf("auth filestore: open auth directory failed: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("git token store: close auth directory after write")
		}
	}()
	installed, errWrite := writeAuthFileAtomicallyAtRootWithReceipt(root, filepath.Base(path), data, expected)
	if errWrite != nil {
		return installed, fmt.Errorf("auth filestore: write auth file failed: %w", errWrite)
	}
	return installed, nil
}

func jsonEqual(a, b []byte) bool {
	objA, okA := decodeJSONForComparison(a)
	if !okA {
		return false
	}
	objB, okB := decodeJSONForComparison(b)
	if !okB {
		return false
	}
	return deepEqualJSON(objA, objB)
}

func decodeJSONForComparison(data []byte) (any, bool) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if errDecode := decoder.Decode(&value); errDecode != nil {
		return nil, false
	}
	var trailing any
	if errTrailing := decoder.Decode(&trailing); !errors.Is(errTrailing, io.EOF) {
		return nil, false
	}
	return value, true
}

func deepEqualJSON(a, b any) bool {
	switch valA := a.(type) {
	case map[string]any:
		valB, ok := b.(map[string]any)
		if !ok || len(valA) != len(valB) {
			return false
		}
		for key, subA := range valA {
			subB, ok1 := valB[key]
			if !ok1 || !deepEqualJSON(subA, subB) {
				return false
			}
		}
		return true
	case []any:
		sliceB, ok := b.([]any)
		if !ok || len(valA) != len(sliceB) {
			return false
		}
		for i := range valA {
			if !deepEqualJSON(valA[i], sliceB[i]) {
				return false
			}
		}
		return true
	case json.Number:
		valB, ok := b.(json.Number)
		if !ok {
			return false
		}
		return jsonsemantic.NumbersEqual(valA.String(), valB.String())
	case string:
		valB, ok := b.(string)
		if !ok {
			return false
		}
		return valA == valB
	case bool:
		valB, ok := b.(bool)
		if !ok {
			return false
		}
		return valA == valB
	case nil:
		return b == nil
	default:
		return false
	}
}
