package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/client"
	"github.com/go-git/go-git/v6/plumbing/transport/http"
	internalcodex "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialweight"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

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
