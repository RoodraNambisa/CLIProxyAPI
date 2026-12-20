package auth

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
	"time"

	internalcodex "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialweight"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsonsemantic"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (s *FileTokenStore) resolveDeletePath(id, lexicalBaseDir, resolvedBaseDir string) (string, string, bool, error) {
	path := filepath.FromSlash(id)
	allowOutsideBaseDir := isExplicitOutsideBaseDir(path, lexicalBaseDir, resolvedBaseDir)
	if !filepath.IsAbs(path) {
		if lexicalBaseDir == "" {
			absolutePath, errAbs := filepath.Abs(path)
			if errAbs != nil {
				return "", "", false, fmt.Errorf("auth filestore: resolve delete path: %w", errAbs)
			}
			path = absolutePath
			allowOutsideBaseDir = true
		} else {
			path = filepath.Join(lexicalBaseDir, path)
		}
	}
	resolved, err := s.secureAuthPath(path, allowOutsideBaseDir, lexicalBaseDir, resolvedBaseDir)
	return resolved, resolved, allowOutsideBaseDir, err
}

func (s *FileTokenStore) secureAuthPath(path string, allowOutsideBaseDir bool, lexicalBaseDir, resolvedBaseDir string) (string, error) {
	path, errAbs := filepath.Abs(path)
	if errAbs != nil {
		return "", fmt.Errorf("auth filestore: resolve auth path: %w", errAbs)
	}
	path = filepath.Clean(path)
	if lexicalBaseDir != "" {
		if rel, inside := relativePathWithin(lexicalBaseDir, path); inside {
			path = filepath.Join(resolvedBaseDir, rel)
		}
		if _, inside := relativePathWithin(resolvedBaseDir, path); inside {
			if hasSymlink, errSymlink := pathHasSymlinkBelow(resolvedBaseDir, path); errSymlink != nil {
				return "", fmt.Errorf("auth filestore: inspect auth path: %w", errSymlink)
			} else if hasSymlink {
				return "", fmt.Errorf("auth filestore: refusing symlink auth path")
			}
			return path, nil
		}
		if rel, inside := physicalRelativePathWithin(resolvedBaseDir, path); inside {
			path = filepath.Join(resolvedBaseDir, rel)
			if hasSymlink, errSymlink := pathHasSymlinkBelow(resolvedBaseDir, path); errSymlink != nil {
				return "", fmt.Errorf("auth filestore: inspect auth path: %w", errSymlink)
			} else if hasSymlink {
				return "", fmt.Errorf("auth filestore: refusing symlink auth path")
			}
			return path, nil
		}
		if allowOutsideBaseDir {
			if info, errInfo := os.Lstat(path); errInfo == nil && info.Mode()&os.ModeSymlink != 0 {
				return "", fmt.Errorf("auth filestore: refusing symlink auth path")
			}
			return path, nil
		}
		return "", fmt.Errorf("auth filestore: auth path is outside base dir")
	}
	if info, errInfo := os.Lstat(path); errInfo == nil && info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("auth filestore: refusing symlink auth path")
	}
	return path, nil
}

func isExplicitOutsideBaseDir(path, lexicalBaseDir, resolvedBaseDir string) bool {
	if !filepath.IsAbs(path) {
		return false
	}
	path = filepath.Clean(path)
	if lexicalBaseDir != "" {
		if _, inside := relativePathWithin(lexicalBaseDir, path); inside {
			return false
		}
		if _, inside := relativePathWithin(resolvedBaseDir, path); inside {
			return false
		}
		if _, inside := physicalRelativePathWithin(resolvedBaseDir, path); inside {
			return false
		}
	}
	return true
}

func relativePathWithin(root, path string) (string, bool) {
	rel, errRel := filepath.Rel(root, path)
	if errRel != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", false
	}
	return rel, true
}

func physicalRelativePathWithin(root, path string) (string, bool) {
	rootInfo, errRoot := os.Stat(root)
	if errRoot != nil || !rootInfo.IsDir() {
		return "", false
	}
	current := filepath.Clean(path)
	components := make([]string, 0, 2)
	for {
		info, errInfo := os.Stat(current)
		if errInfo == nil {
			if os.SameFile(rootInfo, info) {
				for left, right := 0, len(components)-1; left < right; left, right = left+1, right-1 {
					components[left], components[right] = components[right], components[left]
				}
				if len(components) == 0 {
					return ".", true
				}
				return filepath.Join(components...), true
			}
		} else if !os.IsNotExist(errInfo) {
			return "", false
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", false
		}
		components = append(components, filepath.Base(current))
		current = parent
	}
}

func pathHasSymlinkBelow(root, path string) (bool, error) {
	rel, inside := relativePathWithin(root, path)
	if !inside {
		return false, fmt.Errorf("path is outside base dir")
	}
	current := root
	for _, part := range strings.Split(rel, string(filepath.Separator)) {
		if part == "" || part == "." {
			continue
		}
		current = filepath.Join(current, part)
		info, errInfo := os.Lstat(current)
		if errInfo != nil {
			if os.IsNotExist(errInfo) {
				return false, nil
			}
			return false, errInfo
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return true, nil
		}
	}
	return false, nil
}

func (s *FileTokenStore) readAuthFile(ctx context.Context, path, baseDir string) (*cliproxyauth.Auth, error) {
	root, errOpen := os.OpenRoot(baseDir)
	if errOpen != nil {
		return nil, fmt.Errorf("open auth root: %w", errOpen)
	}
	defer closeFileTokenRoot(root)
	relativePath, errRel := filepath.Rel(baseDir, path)
	if errRel != nil || relativePath == ".." || strings.HasPrefix(relativePath, ".."+string(filepath.Separator)) {
		return nil, fmt.Errorf("read file: path is outside base dir")
	}
	return s.readAuthFileFromRoot(ctx, root, relativePath, path, baseDir)
}

type fileAuthSnapshot struct {
	data []byte
	info fs.FileInfo
}

func captureFileAuthSnapshot(root *os.Root, relativePath string) (snapshot *fileAuthSnapshot, err error) {
	parentRoot, leaf, closeParent, errParent := openFileTokenParent(root, relativePath)
	if errParent != nil {
		return nil, errParent
	}
	defer closeParent()
	before, errBefore := parentRoot.Lstat(leaf)
	if errBefore != nil {
		return nil, errBefore
	}
	if errValidate := validateFileAuthSnapshotInfo(before); errValidate != nil {
		return nil, errValidate
	}
	file, errOpen := openFileTokenSnapshotFile(parentRoot, leaf)
	if errOpen != nil {
		return nil, errOpen
	}
	defer func() {
		if errClose := file.Close(); errClose != nil {
			err = errors.Join(err, fmt.Errorf("close auth file: %w", errClose))
		}
	}()
	opened, errOpened := file.Stat()
	after, errAfter := parentRoot.Lstat(leaf)
	if errOpened != nil || errAfter != nil {
		return nil, errors.Join(errOpened, errAfter)
	}
	if errValidate := validateFileAuthSnapshotInfo(opened); errValidate != nil {
		return nil, errValidate
	}
	if errValidate := validateFileAuthSnapshotInfo(after); errValidate != nil {
		return nil, errValidate
	}
	if !os.SameFile(before, opened) || !os.SameFile(after, opened) {
		return nil, errors.New("auth filestore: auth path changed while opening")
	}
	data, errRead := io.ReadAll(file)
	if errRead != nil {
		return nil, errRead
	}
	opened, errOpened = authfileguard.HardenChatGPTWebCredentialFile(file, opened, data)
	if errOpened != nil {
		return nil, errOpened
	}
	return &fileAuthSnapshot{data: data, info: opened}, nil
}

func validateFileAuthSnapshotInfo(info fs.FileInfo) error {
	if info == nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return errors.New("auth filestore: auth path is not a regular file")
	}
	return nil
}

func captureLockedFileAuthSnapshot(root *os.Root, relativePath, path string) (*fileAuthSnapshot, error) {
	unlockPath := authfileguard.Lock(path)
	defer unlockPath()
	snapshot, err := captureFileAuthSnapshot(root, relativePath)
	if err != nil {
		return nil, fmt.Errorf("read file: %w", err)
	}
	if cliproxyauth.IsRetiredGeminiCLIAuthFileData(snapshot.data) {
		authfileguard.MarkRetired(path)
	}
	return snapshot, nil
}

func fileAuthSnapshotIsCurrent(root *os.Root, relativePath, path string, snapshot *fileAuthSnapshot) (bool, error) {
	unlockPath := authfileguard.Lock(path)
	defer unlockPath()
	current, err := captureFileAuthSnapshot(root, relativePath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("revalidate auth file: %w", err)
	}
	return os.SameFile(snapshot.info, current.info) && bytes.Equal(snapshot.data, current.data), nil
}

func (s *FileTokenStore) readAuthFileFromRoot(ctx context.Context, root *os.Root, relativePath, path, baseDir string) (*cliproxyauth.Auth, error) {
	snapshot, err := captureLockedFileAuthSnapshot(root, relativePath, path)
	if err != nil {
		return nil, err
	}
	if len(snapshot.data) == 0 {
		return nil, nil
	}
	data := snapshot.data
	if errWeight := credentialweight.ValidateMetadataJSON(data); errWeight != nil {
		return nil, errWeight
	}
	metadata := make(map[string]any)
	if err = json.Unmarshal(data, &metadata); err != nil {
		return nil, fmt.Errorf("unmarshal auth json: %w", err)
	}
	provider, _ := metadata["type"].(string)
	provider = strings.TrimSpace(provider)
	if provider == "" {
		provider = "unknown"
	}
	diskMetadata := make(map[string]any, len(metadata))
	for key, value := range metadata {
		diskMetadata[key] = value
	}
	diskDisabled, _ := diskMetadata["disabled"].(bool)
	diskAuth := &cliproxyauth.Auth{Metadata: diskMetadata, Disabled: diskDisabled}
	diskCanonical, errCanonical := cliproxyauth.CanonicalMetadataBytes(diskAuth)
	if errCanonical != nil {
		return nil, fmt.Errorf("canonicalize auth metadata: %w", errCanonical)
	}
	fetchedProjectID := ""
	revalidateSnapshot := false
	if provider == "antigravity" {
		projectID := ""
		if pid, ok := metadata["project_id"].(string); ok {
			projectID = strings.TrimSpace(pid)
		}
		if projectID == "" {
			accessToken := extractAccessToken(metadata)
			if accessToken != "" {
				revalidateSnapshot = true
				projectIDFromUpstream, errFetch := fetchAntigravityProjectID(ctx, accessToken, http.DefaultClient)
				if errContext := ctx.Err(); errContext != nil {
					return nil, errContext
				}
				if errFetch == nil {
					fetchedProjectID = strings.TrimSpace(projectIDFromUpstream)
				}
			}
		}
	}
	if revalidateSnapshot {
		current, errCurrent := fileAuthSnapshotIsCurrent(root, relativePath, path, snapshot)
		if errCurrent != nil {
			return nil, errCurrent
		}
		if !current {
			return nil, nil
		}
	}
	if fetchedProjectID != "" {
		metadata["project_id"] = fetchedProjectID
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
		CreatedAt:        snapshot.info.ModTime(),
		UpdatedAt:        snapshot.info.ModTime(),
		LastRefreshedAt:  time.Time{},
		NextRefreshAfter: time.Time{},
	}
	cliproxyauth.ApplyFileBackedGeminiAPIKey(auth)
	if strings.EqualFold(strings.TrimSpace(provider), "codex") {
		if planType := internalcodex.EffectivePlanType(metadata); planType != "" {
			auth.Attributes["plan_type"] = planType
		}
	}
	cliproxyauth.SetSourceHashAttribute(auth, diskCanonical)
	if email, ok := metadata["email"].(string); ok && email != "" {
		auth.Attributes["email"] = email
	}
	cliproxyauth.ApplyCustomHeadersFromMetadata(auth)
	return auth, nil
}

func (s *FileTokenStore) idFor(path, baseDir string) string {
	id := path
	if baseDir != "" {
		if rel, errRel := filepath.Rel(baseDir, path); errRel == nil && rel != "" {
			id = rel
		}
	}
	// On Windows, normalize ID casing to avoid duplicate auth entries caused by case-insensitive paths.
	if runtime.GOOS == "windows" {
		id = strings.ToLower(id)
	}
	return id
}

func (s *FileTokenStore) resolveAuthPath(auth *cliproxyauth.Auth, lexicalBaseDir, resolvedBaseDir string) (string, bool, error) {
	if auth == nil {
		return "", false, fmt.Errorf("auth filestore: auth is nil")
	}
	if auth.Attributes != nil {
		if p := strings.TrimSpace(auth.Attributes["path"]); p != "" {
			return p, lexicalBaseDir == "" || isExplicitOutsideBaseDir(p, lexicalBaseDir, resolvedBaseDir), nil
		}
	}
	if fileName := strings.TrimSpace(auth.FileName); fileName != "" {
		if filepath.IsAbs(fileName) {
			return fileName, isExplicitOutsideBaseDir(fileName, lexicalBaseDir, resolvedBaseDir), nil
		}
		if lexicalBaseDir != "" {
			return filepath.Join(lexicalBaseDir, fileName), false, nil
		}
		return fileName, true, nil
	}
	if auth.ID == "" {
		return "", false, fmt.Errorf("auth filestore: missing id")
	}
	if filepath.IsAbs(auth.ID) {
		return auth.ID, isExplicitOutsideBaseDir(auth.ID, lexicalBaseDir, resolvedBaseDir), nil
	}
	if lexicalBaseDir == "" {
		return "", false, fmt.Errorf("auth filestore: directory not configured")
	}
	return filepath.Join(lexicalBaseDir, auth.ID), false, nil
}

func (s *FileTokenStore) labelFor(metadata map[string]any) string {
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

func (s *FileTokenStore) baseDirSnapshot() string {
	s.dirLock.RLock()
	defer s.dirLock.RUnlock()
	return s.baseDir
}

func (s *FileTokenStore) rememberResolvedBaseDir(dir string) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return
	}
	s.dirLock.Lock()
	s.lastResolvedBaseDir = dir
	s.dirLock.Unlock()
}

func (s *FileTokenStore) resolvedBaseDirSnapshot() string {
	s.dirLock.RLock()
	defer s.dirLock.RUnlock()
	return s.lastResolvedBaseDir
}

func extractAccessToken(metadata map[string]any) string {
	if at, ok := metadata["access_token"].(string); ok {
		if v := strings.TrimSpace(at); v != "" {
			return v
		}
	}
	if tokenMap, ok := metadata["token"].(map[string]any); ok {
		if at, ok := tokenMap["access_token"].(string); ok {
			if v := strings.TrimSpace(at); v != "" {
				return v
			}
		}
	}
	return ""
}

// jsonEqual compares two JSON blobs by parsing them into Go objects and deep comparing.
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
