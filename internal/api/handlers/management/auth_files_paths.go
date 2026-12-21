package management

import (
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

func isUnsafeAuthFileName(name string) bool {
	if strings.TrimSpace(name) == "" {
		return true
	}
	if hasWindowsVolumePathShape(name) {
		return true
	}
	if strings.ContainsAny(name, "/\\") {
		return true
	}
	if filepath.VolumeName(name) != "" {
		return true
	}
	return false
}

type authDiskFile struct {
	Name string
	Info os.FileInfo
}

func (files credentialFiles) resolvedAuthDir() (string, error) {
	_, resolved, err := files.authDirSnapshot()
	return resolved, err
}

func (files credentialFiles) authDirSnapshot() (string, string, error) {
	configuredAuthDir := ""
	if cfg := files.config; cfg != nil {
		configuredAuthDir = cfg.AuthDir
	}
	if strings.TrimSpace(configuredAuthDir) == "" {
		return "", "", fmt.Errorf("handler not initialized")
	}
	authDir, errResolve := util.ResolveAuthDir(strings.TrimSpace(configuredAuthDir))
	if errResolve != nil {
		return "", "", errResolve
	}
	if authDir == "" {
		return "", "", fmt.Errorf("auth dir is not configured")
	}
	authDir, errAbs := filepath.Abs(authDir)
	if errAbs != nil {
		return "", "", fmt.Errorf("resolve auth dir: %w", errAbs)
	}
	lexicalAuthDir := filepath.Clean(authDir)
	resolvedAuthDir := lexicalAuthDir
	if resolved, errEval := filepath.EvalSymlinks(lexicalAuthDir); errEval == nil {
		resolvedAuthDir = filepath.Clean(resolved)
	} else if !os.IsNotExist(errEval) {
		return "", "", fmt.Errorf("resolve auth dir symlink: %w", errEval)
	}
	return lexicalAuthDir, resolvedAuthDir, nil
}

func (files credentialFiles) openManagedAuthRoot() (*os.Root, string, error) {
	root, _, authDir, errRoot := files.openManagedAuthRootSnapshot()
	return root, authDir, errRoot
}

func (files credentialFiles) openManagedAuthRootSnapshot() (*os.Root, string, string, error) {
	lexicalAuthDir, authDir, errAuthDir := files.authDirSnapshot()
	if errAuthDir != nil {
		return nil, "", "", errAuthDir
	}
	root, errOpen := os.OpenRoot(authDir)
	if errOpen != nil {
		return nil, "", "", fmt.Errorf("open auth root: %w", errOpen)
	}
	return root, lexicalAuthDir, authDir, nil
}

func closeManagedAuthRoot(root *os.Root) {
	if root == nil {
		return
	}
	if errClose := root.Close(); errClose != nil {
		log.WithError(errClose).Debug("failed to close auth root")
	}
}

func pathWithinDirectory(root, path string) bool {
	rel, errRel := filepath.Rel(root, path)
	if errRel != nil || rel == ".." {
		return false
	}
	return !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func rootPathContainsSymlink(root *os.Root, relativePath string) (bool, error) {
	if root == nil {
		return false, fmt.Errorf("auth root is nil")
	}
	current := ""
	for _, part := range strings.Split(filepath.Clean(relativePath), string(filepath.Separator)) {
		if part == "" || part == "." {
			continue
		}
		current = filepath.Join(current, part)
		info, errInfo := root.Lstat(current)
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

func normalizeManagedAuthFileName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" || !strings.HasSuffix(strings.ToLower(name), ".json") {
		return "", errInvalidAuthFileName
	}
	if hasWindowsVolumePathShape(name) {
		return "", errInvalidAuthFileName
	}
	if runtime.GOOS == "windows" {
		name = strings.ReplaceAll(name, "\\", "/")
	} else {
		portableClean := filepath.ToSlash(filepath.Clean(filepath.FromSlash(strings.ReplaceAll(name, "\\", "/"))))
		if portableClean == ".." || strings.HasPrefix(portableClean, "../") {
			return "", errInvalidAuthFileName
		}
	}
	normalized := filepath.Clean(filepath.FromSlash(name))
	if normalized == "." || filepath.IsAbs(normalized) || filepath.VolumeName(normalized) != "" {
		return "", errInvalidAuthFileName
	}
	return filepath.ToSlash(normalized), nil
}

func hasWindowsVolumePathShape(name string) bool {
	name = strings.TrimSpace(name)
	if strings.HasPrefix(name, `\`) || strings.HasPrefix(name, "/") {
		return true
	}
	if len(name) < 2 || name[1] != ':' {
		return false
	}
	first := name[0]
	return first >= 'a' && first <= 'z' || first >= 'A' && first <= 'Z'
}

func (files credentialFiles) resolveManagedAuthFilePath(name string) (string, string, error) {
	root, _, authDir, errRoot := files.openManagedAuthRootSnapshot()
	if errRoot != nil {
		return "", "", errRoot
	}
	defer closeManagedAuthRoot(root)
	return resolveManagedAuthFilePathAtRoot(root, authDir, name)
}

func resolveManagedAuthFilePathAtRoot(root *os.Root, authDir, name string) (string, string, error) {
	normalizedName, errNormalize := normalizeManagedAuthFileName(name)
	if errNormalize != nil {
		return "", "", errNormalize
	}
	normalized := filepath.FromSlash(normalizedName)
	path := filepath.Clean(filepath.Join(authDir, normalized))
	if !pathWithinDirectory(authDir, path) {
		return "", "", errInvalidAuthFileName
	}
	containsSymlink, errSymlink := rootPathContainsSymlink(root, normalized)
	if errSymlink != nil {
		return "", "", fmt.Errorf("inspect auth path: %w", errSymlink)
	}
	if containsSymlink {
		return "", "", errInvalidAuthFileName
	}
	rel, errRel := filepath.Rel(authDir, filepath.Clean(filepath.Join(authDir, normalized)))
	if errRel != nil {
		return "", "", fmt.Errorf("resolve auth relative path: %w", errRel)
	}
	if !pathWithinDirectory(authDir, filepath.Join(authDir, rel)) {
		return "", "", errInvalidAuthFileName
	}
	return path, filepath.ToSlash(rel), nil
}

func actualManagedAuthFileNameAtRoot(root *os.Root, name string) (string, error) {
	return actualManagedAuthFileNameAtRootForOS(root, name, runtime.GOOS)
}

func actualManagedAuthFileNameAtRootForOS(root *os.Root, name, goos string) (string, error) {
	if goos != "windows" || root == nil {
		return name, nil
	}
	parts := strings.Split(filepath.ToSlash(name), "/")
	actualParts := make([]string, 0, len(parts))
	for _, part := range parts {
		currentDir := "."
		if len(actualParts) > 0 {
			currentDir = filepath.FromSlash(strings.Join(actualParts, "/"))
		}
		dir, errOpen := root.Open(currentDir)
		if errOpen != nil {
			if os.IsNotExist(errOpen) {
				return name, nil
			}
			return "", errOpen
		}
		entries, errRead := dir.ReadDir(-1)
		errClose := dir.Close()
		if errRead != nil {
			return "", errRead
		}
		if errClose != nil {
			return "", errClose
		}
		actualPart := ""
		for _, entry := range entries {
			if entry.Name() == part {
				actualPart = entry.Name()
				break
			}
			if actualPart == "" && strings.EqualFold(entry.Name(), part) {
				actualPart = entry.Name()
			}
		}
		if actualPart == "" {
			return name, nil
		}
		actualParts = append(actualParts, actualPart)
	}
	return strings.Join(actualParts, "/"), nil
}

func managedAuthPathErrorStatus(err error) int {
	if errors.Is(err, errInvalidAuthFileName) {
		return http.StatusBadRequest
	}
	return http.StatusInternalServerError
}

func (files credentialFiles) managedAuthFileName(path string) (string, bool) {
	path = strings.TrimSpace(path)
	if path == "" {
		return "", false
	}
	root, lexicalAuthDir, authDir, errRoot := files.openManagedAuthRootSnapshot()
	if errRoot != nil {
		return "", false
	}
	defer closeManagedAuthRoot(root)
	return managedAuthFileNameAtRoot(root, lexicalAuthDir, authDir, path)
}

func managedAuthFileNameAtRoot(root *os.Root, lexicalAuthDir, authDir, path string) (string, bool) {
	path = strings.TrimSpace(path)
	if path == "" {
		return "", false
	}
	if !filepath.IsAbs(path) {
		if abs, errAbs := filepath.Abs(path); errAbs == nil {
			path = abs
		}
	}
	path = filepath.Clean(path)
	rel, errRel := filepath.Rel(authDir, path)
	if errRel != nil || rel == "." || !pathWithinDirectory(authDir, path) {
		rel, errRel = filepath.Rel(lexicalAuthDir, path)
		if errRel != nil || rel == "." || !pathWithinDirectory(lexicalAuthDir, path) {
			return "", false
		}
	}
	_, displayName, errResolve := resolveManagedAuthFilePathAtRoot(root, authDir, filepath.ToSlash(rel))
	if errResolve != nil {
		return "", false
	}
	return displayName, true
}

func (files credentialFiles) listAuthJSONDiskFiles() ([]authDiskFile, error) {
	root, _, errRoot := files.openManagedAuthRoot()
	if errRoot != nil {
		if errors.Is(errRoot, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, errRoot
	}
	defer closeManagedAuthRoot(root)
	return listAuthJSONDiskFilesAtRoot(root)
}

func listAuthJSONDiskFilesAtRoot(root *os.Root) ([]authDiskFile, error) {
	return listAuthJSONDiskFilesExcludingAtRoot(root, nil)
}

func listAuthJSONDiskFilesExcludingAtRoot(root *os.Root, excludedNames map[string]struct{}) ([]authDiskFile, error) {
	if root == nil {
		return nil, errors.New("auth root is nil")
	}
	directory, errOpen := root.Open(".")
	if errOpen != nil {
		return nil, errOpen
	}
	entries, errRead := directory.ReadDir(-1)
	errClose := directory.Close()
	if errRead != nil || errClose != nil {
		return nil, errors.Join(errRead, errClose)
	}
	files := make([]authDiskFile, 0, len(entries))
	for _, entry := range entries {
		if entry == nil || entry.IsDir() || entry.Type()&os.ModeSymlink != 0 || !strings.HasSuffix(strings.ToLower(entry.Name()), ".json") {
			continue
		}
		if _, excluded := excludedNames[managedAuthNameKey(entry.Name())]; excluded {
			continue
		}
		info, errInfo := entry.Info()
		if errInfo != nil {
			if os.IsNotExist(errInfo) {
				continue
			}
			return nil, errInfo
		}
		files = append(files, authDiskFile{Name: entry.Name(), Info: info})
	}
	sort.Slice(files, func(i, j int) bool {
		return strings.ToLower(files[i].Name) < strings.ToLower(files[j].Name)
	})
	return files, nil
}

func listAllManageableAuthFileNamesAtRoot(root *os.Root, authDir string) ([]string, error) {
	diskFiles, errList := listAuthJSONDiskFilesAtRoot(root)
	if errList != nil {
		return nil, errList
	}
	names := make([]string, 0, len(diskFiles))
	for _, diskFile := range diskFiles {
		names = append(names, diskFile.Name)
	}

	nestedNames, errNested := listNestedAuthJSONFileNamesAtRoot(root)
	if errNested != nil {
		return nil, errNested
	}
	for _, name := range nestedNames {
		data, displayName, _, errRead := readManagedAuthFileAtRoot(root, authDir, name)
		if errors.Is(errRead, fs.ErrNotExist) {
			continue
		}
		if errRead != nil {
			return nil, fmt.Errorf("read nested auth file %s: %w", name, errRead)
		}
		if coreauth.IsRetiredGeminiCLIAuthFileData(data) {
			names = append(names, displayName)
		}
	}
	sort.Slice(names, func(i, j int) bool {
		return strings.ToLower(names[i]) < strings.ToLower(names[j])
	})
	return names, nil
}

func listNestedAuthJSONFileNamesAtRoot(root *os.Root) ([]string, error) {
	if root == nil {
		return nil, errors.New("auth root is nil")
	}
	names := make([]string, 0)
	if errWalk := walkNestedAuthJSONFileNames(root, "", &names); errWalk != nil {
		return nil, errWalk
	}
	return names, nil
}

func walkNestedAuthJSONFileNames(root *os.Root, prefix string, names *[]string) (err error) {
	directory, errOpen := root.Open(".")
	if errOpen != nil {
		return errOpen
	}
	entries, errRead := directory.ReadDir(-1)
	errClose := directory.Close()
	if errRead != nil || errClose != nil {
		return errors.Join(errRead, errClose)
	}
	for _, entry := range entries {
		if entry == nil || entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		name := entry.Name()
		relativeName := name
		if prefix != "" {
			relativeName = prefix + "/" + name
		}
		if entry.IsDir() {
			before, errBefore := root.Lstat(name)
			if errors.Is(errBefore, fs.ErrNotExist) {
				continue
			}
			if errBefore != nil || before.Mode()&os.ModeSymlink != 0 || !before.IsDir() {
				if errBefore != nil {
					return errBefore
				}
				continue
			}
			child, errChild := root.OpenRoot(name)
			if errors.Is(errChild, fs.ErrNotExist) {
				continue
			}
			if errChild != nil {
				return errChild
			}
			opened, errOpened := child.Stat(".")
			after, errAfter := root.Lstat(name)
			if errOpened != nil || errAfter != nil || after.Mode()&os.ModeSymlink != 0 || !after.IsDir() || !os.SameFile(before, opened) || !os.SameFile(after, opened) {
				return errors.Join(errOpened, errAfter, child.Close(), errors.New("managed auth directory changed while opening"))
			}
			errWalk := walkNestedAuthJSONFileNames(child, relativeName, names)
			errChildClose := child.Close()
			if errWalk != nil || errChildClose != nil {
				return errors.Join(errWalk, errChildClose)
			}
			continue
		}
		if prefix == "" || !strings.HasSuffix(strings.ToLower(name), ".json") {
			continue
		}
		info, errInfo := entry.Info()
		if errors.Is(errInfo, fs.ErrNotExist) {
			continue
		}
		if errInfo != nil {
			return errInfo
		}
		if info.Mode().IsRegular() {
			*names = append(*names, relativeName)
		}
	}
	return nil
}
