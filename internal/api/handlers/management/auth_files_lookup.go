package management

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func authBackedByManagedPath(auth *coreauth.Auth, targetPath, authDir string) bool {
	if auth == nil || isRuntimeOnlyAuth(auth) {
		return false
	}
	path := strings.TrimSpace(authAttribute(auth, "path"))
	if path == "" {
		path = strings.TrimSpace(auth.FileName)
	}
	if path == "" {
		return false
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(authDir, filepath.FromSlash(path))
	}
	pathIdentity := authfileguard.PathIdentity(path)
	targetIdentity := authfileguard.PathIdentity(targetPath)
	return pathIdentity != "" && pathIdentity == targetIdentity
}

func (op credentialOperation) findManagedFileAuth(name string) *coreauth.Auth {
	if op.resources == nil {
		return nil
	}
	manager := op.owner.manager
	return op.findManagedFileAuthWithManager(name, manager)
}

func (files credentialFiles) findManagedFileAuthWithManager(name string, manager *coreauth.Manager) *coreauth.Auth {
	if manager == nil {
		return nil
	}
	root, lexicalAuthDir, authDir, errRoot := files.openManagedAuthRootSnapshot()
	if errRoot != nil {
		return nil
	}
	defer closeManagedAuthRoot(root)
	_, normalizedName, errNormalize := resolveManagedAuthFilePathAtRoot(root, authDir, name)
	if errNormalize != nil {
		return nil
	}
	if actualName, errActual := actualManagedAuthFileNameAtRoot(root, normalizedName); errActual == nil {
		normalizedName = actualName
	}
	targetPath := filepath.Join(authDir, filepath.FromSlash(normalizedName))
	for _, auth := range manager.AuthsForBackingPath(targetPath) {
		if auth == nil || isRuntimeOnlyAuth(auth) {
			continue
		}
		managedName, managed := managedAuthBackingFileNameAtRoot(root, lexicalAuthDir, authDir, auth)
		if managed && managedAuthNameEqual(managedName, normalizedName) {
			return auth
		}
	}
	return nil
}

func (op credentialOperation) findManagedAuth(name string) *coreauth.Auth {
	if op.resources == nil {
		return nil
	}
	manager := op.owner.manager
	return op.findManagedAuthWithManager(name, manager)
}

func (files credentialFiles) findManagedAuthWithManager(name string, manager *coreauth.Manager) *coreauth.Auth {
	if manager == nil {
		return nil
	}
	name = strings.TrimSpace(name)
	if name == "" {
		return nil
	}
	exactAuth, _ := manager.GetByID(name)
	if exactAuth != nil && isRuntimeOnlyAuth(exactAuth) {
		return exactAuth
	}
	if runtime.GOOS == "windows" && exactAuth == nil {
		exactAuth, _ = manager.GetByID(strings.ToLower(name))
		if exactAuth != nil && isRuntimeOnlyAuth(exactAuth) {
			return exactAuth
		}
	}
	if exists, errPresence := files.managedAuthFileExists(name); errPresence == nil && exists {
		return files.findManagedFileAuthWithManager(name, manager)
	}
	if exactAuth != nil {
		return exactAuth
	}
	auths := manager.AuthsForManagedFileName(name)
	for _, auth := range auths {
		if auth != nil && isRuntimeOnlyAuth(auth) && managedAuthNameEqual(strings.TrimSpace(auth.FileName), name) {
			return auth
		}
	}
	normalizedName, errNormalize := normalizeManagedAuthFileName(name)
	if errNormalize != nil {
		return nil
	}
	lookupID := normalizedName
	if runtime.GOOS == "windows" {
		lookupID = strings.ToLower(lookupID)
	}
	if auth, ok := manager.GetByID(lookupID); ok {
		return auth
	}
	if !managedAuthNameEqual(normalizedName, name) {
		auths = append(auths, manager.AuthsForManagedFileName(normalizedName)...)
	}
	for _, auth := range auths {
		if auth == nil {
			continue
		}
		if managedAuthNameEqual(filepath.ToSlash(strings.TrimSpace(auth.ID)), normalizedName) {
			return auth
		}
		managedName, managed := files.managedAuthBackingFileName(auth)
		if managed && managedAuthNameEqual(managedName, normalizedName) {
			return auth
		}
	}
	return nil
}

func managedAuthNameEqual(a, b string) bool {
	if runtime.GOOS == "windows" {
		return strings.EqualFold(a, b)
	}
	return a == b
}

func managedAuthNameKey(name string) string {
	return managedAuthNameKeyForOS(name, runtime.GOOS)
}

func isTopLevelManagedAuthName(name string) bool {
	name = filepath.ToSlash(strings.TrimSpace(name))
	return name != "" && !strings.Contains(name, "/")
}

func managedAuthNameKeyForOS(name, goos string) string {
	if goos == "windows" {
		return strings.ToLower(name)
	}
	return name
}

func (h *Handler) sameManagedAuthFile(a, b string) bool {
	if managedAuthNameEqual(a, b) {
		return true
	}
	root, _, authDir, errRoot := h.credentialFiles().openManagedAuthRootSnapshot()
	if errRoot != nil {
		return false
	}
	defer closeManagedAuthRoot(root)
	_, nameA, errA := resolveManagedAuthFilePathAtRoot(root, authDir, a)
	_, nameB, errB := resolveManagedAuthFilePathAtRoot(root, authDir, b)
	if errA != nil || errB != nil {
		return false
	}
	infoA, errA := root.Stat(filepath.FromSlash(nameA))
	infoB, errB := root.Stat(filepath.FromSlash(nameB))
	return errA == nil && errB == nil && os.SameFile(infoA, infoB)
}

func (files credentialFiles) authIDForPath(path string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return ""
	}
	path = filepath.Clean(path)
	if !filepath.IsAbs(path) {
		if abs, errAbs := filepath.Abs(path); errAbs == nil {
			path = abs
		}
	}
	lexicalPath := filepath.Clean(path)
	resolvedPath := lexicalPath
	if resolved, errEval := filepath.EvalSymlinks(lexicalPath); errEval == nil {
		resolvedPath = filepath.Clean(resolved)
	}
	id := lexicalPath
	setRelativeID := func(root, candidate string) bool {
		if root == "" {
			return false
		}
		if rel, errRel := filepath.Rel(root, candidate); errRel == nil && rel != "" && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			id = rel
			return true
		}
		return false
	}
	if authDir, errAuthDir := files.resolvedAuthDir(); errAuthDir == nil {
		if cfg := files.config; !setRelativeID(authDir, resolvedPath) && cfg != nil {
			if lexicalAuthDir, errResolve := util.ResolveAuthDir(strings.TrimSpace(cfg.AuthDir)); errResolve == nil && lexicalAuthDir != "" {
				if !filepath.IsAbs(lexicalAuthDir) {
					if abs, errAbs := filepath.Abs(lexicalAuthDir); errAbs == nil {
						lexicalAuthDir = abs
					}
				}
				setRelativeID(filepath.Clean(lexicalAuthDir), lexicalPath)
			}
		}
	}
	// On Windows, normalize ID casing to avoid duplicate auth entries caused by case-insensitive paths.
	if runtime.GOOS == "windows" {
		id = strings.ToLower(id)
	}
	return id
}
