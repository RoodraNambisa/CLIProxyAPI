package auth

import (
	"path/filepath"
	"sort"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func (files *credentialFiles) add(id string, auth *Auth, cfg *internalconfig.Config) {
	files.addPath(id, auth, cfg)
	if keys := authManagedFileIndexKeys(auth); len(keys) > 0 {
		files.namesByID[id] = keys
		for _, key := range keys {
			addIDToDependencySet(files.byName, key, id)
		}
	}
}

func (files *credentialFiles) addPath(id string, auth *Auth, cfg *internalconfig.Config) {
	if path := authBackingPathKey(auth, cfg); path != "" {
		addIDToDependencySet(files.byPath, path, id)
		files.pathByID[id] = path
	}
}

func (files *credentialFiles) remove(id string) {
	if path := files.pathByID[id]; path != "" {
		removeIDFromDependencySet(files.byPath, path, id)
		delete(files.pathByID, id)
	}
	for _, key := range files.namesByID[id] {
		removeIDFromDependencySet(files.byName, key, id)
	}
	delete(files.namesByID, id)
}

// Relocating auth-dir changes absolute paths only. The managed file names
// are based on the stored fields and do not need to be indexed again.
func (files *credentialFiles) relocate(auths map[string]*Auth, cfg *internalconfig.Config) {
	files.byPath = make(map[string]map[string]struct{})
	files.pathByID = make(map[string]string)
	files.root = ""
	if cfg != nil {
		files.root = strings.TrimSpace(cfg.AuthDir)
	}
	for _, auth := range auths {
		if auth != nil && strings.TrimSpace(auth.ID) != "" {
			files.addPath(strings.TrimSpace(auth.ID), auth, cfg)
		}
	}
}

func (d *credentialDirectory) rebuildBackingPathIndexLocked(cfg *internalconfig.Config) {
	d.indexes.files.relocate(d.records, cfg)
	d.revision++
}

func authBackingPathKey(auth *Auth, cfg *internalconfig.Config) string {
	if auth == nil {
		return ""
	}
	path := ""
	if auth.Attributes != nil {
		path = strings.TrimSpace(auth.Attributes["path"])
	}
	if path == "" {
		path = strings.TrimSpace(auth.FileName)
	}
	if path == "" {
		return ""
	}
	if !filepath.IsAbs(path) && cfg != nil && strings.TrimSpace(cfg.AuthDir) != "" {
		path = filepath.Join(cfg.AuthDir, path)
	}
	return authfileguard.PathIdentity(path)
}

func authManagedFileIndexKeys(auth *Auth) []string {
	if auth == nil {
		return nil
	}
	values := []string{auth.FileName, auth.ID}
	if auth.Attributes != nil {
		values = append(values, auth.Attributes["path"])
	}
	keys := make(map[string]struct{}, len(values)*2)
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		cleaned := filepath.ToSlash(filepath.Clean(value))
		cleaned = strings.TrimPrefix(cleaned, "./")
		if cleaned == "" || cleaned == "." {
			continue
		}
		keys[strings.ToLower(cleaned)] = struct{}{}
		if base := filepath.Base(cleaned); base != "" && base != "." {
			keys[strings.ToLower(filepath.ToSlash(base))] = struct{}{}
		}
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Strings(ordered)
	return ordered
}

func managedFileLookupKey(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return ""
	}
	cleaned := filepath.ToSlash(filepath.Clean(name))
	cleaned = strings.TrimPrefix(cleaned, "./")
	if cleaned == "" || cleaned == "." {
		return ""
	}
	return strings.ToLower(cleaned)
}
