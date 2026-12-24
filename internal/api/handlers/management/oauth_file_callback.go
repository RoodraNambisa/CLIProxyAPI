package management

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
)

var (
	errLegacyCallbackRead    = errors.New("Failed to read OAuth callback")
	errLegacyCallbackInvalid = errors.New("Invalid OAuth callback")
)

// Older clients publish a complete file by rename. Claim it once in the
// same directory. A later publication at the original name is never unlinked
// by the previous reader. HTTP and pasted callbacks do not create files.
func readLegacyOAuthCallback(dir, provider, state string) (oauthCallback, error) {
	name := ".oauth-" + provider + "-" + state + ".oauth"
	if filepath.Base(name) != name {
		return oauthCallback{}, errLegacyCallbackInvalid
	}
	info, err := os.Lstat(filepath.Join(dir, name))
	if err != nil {
		return oauthCallback{}, legacyCallbackError(err)
	}
	if !info.Mode().IsRegular() {
		return oauthCallback{}, errLegacyCallbackInvalid
	}

	root, err := os.OpenRoot(dir)
	if err != nil {
		return oauthCallback{}, legacyCallbackError(err)
	}
	defer root.Close()
	claimed := ".oauth-read-" + uuid.NewString() + ".oauth"
	if err = root.Rename(name, claimed); err != nil {
		return oauthCallback{}, legacyCallbackError(err)
	}
	return consumeLegacyCallback(root, claimed)
}

func legacyCallbackError(err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return os.ErrNotExist
	}
	return errLegacyCallbackRead
}

func consumeLegacyCallback(root *os.Root, name string) (oauthCallback, error) {
	info, err := root.Lstat(name)
	if err != nil || !info.Mode().IsRegular() {
		return oauthCallback{}, errLegacyCallbackInvalid
	}
	defer func() {
		if now, err := root.Lstat(name); err == nil && os.SameFile(now, info) {
			_ = root.Remove(name)
		}
	}()
	const maxCallback = 1 << 20
	if info.Size() > maxCallback {
		return oauthCallback{}, errLegacyCallbackInvalid
	}
	file, err := authfileguard.OpenSnapshotFile(root, name)
	if err != nil {
		return oauthCallback{}, errLegacyCallbackRead
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !opened.Mode().IsRegular() || !os.SameFile(opened, info) {
		return oauthCallback{}, errLegacyCallbackInvalid
	}
	data, err := io.ReadAll(io.LimitReader(file, maxCallback+1))
	defer clear(data)
	if err != nil {
		return oauthCallback{}, errLegacyCallbackRead
	}
	var cb oauthCallback
	if len(data) > maxCallback || json.Unmarshal(data, &cb) != nil {
		return oauthCallback{}, errLegacyCallbackInvalid
	}
	if cb.Error != "" {
		cb.Code, cb.Error = "", "authorization_denied"
	}
	return cb, nil
}
