package misc

import (
	"errors"
	"os"
	"path/filepath"
)

// CopyConfigTemplate seeds a missing configuration. Another bootstrap or editor
// may have published the user's configuration after the original absence check.
func CopyConfigTemplate(src, dst string) (err error) {
	data, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	created, err := out.Stat()
	defer func() {
		err = errors.Join(err, out.Close())
		if err != nil && created != nil {
			if now, errStat := os.Lstat(dst); errStat == nil && os.SameFile(created, now) {
				err = errors.Join(err, os.Remove(dst))
			}
		}
	}()
	if err != nil {
		return err
	}
	if _, err = out.Write(data); err != nil {
		return err
	}
	return out.Sync()
}
