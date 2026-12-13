package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"sync"
)

// The watcher subscribes to the file itself. Keep its inode, permissions,
// symlinks and single-file mounts intact. Never hold this lock across parsing,
// synthesis, runtime callbacks, or another configuration file operation.
var configFileMu sync.RWMutex

// ReadConfigFile reads one complete snapshot, including all YAML documents.
func ReadConfigFile(path string) ([]byte, error) {
	configFileMu.RLock()
	defer configFileMu.RUnlock()
	return os.ReadFile(path)
}

// FileSourceETag streams the full version without keeping a second copy of
// large inactive documents in memory during write preconditions.
func FileSourceETag(path string) (tag string, err error) {
	configFileMu.RLock()
	defer configFileMu.RUnlock()
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	hash := sha256.New()
	if _, err = io.Copy(hash, file); err != nil {
		return "", err
	}
	return "\"" + hex.EncodeToString(hash.Sum(nil)) + "\"", nil
}

// WriteConfigFileFromSnapshot commits prevalidated bytes only if the complete
// source still matches. A nil source means create, a nil replacement means
// remove (rollback of a create). An empty existing file is a non-nil slice.
func WriteConfigFileFromSnapshot(path string, source, replacement []byte) (err error) {
	configFileMu.Lock()
	defer configFileMu.Unlock()
	flags := os.O_RDWR
	if source == nil {
		flags |= os.O_CREATE | os.O_EXCL
	}
	file, err := os.OpenFile(path, flags, 0600)
	if err != nil {
		if errors.Is(err, os.ErrExist) || source != nil && errors.Is(err, os.ErrNotExist) {
			return ErrConfigSourceChanged
		}
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	opened, err := file.Stat()
	if err != nil {
		return err
	}
	if !opened.Mode().IsRegular() {
		return errors.New("expected regular configuration file")
	}
	current, err := io.ReadAll(file)
	if err != nil {
		return err
	}
	info, err := os.Stat(path)
	if err != nil || !os.SameFile(info, opened) || !bytes.Equal(current, source) {
		return ErrConfigSourceChanged
	}
	if replacement == nil {
		return os.Remove(path)
	}
	if bytes.Equal(current, replacement) {
		return nil
	}
	write := func(data []byte) error {
		if _, errWrite := file.WriteAt(data, 0); errWrite != nil {
			return errWrite
		}
		if errTruncate := file.Truncate(int64(len(data))); errTruncate != nil {
			return errTruncate
		}
		return file.Sync()
	}
	if err = write(replacement); err != nil {
		if source == nil {
			if latest, errStat := os.Stat(path); errStat == nil && os.SameFile(latest, opened) {
				return errors.Join(err, os.Remove(path))
			}
			return err
		}
		return errors.Join(err, write(current))
	}
	return nil
}
