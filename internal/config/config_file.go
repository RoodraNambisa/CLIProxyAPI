package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"runtime"
	"sync"
	"syscall"
	"time"
)

// The watcher subscribes to the file itself. Keep its inode, permissions,
// symlinks and single-file mounts intact. Never hold this lock across parsing,
// synthesis, runtime callbacks, or another configuration file operation.
var configFileMu sync.RWMutex

// ErrConfigFileBusy indicates another process still owns the file. Do not
// wait indefinitely on a wedged peer or fall back to an unlocked write.
var ErrConfigFileBusy = errors.New("configuration file is busy")

func lockConfigDescriptor(file *os.File, write bool) error {
	// No timer or allocation on the uncontended path. Total backoff is 63 ms.
	for delay := time.Millisecond; ; delay *= 2 {
		held, err := tryConfigFileLock(file, write)
		if err != nil || held {
			return err
		}
		if delay > 32*time.Millisecond {
			return ErrConfigFileBusy
		}
		time.Sleep(delay)
	}
}

func configFileStillCurrent(path string, opened os.FileInfo) bool {
	info, err := os.Stat(path)
	return err == nil && os.SameFile(info, opened)
}

func readConfigSnapshot(path string, consume func(*os.File, int64) error) (err error) {
	if runtime.GOOS == "aix" {
		// Closing any descriptor for the inode drops all process record locks.
		configFileMu.Lock()
		defer configFileMu.Unlock()
	} else {
		configFileMu.RLock()
		defer configFileMu.RUnlock()
	}
	// A FIFO may block before we can inspect the opened descriptor. Keep
	// directory errors distinguishable for optional cloud configuration.
	initial, err := os.Stat(path)
	if err != nil {
		return err
	}
	if initial.IsDir() {
		return &os.PathError{Op: "read", Path: path, Err: syscall.EISDIR}
	}
	if !initial.Mode().IsRegular() {
		return errors.New("expected regular configuration file")
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	if err = lockConfigDescriptor(file, false); err != nil {
		return err
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(initial, info) {
		return ErrConfigSourceChanged
	}
	if err = consume(file, info.Size()); err != nil {
		return err
	}
	latest, err := os.Stat(path)
	if err != nil || !os.SameFile(info, latest) || latest.Size() != info.Size() || !latest.ModTime().Equal(info.ModTime()) {
		return ErrConfigSourceChanged
	}
	return nil
}

// ReadConfigFile reads one complete snapshot, including all YAML documents.
func ReadConfigFile(path string) ([]byte, error) {
	var data []byte
	err := readConfigSnapshot(path, func(file *os.File, size int64) error {
		// Reserve room for the EOF probe without trusting a large sparse
		// file's declared size for an unbounded initial allocation.
		buf := bytes.NewBuffer(make([]byte, 0, int(min(size, 8<<20))+bytes.MinRead))
		if _, errRead := buf.ReadFrom(file); errRead != nil {
			return errRead
		}
		data = buf.Bytes()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return data, nil
}

// FileSourceETag streams the full version without keeping a second copy of
// large inactive documents in memory during write preconditions.
func FileSourceETag(path string) (string, error) {
	hash := sha256.New()
	err := readConfigSnapshot(path, func(file *os.File, _ int64) error {
		_, errCopy := io.Copy(hash, file)
		return errCopy
	})
	if err != nil {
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
	if err = lockConfigDescriptor(file, true); err != nil {
		// Another owner may already be writing an exclusively created
		// file. Never unlink its file without obtaining the lock.
		return err
	}
	opened, err := file.Stat()
	if err != nil {
		return err
	}
	if !opened.Mode().IsRegular() {
		return errors.New("expected regular configuration file")
	}
	if opened.Size() != int64(len(source)) {
		return ErrConfigSourceChanged
	}
	if err = compareConfigSource(file, source); err != nil {
		return err
	}
	if !configFileStillCurrent(path, opened) {
		return ErrConfigSourceChanged
	}
	if replacement == nil {
		return os.Remove(path)
	}
	if bytes.Equal(source, replacement) {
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
		return errors.Join(err, write(source))
	}
	if !configFileStillCurrent(path, opened) {
		return ErrConfigSourceChanged
	}
	return nil
}

// Compare the original bytes under the descriptor lock. The source itself
// is the recovery copy, even for a large stream with inactive documents.
func compareConfigSource(file *os.File, source []byte) error {
	buf := make([]byte, min(len(source), 32<<10))
	for len(source) > 0 {
		chunk := buf[:min(len(source), len(buf))]
		if _, err := io.ReadFull(file, chunk); err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
				return ErrConfigSourceChanged
			}
			return err
		}
		if !bytes.Equal(chunk, source[:len(chunk)]) {
			return ErrConfigSourceChanged
		}
		source = source[len(chunk):]
	}
	var probe [1]byte
	if n, err := file.Read(probe[:]); n != 0 || err == nil {
		return ErrConfigSourceChanged
	} else if !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}
