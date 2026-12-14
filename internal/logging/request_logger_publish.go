package logging

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"unicode/utf8"

	log "github.com/sirupsen/logrus"
)

// Keep the only writable name outside the .log namespace until every section
// has been flushed and the file has been closed successfully.
func publishRequestLog(path string, write func(io.Writer) error) error {
	final, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("resolve request log path: %w", err)
	}
	file, err := os.CreateTemp(filepath.Dir(final), ".request-log-*.tmp")
	if err != nil {
		return fmt.Errorf("create request log: %w", err)
	}
	temp := file.Name()
	defer func() {
		if file != nil {
			if errClose := file.Close(); errClose != nil {
				log.WithError(errClose).Warn("failed to close unfinished request log")
			}
		}
		if temp != "" {
			removeRequestLogTemp(temp)
		}
	}()

	out := bufio.NewWriter(file)
	if errWrite := write(out); errWrite != nil {
		return fmt.Errorf("write request log: %w", errWrite)
	}
	if errFlush := out.Flush(); errFlush != nil {
		return fmt.Errorf("flush request log: %w", errFlush)
	}
	errClose := file.Close()
	file = nil
	if errClose != nil {
		return fmt.Errorf("close request log: %w", errClose)
	}

	// Hard links publish a closed file atomically without replacing an existing
	// request. Some mounted volumes only support rename.
	final, err = installRequestLog(temp, final)
	if err != nil {
		return fmt.Errorf("publish request log: %w", err)
	}
	removeRequestLogTemp(temp)
	temp = ""
	NotifyRequestLog(final)
	return nil
}

func removeRequestLogTemp(path string) {
	if errRemove := os.Remove(path); errRemove != nil && !os.IsNotExist(errRemove) {
		log.WithError(errRemove).Warn("failed to remove temporary request log")
	}
}

var requestLogRenameMu sync.Mutex

func installRequestLog(temp, final string) (string, error) {
	for {
		err := os.Link(temp, final)
		if err == nil {
			return final, nil
		}
		if !os.IsExist(err) {
			// Serialize the check and rename on filesystems without link support.
			requestLogRenameMu.Lock()
			_, errStat := os.Lstat(final)
			if os.IsNotExist(errStat) {
				err = os.Rename(temp, final)
			}
			requestLogRenameMu.Unlock()
			if errStat != nil {
				return final, err
			}
		}
		// Preserve the full ID suffix and the error classifier on collisions.
		dir, name := filepath.Split(final)
		prefix := fmt.Sprintf("%d-", requestLogID.Add(1))
		if strings.HasPrefix(name, "error-") {
			name = strings.TrimPrefix(name, "error-")
			prefix = "error-" + prefix
		}
		if skip := len(prefix) + len(name) - 255; skip > 0 {
			for skip < len(name) && !utf8.RuneStart(name[skip]) {
				skip++
			}
			name = name[skip:]
		}
		final = filepath.Join(dir, prefix+name)
	}
}
