package logging

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	LogMain           = "main"
	LogRequest        = "request"
	LogError          = "error"
	LogTemporary      = "temporary"
	LogOther          = "other"
	MainLogName       = "main.log"
	logDirectoryBatch = 256
	maxLogIndexFiles  = 131072
)

var (
	temporaryLogName = regexp.MustCompile(`^(?:\.request-log|request-body|response-body)-[0-9]{1,10}\.tmp$`)
	requestLogSuffix = regexp.MustCompile(`-([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{6})-([0-9a-fA-F]{8}|[0-9]{1,20}|[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\.log$`)
	errLogIndexFull  = errors.New("log directory exceeds index capacity")
)

type logIdentity struct {
	device, file uint64
}

// LogFile is a detached, immutable description of a single directory entry.
// The name never comes from an HTTP parameter and is not part of the public API.
type LogFile struct {
	Name      string    `json:"-"`
	ID        string    `json:"id"`
	Kind      string    `json:"kind"`
	RequestID string    `json:"request_id"`
	Timestamp time.Time `json:"timestamp"` // Stable filename time used for paging.
	StartedAt time.Time `json:"started_at,omitzero"`
	Size      int64     `json:"bytes"`
	Path      string    `json:"path,omitempty"`
	Status    int       `json:"status,omitempty"`
	Model     string    `json:"model,omitempty"`
	AuthIndex string    `json:"auth_index,omitempty"`
	Indexed   bool      `json:"indexed"`

	Modified  time.Time `json:"-"`
	identity  logIdentity
	order     int64
	inspected bool
}

func (f LogFile) request() bool { return f.Kind == LogRequest || f.Kind == LogError }

// Generation survives appends and renames, including lumberjack rotation.
func (f LogFile) Generation() string {
	return strconv.FormatUint(f.identity.device, 36) + "-" + strconv.FormatUint(f.identity.file, 36)
}

func (f LogFile) same(info os.FileInfo) bool {
	if info == nil || !info.Mode().IsRegular() {
		return false
	}
	identity, ok := logFileIdentity(info)
	return ok && f.identity == identity && f.Size == info.Size() && f.Modified.Equal(info.ModTime())
}

func (f LogFile) canOpen(info os.FileInfo) bool {
	if f.Name != MainLogName || f.Kind != LogMain {
		return f.same(info)
	}
	if info == nil || !info.Mode().IsRegular() || info.Size() < f.Size {
		return false
	}
	identity, ok := logFileIdentity(info)
	return ok && f.identity == identity
}

func describeLogFile(dir, name string, info os.FileInfo) (LogFile, bool) {
	return describeLogEntry(nil, dir, name, info)
}

func describeLogEntry(root *os.Root, dir, name string, info os.FileInfo) (LogFile, bool) {
	if info == nil || !info.Mode().IsRegular() {
		return LogFile{}, false
	}
	identity, ok := logFileIdentity(info)
	if !ok {
		return LogFile{}, false
	}
	f := LogFile{Name: name, Size: info.Size(), Modified: info.ModTime().UTC(), identity: identity, Kind: LogOther}
	switch {
	case name == MainLogName:
		f.Kind = LogMain
	case temporaryLogName.MatchString(name):
		f.Kind = LogTemporary
	default:
		if order, rotated := rotationOrder(name); rotated {
			f.Kind, f.order = LogMain, order
		} else if strings.HasSuffix(name, ".log") && len(name) <= 255 && utf8.ValidString(name) && !strings.ContainsAny(name, "/\\:\r\n\x00") && !strings.HasPrefix(name, ".") {
			if m := requestLogSuffix.FindStringSubmatchIndex(name); m != nil && m[0] > 0 {
				if stamp, err := time.ParseInLocation("2006-01-02T150405", name[m[2]:m[3]], time.Local); err == nil {
					stem := name[:m[0]]
					f.Kind = LogRequest
					if strings.HasPrefix(stem, "error-") {
						f.Kind = LogError
						stem = strings.TrimPrefix(stem, "error-")
					}
					f.Path = knownLogPath(stem)
					// Known routes are browsing candidates by name alone.
					// Pruning also verifies their marker before counting them.
					if f.Path == "" && !hasRequestMarker(root, f) {
						f.Kind = LogOther
						return f, true
					}
					f.RequestID, f.Timestamp = name[m[4]:m[5]], stamp.UTC()
					digest := sha256.New()
					_, _ = fmt.Fprintf(digest, "%s\x00%s\x00%s/%d/%d", dir, name, f.Generation(), f.Size, f.Modified.UnixNano())
					f.ID = base64.RawURLEncoding.EncodeToString(digest.Sum(nil)[:18])
				}
			}
		}
	}
	return f, true
}

func hasRequestMarker(root *os.Root, f LogFile) bool {
	const marker = "=== REQUEST INFO ==="
	if root == nil || f.Size < int64(len(marker)+1) {
		return false
	}
	file, err := f.openChecked(root, os.O_RDONLY)
	if err != nil {
		return false
	}
	defer func() { _ = file.Close() }()
	var prefix [len(marker) + 2]byte
	_, err = io.ReadFull(file, prefix[:min(f.Size, int64(len(prefix)))])
	return err == nil && string(prefix[:len(marker)]) == marker &&
		(prefix[len(marker)] == '\n' || prefix[len(marker)] == '\r' && prefix[len(marker)+1] == '\n')
}

// Only fixed routes can be recovered unambiguously from old filenames.
var logPaths = func() map[string]string {
	paths := make(map[string]string)
	for _, path := range []string{
		"/v1/chat/completions", "/v1/completions", "/v1/responses", "/v1/responses/compact",
		"/v1/messages", "/v1/messages/count_tokens", "/v1/embeddings", "/v1/interactions",
		"/v1/images/generations", "/v1/images/edits", "/v1/audio/speech", "/v1/tts",
		"/v1/videos", "/v1/videos/generations", "/v1/videos/edits", "/v1/videos/extensions",
		"/v1/alpha/search", "/v1/decisions", "/v1/realtime", "/v1/live", "/v1/realtime/calls",
		"/v1beta/interactions", "/openai/v1/videos", "/backend-api/codex/alpha/search",
		"/backend-api/codex/responses", "/backend-api/codex/responses/compact",
		"/muse-code/search", "/muse-code/browser_open",
	} {
		paths[strings.ReplaceAll(path[1:], "/", "-")] = path
	}
	return paths
}()

func knownLogPath(stem string) string {
	// The atomic publisher prepends a decimal sequence on collisions.
	for {
		prefix, rest, ok := strings.Cut(stem, "-")
		if !ok || len(prefix) == 0 || len(prefix) > 20 || strings.Trim(prefix, "0123456789") != "" {
			return logPaths[stem]
		}
		stem = rest
	}
}

// Higher order is older. Preserve the millisecond component of lumberjack names.
func rotationOrder(name string) (int64, bool) {
	name = strings.TrimSuffix(name, ".gz")
	if suffix, ok := strings.CutPrefix(name, MainLogName+"."); ok {
		n, err := strconv.ParseUint(suffix, 10, 31)
		return int64(n), err == nil && n > 0 && suffix[0] != '0'
	}
	if !strings.HasPrefix(name, "main-") || !strings.HasSuffix(name, ".log") {
		return 0, false
	}
	stamp := name[5 : len(name)-4]
	if len(stamp) != len("2006-01-02T15-04-05") && (len(stamp) != len("2006-01-02T15-04-05.000") || stamp[19] != '.') {
		return 0, false
	}
	parsed, err := time.ParseInLocation("2006-01-02T15-04-05", stamp, time.Local)
	if err != nil {
		return 0, false
	}
	return math.MaxInt64/2 - parsed.UnixMilli(), true
}

// Pin the directory before inspecting names. A replaced directory must not
// redirect an operation that has already validated its root.
func openLogRoot(dir string) (*os.Root, error) {
	if dir == "" {
		return nil, os.ErrNotExist
	}
	before, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !before.IsDir() {
		return nil, os.ErrInvalid
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	after, err := root.Stat(".")
	if err != nil || !os.SameFile(before, after) {
		_ = root.Close()
		return nil, os.ErrInvalid
	}
	return root, nil
}

// openChecked only opens a previously classified, single-component entry.
// Do not truncate or read any bytes until the handle has been checked.
func (f LogFile) openChecked(root *os.Root, flags int) (*os.File, error) {
	if !f.request() && f.Kind != LogMain || !filepath.IsLocal(f.Name) || filepath.Base(f.Name) != f.Name {
		return nil, os.ErrInvalid
	}
	before, err := root.Lstat(f.Name)
	if err != nil || !f.canOpen(before) {
		return nil, os.ErrNotExist
	}
	file, err := root.OpenFile(f.Name, flags|logOpenFlags, 0)
	if err != nil {
		return nil, err
	}
	after, err := file.Stat()
	if err != nil || !f.canOpen(after) || !os.SameFile(before, after) {
		_ = file.Close()
		return nil, os.ErrNotExist
	}
	return file, nil
}

// OpenLogFile revalidates an indexed record just before reading it.
func OpenLogFile(dir string, f LogFile) (*os.File, error) {
	root, err := openLogRoot(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	return f.openChecked(root, os.O_RDONLY)
}

// Unchanged reports whether a complete read still belongs to the same version.
func (f LogFile) Unchanged(file *os.File) bool {
	info, err := file.Stat()
	return err == nil && f.same(info)
}

// readDirectoryBatch never follows symlinks or descends into subdirectories.
func readDirectoryBatch(root *os.Root, d *os.File, suffix string) ([]LogFile, error) {
	names, err := d.Readdirnames(logDirectoryBatch)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if len(names) < logDirectoryBatch {
		err = io.EOF
	}
	// Only stat possible matches during an exact lookup. An empty filtered
	// batch says nothing about whether the directory stream is exhausted.
	if suffix != "" {
		names = slices.DeleteFunc(names, func(name string) bool { return !strings.HasSuffix(name, suffix) })
	}
	files := make([]LogFile, 0, len(names))
	for _, name := range names {
		info, errInfo := root.Lstat(name)
		if os.IsNotExist(errInfo) {
			continue
		}
		if errInfo != nil {
			return nil, errInfo
		}
		if f, ok := describeLogEntry(root, root.Name(), name, info); ok {
			files = append(files, f)
		}
	}
	return files, err
}
