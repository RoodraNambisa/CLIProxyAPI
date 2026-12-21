package management

import (
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
)

const (
	ServerIDHeader          = "X-CPA-SERVER-ID"
	ExpectedServerIDHeader  = "X-CPA-Expected-Server-ID"
	serverIdentityKey       = "management.server-identity"
	serverIdentityDirectory = ".cli-proxy-api"
	serverIdentityFile      = "server-id"
)

type serverIdentity struct {
	ID         string `json:"server-id"`
	Persistent bool   `json:"persistent"`
}

// Load exactly once, including for handlers created without NewHandler. Never
// change the active identity on a YAML write, reload, or transient I/O failure.
func (h *Handler) activeServerIdentity() serverIdentity {
	h.serverIdentityOnce.Do(func() {
		h.serverIdentity = loadServerIdentity(h.settings.path)
	})
	return h.serverIdentity
}

func loadServerIdentity(configPath string) serverIdentity {
	if strings.TrimSpace(configPath) != "" {
		if id := persistentServerIdentity(filepath.Dir(configPath)); id != "" {
			return serverIdentity{ID: id, Persistent: true}
		}
	}
	// The handler owns the fallback for its lifetime. Two embedded services
	// without an identity file must not accept each other's conditional writes.
	return serverIdentity{ID: uuid.NewString()}
}

func persistentServerIdentity(dir string) string {
	parent, errParent := os.OpenRoot(dir)
	if errParent != nil {
		return ""
	}
	defer func() { _ = parent.Close() }()
	info, errStat := parent.Lstat(serverIdentityDirectory)
	if errors.Is(errStat, os.ErrNotExist) {
		if errMkdir := parent.Mkdir(serverIdentityDirectory, 0o700); errMkdir != nil && !errors.Is(errMkdir, os.ErrExist) {
			return ""
		}
		info, errStat = parent.Lstat(serverIdentityDirectory)
	}
	if errStat != nil || !info.IsDir() {
		return ""
	}
	root, errRoot := parent.OpenRoot(serverIdentityDirectory)
	if errRoot != nil {
		return ""
	}
	defer func() { _ = root.Close() }()
	opened, errOpened := root.Stat(".")
	if errOpened != nil || !os.SameFile(info, opened) {
		return ""
	}

	if id, missing := readServerIdentity(root); !missing {
		return id
	}

	// Only publish a fully written file. Atomic no-replace installation also
	// arbitrates simultaneous processes without a stale lock or lease.
	name := ".server-id-" + rand.Text()
	file, errCreate := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errCreate != nil {
		return ""
	}
	defer func() { _ = root.Remove(name) }()
	_, errWrite := file.WriteString(uuid.NewString() + "\n")
	if errWrite == nil {
		errWrite = file.Sync()
	}
	if errFile := errors.Join(errWrite, file.Close()); errFile != nil {
		return ""
	}
	if _, errInstall := authfileguard.InstallStagedFileNoReplace(root, name, serverIdentityFile); errInstall == nil {
		// Once published, use the same visible ID as all other processes even
		// on filesystems where directory flushing is unavailable.
		_ = syncManagedAuthDirectory(root, ".")
		_ = syncManagedAuthDirectory(parent, ".")
	}
	// A competing process may have won. Never repair a malformed record.
	id, _ := readServerIdentity(root)
	return id
}

// Only an absent entry permits creation. A corrupt, unreadable, oversized,
// symlinked or non-regular entry is left untouched.
func readServerIdentity(root *os.Root) (id string, missing bool) {
	info, errStat := root.Lstat(serverIdentityFile)
	if errStat != nil {
		return "", errors.Is(errStat, os.ErrNotExist)
	}
	if !info.Mode().IsRegular() || info.Size() > 64 {
		return "", false
	}
	file, errOpen := openServerIdentityFile(root)
	if errOpen != nil {
		return "", false
	}
	defer func() { _ = file.Close() }()
	opened, errOpened := file.Stat()
	after, errAfter := root.Lstat(serverIdentityFile)
	if errOpened != nil || errAfter != nil || !os.SameFile(info, opened) || !os.SameFile(opened, after) {
		return "", false
	}
	data, errRead := io.ReadAll(io.LimitReader(file, 65))
	if errRead != nil || len(data) > 64 {
		return "", false
	}
	value := strings.TrimSpace(string(data))
	if len(value) != 36 {
		return "", false
	}
	parsed, errParse := uuid.Parse(value)
	if errParse != nil || parsed == uuid.Nil || parsed.Version() != 4 || parsed.Variant() != uuid.RFC4122 {
		return "", false
	}
	return parsed.String(), false
}

// All successful management-key paths converge here before business handlers,
// including read-shaped endpoints that can start an OAuth flow.
func (h *Handler) serveAuthenticatedManagement(c *gin.Context) {
	if c.Request.Method == http.MethodOptions {
		c.Next()
		return
	}
	path := c.FullPath()
	callback := strings.HasSuffix(path, "/oauth-callback") || strings.HasSuffix(path, "/callback")
	expected := c.Request.Header.Values(ExpectedServerIDHeader)
	if callback && len(expected) == 0 {
		c.Next()
		return
	}
	identity := h.activeServerIdentity()
	if !callback {
		c.Set(serverIdentityKey, identity)
		c.Header(ServerIDHeader, identity.ID)
		const expose = "Access-Control-Expose-Headers"
		const managementHeaders = ServerIDHeader + ", X-CPA-VERSION, X-CPA-COMMIT, X-CPA-BUILD-DATE, ETag"
		headers := c.Writer.Header()
		if previous := headers.Values(expose); len(previous) > 0 {
			headers.Set(expose, strings.Join(previous, ", ")+", "+managementHeaders)
		} else {
			headers.Set(expose, managementHeaders)
		}
	}
	if len(expected) > 0 && (len(expected) != 1 || !strings.EqualFold(strings.TrimSpace(expected[0]), identity.ID)) {
		c.Header("Cache-Control", "no-store")
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "server_id_mismatch", "message": "Server instance changed. Reconnect before retrying."})
		return
	}
	c.Next()
}

// GetServerID returns the authenticated request snapshot, independent of YAML.
func (h *Handler) GetServerID(c *gin.Context) {
	value, _ := c.Get(serverIdentityKey)
	identity, ok := value.(serverIdentity)
	if !ok {
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, identity)
}
