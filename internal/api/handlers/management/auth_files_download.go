package management

import (
	"archive/zip"
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type authDownloadFile struct {
	Name string
	Data []byte
}

type managedAuthFileSnapshot struct {
	data []byte
	info fs.FileInfo
}

type authFilesArchiveRequest struct {
	All   bool     `json:"all"`
	Names []string `json:"names"`
}

func (files credentialFiles) readManagedAuthFile(name string) ([]byte, string, string, error) {
	root, _, authDir, errRoot := files.openManagedAuthRootSnapshot()
	if errRoot != nil {
		return nil, "", "", errRoot
	}
	defer closeManagedAuthRoot(root)
	return readManagedAuthFileAtRoot(root, authDir, name)
}

func readManagedAuthFileAtRoot(root *os.Root, authDir, name string) ([]byte, string, string, error) {
	return readManagedAuthFileAtRootForOS(root, authDir, name, runtime.GOOS)
}

func readManagedAuthFileAtRootForOS(root *os.Root, authDir, name, goos string) ([]byte, string, string, error) {
	_, displayName, errResolve := resolveManagedAuthFilePathAtRoot(root, authDir, name)
	if errResolve != nil {
		return nil, "", "", errResolve
	}
	actualName, errActual := actualManagedAuthFileNameAtRootForOS(root, displayName, goos)
	if errActual != nil {
		return nil, displayName, filepath.Join(authDir, filepath.FromSlash(displayName)), fmt.Errorf("resolve auth file name: %w", errActual)
	}
	displayName = actualName
	relativePath := filepath.FromSlash(displayName)
	snapshot, errRead := captureManagedAuthFileSnapshotAtRoot(root, relativePath)
	if errRead != nil {
		return nil, displayName, filepath.Join(authDir, relativePath), errRead
	}
	return snapshot.data, displayName, filepath.Join(authDir, relativePath), nil
}

func captureManagedAuthFileSnapshotAtRoot(root *os.Root, relativePath string) (snapshot managedAuthFileSnapshot, err error) {
	parentRoot, leaf, closeParent, errParent := openManagedAuthSnapshotParent(root, relativePath)
	if errParent != nil {
		return managedAuthFileSnapshot{}, errParent
	}
	defer func() {
		if errClose := closeParent(); errClose != nil {
			err = errors.Join(err, fmt.Errorf("close managed auth parent: %w", errClose))
		}
	}()
	before, errBefore := parentRoot.Lstat(leaf)
	if errBefore != nil {
		return managedAuthFileSnapshot{}, errBefore
	}
	if errValidate := validateManagedAuthSnapshotFile(before); errValidate != nil {
		return managedAuthFileSnapshot{}, errValidate
	}
	file, errOpen := parentRoot.Open(leaf)
	if errOpen != nil {
		return managedAuthFileSnapshot{}, errOpen
	}
	defer func() {
		if errClose := file.Close(); errClose != nil {
			err = errors.Join(err, fmt.Errorf("close managed auth file: %w", errClose))
		}
	}()
	opened, errOpened := file.Stat()
	after, errAfter := parentRoot.Lstat(leaf)
	if errOpened != nil || errAfter != nil {
		return managedAuthFileSnapshot{}, errors.Join(errOpened, errAfter)
	}
	if errValidate := validateManagedAuthSnapshotFile(opened); errValidate != nil {
		return managedAuthFileSnapshot{}, errValidate
	}
	if errValidate := validateManagedAuthSnapshotFile(after); errValidate != nil {
		return managedAuthFileSnapshot{}, errValidate
	}
	if !os.SameFile(before, opened) || !os.SameFile(after, opened) {
		return managedAuthFileSnapshot{}, errors.New("managed auth path changed while opening")
	}
	data, errRead := io.ReadAll(file)
	if errRead != nil {
		return managedAuthFileSnapshot{}, errRead
	}
	return managedAuthFileSnapshot{data: data, info: opened}, nil
}

func openManagedAuthSnapshotParent(root *os.Root, relativePath string) (*os.Root, string, func() error, error) {
	if root == nil {
		return nil, "", nil, errors.New("managed auth root is nil")
	}
	clean := filepath.Clean(filepath.FromSlash(strings.TrimSpace(relativePath)))
	if clean == "." || clean == ".." || filepath.IsAbs(clean) || filepath.VolumeName(clean) != "" || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) {
		return nil, "", nil, errInvalidAuthFileName
	}
	parts := strings.Split(clean, string(os.PathSeparator))
	current := root
	owned := false
	closeCurrent := func() error {
		if !owned {
			return nil
		}
		return current.Close()
	}
	for _, component := range parts[:len(parts)-1] {
		before, errBefore := current.Lstat(component)
		if errBefore != nil {
			return nil, "", nil, errors.Join(errBefore, closeCurrent())
		}
		if before.Mode()&os.ModeSymlink != 0 || !before.IsDir() {
			return nil, "", nil, errors.Join(errors.New("managed auth path component is not a stable directory"), closeCurrent())
		}
		next, errOpen := current.OpenRoot(component)
		if errOpen != nil {
			return nil, "", nil, errors.Join(errOpen, closeCurrent())
		}
		opened, errOpened := next.Stat(".")
		after, errAfter := current.Lstat(component)
		if errOpened != nil || errAfter != nil || after.Mode()&os.ModeSymlink != 0 || !after.IsDir() || !os.SameFile(before, opened) || !os.SameFile(after, opened) {
			return nil, "", nil, errors.Join(errOpened, errAfter, next.Close(), closeCurrent(), errors.New("managed auth path component changed while opening"))
		}
		if errClose := closeCurrent(); errClose != nil {
			return nil, "", nil, errors.Join(errClose, next.Close())
		}
		current = next
		owned = true
	}
	return current, parts[len(parts)-1], closeCurrent, nil
}

func validateManagedAuthSnapshotFile(info fs.FileInfo) error {
	if info == nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return errors.New("managed auth path is not a regular file")
	}
	return nil
}

func sameManagedAuthFileSnapshot(a, b managedAuthFileSnapshot) bool {
	return a.info != nil && b.info != nil && os.SameFile(a.info, b.info) && bytes.Equal(a.data, b.data)
}

func (files credentialFiles) readDownloadAuthFile(name string) (*authDownloadFile, int, error) {
	root, _, authDir, errRoot := files.openManagedAuthRootSnapshot()
	if errRoot != nil {
		if errors.Is(errRoot, fs.ErrNotExist) {
			return nil, http.StatusNotFound, fmt.Errorf("file not found")
		}
		return nil, http.StatusInternalServerError, errRoot
	}
	defer closeManagedAuthRoot(root)
	return readDownloadAuthFileAtRoot(root, authDir, name)
}

func readDownloadAuthFileAtRoot(root *os.Root, authDir, name string) (*authDownloadFile, int, error) {
	data, displayName, _, err := readManagedAuthFileAtRoot(root, authDir, name)
	if err != nil {
		if errors.Is(err, errInvalidAuthFileName) {
			return nil, http.StatusBadRequest, err
		}
		if errors.Is(err, fs.ErrNotExist) {
			return nil, http.StatusNotFound, fmt.Errorf("file not found")
		}
		return nil, http.StatusInternalServerError, fmt.Errorf("failed to read file: %w", err)
	}
	if errAccess := validateExplicitManagedAuthFileAccess(displayName, data); errAccess != nil {
		return nil, http.StatusBadRequest, errAccess
	}
	return &authDownloadFile{Name: displayName, Data: data}, http.StatusOK, nil
}

func validateExplicitManagedAuthFileAccess(name string, data []byte) error {
	if isTopLevelManagedAuthName(name) || coreauth.IsRetiredGeminiCLIAuthFileData(data) {
		return nil
	}
	return errInvalidAuthFileName
}

func (storage credentialFiles) listAllDownloadAuthFiles() ([]authDownloadFile, error) {
	root, _, authDir, errRoot := storage.openManagedAuthRootSnapshot()
	if errRoot != nil {
		return nil, errRoot
	}
	defer closeManagedAuthRoot(root)
	names, err := listAllManageableAuthFileNamesAtRoot(root, authDir)
	if err != nil {
		return nil, fmt.Errorf("failed to read auth dir: %w", err)
	}
	files := make([]authDownloadFile, 0, len(names))
	for _, name := range names {
		file, _, errRead := readDownloadAuthFileAtRoot(root, authDir, name)
		if errRead != nil {
			return nil, errRead
		}
		files = append(files, *file)
	}
	sort.Slice(files, func(i, j int) bool {
		return strings.ToLower(files[i].Name) < strings.ToLower(files[j].Name)
	})
	return files, nil
}

func (op credentialOperation) loadDownloadAuthFiles(names []string) ([]authDownloadFile, int, error) {
	root, lexicalAuthDir, authDir, errRoot := op.openManagedAuthRootSnapshot()
	if errRoot != nil {
		status := http.StatusInternalServerError
		if errors.Is(errRoot, fs.ErrNotExist) {
			status = http.StatusNotFound
		}
		return nil, status, errRoot
	}
	defer closeManagedAuthRoot(root)
	var errCanonical error
	names, errCanonical = op.canonicalAuthFileNamesAtRoot(root, lexicalAuthDir, authDir, names)
	if errCanonical != nil {
		return nil, managedAuthPathErrorStatus(errCanonical), errCanonical
	}
	if len(names) == 0 {
		return nil, http.StatusBadRequest, fmt.Errorf("names is required")
	}
	files := make([]authDownloadFile, 0, len(names))
	for _, name := range names {
		file, status, err := readDownloadAuthFileAtRoot(root, authDir, name)
		if err != nil {
			return nil, status, err
		}
		files = append(files, *file)
	}
	return files, http.StatusOK, nil
}

func buildAuthFilesArchive(files []authDownloadFile) ([]byte, error) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, file := range files {
		w, err := zw.Create(file.Name)
		if err != nil {
			_ = zw.Close()
			return nil, fmt.Errorf("create zip entry %s: %w", file.Name, err)
		}
		if _, err = w.Write(file.Data); err != nil {
			_ = zw.Close()
			return nil, fmt.Errorf("write zip entry %s: %w", file.Name, err)
		}
	}
	if err := zw.Close(); err != nil {
		return nil, fmt.Errorf("finalize zip archive: %w", err)
	}
	return buf.Bytes(), nil
}

// Download single auth file by name
func (h *Handler) DownloadAuthFile(c *gin.Context) {
	name := strings.TrimSpace(c.Query("name"))
	file, status, err := h.credentialFiles().readDownloadAuthFile(name)
	if err != nil {
		c.JSON(status, gin.H{"error": err.Error()})
		return
	}
	c.Header("Content-Disposition", fmt.Sprintf("attachment; filename=\"%s\"", filepath.Base(file.Name)))
	c.Data(http.StatusOK, "application/json", file.Data)
}

// DownloadAuthFilesArchive downloads all or selected auth files as a zip archive.
func (h *Handler) DownloadAuthFilesArchive(c *gin.Context) {
	var req authFilesArchiveRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	if req.All && len(req.Names) > 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "all and names are mutually exclusive"})
		return
	}
	if !req.All && len(req.Names) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "all or names is required"})
		return
	}

	var (
		files []authDownloadFile
		err   error
	)
	if req.All {
		files, err = h.credentialFiles().listAllDownloadAuthFiles()
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, fs.ErrNotExist) {
				status = http.StatusNotFound
			}
			c.JSON(status, gin.H{"error": err.Error()})
			return
		}
	} else {
		var status int
		files, status, err = h.credentialOperation().loadDownloadAuthFiles(req.Names)
		if err != nil {
			c.JSON(status, gin.H{"error": err.Error()})
			return
		}
	}

	archive, err := buildAuthFilesArchive(files)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.Header("Content-Disposition", `attachment; filename="auth-files.zip"`)
	c.Data(http.StatusOK, "application/zip", archive)
}
