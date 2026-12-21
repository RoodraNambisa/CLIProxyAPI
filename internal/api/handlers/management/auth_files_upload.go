package management

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialweight"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Upload auth file: multipart or raw JSON with ?name=
func (h *Handler) UploadAuthFile(c *gin.Context) {
	h.credentialOperation().uploadAuthFile(c)
}

func (op credentialOperation) uploadAuthFile(c *gin.Context) {
	if op.owner.manager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}
	ctx := c.Request.Context()

	fileHeaders, errMultipart := op.multipartAuthFileHeaders(c)
	if errMultipart != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("invalid multipart form: %v", errMultipart)})
		return
	}
	if len(fileHeaders) == 1 {
		if _, errUpload := op.storeUploadedAuthFile(ctx, fileHeaders[0]); errUpload != nil {
			if errors.Is(errUpload, errAuthFileMustBeJSON) || errors.Is(errUpload, errInvalidAuthFileName) || errors.Is(errUpload, errInvalidAuthFileData) || errors.Is(errUpload, errChatGPTWebAuthUpload) {
				message := errUpload.Error()
				if errors.Is(errUpload, errAuthFileMustBeJSON) {
					message = "file must be .json"
				}
				c.JSON(http.StatusBadRequest, gin.H{"error": message})
				return
			}
			status := http.StatusInternalServerError
			if errors.Is(errUpload, context.Canceled) || errors.Is(errUpload, context.DeadlineExceeded) {
				status = http.StatusRequestTimeout
			} else if errors.Is(errUpload, errGeminiCLIAuthGone) {
				status = http.StatusGone
			} else if errors.Is(errUpload, errAuthFileQuarantined) || errors.Is(errUpload, errCodexAuthRetained) {
				status = http.StatusConflict
			}
			c.JSON(status, gin.H{"error": errUpload.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
		return
	}
	if len(fileHeaders) > 1 {
		uploaded := make([]string, 0, len(fileHeaders))
		failed := make([]gin.H, 0)
		for _, file := range fileHeaders {
			name, errUpload := op.storeUploadedAuthFile(ctx, file)
			if errUpload != nil {
				failureName := ""
				if file != nil {
					failureName = filepath.Base(file.Filename)
				}
				msg := errUpload.Error()
				if errors.Is(errUpload, errAuthFileMustBeJSON) {
					msg = "file must be .json"
				}
				failure := gin.H{"name": failureName, "error": msg}
				if errors.Is(errUpload, errAuthFileMustBeJSON) || errors.Is(errUpload, errInvalidAuthFileName) || errors.Is(errUpload, errInvalidAuthFileData) || errors.Is(errUpload, errChatGPTWebAuthUpload) {
					failure["status"] = http.StatusBadRequest
				} else if errors.Is(errUpload, context.Canceled) || errors.Is(errUpload, context.DeadlineExceeded) {
					failure["status"] = http.StatusRequestTimeout
				} else if errors.Is(errUpload, errGeminiCLIAuthGone) {
					failure["status"] = http.StatusGone
				} else if errors.Is(errUpload, errAuthFileQuarantined) || errors.Is(errUpload, errCodexAuthRetained) {
					failure["status"] = http.StatusConflict
				}
				failed = append(failed, failure)
				continue
			}
			uploaded = append(uploaded, name)
		}
		if len(failed) > 0 {
			c.JSON(http.StatusMultiStatus, gin.H{
				"status":   "partial",
				"uploaded": len(uploaded),
				"files":    uploaded,
				"failed":   failed,
			})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok", "uploaded": len(uploaded), "files": uploaded})
		return
	}
	if c.ContentType() == "multipart/form-data" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "no files uploaded"})
		return
	}
	name := strings.TrimSpace(c.Query("name"))
	if isUnsafeAuthFileName(name) {
		c.JSON(400, gin.H{"error": "invalid name"})
		return
	}
	if !strings.HasSuffix(strings.ToLower(name), ".json") {
		c.JSON(400, gin.H{"error": "name must end with .json"})
		return
	}
	data, err := io.ReadAll(c.Request.Body)
	if err != nil {
		c.JSON(400, gin.H{"error": "failed to read body"})
		return
	}
	if err = op.writeAuthFile(ctx, filepath.Base(name), data); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusRequestTimeout
		} else if errors.Is(err, errInvalidAuthFileName) || errors.Is(err, errInvalidAuthFileData) || errors.Is(err, errChatGPTWebAuthUpload) {
			status = http.StatusBadRequest
		} else if errors.Is(err, errGeminiCLIAuthGone) {
			status = http.StatusGone
		} else if errors.Is(err, errAuthFileQuarantined) || errors.Is(err, errCodexAuthRetained) {
			status = http.StatusConflict
		}
		c.JSON(status, gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{"status": "ok"})
}

func (files credentialFiles) multipartAuthFileHeaders(c *gin.Context) ([]*multipart.FileHeader, error) {
	if c == nil || c.ContentType() != "multipart/form-data" {
		return nil, nil
	}
	form, err := c.MultipartForm()
	if err != nil {
		return nil, err
	}
	if form == nil || len(form.File) == 0 {
		return nil, nil
	}

	keys := make([]string, 0, len(form.File))
	for key := range form.File {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	headers := make([]*multipart.FileHeader, 0)
	for _, key := range keys {
		headers = append(headers, form.File[key]...)
	}
	return headers, nil
}

func (op credentialOperation) storeUploadedAuthFile(ctx context.Context, file *multipart.FileHeader) (string, error) {
	if file == nil {
		return "", fmt.Errorf("no file uploaded")
	}
	name := filepath.Base(strings.TrimSpace(file.Filename))
	if isUnsafeAuthFileName(name) {
		return "", errInvalidAuthFileName
	}
	if !strings.HasSuffix(strings.ToLower(name), ".json") {
		return "", errAuthFileMustBeJSON
	}
	src, err := file.Open()
	if err != nil {
		return "", fmt.Errorf("failed to open uploaded file: %w", err)
	}
	defer src.Close()

	data, err := io.ReadAll(src)
	if err != nil {
		return "", fmt.Errorf("failed to read uploaded file: %w", err)
	}
	if err := op.writeAuthFile(ctx, name, data); err != nil {
		return "", err
	}
	return name, nil
}

func (op credentialOperation) writeAuthFile(ctx context.Context, name string, data []byte) error {
	root, _, authDir, errRoot := op.openManagedAuthRootSnapshot()
	if errRoot != nil {
		return errRoot
	}
	defer closeManagedAuthRoot(root)
	dst, displayName, errResolve := resolveManagedAuthFilePathAtRoot(root, authDir, filepath.Base(name))
	if errResolve != nil {
		return errResolve
	}
	relativePath := filepath.FromSlash(displayName)
	retired, metadata, errParse := parseRetiredGeminiCLIAuthFile(data)
	if errParse != nil {
		return fmt.Errorf("%w: %v", errInvalidAuthFileData, errParse)
	}
	if retired {
		return errGeminiCLIAuthGone
	}
	if errWeight := credentialweight.ValidateMetadataJSON(data); errWeight != nil {
		return fmt.Errorf("%w: %v", errInvalidAuthFileData, errWeight)
	}
	data, errParse = op.applyCodexFingerprintUploadDefault(data, metadata)
	if errParse != nil {
		return fmt.Errorf("%w: %v", errInvalidAuthFileData, errParse)
	}
	auth, errBuild := op.buildAuthFromFileData(dst, data)
	if errBuild != nil {
		return errBuild
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		return errChatGPTWebAuthUpload
	}
	lockedCtx := ctx
	unlockAuthMutation := func() {}
	if op.resources != nil && op.owner.manager != nil {
		var errLock error
		lockedCtx, unlockAuthMutation, errLock = op.owner.manager.LockAuthMutation(ctx, auth)
		if errLock != nil {
			return fmt.Errorf("lock auth upload: %w", errLock)
		}
	}
	defer unlockAuthMutation()
	if !op.current() {
		return coreauth.ErrAuthMutationIdentityChanged
	}
	unlockOperation, errOperationLock := lockManagedAuthFileOperationContext(lockedCtx, dst)
	if errOperationLock != nil {
		return fmt.Errorf("lock auth upload operation: %w", errOperationLock)
	}
	defer unlockOperation()
	errWrite := func() (err error) {
		unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(lockedCtx, root)
		if errMutationLock != nil {
			return fmt.Errorf("lock auth directory for upload: %w", errMutationLock)
		}
		defer func() { err = errors.Join(err, unlockRootMutation()) }()
		unlockPath, errPathLock := authfileguard.LockContext(lockedCtx, dst)
		if errPathLock != nil {
			return fmt.Errorf("lock auth upload path: %w", errPathLock)
		}
		defer unlockPath()
		if authfileguard.IsRetired(dst) {
			return coreauth.ErrRetiredGeminiCLIAuthReadOnly
		}
		if authfileguard.IsQuarantined(dst) {
			return errAuthFileQuarantined
		}
		if existingData, errRead := root.ReadFile(relativePath); errRead == nil {
			if isChatGPTWebAuthFileData(existingData) {
				return errChatGPTWebAuthUpload
			}
			if isRetainedCodexAuthFileData(existingData) {
				return errCodexAuthRetained
			}
			if errRetired := coreauth.RejectRetiredGeminiCLIAuthFileMutation(existingData); errRetired != nil {
				authfileguard.MarkRetired(dst)
				return errRetired
			}
		} else if !errors.Is(errRead, os.ErrNotExist) {
			return fmt.Errorf("failed to read existing auth file: %w", errRead)
		}
		return writeAuthFileSafely(lockedCtx, root, relativePath, data)
	}()
	if errWrite != nil {
		if errors.Is(errWrite, coreauth.ErrRetiredGeminiCLIAuthReadOnly) {
			return errGeminiCLIAuthGone
		}
		return fmt.Errorf("failed to write file: %w", errWrite)
	}
	if err := op.upsertAuthRecord(lockedCtx, auth); err != nil {
		return err
	}
	return nil
}

func (files credentialFiles) applyCodexFingerprintUploadDefault(data []byte, metadata map[string]any) ([]byte, error) {
	provider, _ := metadata["type"].(string)
	if !strings.EqualFold(strings.TrimSpace(provider), "codex") {
		return data, nil
	}
	if _, configured := metadata[codex.FingerprintModeMetadataKey]; configured {
		return data, nil
	}

	mode := config.DefaultCodexFingerprintMode
	if cfg := files.config; cfg != nil {
		mode = cfg.CodexFingerprint.ResolvedDefaultMode()
	}
	updated, errSet := sjson.SetBytes(data, codex.FingerprintModeMetadataKey, mode)
	if errSet != nil {
		return nil, fmt.Errorf("set Codex fingerprint upload default: %w", errSet)
	}
	return updated, nil
}

func isChatGPTWebAuthFileData(data []byte) bool {
	return strings.EqualFold(strings.TrimSpace(gjson.GetBytes(data, "type").String()), chatgptwebauth.Provider)
}

func isRetainedCodexAuthFileData(data []byte) bool {
	return strings.EqualFold(strings.TrimSpace(gjson.GetBytes(data, "type").String()), "codex") &&
		strings.EqualFold(strings.TrimSpace(gjson.GetBytes(data, "deletion_state").String()), coreauth.ChatGPTWebDeletionStateRetained)
}

func writeAuthFileSafely(ctx context.Context, root *os.Root, relativePath string, data []byte) (err error) {
	if root == nil {
		return fmt.Errorf("auth root is nil")
	}
	tempPath := filepath.Join(filepath.Dir(relativePath), ".auth-upload-"+uuid.NewString())
	tempFile, errCreate := root.OpenFile(tempPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errCreate != nil {
		return errCreate
	}
	defer func() { _ = root.Remove(tempPath) }()
	if errChmod := tempFile.Chmod(0o600); errChmod != nil {
		_ = tempFile.Close()
		return errChmod
	}
	if _, errWrite := tempFile.Write(data); errWrite != nil {
		_ = tempFile.Close()
		return errWrite
	}
	if errSync := tempFile.Sync(); errSync != nil {
		_ = tempFile.Close()
		return errSync
	}
	if errClose := tempFile.Close(); errClose != nil {
		return errClose
	}
	unlockTarget, errLock := authfileguard.LockRootTargetContext(ctx, root, relativePath)
	if errLock != nil {
		return fmt.Errorf("lock auth upload target: %w", errLock)
	}
	defer func() { err = errors.Join(err, unlockTarget()) }()
	if existing, errRead := root.ReadFile(relativePath); errRead == nil {
		if isChatGPTWebAuthFileData(existing) {
			return errChatGPTWebAuthUpload
		}
		if isRetainedCodexAuthFileData(existing) {
			return errCodexAuthRetained
		}
		if errRetired := coreauth.RejectRetiredGeminiCLIAuthFileMutation(existing); errRetired != nil {
			return errRetired
		}
	} else if !errors.Is(errRead, os.ErrNotExist) {
		return errRead
	}
	if errRename := root.Rename(tempPath, relativePath); errRename != nil {
		return errRename
	}
	return syncManagedAuthDirectory(root, filepath.Dir(relativePath))
}
