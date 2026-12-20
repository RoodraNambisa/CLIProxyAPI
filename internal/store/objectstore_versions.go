package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	internalcodex "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialweight"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func objectAuthWriteID(info minio.ObjectInfo) string {
	if info.Metadata != nil {
		if writeID := strings.TrimSpace(info.Metadata.Get(objectStoreWriteIDMetadata)); writeID != "" {
			return writeID
		}
	}
	for key, value := range info.UserMetadata {
		if strings.EqualFold(strings.TrimSpace(key), "Cliproxy-Write-Id") {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func (s *ObjectTokenStore) deleteAuthObjectConditionally(ctx context.Context, path string, remoteState objectAuthWritePrecondition) error {
	if !remoteState.exists {
		return nil
	}
	if strings.TrimSpace(remoteState.etag) == "" {
		return fmt.Errorf("object store: missing ETag precondition for auth deletion")
	}
	rel, errRel := filepath.Rel(s.authDir, path)
	if errRel != nil {
		return fmt.Errorf("object store: resolve auth relative path: %w", errRel)
	}
	fullKey := s.prefixedKey(objectStoreAuthPrefix + "/" + filepath.ToSlash(rel))
	if !stableObjectVersionID(remoteState.versionID) {
		if errRemove := s.deleteAuthObjectIfMatch(ctx, fullKey, remoteState.etag); errRemove != nil {
			state, errProbe := s.authObjectDeleteState(ctx, path, remoteState)
			if errProbe == nil && state == authDeleteProbeAbsent {
				return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeCommitted, errRemove)
			}
			return errors.Join(errRemove, wrapOptionalError("object store: verify conditional auth deletion", errProbe))
		}
		state, errProbe := s.authObjectDeleteState(ctx, path, remoteState)
		if errProbe != nil {
			return errProbe
		}
		if state == authDeleteProbeAbsent {
			return nil
		}
		return fmt.Errorf("object store: auth object generation changed while deleting %s", fullKey)
	}
	versions, errVersions := s.authObjectVersionsForDeletion(ctx, fullKey, remoteState.versionID)
	if errVersions != nil {
		return errVersions
	}
	var acknowledgementErrors []error
	if errRemove := s.deleteAuthObjectVersion(ctx, fullKey, remoteState.versionID); errRemove != nil {
		if !deleteOutcomeIsCommitted(errRemove) {
			return fmt.Errorf("object store: delete current auth object version %s: %w", fullKey, errRemove)
		}
		acknowledgementErrors = append(acknowledgementErrors, errRemove)
	}
	current, errCurrent := s.authObjectCurrentState(ctx, fullKey)
	if errCurrent != nil {
		return errCurrent
	}
	if current.exists && !objectVersionIDInSet(current.versionID, versions, remoteState.versionID) {
		return fmt.Errorf("object store: auth object generation changed while deleting %s", fullKey)
	}
	for _, versionID := range versions {
		if versionID == remoteState.versionID {
			continue
		}
		if errRemove := s.deleteAuthObjectVersion(ctx, fullKey, versionID); errRemove != nil {
			if !deleteOutcomeIsCommitted(errRemove) {
				return fmt.Errorf("object store: delete historical auth object version %s: %w", fullKey, errRemove)
			}
			acknowledgementErrors = append(acknowledgementErrors, errRemove)
		}
	}
	state, errProbe := s.authObjectDeleteState(ctx, path, remoteState)
	if errProbe != nil {
		return errProbe
	}
	if state == authDeleteProbeAbsent {
		if len(acknowledgementErrors) > 0 {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeCommitted, errors.Join(acknowledgementErrors...))
		}
		return nil
	}
	return fmt.Errorf("object store: auth object generation changed while deleting %s", fullKey)
}

func (s *ObjectTokenStore) deleteAuthObjectVersion(ctx context.Context, fullKey, versionID string) error {
	errRemove := s.client.RemoveObject(ctx, s.cfg.Bucket, fullKey, minio.RemoveObjectOptions{VersionID: versionID})
	if errRemove == nil {
		return nil
	}
	exists, errProbe := s.authObjectVersionExists(ctx, fullKey, versionID)
	if errProbe != nil {
		return errors.Join(errRemove, fmt.Errorf("verify deleted auth object version: %w", errProbe))
	}
	if exists {
		return errRemove
	}
	return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeCommitted, errRemove)
}

func (s *ObjectTokenStore) authObjectVersionExists(ctx context.Context, fullKey, versionID string) (bool, error) {
	objects := s.client.ListObjects(ctx, s.cfg.Bucket, minio.ListObjectsOptions{
		Prefix:       fullKey,
		Recursive:    true,
		WithVersions: true,
	})
	for object := range objects {
		if object.Err != nil {
			return false, object.Err
		}
		if object.Key == fullKey && strings.TrimSpace(object.VersionID) == strings.TrimSpace(versionID) {
			return true, nil
		}
	}
	return false, nil
}

func (s *ObjectTokenStore) deleteAuthObjectIfMatch(ctx context.Context, fullKey, etag string) error {
	headers := make(http.Header)
	headers.Set("If-Match", fmt.Sprintf(`"%s"`, strings.Trim(strings.TrimSpace(etag), `"`)))
	presignedURL, errPresign := s.client.PresignHeader(ctx, http.MethodDelete, s.cfg.Bucket, fullKey, time.Minute, nil, headers)
	if errPresign != nil {
		return fmt.Errorf("object store: prepare conditional delete for %s: %w", fullKey, errPresign)
	}
	request, errRequest := http.NewRequestWithContext(ctx, http.MethodDelete, presignedURL.String(), nil)
	if errRequest != nil {
		return fmt.Errorf("object store: create conditional delete request for %s: %w", fullKey, errRequest)
	}
	request.Header.Set("If-Match", headers.Get("If-Match"))
	response, errDo := s.conditionalHTTPClient().Do(request)
	if errDo != nil {
		return fmt.Errorf("object store: conditional delete object %s: %w", fullKey, sanitizeObjectStoreRequestError(errDo))
	}
	_, errDrain := io.Copy(io.Discard, io.LimitReader(response.Body, 1<<20))
	errClose := response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("object store: conditional delete object %s: status %s", fullKey, response.Status)
	}
	if errDrain != nil || errClose != nil {
		return fmt.Errorf("object store: finish conditional delete object %s: %w", fullKey, errors.Join(errDrain, errClose))
	}
	return nil
}

func (s *ObjectTokenStore) authObjectCurrentState(ctx context.Context, fullKey string) (objectAuthWritePrecondition, error) {
	info, errStat := s.client.StatObject(ctx, s.cfg.Bucket, fullKey, minio.StatObjectOptions{})
	if errStat != nil {
		if isObjectNotFound(errStat) {
			return objectAuthWritePrecondition{}, nil
		}
		return objectAuthWritePrecondition{}, fmt.Errorf("object store: inspect auth object after version deletion %s: %w", fullKey, errStat)
	}
	return objectAuthWritePrecondition{
		etag:         strings.Trim(strings.TrimSpace(info.ETag), `"`),
		versionID:    strings.TrimSpace(info.VersionID),
		writeID:      objectAuthWriteID(info),
		lastModified: info.LastModified,
		exists:       true,
	}, nil
}

func objectVersionIDInSet(versionID string, versions []string, excluded string) bool {
	versionID = strings.TrimSpace(versionID)
	for _, candidate := range versions {
		if candidate != excluded && candidate == versionID {
			return true
		}
	}
	return false
}

func (s *ObjectTokenStore) authObjectVersionsForDeletion(ctx context.Context, fullKey, expectedVersionID string) ([]string, error) {
	versions := make([]string, 0, 4)
	expectedFound := false
	expectedLatest := false
	objects := s.client.ListObjects(ctx, s.cfg.Bucket, minio.ListObjectsOptions{
		Prefix:       fullKey,
		Recursive:    true,
		WithVersions: true,
	})
	for object := range objects {
		if object.Err != nil {
			return nil, fmt.Errorf("object store: list auth object versions %s: %w", fullKey, object.Err)
		}
		if object.Key != fullKey {
			continue
		}
		versionID := strings.TrimSpace(object.VersionID)
		if versionID == "" {
			return nil, fmt.Errorf("object store: auth object version %s has no version ID", fullKey)
		}
		versions = append(versions, versionID)
		if versionID == expectedVersionID {
			expectedFound = true
			expectedLatest = object.IsLatest
		}
	}
	if !expectedFound || !expectedLatest {
		return nil, authfileguard.ErrDeleteGenerationUncertain
	}
	return versions, nil
}

func sanitizeObjectStoreRequestError(err error) error {
	var requestErr *url.Error
	if errors.As(err, &requestErr) && requestErr != nil && requestErr.Err != nil {
		return requestErr.Err
	}
	return err
}

func (s *ObjectTokenStore) conditionalHTTPClient() *http.Client {
	if s != nil && s.httpClient != nil {
		return s.httpClient
	}
	return http.DefaultClient
}

func (s *ObjectTokenStore) putObject(ctx context.Context, key string, data []byte, contentType string) error {
	if len(data) == 0 {
		return s.deleteObject(ctx, key)
	}
	fullKey := s.prefixedKey(key)
	reader := bytes.NewReader(data)
	_, err := s.client.PutObject(ctx, s.cfg.Bucket, fullKey, reader, int64(len(data)), minio.PutObjectOptions{
		ContentType: contentType,
	})
	if err != nil {
		return fmt.Errorf("object store: put object %s: %w", fullKey, err)
	}
	return nil
}

func (s *ObjectTokenStore) deleteObject(ctx context.Context, key string) error {
	fullKey := s.prefixedKey(key)
	err := s.client.RemoveObject(ctx, s.cfg.Bucket, fullKey, minio.RemoveObjectOptions{})
	if err != nil {
		if isObjectNotFound(err) {
			return nil
		}
		return fmt.Errorf("object store: delete object %s: %w", fullKey, err)
	}
	return nil
}

func (s *ObjectTokenStore) prefixedKey(key string) string {
	key = strings.TrimLeft(key, "/")
	if s.cfg.Prefix == "" {
		return key
	}
	return strings.TrimLeft(s.cfg.Prefix+"/"+key, "/")
}

func (s *ObjectTokenStore) resolveAuthPath(auth *cliproxyauth.Auth) (string, error) {
	if auth == nil {
		return "", fmt.Errorf("object store: auth is nil")
	}
	if auth.Attributes != nil {
		if path := strings.TrimSpace(auth.Attributes["path"]); path != "" {
			if filepath.IsAbs(path) {
				return path, nil
			}
			return filepath.Join(s.authDir, path), nil
		}
	}
	fileName := strings.TrimSpace(auth.FileName)
	if fileName == "" {
		fileName = strings.TrimSpace(auth.ID)
	}
	if fileName == "" {
		return "", fmt.Errorf("object store: auth %s missing filename", auth.ID)
	}
	if !strings.HasSuffix(strings.ToLower(fileName), ".json") {
		fileName += ".json"
	}
	return filepath.Join(s.authDir, fileName), nil
}

func (s *ObjectTokenStore) resolveDeletePath(id string) (string, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return "", fmt.Errorf("object store: id is empty")
	}
	// Absolute paths are honored as-is; callers must ensure they point inside the mirror.
	if filepath.IsAbs(id) {
		return id, nil
	}
	// Treat any non-absolute id (including nested like "team/foo") as relative to the mirror authDir.
	// Normalize separators and guard against path traversal.
	clean := filepath.Clean(filepath.FromSlash(id))
	if clean == "." || clean == ".." || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("object store: invalid auth identifier %s", id)
	}
	// Ensure .json suffix.
	if !strings.HasSuffix(strings.ToLower(clean), ".json") {
		clean += ".json"
	}
	return filepath.Join(s.authDir, clean), nil
}

func (s *ObjectTokenStore) relativeAuthPath(path string) (string, error) {
	relativePath, errRel := filepath.Rel(s.authDir, filepath.Clean(path))
	if errRel != nil {
		return "", fmt.Errorf("object store: resolve auth relative path: %w", errRel)
	}
	if relativePath == "." || relativePath == ".." || strings.HasPrefix(relativePath, ".."+string(os.PathSeparator)) || filepath.IsAbs(relativePath) {
		return "", fmt.Errorf("object store: auth path is outside mirror directory")
	}
	if errReserved := rejectReservedAuthLockPath(relativePath); errReserved != nil {
		return "", fmt.Errorf("object store: %w", errReserved)
	}
	return relativePath, nil
}

func (s *ObjectTokenStore) readAuthFile(path, baseDir string) (*cliproxyauth.Auth, error) {
	unlockPath := authfileguard.Lock(path)
	defer unlockPath()
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read file: %w", err)
	}
	if len(data) == 0 {
		return nil, nil
	}
	if cliproxyauth.IsRetiredGeminiCLIAuthFileData(data) {
		authfileguard.MarkRetired(path)
	}
	metadata := make(map[string]any)
	if err = json.Unmarshal(data, &metadata); err != nil {
		return nil, fmt.Errorf("unmarshal auth json: %w", err)
	}
	if errWeight := credentialweight.ValidateMetadataJSON(data); errWeight != nil {
		return nil, errWeight
	}
	provider := strings.TrimSpace(valueAsString(metadata["type"]))
	if provider == "" {
		provider = "unknown"
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat auth file: %w", err)
	}
	rel, errRel := filepath.Rel(baseDir, path)
	if errRel != nil {
		rel = filepath.Base(path)
	}
	rel = normalizeAuthID(rel)
	attr := map[string]string{"path": path}
	if email := strings.TrimSpace(valueAsString(metadata["email"])); email != "" {
		attr["email"] = email
	}
	disabled, _ := metadata["disabled"].(bool)
	status := cliproxyauth.StatusActive
	if disabled {
		status = cliproxyauth.StatusDisabled
	}
	auth := &cliproxyauth.Auth{
		ID:               rel,
		Provider:         provider,
		FileName:         rel,
		Label:            labelFor(metadata),
		Status:           status,
		Disabled:         disabled,
		Attributes:       attr,
		Metadata:         metadata,
		CreatedAt:        info.ModTime(),
		UpdatedAt:        info.ModTime(),
		LastRefreshedAt:  time.Time{},
		NextRefreshAfter: time.Time{},
	}
	cliproxyauth.ApplyLifecycleRuntimeState(auth)
	cliproxyauth.ApplyFileBackedGeminiAPIKey(auth)
	if strings.EqualFold(strings.TrimSpace(provider), "codex") {
		if planType := internalcodex.EffectivePlanType(metadata); planType != "" {
			auth.Attributes["plan_type"] = planType
		}
	}
	if errHash := cliproxyauth.SetCanonicalSourceHashAttribute(auth); errHash != nil {
		return nil, fmt.Errorf("canonicalize auth metadata: %w", errHash)
	}
	cliproxyauth.ApplyCustomHeadersFromMetadata(auth)
	return auth, nil
}

func isObjectNotFound(err error) bool {
	if err == nil {
		return false
	}
	resp := minio.ToErrorResponse(err)
	if resp.StatusCode == http.StatusNotFound {
		return true
	}
	switch resp.Code {
	case "NoSuchKey", "NotFound", "NoSuchBucket":
		return true
	}
	return false
}

func isExplicitObjectNotFound(err error) bool {
	return err != nil && minio.ToErrorResponse(err).StatusCode == http.StatusNotFound
}

func objectStorePreconditionFailed(err error) bool {
	if err == nil {
		return false
	}
	response := minio.ToErrorResponse(err)
	return response.StatusCode == http.StatusPreconditionFailed ||
		response.StatusCode == http.StatusConflict ||
		strings.EqualFold(strings.TrimSpace(response.Code), "PreconditionFailed") ||
		strings.EqualFold(strings.TrimSpace(response.Code), "ConditionalRequestConflict")
}

func objectStoreConditionalTargetMissing(err error) bool {
	if err == nil {
		return false
	}
	response := minio.ToErrorResponse(err)
	if response.StatusCode != http.StatusNotFound {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(response.Code)) {
	case "", "nosuchkey", "notfound":
		return true
	default:
		return false
	}
}
