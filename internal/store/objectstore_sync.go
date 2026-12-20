package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// PersistAuthFiles uploads the provided auth files to the object storage backend.
func (s *ObjectTokenStore) PersistAuthFiles(ctx context.Context, _ string, paths ...string) error {
	if len(paths) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	cleanAuthDir := filepath.Clean(s.authDir)
	root, errRoot := os.OpenRoot(cleanAuthDir)
	if errRoot != nil {
		return fmt.Errorf("object store: open auth parent root for persistence: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("object store: close auth root after persistence")
		}
	}()
	unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
	if errMutationLock != nil {
		return fmt.Errorf("object store: lock auth root for persistence: %w", errMutationLock)
	}
	defer func() {
		if errUnlock := unlockRootMutation(); errUnlock != nil {
			log.WithError(errUnlock).Error("object store: unlock auth root after persistence")
		}
	}()

	for _, p := range paths {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		abs := trimmed
		if !filepath.IsAbs(abs) {
			abs = filepath.Join(s.authDir, trimmed)
		}
		relativePath, errRel := s.relativeAuthPath(abs)
		if errRel != nil {
			return errRel
		}
		unlockPath, errPathLock := authfileguard.LockContext(ctx, abs)
		if errPathLock != nil {
			return fmt.Errorf("object store: lock auth path for persistence: %w", errPathLock)
		}
		snapshotPath := filepath.FromSlash(relativePath)
		if errMkdir := mkdirAuthDirectoriesAtRoot(root, filepath.Dir(snapshotPath), 0o700); errMkdir != nil {
			unlockPath()
			return fmt.Errorf("object store: create auth target parent for persistence: %w", errMkdir)
		}
		unlockTarget, errTargetLock := authfileguard.LockRootTargetContext(ctx, root, snapshotPath)
		if errTargetLock != nil {
			unlockPath()
			return fmt.Errorf("object store: lock persistent auth target for persistence: %w", errTargetLock)
		}
		unlockPersistence := func(resultErr error) error {
			errUnlock := unlockTarget()
			unlockPath()
			return errors.Join(resultErr, errUnlock)
		}
		remoteState, remoteData, errRemote := s.inspectAuthObject(ctx, abs)
		if errRemote != nil {
			return unlockPersistence(errRemote)
		}
		snapshot, errSnapshot := captureAuthFileSnapshot(root, snapshotPath)
		if errSnapshot == nil {
			errSnapshot = authfileguard.ValidatePersistSnapshot(ctx, snapshot.data, snapshot.exists)
		}
		if errSnapshot == nil {
			errSnapshot = snapshot.rejectRetiredGeminiCLIAuthPersistence()
		}
		if errors.Is(errSnapshot, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
			authfileguard.MarkRetired(abs)
			if remoteState.exists && !cliproxyauth.IsRetiredGeminiCLIAuthFileData(remoteData) {
				errSnapshot = removeAuthFileAtRootTransactionTargetLockedContext(ctx, root, snapshotPath)
				errSnapshot = unlockPersistence(errSnapshot)
				if errSnapshot != nil {
					return errSnapshot
				}
				continue
			}
		}
		if errSnapshot != nil {
			return unlockPersistence(errSnapshot)
		}

		var errPersist error
		if snapshot.exists {
			if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(remoteData); errRetired != nil {
				if errors.Is(errRetired, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
					authfileguard.MarkRetired(abs)
				}
				errPersist = fmt.Errorf("object store: %w", errRetired)
			} else {
				errPersist = s.uploadAuthData(ctx, abs, snapshot.data, &remoteState)
			}
		} else {
			if !remoteState.exists && authfileguard.DeleteGenerationFromContext(ctx) != nil {
				errPersist = nil
			} else {
				switch matchExpectedAuthDeleteGeneration(ctx, "object:"+filepath.ToSlash(relativePath), objectAuthWriteIdentity(remoteState), stableObjectDeleteIdentity(remoteState), remoteData) {
				case authDeleteGenerationMatched:
					errPersist = s.uploadAuthData(ctx, abs, nil, &remoteState)
				case authDeleteGenerationUncertain:
					errPersist = authfileguard.ErrDeleteGenerationUncertain
				case authDeleteGenerationReplaced:
					if remoteState.exists {
						errPersist = writeAuthFileAtomicallyAtRootTransactionTargetLockedContext(ctx, root, snapshotPath, remoteData, &snapshot)
					}
				}
			}
		}
		if errPersist != nil && deleteOutcomeIsCommitted(errPersist) {
			errPersist = nil
		}
		errPersist = unlockPersistence(errPersist)
		if errPersist != nil {
			return errPersist
		}
	}
	return nil
}

func stableObjectVersionID(versionID string) bool {
	versionID = strings.TrimSpace(versionID)
	return versionID != "" && !strings.EqualFold(versionID, "null")
}

func stableObjectDeleteIdentity(state objectAuthWritePrecondition) bool {
	return !state.exists || stableObjectVersionID(state.versionID)
}

// PersistConfig uploads one validated configuration snapshot.
func (s *ObjectTokenStore) PersistConfig(ctx context.Context) error {
	if err := s.configMirror.persist(ctx, s.configPath, s); err != nil {
		return fmt.Errorf("object store: persist configuration: %w", err)
	}
	return nil
}

func (s *ObjectTokenStore) ensureBucket(ctx context.Context) error {
	exists, err := s.client.BucketExists(ctx, s.cfg.Bucket)
	if err != nil {
		return fmt.Errorf("object store: check bucket: %w", err)
	}
	if exists {
		return nil
	}
	if err = s.client.MakeBucket(ctx, s.cfg.Bucket, minio.MakeBucketOptions{Region: s.cfg.Region}); err != nil {
		return fmt.Errorf("object store: create bucket: %w", err)
	}
	return nil
}

func (s *ObjectTokenStore) syncConfigFromBucket(ctx context.Context, example string) error {
	if err := s.configMirror.sync(ctx, s.configPath, example, s); err != nil {
		return fmt.Errorf("object store: synchronize configuration: %w", err)
	}
	return nil
}

func (s *ObjectTokenStore) syncAuthFromBucket(ctx context.Context) error {
	// NOTE: We intentionally do NOT use os.RemoveAll here.
	// Wiping the directory triggers file watcher delete events, which then
	// propagate deletions to the remote object store (race condition).
	// Instead, we just ensure the directory exists and overwrite files incrementally.
	if err := os.MkdirAll(s.authDir, 0o700); err != nil {
		return fmt.Errorf("object store: create auth directory: %w", err)
	}
	root, errRoot := os.OpenRoot(s.authDir)
	if errRoot != nil {
		return fmt.Errorf("object store: open auth mirror root: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("object store: close auth mirror root after sync")
		}
	}()

	prefix := s.prefixedKey(objectStoreAuthPrefix + "/")
	objectCh := s.client.ListObjects(ctx, s.cfg.Bucket, minio.ListObjectsOptions{
		Prefix:    prefix,
		Recursive: true,
	})
	for object := range objectCh {
		if object.Err != nil {
			return fmt.Errorf("object store: list auth objects: %w", object.Err)
		}
		rel := strings.TrimPrefix(object.Key, prefix)
		if rel == "" || strings.HasSuffix(rel, "/") {
			continue
		}
		relPath := filepath.FromSlash(rel)
		if filepath.IsAbs(relPath) {
			log.WithField("key", object.Key).Warn("object store: skip auth outside mirror")
			continue
		}
		cleanRel := filepath.Clean(relPath)
		if cleanRel == "." || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(os.PathSeparator)) {
			log.WithField("key", object.Key).Warn("object store: skip auth outside mirror")
			continue
		}
		if errReserved := rejectReservedAuthLockPath(cleanRel); errReserved != nil {
			return fmt.Errorf("object store: auth object %s: %w", object.Key, errReserved)
		}
		if err := mkdirAuthDirectoriesAtRoot(root, filepath.Dir(cleanRel), 0o700); err != nil {
			return fmt.Errorf("object store: prepare auth subdir: %w", err)
		}
		reader, errGet := s.client.GetObject(ctx, s.cfg.Bucket, object.Key, minio.GetObjectOptions{})
		if errGet != nil {
			return fmt.Errorf("object store: download auth %s: %w", object.Key, errGet)
		}
		data, errRead := io.ReadAll(reader)
		_ = reader.Close()
		if errRead != nil {
			return fmt.Errorf("object store: read auth %s: %w", object.Key, errRead)
		}
		localSnapshot, errSnapshot := captureAuthFileSnapshot(root, cleanRel)
		if errSnapshot != nil {
			return fmt.Errorf("object store: inspect auth %s before sync: %w", cleanRel, errSnapshot)
		}
		if errWrite := writeAuthMirrorFileAtomicallyAtRootContext(ctx, root, cleanRel, data, &localSnapshot); errWrite != nil {
			return fmt.Errorf("object store: write auth %s: %w", cleanRel, errWrite)
		}
	}
	return nil
}

func (s *ObjectTokenStore) uploadAuth(ctx context.Context, path string, remoteState *objectAuthWritePrecondition) error {
	if path == "" {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return s.uploadAuthData(ctx, path, nil, remoteState)
		}
		return fmt.Errorf("object store: read auth file: %w", err)
	}
	return s.uploadAuthData(ctx, path, data, remoteState)
}

func (s *ObjectTokenStore) uploadAuthData(ctx context.Context, path string, data []byte, remoteState *objectAuthWritePrecondition) error {
	if path == "" {
		return nil
	}
	if data == nil {
		if remoteState != nil {
			return s.deleteAuthObjectConditionally(ctx, path, *remoteState)
		}
		return s.deleteAuthObject(ctx, path)
	}
	rel, err := filepath.Rel(s.authDir, path)
	if err != nil {
		return fmt.Errorf("object store: resolve auth relative path: %w", err)
	}
	key := objectStoreAuthPrefix + "/" + filepath.ToSlash(rel)
	if remoteState != nil {
		return s.putAuthObjectConditionally(ctx, key, data, "application/json", *remoteState)
	}
	fullKey := s.prefixedKey(key)
	reader := bytes.NewReader(data)
	if _, errPut := s.client.PutObject(ctx, s.cfg.Bucket, fullKey, reader, int64(len(data)), minio.PutObjectOptions{ContentType: "application/json"}); errPut != nil {
		return fmt.Errorf("object store: put auth object %s: %w", fullKey, errPut)
	}
	return nil
}

func (s *ObjectTokenStore) deleteAuthObject(ctx context.Context, path string) error {
	if path == "" {
		return nil
	}
	rel, err := filepath.Rel(s.authDir, path)
	if err != nil {
		return fmt.Errorf("object store: resolve auth relative path: %w", err)
	}
	key := objectStoreAuthPrefix + "/" + filepath.ToSlash(rel)
	return s.deleteObject(ctx, key)
}

func (s *ObjectTokenStore) authObjectDeleteState(ctx context.Context, path string, original objectAuthWritePrecondition) (authDeleteProbeState, error) {
	rel, err := filepath.Rel(s.authDir, path)
	if err != nil {
		return authDeleteProbeOriginal, fmt.Errorf("object store: resolve auth relative path: %w", err)
	}
	key := s.prefixedKey(objectStoreAuthPrefix + "/" + filepath.ToSlash(rel))
	info, errStat := s.client.StatObject(ctx, s.cfg.Bucket, key, minio.StatObjectOptions{})
	if errStat != nil {
		if isObjectNotFound(errStat) {
			return authDeleteProbeAbsent, nil
		}
		return authDeleteProbeOriginal, fmt.Errorf("object store: verify auth object %s: %w", key, errStat)
	}
	current := objectAuthWritePrecondition{
		etag:         strings.Trim(strings.TrimSpace(info.ETag), "\""),
		versionID:    strings.TrimSpace(info.VersionID),
		writeID:      objectAuthWriteID(info),
		lastModified: info.LastModified,
		exists:       true,
	}
	if original.exists && objectAuthWriteIdentity(current) == objectAuthWriteIdentity(original) {
		return authDeleteProbeOriginal, nil
	}
	return authDeleteProbeReplaced, nil
}

func (s *ObjectTokenStore) authObjectWritePrecondition(ctx context.Context, path string) (objectAuthWritePrecondition, error) {
	state, data, errInspect := s.inspectAuthObject(ctx, path)
	if errInspect != nil {
		return objectAuthWritePrecondition{}, errInspect
	}
	if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(data); errRetired != nil {
		return objectAuthWritePrecondition{}, fmt.Errorf("object store: %w", errRetired)
	}
	return state, nil
}

func (s *ObjectTokenStore) authObjectExists(ctx context.Context, path string) (bool, error) {
	rel, errRel := filepath.Rel(s.authDir, path)
	if errRel != nil {
		return false, fmt.Errorf("object store: resolve auth relative path: %w", errRel)
	}
	key := s.prefixedKey(objectStoreAuthPrefix + "/" + filepath.ToSlash(rel))
	_, errStat := s.client.StatObject(ctx, s.cfg.Bucket, key, minio.StatObjectOptions{})
	if errStat == nil {
		return true, nil
	}
	if isExplicitObjectNotFound(errStat) {
		return false, nil
	}
	return false, fmt.Errorf("object store: stat existing auth object %s: %w", key, errStat)
}

func (s *ObjectTokenStore) inspectAuthObject(ctx context.Context, path string) (objectAuthWritePrecondition, []byte, error) {
	rel, errRel := filepath.Rel(s.authDir, path)
	if errRel != nil {
		return objectAuthWritePrecondition{}, nil, fmt.Errorf("object store: resolve auth relative path: %w", errRel)
	}
	key := s.prefixedKey(objectStoreAuthPrefix + "/" + filepath.ToSlash(rel))
	info, errStat := s.client.StatObject(ctx, s.cfg.Bucket, key, minio.StatObjectOptions{})
	if errStat != nil {
		if isExplicitObjectNotFound(errStat) {
			return objectAuthWritePrecondition{}, nil, nil
		}
		return objectAuthWritePrecondition{}, nil, fmt.Errorf("object store: stat existing auth object %s: %w", key, errStat)
	}
	etag := strings.Trim(strings.TrimSpace(info.ETag), "\"")
	if etag == "" {
		return objectAuthWritePrecondition{}, nil, fmt.Errorf("object store: inspected auth object %s has no ETag", key)
	}
	getOptions := minio.GetObjectOptions{}
	if errMatch := getOptions.SetMatchETag(etag); errMatch != nil {
		return objectAuthWritePrecondition{}, nil, fmt.Errorf("object store: bind auth object inspection %s: %w", key, errMatch)
	}
	object, errGet := s.client.GetObject(ctx, s.cfg.Bucket, key, getOptions)
	if errGet != nil {
		return objectAuthWritePrecondition{}, nil, fmt.Errorf("object store: inspect existing auth object %s: %w", key, errGet)
	}
	data, errRead := io.ReadAll(object)
	errClose := object.Close()
	if errRead != nil {
		return objectAuthWritePrecondition{}, nil, fmt.Errorf("object store: read existing auth object %s: %w", key, errRead)
	}
	if errClose != nil {
		return objectAuthWritePrecondition{}, nil, fmt.Errorf("object store: close inspected auth object %s: %w", key, errClose)
	}
	return objectAuthWritePrecondition{
		etag:         etag,
		versionID:    strings.TrimSpace(info.VersionID),
		writeID:      objectAuthWriteID(info),
		lastModified: info.LastModified,
		exists:       true,
	}, data, nil
}

func objectAuthWriteIdentity(state objectAuthWritePrecondition) string {
	if !state.exists {
		return "missing"
	}
	identity := fmt.Sprintf("%s\x00%s\x00%d", state.etag, state.versionID, state.lastModified.UnixNano())
	if writeID := strings.TrimSpace(state.writeID); writeID != "" {
		identity += "\x00" + writeID
	}
	return identity
}

func (s *ObjectTokenStore) putAuthObjectConditionally(ctx context.Context, key string, data []byte, contentType string, remoteState objectAuthWritePrecondition) error {
	fullKey := s.prefixedKey(key)
	writeID := uuid.NewString()
	var errPut error
	if !remoteState.exists {
		errPut = s.putObjectIfAbsent(ctx, fullKey, data, contentType, writeID)
	} else {
		if strings.TrimSpace(remoteState.etag) == "" {
			return fmt.Errorf("object store: missing ETag precondition for %s", fullKey)
		}
		options := minio.PutObjectOptions{
			ContentType:      contentType,
			DisableMultipart: true,
			UserMetadata:     map[string]string{objectStoreWriteIDMetadata: writeID},
		}
		options.SetMatchETag(remoteState.etag)
		reader := bytes.NewReader(data)
		if _, errUpload := s.client.PutObject(ctx, s.cfg.Bucket, fullKey, reader, int64(len(data)), options); errUpload != nil {
			if objectStorePreconditionFailed(errUpload) || objectStoreConditionalTargetMissing(errUpload) {
				errPut = fmt.Errorf("object store: conditional put object %s: %w", fullKey, authfileguard.ErrPersistGenerationStale)
			} else {
				errPut = fmt.Errorf("object store: conditional put object %s: %w", fullKey, errUpload)
			}
		}
	}
	if errPut == nil {
		return nil
	}
	if errors.Is(errPut, cliproxyauth.ErrAuthAlreadyExists) {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errPut)
	}
	if !remoteState.exists && errors.Is(errPut, authfileguard.ErrPersistGenerationStale) {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errPut)
	}
	probeCtx := authSaveVerificationContext(ctx)
	committed, _, errProbe := s.authObjectWriteCommitted(probeCtx, fullKey, data, writeID)
	if errProbe == nil && committed {
		return nil
	}
	errResult := errors.Join(errPut, wrapOptionalError("object store: verify auth write after failure", errProbe))
	if errors.Is(errPut, authfileguard.ErrPersistGenerationStale) && errProbe == nil {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errResult)
	}
	return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeUncertain, errResult)
}

func (s *ObjectTokenStore) putObjectIfAbsent(ctx context.Context, fullKey string, data []byte, contentType, writeID string) error {
	headers := make(http.Header)
	headers.Set("If-None-Match", "*")
	headers.Set(objectStoreWriteIDMetadata, writeID)
	presignedURL, errPresign := s.client.PresignHeader(ctx, http.MethodPut, s.cfg.Bucket, fullKey, time.Minute, nil, headers)
	if errPresign != nil {
		return fmt.Errorf("object store: prepare conditional create for %s: %w", fullKey, errPresign)
	}
	request, errRequest := http.NewRequestWithContext(ctx, http.MethodPut, presignedURL.String(), bytes.NewReader(data))
	if errRequest != nil {
		return fmt.Errorf("object store: create conditional request for %s: %w", fullKey, errRequest)
	}
	request.Header.Set("Content-Type", contentType)
	request.Header.Set("If-None-Match", "*")
	request.Header.Set(objectStoreWriteIDMetadata, writeID)
	response, errDo := s.conditionalHTTPClient().Do(request)
	if errDo != nil {
		return fmt.Errorf("object store: conditional create object %s: %w", fullKey, sanitizeObjectStoreRequestError(errDo))
	}
	_, errDrain := io.Copy(io.Discard, io.LimitReader(response.Body, 1<<20))
	errClose := response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		if response.StatusCode == http.StatusPreconditionFailed {
			return fmt.Errorf("object store: conditional create object %s: %w", fullKey, cliproxyauth.ErrAuthAlreadyExists)
		}
		if response.StatusCode == http.StatusConflict {
			return fmt.Errorf("object store: conditional create object %s: %w", fullKey, authfileguard.ErrPersistGenerationStale)
		}
		return fmt.Errorf("object store: conditional create object %s: status %s", fullKey, response.Status)
	}
	if errDrain != nil || errClose != nil {
		return fmt.Errorf("object store: finish conditional create object %s: %w", fullKey, errors.Join(errDrain, errClose))
	}
	return nil
}

func (s *ObjectTokenStore) authObjectWriteCommitted(ctx context.Context, fullKey string, data []byte, writeID string) (committed, exists bool, err error) {
	info, errStat := s.client.StatObject(ctx, s.cfg.Bucket, fullKey, minio.StatObjectOptions{})
	if errStat != nil {
		if isObjectNotFound(errStat) {
			return false, false, nil
		}
		return false, false, fmt.Errorf("stat auth object %s: %w", fullKey, errStat)
	}
	if objectAuthWriteID(info) != strings.TrimSpace(writeID) {
		return false, true, nil
	}
	etag := strings.Trim(strings.TrimSpace(info.ETag), `"`)
	if etag == "" {
		return false, true, fmt.Errorf("auth object %s has no ETag", fullKey)
	}
	getOptions := minio.GetObjectOptions{}
	if errMatch := getOptions.SetMatchETag(etag); errMatch != nil {
		return false, true, fmt.Errorf("bind auth object verification %s: %w", fullKey, errMatch)
	}
	object, errGet := s.client.GetObject(ctx, s.cfg.Bucket, fullKey, getOptions)
	if errGet != nil {
		return false, true, fmt.Errorf("get auth object %s: %w", fullKey, errGet)
	}
	remoteData, errRead := io.ReadAll(object)
	errClose := object.Close()
	if errRead != nil || errClose != nil {
		return false, true, errors.Join(errRead, errClose)
	}
	return bytes.Equal(remoteData, data), true, nil
}
