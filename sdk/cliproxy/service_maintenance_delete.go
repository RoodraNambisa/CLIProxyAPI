package cliproxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (s *Service) disableAuthMaintenanceCandidate(ctx context.Context, candidate authMaintenanceCandidate, pendingDelete bool) bool {
	if s == nil {
		return false
	}
	success := true
	for _, id := range candidate.IDs {
		if !s.applyCoreAuthRemovalWithReason(ctx, id, candidate.Reason, pendingDelete) {
			success = false
		}
	}
	return success
}

func (s *Service) deleteAuthMaintenanceCandidate(ctx context.Context, candidate authMaintenanceCandidate) (bool, error) {
	if s == nil {
		return false, nil
	}
	if candidate.Generation == 0 {
		var claimed bool
		candidate, claimed = s.maintenance.claimDirect(candidate)
		if !claimed {
			return false, nil
		}
		defer s.maintenance.finish(candidate)
	}
	if s.maintenance.candidateCanceled(candidate) {
		return false, nil
	}
	webDeadCandidate := isChatGPTWebDeadMaintenanceCandidate(candidate)
	if s.coreManager == nil || (!webDeadCandidate && !s.authMaintenanceCandidateContainsNativeChatGPTWeb(candidate)) {
		return s.deleteAuthMaintenanceCandidateUnchecked(ctx, candidate)
	}
	var deleted bool
	err := s.coreManager.WithChatGPTWebDependencyMutation(ctx, func(lockedCtx context.Context) error {
		if webDeadCandidate {
			_, authDir := s.snapshotAuthMaintenanceConfig()
			policy := s.snapshotChatGPTWebDeadAuthDeletePolicy()
			if !s.chatGPTWebDeadMaintenanceCandidateStillEligible(candidate, policy, authDir) {
				return s.clearChatGPTWebDeadMaintenanceCandidate(lockedCtx, candidate)
			}
		}
		var errDelete error
		deleted, errDelete = s.deleteAuthMaintenanceCandidateUnchecked(lockedCtx, candidate)
		return errDelete
	})
	return deleted, err
}

func (s *Service) authMaintenanceCandidateContainsNativeChatGPTWeb(candidate authMaintenanceCandidate) bool {
	if s == nil || s.coreManager == nil {
		return false
	}
	for _, id := range candidate.IDs {
		auth, ok := s.coreManager.GetByID(strings.TrimSpace(id))
		if ok && isNativeChatGPTWebAuth(auth) {
			return true
		}
	}
	return false
}

func (s *Service) chatGPTWebDeadMaintenanceCandidateStillEligible(candidate authMaintenanceCandidate, policy chatGPTWebDeadAuthDeletePolicy, authDir string) bool {
	if s == nil || s.coreManager == nil || !policy.enabled || !isChatGPTWebDeadMaintenanceCandidate(candidate) {
		return false
	}
	path := strings.TrimSpace(candidate.Path)
	if path == "" {
		return false
	}
	expectedIDs := make(map[string]struct{}, len(candidate.IDs))
	for _, id := range candidate.IDs {
		if id = strings.TrimSpace(id); id != "" {
			expectedIDs[id] = struct{}{}
		}
	}
	if len(expectedIDs) == 0 || len(candidate.SourceHashes) != len(expectedIDs) {
		return false
	}
	contents, errRead := readAuthMaintenanceFile(path)
	if errRead != nil {
		return false
	}
	for id := range expectedIDs {
		if !coreauth.SourceHashMatchesBytes(candidate.SourceHashes[id], contents) {
			return false
		}
	}
	matched := make(map[string]struct{}, len(expectedIDs))
	for _, auth := range s.coreManager.AuthsForBackingPath(path) {
		if !authMaintenancePathsEqual(resolveAuthFilePath(auth, authDir), path) {
			continue
		}
		id := ""
		if auth != nil {
			id = strings.TrimSpace(auth.ID)
		}
		if _, ok := expectedIDs[id]; !ok {
			return false
		}
		expectedSourceHash := strings.TrimSpace(candidate.SourceHashes[id])
		if expectedSourceHash == "" || auth.Attributes == nil || strings.TrimSpace(auth.Attributes[coreauth.SourceHashAttributeKey]) != expectedSourceHash {
			return false
		}
		if _, ok := authEligibleForChatGPTWebDeadDelete(auth, policy); !ok {
			return false
		}
		matched[id] = struct{}{}
	}
	return len(matched) == len(expectedIDs)
}

func (s *Service) clearChatGPTWebDeadMaintenanceCandidate(ctx context.Context, candidate authMaintenanceCandidate) error {
	if s == nil || s.coreManager == nil {
		return nil
	}
	return s.coreManager.WithChatGPTWebDependencyMutation(ctx, func(lockedCtx context.Context) error {
		for _, id := range candidate.IDs {
			current, ok := s.coreManager.GetByID(strings.TrimSpace(id))
			if !ok || current == nil || !authMaintenancePendingDelete(current) {
				continue
			}
			expectedSourceHash := strings.TrimSpace(candidate.SourceHashes[current.ID])
			if expectedSourceHash == "" || current.Attributes == nil || strings.TrimSpace(current.Attributes[coreauth.SourceHashAttributeKey]) != expectedSourceHash {
				continue
			}
			if reason := authMaintenanceReason(current); reason != "" && reason != strings.TrimSpace(candidate.Reason) {
				continue
			}
			previousDisabled, _ := current.Metadata[authMaintenancePreviousDisabledKey].(bool)
			delete(current.Metadata, authMaintenanceActionMetadataKey)
			delete(current.Metadata, authMaintenanceReasonMetadataKey)
			delete(current.Metadata, authMaintenanceMarkedAtMetadataKey)
			delete(current.Metadata, authMaintenancePendingDeleteMetadataKey)
			delete(current.Metadata, authMaintenancePreviousDisabledKey)
			current.Disabled = previousDisabled
			if previousDisabled {
				current.Metadata["disabled"] = true
			} else {
				delete(current.Metadata, "disabled")
			}
			current.Unavailable = false
			coreauth.ApplyLifecycleRuntimeState(current)
			if _, err := s.coreManager.Update(lockedCtx, current); err != nil {
				return fmt.Errorf("clear stale ChatGPT Web maintenance state for %s: %w", current.ID, err)
			}
		}
		return nil
	})
}

func (s *Service) deleteAuthMaintenanceCandidateUnchecked(ctx context.Context, candidate authMaintenanceCandidate) (bool, error) {
	if s == nil {
		return false, nil
	}
	path := strings.TrimSpace(candidate.Path)
	if path == "" {
		return false, nil
	}
	s.maintenance.ensure()
	if s.maintenance.candidateCanceled(candidate) {
		return false, nil
	}

	info, err := statAuthMaintenanceFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("stat auth file before maintenance delete: %w", err)
	}
	if !info.Mode().IsRegular() {
		return false, errors.New("auth maintenance target is not a regular file")
	}
	contents, err := readAuthMaintenanceFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("read auth file before maintenance delete: %w", err)
	}
	unchanged, err := authMaintenanceFileMatchesSnapshot(path, contents)
	if err != nil {
		return false, err
	}
	if !unchanged {
		return false, nil
	}
	if s.maintenance.candidateCanceled(candidate) {
		return false, nil
	}
	if s.coreManager == nil || !s.coreManager.SupportsSourceConditionalDelete() {
		return false, coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeRolledBack, errors.New("auth maintenance requires source-conditional persistence"))
	}
	expectedHash := authMaintenanceExpectedSourceHash(contents)
	if isChatGPTWebDeadMaintenanceCandidate(candidate) {
		if len(candidate.SourceHashes) != len(candidate.IDs) {
			return false, nil
		}
		for _, id := range candidate.IDs {
			if !coreauth.SourceHashMatchesBytes(candidate.SourceHashes[strings.TrimSpace(id)], contents) {
				return false, nil
			}
		}
	}
	generation, generationCreated, errGeneration := s.maintenance.deleteGeneration(candidate, expectedHash)
	if errGeneration != nil {
		return false, errGeneration
	}
	clearQuarantine := func() error {
		return s.clearAuthMaintenanceDeleteQuarantine(candidate, generation)
	}
	if s.maintenance.candidateCanceled(candidate) {
		if errClear := clearQuarantine(); errClear != nil {
			return false, coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, fmt.Errorf("clear canceled auth maintenance quarantine: %w", errClear))
		}
		return false, nil
	}
	authDir := ""
	if cfg := s.currentConfig(); cfg != nil {
		authDir = strings.TrimSpace(cfg.AuthDir)
	}
	if errPersist := watcher.PersistAuthDeleteQuarantine(s.configPath, authDir, path, generation); errPersist != nil {
		if errClear := clearQuarantine(); errClear != nil {
			return false, coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, errors.Join(errPersist, fmt.Errorf("clear failed auth maintenance quarantine: %w", errClear)))
		}
		return false, fmt.Errorf("persist auth maintenance delete quarantine: %w", errPersist)
	}

	s.maintenance.markStagedPath(path)
	defer s.maintenance.releaseStagedPath(path)
	if s.maintenance.candidateCanceled(candidate) {
		if errClear := clearQuarantine(); errClear != nil {
			return false, coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, fmt.Errorf("clear canceled auth maintenance quarantine: %w", errClear))
		}
		return false, nil
	}

	deleteCtx := authfileguard.WithDeleteGeneration(ctx, generation)
	deleteAttempt := candidate.Attempts
	if generationCreated {
		deleteAttempt = 0
		deleteCtx = authfileguard.WithDeleteIdentityBinding(deleteCtx)
	}
	deleteCtx = authfileguard.WithDeleteAttempt(deleteCtx, deleteAttempt)
	indexes := s.usageAuthIndexesForIDs(candidate.IDs)
	persisted := false
	var uncertainDeleteErr error
	for _, id := range candidate.IDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		current, exists := s.coreManager.GetByID(id)
		if !exists || current == nil || !authMaintenancePathsEqual(resolveAuthFilePath(current, authDir), path) {
			continue
		}
		if expectedSourceHash := strings.TrimSpace(candidate.SourceHashes[id]); expectedSourceHash != "" &&
			(current.Attributes == nil || strings.TrimSpace(current.Attributes[coreauth.SourceHashAttributeKey]) != expectedSourceHash) {
			continue
		}
		currentCtx := coreauth.WithSkipPersist(deleteCtx)
		if !persisted {
			currentCtx = deleteCtx
		}
		if errDelete := s.deleteCoreAuth(currentCtx, id); errDelete != nil {
			if errors.Is(errDelete, authfileguard.ErrPersistGenerationStale) {
				if errClear := clearQuarantine(); errClear != nil {
					return false, coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, fmt.Errorf("clear stale auth maintenance quarantine: %w", errClear))
				}
				return false, nil
			}
			outcome, explicitOutcome := coreauth.DeleteOutcomeFromError(errDelete)
			if !explicitOutcome || outcome == coreauth.DeleteOutcomeRolledBack {
				if persisted {
					return false, coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, errors.Join(uncertainDeleteErr, errDelete))
				}
				if errClear := clearQuarantine(); errClear != nil {
					return false, coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, errors.Join(errDelete, fmt.Errorf("clear rolled-back auth maintenance quarantine: %w", errClear)))
				}
				return false, errDelete
			}
			persisted = true
			uncertainDeleteErr = errors.Join(uncertainDeleteErr, errDelete)
			continue
		}
		persisted = true
	}
	if !persisted {
		if errClear := clearQuarantine(); errClear != nil {
			return false, coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, fmt.Errorf("clear unused auth maintenance quarantine: %w", errClear))
		}
		return false, nil
	}
	s.removeUsageStatisticsForAuthIndexes(indexes, "auth maintenance delete")
	if uncertainDeleteErr != nil {
		return false, coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeUncertain, uncertainDeleteErr)
	}
	if errClear := clearQuarantine(); errClear != nil {
		return true, coreauth.NewDeleteOutcomeError(coreauth.DeleteOutcomeCommitted, fmt.Errorf("clear completed auth maintenance quarantine: %w", errClear))
	}
	return true, nil
}

func authMaintenanceFileMatchesSnapshot(path string, contents []byte) (bool, error) {
	if strings.TrimSpace(path) == "" {
		return false, nil
	}
	current, err := readAuthMaintenanceFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("read auth file before maintenance delete confirmation: %w", err)
	}
	return bytes.Equal(current, contents), nil
}

func legacyAuthMaintenanceOriginalPath(path string) (string, bool) {
	const marker = ".auth-maintenance."
	index := strings.LastIndex(path, marker)
	if index <= 0 || index+len(marker) >= len(path) {
		return "", false
	}
	for _, character := range path[index+len(marker):] {
		if character < '0' || character > '9' {
			return "", false
		}
	}
	return path[:index], true
}

func validLegacyAuthMaintenanceFile(contents []byte) bool {
	var object map[string]any
	return json.Unmarshal(contents, &object) == nil && object != nil
}

func migrateLegacyAuthMaintenanceFiles(authDir string) error {
	authDir = strings.TrimSpace(authDir)
	if authDir == "" {
		return nil
	}
	var migrationErrors []error
	errWalk := filepath.WalkDir(authDir, func(path string, entry fs.DirEntry, errWalkEntry error) error {
		if errWalkEntry != nil {
			migrationErrors = append(migrationErrors, fmt.Errorf("inspect legacy auth maintenance path %s: %w", path, errWalkEntry))
			return nil
		}
		if entry.IsDir() {
			if entry.Name() == ".cliproxy-delete-quarantine" {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return nil
		}
		originalPath, legacy := legacyAuthMaintenanceOriginalPath(path)
		if !legacy {
			return nil
		}
		stagedContents, errRead := readAuthMaintenanceFile(path)
		if errRead != nil {
			migrationErrors = append(migrationErrors, fmt.Errorf("read legacy auth maintenance file %s: %w", path, errRead))
			authfileguard.MarkQuarantined(path)
			return nil
		}
		if !validLegacyAuthMaintenanceFile(stagedContents) {
			migrationErrors = append(migrationErrors, fmt.Errorf("legacy auth maintenance file %s is not a valid JSON credential", path))
			authfileguard.MarkQuarantined(path)
			return nil
		}
		originalContents, errOriginal := readAuthMaintenanceFile(originalPath)
		switch {
		case os.IsNotExist(errOriginal):
			if errRename := renameAuthMaintenanceFile(path, originalPath); errRename != nil {
				migrationErrors = append(migrationErrors, fmt.Errorf("restore legacy auth maintenance file %s: %w", path, errRename))
				authfileguard.MarkQuarantined(path)
			}
		case errOriginal != nil:
			migrationErrors = append(migrationErrors, fmt.Errorf("read legacy auth maintenance target %s: %w", originalPath, errOriginal))
			authfileguard.MarkQuarantined(path)
			authfileguard.MarkQuarantined(originalPath)
		case bytes.Equal(originalContents, stagedContents):
			if errRemove := removeAuthMaintenanceFile(path); errRemove != nil && !os.IsNotExist(errRemove) {
				migrationErrors = append(migrationErrors, fmt.Errorf("remove duplicate legacy auth maintenance file %s: %w", path, errRemove))
			}
		default:
			authfileguard.MarkQuarantined(path)
			authfileguard.MarkQuarantined(originalPath)
			migrationErrors = append(migrationErrors, fmt.Errorf("legacy auth maintenance file %s conflicts with %s", path, originalPath))
		}
		return nil
	})
	if errWalk != nil {
		migrationErrors = append(migrationErrors, fmt.Errorf("scan legacy auth maintenance files: %w", errWalk))
	}
	return errors.Join(migrationErrors...)
}
