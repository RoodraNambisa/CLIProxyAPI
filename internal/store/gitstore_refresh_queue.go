package store

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"

	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (s *GitTokenStore) enqueueRefreshSave(
	ctx context.Context,
	auth *cliproxyauth.Auth,
	expectedSourceHash string,
	info cliproxyauth.RefreshPersistenceBatchInfo,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return "", errContext
	}
	if auth == nil {
		return "", errors.New("auth filestore: auth is nil")
	}
	if errWeight := cliproxyauth.ValidateAuthWeight(auth); errWeight != nil {
		return "", errWeight
	}
	targetIdentity, errIdentity := s.refreshSaveTargetIdentity(auth, info)
	if errIdentity != nil {
		return "", errIdentity
	}
	request := &gitRefreshSaveRequest{
		ctx:                ctx,
		auth:               auth,
		expectedSourceHash: strings.TrimSpace(expectedSourceHash),
		targetIdentity:     targetIdentity,
		info:               info,
		enqueuedAt:         time.Now(),
		result:             make(chan gitRefreshSaveResult, 1),
		state:              gitRefreshSavePending,
	}
	startWorker := false
	s.refreshBatchMu.Lock()
	if s.refreshBatchByAuthID == nil {
		s.refreshBatchByAuthID = make(map[string]*gitRefreshSaveRequest)
	}
	if existing := s.refreshBatchByAuthID[info.AuthID]; existing != nil {
		sameSourceGeneration := existing.expectedSourceHash == request.expectedSourceHash &&
			existing.targetIdentity == request.targetIdentity
		if !sameSourceGeneration {
			request.state = gitRefreshSaveDone
			request.result <- gitRefreshSaveResult{err: gitRefreshIdentityMismatch(
				"refresh ticket source generation or target changed while another save is pending",
			)}
		} else if existing.info.Generation < info.Generation {
			s.refreshBatchByAuthID[info.AuthID] = request
			s.refreshBatchPending = append(s.refreshBatchPending, request)
			s.refreshBatchMetrics.Coalesced++
			existing.state = gitRefreshSaveDone
			existing.result <- gitRefreshSaveResult{err: cliproxyauth.NewSaveOutcomeError(
				cliproxyauth.SaveOutcomeRolledBack,
				cliproxyauth.ErrRefreshPersistenceSuperseded,
			)}
		} else {
			s.refreshBatchMetrics.Coalesced++
			request.state = gitRefreshSaveDone
			request.result <- gitRefreshSaveResult{err: cliproxyauth.NewSaveOutcomeError(
				cliproxyauth.SaveOutcomeRolledBack,
				cliproxyauth.ErrRefreshPersistenceSuperseded,
			)}
		}
	} else {
		s.refreshBatchByAuthID[info.AuthID] = request
		s.refreshBatchPending = append(s.refreshBatchPending, request)
	}
	if !s.refreshBatchRunning {
		s.refreshBatchRunning = true
		startWorker = true
	}
	s.refreshBatchMu.Unlock()
	if startWorker {
		go s.runRefreshSaveBatches()
	}
	select {
	case result := <-request.result:
		return result.path, result.err
	case <-ctx.Done():
		s.refreshBatchMu.Lock()
		if request.state == gitRefreshSavePending && s.refreshBatchByAuthID[info.AuthID] == request {
			delete(s.refreshBatchByAuthID, info.AuthID)
			request.state = gitRefreshSaveDone
			s.refreshBatchMu.Unlock()
			return "", ctx.Err()
		}
		s.refreshBatchMu.Unlock()
		// Once a transaction has claimed the item, wait for a durable outcome;
		// returning only the caller deadline would make an eventual push ambiguous.
		result := <-request.result
		return result.path, result.err
	}
}

func (s *GitTokenStore) refreshSaveTargetIdentity(auth *cliproxyauth.Auth, info cliproxyauth.RefreshPersistenceBatchInfo) (string, error) {
	if auth == nil || strings.TrimSpace(auth.ID) == "" || strings.TrimSpace(auth.ID) != strings.TrimSpace(info.AuthID) {
		return "", gitRefreshIdentityMismatch("refresh ticket auth identity does not match the credential")
	}
	baseDir := s.baseDirSnapshot()
	if strings.TrimSpace(baseDir) == "" {
		return "", gitRefreshIdentityMismatch("refresh ticket store directory is not configured")
	}
	path, errPath := s.resolveAuthPath(auth)
	if errPath != nil {
		return "", gitRefreshIdentityMismatch("refresh ticket target could not be resolved")
	}
	targetIdentity, errTarget := authFileNameAtBaseDir(baseDir, path)
	if errTarget != nil {
		return "", gitRefreshIdentityMismatch("refresh ticket target is outside the auth directory")
	}
	authIdentity, errAuthID := authFileNameAtBaseDir(baseDir, info.AuthID)
	if errAuthID != nil || filepath.Clean(targetIdentity) != filepath.Clean(authIdentity) {
		return "", gitRefreshIdentityMismatch("refresh ticket auth identity does not match the target file")
	}
	return filepath.Clean(targetIdentity), nil
}

func gitRefreshIdentityMismatch(message string) error {
	return cliproxyauth.NewSaveOutcomeError(
		cliproxyauth.SaveOutcomeRolledBack,
		fmt.Errorf("%w: %s", cliproxyauth.ErrAuthMutationIdentityChanged, message),
	)
}

func (s *GitTokenStore) runRefreshSaveBatches() {
	window := s.refreshBatchWindow
	if window <= 0 {
		window = gitRefreshBatchWindow
	}
	timer := time.NewTimer(window)
	defer timer.Stop()
	<-timer.C
	for {
		batch := s.takeRefreshSaveBatch()
		if len(batch) == 0 {
			return
		}
		results := s.saveRefreshBatch(batch)
		for index, request := range batch {
			result := gitRefreshSaveResult{err: errors.New("git token store: missing refresh batch result")}
			if index < len(results) {
				result = results[index]
			}
			s.refreshBatchMu.Lock()
			request.state = gitRefreshSaveDone
			s.refreshBatchMu.Unlock()
			request.result <- result
		}
		s.refreshBatchMu.Lock()
		s.refreshBatchActiveAt = time.Time{}
		empty := len(s.refreshBatchByAuthID) == 0
		if empty {
			s.refreshBatchRunning = false
		}
		s.refreshBatchMu.Unlock()
		if empty {
			return
		}
	}
}

func (s *GitTokenStore) takeRefreshSaveBatch() []*gitRefreshSaveRequest {
	s.refreshBatchMu.Lock()
	defer s.refreshBatchMu.Unlock()
	if len(s.refreshBatchPending) == 0 {
		s.refreshBatchRunning = false
		return nil
	}
	sort.SliceStable(s.refreshBatchPending, func(first, second int) bool {
		left := s.refreshBatchPending[first]
		right := s.refreshBatchPending[second]
		if left == nil || right == nil {
			return right == nil
		}
		if left.info.Priority != right.info.Priority {
			return left.info.Priority > right.info.Priority
		}
		return left.enqueuedAt.Before(right.enqueuedAt)
	})
	batch := make([]*gitRefreshSaveRequest, 0, min(gitRefreshBatchLimit, len(s.refreshBatchPending)))
	remaining := make([]*gitRefreshSaveRequest, 0, len(s.refreshBatchPending))
	for _, request := range s.refreshBatchPending {
		if request == nil || s.refreshBatchByAuthID[request.info.AuthID] != request {
			continue
		}
		if len(batch) >= gitRefreshBatchLimit {
			remaining = append(remaining, request)
			continue
		}
		delete(s.refreshBatchByAuthID, request.info.AuthID)
		request.state = gitRefreshSaveActive
		batch = append(batch, request)
	}
	s.refreshBatchPending = remaining
	if len(batch) == 0 && len(s.refreshBatchByAuthID) == 0 {
		s.refreshBatchRunning = false
	}
	if len(batch) > 0 {
		s.refreshBatchActiveAt = batch[0].enqueuedAt
		for _, request := range batch[1:] {
			if request.enqueuedAt.Before(s.refreshBatchActiveAt) {
				s.refreshBatchActiveAt = request.enqueuedAt
			}
		}
		s.refreshBatchMetrics.Batches++
		s.refreshBatchMetrics.BatchItems += uint64(len(batch))
	}
	return batch
}
