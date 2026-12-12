package cliproxy

import (
	"context"
	"strings"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	log "github.com/sirupsen/logrus"
)

func (s *Service) authMaintenanceCandidateForAuth(auth *coreauth.Auth, authDir string, reason string) (authMaintenanceCandidate, bool) {
	if s == nil || s.coreManager == nil || auth == nil {
		return authMaintenanceCandidate{}, false
	}
	path := resolveAuthFilePath(auth, authDir)
	if strings.TrimSpace(path) == "" {
		id := strings.TrimSpace(auth.ID)
		if id == "" {
			return authMaintenanceCandidate{}, false
		}
		return authMaintenanceCandidate{
			Key:    id,
			IDs:    []string{id},
			Reason: strings.TrimSpace(reason),
		}, true
	}

	backedAuths := s.coreManager.AuthsForBackingPath(path)
	ids := make([]string, 0, len(backedAuths))
	seen := make(map[string]struct{}, len(backedAuths))
	for _, current := range backedAuths {
		if !authMaintenancePathsEqual(resolveAuthFilePath(current, authDir), path) {
			continue
		}
		id := strings.TrimSpace(current.ID)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		id := strings.TrimSpace(auth.ID)
		if id == "" {
			return authMaintenanceCandidate{}, false
		}
		ids = append(ids, id)
	}
	return authMaintenanceCandidate{
		Key:    path,
		Path:   path,
		IDs:    ids,
		Reason: strings.TrimSpace(reason),
	}, true
}

func (s *Service) authMaintenanceCandidateForID(id, authDir, reason string) (authMaintenanceCandidate, bool) {
	if s == nil || s.coreManager == nil {
		return authMaintenanceCandidate{}, false
	}
	auth, ok := s.coreManager.GetByID(strings.TrimSpace(id))
	if !ok || auth == nil {
		id = strings.TrimSpace(id)
		if id == "" {
			return authMaintenanceCandidate{}, false
		}
		return authMaintenanceCandidate{Key: id, IDs: []string{id}, Reason: strings.TrimSpace(reason)}, true
	}
	return s.authMaintenanceCandidateForAuth(auth, authDir, reason)
}

func (s *Service) snapshotAuthMaintenanceCandidateSourceHashes(candidate authMaintenanceCandidate, authDir string) (authMaintenanceCandidate, bool) {
	if s == nil || s.coreManager == nil || len(candidate.IDs) == 0 {
		return authMaintenanceCandidate{}, false
	}
	sourceHashes := make(map[string]string, len(candidate.IDs))
	for _, id := range candidate.IDs {
		id = strings.TrimSpace(id)
		current, ok := s.coreManager.GetByID(id)
		if !ok || current == nil || current.Attributes == nil {
			return authMaintenanceCandidate{}, false
		}
		if path := strings.TrimSpace(candidate.Path); path != "" && !authMaintenancePathsEqual(resolveAuthFilePath(current, authDir), path) {
			return authMaintenanceCandidate{}, false
		}
		sourceHash := strings.TrimSpace(current.Attributes[coreauth.SourceHashAttributeKey])
		if sourceHash == "" {
			return authMaintenanceCandidate{}, false
		}
		sourceHashes[id] = sourceHash
	}
	candidate.SourceHashes = sourceHashes
	return candidate, true
}

func (s *Service) scanAuthMaintenanceCandidates(cfg config.AuthMaintenanceConfig, authDir string) []authMaintenanceCandidate {
	return s.scanAuthMaintenanceCandidatesWithPolicy(cfg, chatGPTWebDeadAuthDeletePolicy{}, authDir)
}

func (s *Service) scanAuthMaintenanceCandidatesWithPolicy(cfg config.AuthMaintenanceConfig, webPolicy chatGPTWebDeadAuthDeletePolicy, authDir string) []authMaintenanceCandidate {
	if s == nil || s.coreManager == nil || (!cfg.Enable && !webPolicy.enabled) {
		return nil
	}
	snapshot := s.coreManager.List()
	idsByPath := make(map[string][]string)
	for _, current := range snapshot {
		path := resolveAuthFilePath(current, authDir)
		id := ""
		if current != nil {
			id = strings.TrimSpace(current.ID)
		}
		if path == "" || id == "" {
			continue
		}
		idsByPath[path] = append(idsByPath[path], id)
	}
	grouped := make(map[string]authMaintenanceCandidate)
	for _, auth := range snapshot {
		reason, ok := authEligibleForChatGPTWebDeadDelete(auth, webPolicy)
		if !ok && cfg.Enable {
			reason, ok = authEligibleForMaintenanceDelete(auth, nil, cfg)
		}
		if !ok {
			continue
		}
		path := resolveAuthFilePath(auth, authDir)
		if path == "" {
			continue
		}
		candidate := authMaintenanceCandidate{
			Key:    path,
			Path:   path,
			IDs:    append([]string(nil), idsByPath[path]...),
			Reason: strings.TrimSpace(reason),
		}
		group := grouped[candidate.Key]
		if group.Key == "" {
			group = candidate
		}
		if group.Reason == "" {
			group.Reason = candidate.Reason
		}
		seen := make(map[string]struct{}, len(group.IDs))
		for _, id := range group.IDs {
			seen[id] = struct{}{}
		}
		for _, id := range candidate.IDs {
			if _, exists := seen[id]; exists {
				continue
			}
			group.IDs = append(group.IDs, id)
			seen[id] = struct{}{}
		}
		grouped[candidate.Key] = group
	}
	candidates := make([]authMaintenanceCandidate, 0, len(grouped))
	for _, candidate := range grouped {
		candidates = append(candidates, candidate)
	}
	return candidates
}

func (s *Service) reconcilePersistedChatGPTWebDeadMaintenanceCandidates(ctx context.Context, policy chatGPTWebDeadAuthDeletePolicy, authDir string) bool {
	if s == nil || s.coreManager == nil {
		return false
	}
	retry := false
	for _, auth := range s.coreManager.List() {
		if !authMaintenancePendingDelete(auth) {
			continue
		}
		reason := authMaintenanceReason(auth)
		candidate, ok := s.authMaintenanceCandidateForAuth(auth, authDir, reason)
		if !ok || !isChatGPTWebDeadMaintenanceCandidate(candidate) {
			continue
		}
		candidate, ok = s.snapshotAuthMaintenanceCandidateSourceHashes(candidate, authDir)
		if !ok {
			retry = true
			continue
		}
		if _, eligible := authEligibleForChatGPTWebDeadDelete(auth, policy); !eligible {
			if err := s.clearChatGPTWebDeadMaintenanceCandidate(ctx, candidate); err != nil {
				log.WithError(err).Warnf("failed to clear stale ChatGPT Web maintenance state for %s", candidate.Path)
				retry = true
			}
			continue
		}
		if !s.authMaintenanceCandidateQueued(candidate) {
			s.enqueueAuthMaintenanceCandidate(candidate)
		}
	}
	return retry
}

func (s *Service) scanAuthMaintenanceDisableCandidates(cfg config.AuthMaintenanceConfig, authDir string) []authMaintenanceCandidate {
	if s == nil || s.coreManager == nil || !cfg.Enable {
		return nil
	}
	snapshot := s.coreManager.List()
	grouped := make(map[string]authMaintenanceCandidate)
	for _, auth := range snapshot {
		reason, ok := authEligibleForMaintenanceDisable(auth, nil, cfg)
		if !ok {
			continue
		}
		candidate, ok := s.authMaintenanceCandidateForAuth(auth, authDir, reason)
		if !ok {
			continue
		}
		group := grouped[candidate.Key]
		if group.Key == "" {
			group = candidate
		}
		if group.Reason == "" {
			group.Reason = candidate.Reason
		}
		seen := make(map[string]struct{}, len(group.IDs))
		for _, id := range group.IDs {
			seen[id] = struct{}{}
		}
		for _, id := range candidate.IDs {
			if _, exists := seen[id]; exists {
				continue
			}
			group.IDs = append(group.IDs, id)
			seen[id] = struct{}{}
		}
		grouped[candidate.Key] = group
	}
	candidates := make([]authMaintenanceCandidate, 0, len(grouped))
	for _, candidate := range grouped {
		candidates = append(candidates, candidate)
	}
	return candidates
}

func (s *Service) processDirtyAuthMaintenanceIDs(cfg config.AuthMaintenanceConfig, webPolicy chatGPTWebDeadAuthDeletePolicy, authDir string, limit int) int {
	if s == nil || s.coreManager == nil {
		return 0
	}
	ids := s.takeAuthMaintenanceDirtyIDs(limit)
	for _, id := range ids {
		auth, ok := s.coreManager.GetByID(id)
		if !ok || auth == nil {
			continue
		}
		reason, deleteEligible := authEligibleForChatGPTWebDeadDelete(auth, webPolicy)
		if !deleteEligible && cfg.Enable {
			reason, deleteEligible = authEligibleForMaintenanceDelete(auth, nil, cfg)
		}
		if deleteEligible {
			candidate, candidateOK := s.authMaintenanceCandidateForAuth(auth, authDir, reason)
			if !candidateOK {
				continue
			}
			if strings.TrimSpace(candidate.Path) == "" {
				s.disableAuthMaintenanceCandidate(context.Background(), candidate, false)
				continue
			}
			if s.authMaintenanceCandidateQueuedForEnabledPolicy(candidate, cfg.Enable, webPolicy.enabled) {
				continue
			}
			if !s.disableAuthMaintenanceCandidate(context.Background(), candidate, true) {
				continue
			}
			if isChatGPTWebDeadMaintenanceCandidate(candidate) {
				candidate, candidateOK = s.snapshotAuthMaintenanceCandidateSourceHashes(candidate, authDir)
				if !candidateOK {
					continue
				}
			}
			if s.enqueueAuthMaintenanceCandidate(candidate) {
				log.Debugf("auth maintenance queued %s (%s)", candidate.Path, candidate.Reason)
			}
			continue
		}
		if !cfg.Enable {
			continue
		}
		if reason, disableEligible := authEligibleForMaintenanceDisable(auth, nil, cfg); disableEligible {
			candidate, candidateOK := s.authMaintenanceCandidateForAuth(auth, authDir, reason)
			if candidateOK {
				s.disableAuthMaintenanceCandidate(context.Background(), candidate, false)
			}
		}
	}
	return len(ids)
}
