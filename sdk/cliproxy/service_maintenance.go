package cliproxy

import (
	"context"
	"strings"
	"time"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	log "github.com/sirupsen/logrus"
)

func (s *Service) startAuthMaintenance(parent context.Context) {
	if s == nil {
		return
	}
	s.maintenance.ensure()
	s.maintenance.mu.Lock()
	if s.maintenance.cancel != nil {
		s.maintenance.mu.Unlock()
		return
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	s.maintenance.cancel = cancel
	s.maintenance.done = done
	s.maintenance.mu.Unlock()

	go func() {
		defer close(done)
		var progress maintenanceProgress
		var lastMaintenanceConfig config.AuthMaintenanceConfig
		var lastMaintenanceAuthDir string
		var hasLastMaintenanceConfig bool
		var lastWebPolicy chatGPTWebDeadAuthDeletePolicy
		var hasLastWebPolicy bool
		var nextFullScanAt time.Time
		reconcilePersistedWebState := true
		var nextPersistedWebReconcileAt time.Time
		for ctx.Err() == nil {
			cfg, authDir := s.snapshotAuthMaintenanceConfig()
			webPolicy := s.snapshotChatGPTWebDeadAuthDeletePolicy()
			s.warnAuthMaintenanceConfig(cfg)
			enabled := cfg.Enable || webPolicy.enabled
			if !hasLastMaintenanceConfig || lastMaintenanceAuthDir != authDir || !authMaintenanceConfigsEqual(lastMaintenanceConfig, cfg) {
				lastMaintenanceConfig = cfg
				lastMaintenanceAuthDir = authDir
				hasLastMaintenanceConfig = true
				nextFullScanAt = time.Time{}
			}
			if !hasLastWebPolicy || !chatGPTWebDeadAuthDeletePoliciesEqual(lastWebPolicy, webPolicy) {
				lastWebPolicy = webPolicy
				hasLastWebPolicy = true
				nextFullScanAt = time.Time{}
				reconcilePersistedWebState = true
				nextPersistedWebReconcileAt = time.Time{}
			}
			if reconcilePersistedWebState && (nextPersistedWebReconcileAt.IsZero() || !time.Now().Before(nextPersistedWebReconcileAt)) {
				if s.reconcilePersistedChatGPTWebDeadMaintenanceCandidates(ctx, webPolicy, authDir) {
					nextPersistedWebReconcileAt = time.Now().Add(authMaintenanceDisabledPollInterval)
				} else {
					reconcilePersistedWebState = false
					nextPersistedWebReconcileAt = time.Time{}
				}
			}

			if candidate, ok := s.maintenance.dequeueProcessableCandidate(cfg.Enable); ok {
				if s.processMaintenanceCandidate(ctx, cfg, candidate, &progress) {
					continue
				}
			}

			processedDirty := s.processDirtyAuthMaintenanceIDs(cfg, webPolicy, authDir, authMaintenanceDirtyBatchSize)
			if processedDirty == authMaintenanceDirtyBatchSize && s.maintenance.hasDirtyIDs() {
				continue
			}

			now := time.Now()
			if s.maintenance.consumeRescanNeeded() {
				nextFullScanAt = time.Time{}
			}
			fullScanDue := enabled && (nextFullScanAt.IsZero() || !now.Before(nextFullScanAt))
			if fullScanDue {
				scanInterval := time.Duration(cfg.ScanIntervalSeconds) * time.Second
				if scanInterval <= 0 {
					scanInterval = time.Duration(defaultMaintenanceScanIntervalSeconds) * time.Second
				}
				nextFullScanAt = now.Add(scanInterval)
				for _, candidate := range s.scanAuthMaintenanceCandidatesWithPolicy(cfg, webPolicy, authDir) {
					if s.maintenance.candidateQueuedForEnabledPolicy(candidate, cfg.Enable, webPolicy.enabled) {
						continue
					}
					if !s.disableAuthMaintenanceCandidate(context.Background(), candidate, true) {
						continue
					}
					if isChatGPTWebDeadMaintenanceCandidate(candidate) {
						snapshot, snapshotOK := s.snapshotAuthMaintenanceCandidateSourceHashes(candidate, authDir)
						if !snapshotOK {
							continue
						}
						candidate = snapshot
					}
					if s.maintenance.enqueueCandidate(candidate) {
						log.Debugf("auth maintenance queued %s (%s)", candidate.Path, candidate.Reason)
					}
				}
				if cfg.Enable {
					for _, candidate := range s.scanAuthMaintenanceDisableCandidates(cfg, authDir) {
						s.disableAuthMaintenanceCandidate(context.Background(), candidate, false)
					}
				}
			}
			if s.maintenance.hasReadyCandidates(cfg.Enable, webPolicy.enabled, time.Now()) {
				continue
			}
			if progress.deletesSinceCheckpoint > 0 && !s.maintenance.hasEnabledCandidates(cfg.Enable, webPolicy.enabled) {
				s.runAuthMaintenanceCheckpoint(ctx, "auth maintenance queue drained")
				progress.deletesSinceCheckpoint = 0
			} else if s.maintenance.dependencyReconcileRequired() {
				s.runAuthMaintenanceCheckpoint(ctx, "auth maintenance retry")
			}

			wait := authMaintenanceDisabledPollInterval
			if enabled {
				if nextFullScanAt.IsZero() {
					wait = 0
				} else {
					wait = time.Until(nextFullScanAt)
				}
			}
			if retryWait, hasRetry := s.maintenance.nextRetryDelay(cfg.Enable, webPolicy.enabled, time.Now()); hasRetry && retryWait < wait {
				wait = retryWait
			}
			if wait < 0 {
				wait = 0
			}
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				return
			case <-s.maintenance.wake:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
			case <-timer.C:
			}
		}
	}()
}

type maintenanceProgress struct {
	lastGenericDeleteAt    time.Time
	deletesSinceCheckpoint int
}

// A true result goes straight back to the worker loop. A retry with a
// delay lets the same pass continue processing dirty IDs and policy changes.
func (s *Service) processMaintenanceCandidate(ctx context.Context, cfg config.AuthMaintenanceConfig, candidate authMaintenanceCandidate, progress *maintenanceProgress) bool {
	defer s.maintenance.finish(candidate)
	if s.maintenance.candidateCanceled(candidate) {
		return true
	}
	webDeadCandidate := isChatGPTWebDeadMaintenanceCandidate(candidate)
	if !webDeadCandidate {
		deleteInterval := time.Duration(cfg.DeleteIntervalSeconds) * time.Second
		if deleteInterval <= 0 {
			deleteInterval = time.Duration(defaultMaintenanceDeleteIntervalSeconds) * time.Second
		}
		if !progress.lastGenericDeleteAt.IsZero() {
			wait := deleteInterval - time.Since(progress.lastGenericDeleteAt)
			if wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-ctx.Done():
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					return true
				case <-timer.C:
				}
			}
		}
	}
	if s.maintenance.candidateCanceled(candidate) {
		return true
	}
	deleted, err := s.deleteAuthMaintenanceCandidate(ctx, candidate)
	if !webDeadCandidate {
		progress.lastGenericDeleteAt = time.Now()
	}
	if err != nil {
		outcome, explicitOutcome := coreauth.DeleteOutcomeFromError(err)
		if deleted && explicitOutcome && outcome == coreauth.DeleteOutcomeCommitted {
			log.WithError(err).Warnf("auth maintenance delete completed with cleanup warning for %s", candidate.Path)
		} else if explicitOutcome && outcome == coreauth.DeleteOutcomeUncertain {
			log.WithError(err).Errorf("auth maintenance delete outcome is uncertain for %s; leaving quarantine for persistent recovery", candidate.Path)
			return true
		} else if ctx.Err() != nil {
			return true
		} else if s.maintenance.requeueCandidate(candidate) {
			log.WithError(err).Warnf("auth maintenance delete failed for %s; retry %d scheduled", candidate.Path, candidate.Attempts+1)
		}
	}
	if deleted {
		if webDeadCandidate {
			s.chatGPTWebDeadAuthDeletedCount.Add(1)
		}
		progress.deletesSinceCheckpoint++
		if progress.deletesSinceCheckpoint >= authMaintenanceCheckpointDeletes {
			s.runAuthMaintenanceCheckpoint(ctx, "auth maintenance delete checkpoint")
			progress.deletesSinceCheckpoint = 0
		}
		return true
	}
	return err == nil
}

func (q *maintenanceQueue) stop() {
	if q == nil {
		return
	}
	q.mu.Lock()
	cancel := q.cancel
	done := q.done
	q.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	q.mu.Lock()
	if q.done == done {
		q.cancel = nil
		q.done = nil
	}
	q.mu.Unlock()
}

func (s *Service) handleAuthMaintenanceResult(_ context.Context, result coreauth.Result) {
	if s == nil || s.coreManager == nil || result.Success {
		return
	}
	cfg, authDir := s.snapshotAuthMaintenanceConfig()
	webPolicy := s.snapshotChatGPTWebDeadAuthDeletePolicy()
	if !cfg.Enable && !webPolicy.enabled {
		return
	}
	authID := strings.TrimSpace(result.AuthID)
	if authID == "" {
		return
	}
	auth, ok := s.coreManager.GetByID(authID)
	if !ok || auth == nil {
		return
	}
	reason, deleteEligible := authEligibleForChatGPTWebDeadDelete(auth, webPolicy)
	if !deleteEligible && cfg.Enable {
		reason, deleteEligible = authEligibleForMaintenanceDelete(auth, &result, cfg)
	}
	if deleteEligible {
		candidate, candidateOK := s.authMaintenanceCandidateForAuth(auth, authDir, reason)
		if !candidateOK {
			return
		}
		if strings.TrimSpace(candidate.Path) == "" {
			s.disableAuthMaintenanceCandidate(context.Background(), candidate, false)
			return
		}
		if s.maintenance.candidateQueuedForEnabledPolicy(candidate, cfg.Enable, webPolicy.enabled) {
			return
		}
		if !s.disableAuthMaintenanceCandidate(context.Background(), candidate, true) {
			return
		}
		if isChatGPTWebDeadMaintenanceCandidate(candidate) {
			candidate, candidateOK = s.snapshotAuthMaintenanceCandidateSourceHashes(candidate, authDir)
			if !candidateOK {
				return
			}
		}
		if s.maintenance.enqueueCandidate(candidate) {
			s.maintenance.notify()
		}
		return
	}
	if reason, ok := authEligibleForMaintenanceDisable(auth, &result, cfg); ok {
		candidate, candidateOK := s.authMaintenanceCandidateForAuth(auth, authDir, reason)
		if !candidateOK {
			return
		}
		s.disableAuthMaintenanceCandidate(context.Background(), candidate, false)
	}
}
