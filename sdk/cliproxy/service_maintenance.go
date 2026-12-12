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
	s.ensureAuthMaintenanceQueue()
	s.maintenanceMu.Lock()
	if s.maintenanceCancel != nil {
		s.maintenanceMu.Unlock()
		return
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	s.maintenanceCancel = cancel
	s.maintenanceDone = done
	s.maintenanceMu.Unlock()

	go func() {
		defer close(done)
		var lastGenericDeleteAt time.Time
		deletesSinceCheckpoint := 0
		var lastMaintenanceConfig config.AuthMaintenanceConfig
		var lastMaintenanceAuthDir string
		var hasLastMaintenanceConfig bool
		var lastWebPolicy chatGPTWebDeadAuthDeletePolicy
		var hasLastWebPolicy bool
		var nextFullScanAt time.Time
		reconcilePersistedWebState := true
		var nextPersistedWebReconcileAt time.Time
		for {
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

			if candidate, ok := s.dequeueProcessableAuthMaintenanceCandidate(cfg.Enable); ok {
				if s.authMaintenanceCandidateCanceled(candidate) {
					continue
				}
				webDeadCandidate := isChatGPTWebDeadMaintenanceCandidate(candidate)
				if !webDeadCandidate {
					deleteInterval := time.Duration(cfg.DeleteIntervalSeconds) * time.Second
					if deleteInterval <= 0 {
						deleteInterval = time.Duration(defaultMaintenanceDeleteIntervalSeconds) * time.Second
					}
					if !lastGenericDeleteAt.IsZero() {
						wait := deleteInterval - time.Since(lastGenericDeleteAt)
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
								return
							case <-timer.C:
							}
						}
					}
				}
				if s.authMaintenanceCandidateCanceled(candidate) {
					continue
				}
				deleted, err := s.deleteAuthMaintenanceCandidate(ctx, candidate)
				if !webDeadCandidate {
					lastGenericDeleteAt = time.Now()
				}
				if err != nil {
					outcome, explicitOutcome := coreauth.DeleteOutcomeFromError(err)
					if deleted && explicitOutcome && outcome == coreauth.DeleteOutcomeCommitted {
						log.WithError(err).Warnf("auth maintenance delete completed with cleanup warning for %s", candidate.Path)
					} else if explicitOutcome && outcome == coreauth.DeleteOutcomeUncertain {
						log.WithError(err).Errorf("auth maintenance delete outcome is uncertain for %s; leaving quarantine for persistent recovery", candidate.Path)
						continue
					} else if ctx.Err() != nil {
						return
					} else if s.requeueAuthMaintenanceCandidate(candidate) {
						log.WithError(err).Warnf("auth maintenance delete failed for %s; retry %d scheduled", candidate.Path, candidate.Attempts+1)
					}
				}
				if deleted {
					if webDeadCandidate {
						s.chatGPTWebDeadAuthDeletedCount.Add(1)
					}
					deletesSinceCheckpoint++
					if deletesSinceCheckpoint >= authMaintenanceCheckpointDeletes {
						s.runAuthMaintenanceCheckpoint(ctx, "auth maintenance delete checkpoint")
						deletesSinceCheckpoint = 0
					}
					continue
				}
				if err == nil {
					continue
				}
			}

			processedDirty := s.processDirtyAuthMaintenanceIDs(cfg, webPolicy, authDir, authMaintenanceDirtyBatchSize)
			if processedDirty == authMaintenanceDirtyBatchSize && s.hasAuthMaintenanceDirtyIDs() {
				continue
			}

			now := time.Now()
			if s.consumeAuthMaintenanceRescanNeeded() {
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
					if s.authMaintenanceCandidateQueuedForEnabledPolicy(candidate, cfg.Enable, webPolicy.enabled) {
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
					if s.enqueueAuthMaintenanceCandidate(candidate) {
						log.Debugf("auth maintenance queued %s (%s)", candidate.Path, candidate.Reason)
					}
				}
				if cfg.Enable {
					for _, candidate := range s.scanAuthMaintenanceDisableCandidates(cfg, authDir) {
						s.disableAuthMaintenanceCandidate(context.Background(), candidate, false)
					}
				}
			}
			if s.hasReadyAuthMaintenanceCandidates(cfg.Enable, webPolicy.enabled, time.Now()) {
				continue
			}
			if deletesSinceCheckpoint > 0 && !s.hasEnabledAuthMaintenanceCandidates(cfg.Enable, webPolicy.enabled) {
				s.runAuthMaintenanceCheckpoint(ctx, "auth maintenance queue drained")
				deletesSinceCheckpoint = 0
			} else if s.authMaintenanceDependencyReconcileRequired() {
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
			if retryWait, hasRetry := s.nextAuthMaintenanceRetryDelay(cfg.Enable, webPolicy.enabled, time.Now()); hasRetry && retryWait < wait {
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
			case <-s.maintenanceWake:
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

func (s *Service) stopAuthMaintenance() {
	if s == nil {
		return
	}
	s.maintenanceMu.Lock()
	cancel := s.maintenanceCancel
	done := s.maintenanceDone
	s.maintenanceCancel = nil
	s.maintenanceDone = nil
	s.maintenanceMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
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
		if s.authMaintenanceCandidateQueuedForEnabledPolicy(candidate, cfg.Enable, webPolicy.enabled) {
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
		if s.enqueueAuthMaintenanceCandidate(candidate) {
			s.wakeAuthMaintenance()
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
