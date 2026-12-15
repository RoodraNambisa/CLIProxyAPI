package cliproxy

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexcookie"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	internalusage "github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	sdkusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	log "github.com/sirupsen/logrus"
)

func validateUsageMemoryConfig(cfg *config.Config) error {
	if cfg == nil {
		return nil
	}
	return internalconfig.ValidateUsageMemoryLimits(cfg.UsageStatisticsMemoryMaxDetails, cfg.UsageStatisticsMemoryRetentionDays)
}

type usagePersistenceSettings struct {
	enabled       bool
	interval      time.Duration
	retentionDays int
	maxBytes      int64
}

func usagePersistenceSettingsForConfig(cfg *config.Config) usagePersistenceSettings {
	if cfg == nil {
		return usagePersistenceSettings{}
	}
	settings := usagePersistenceSettings{
		enabled:       cfg.UsageStatisticsPersistence(),
		retentionDays: max(cfg.UsageStatisticsDetailRetentionDays, 0),
	}
	if cfg.UsageStatisticsPersistIntervalSeconds > 0 {
		seconds := int64(cfg.UsageStatisticsPersistIntervalSeconds)
		maxSeconds := int64((time.Duration(1<<63 - 1)) / time.Second)
		if seconds > maxSeconds {
			settings.interval = time.Duration(1<<63 - 1)
		} else {
			settings.interval = time.Duration(seconds) * time.Second
		}
	}
	if cfg.UsageStatisticsMaxStorageMB > 0 {
		megabytes := int64(cfg.UsageStatisticsMaxStorageMB)
		maxMegabytes := int64(^uint64(0)>>1) >> 20
		if megabytes > maxMegabytes {
			settings.maxBytes = int64(^uint64(0) >> 1)
		} else {
			settings.maxBytes = megabytes << 20
		}
	}
	return settings
}

func (s *Service) currentConfig() *config.Config {
	if s == nil {
		return nil
	}
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	return s.cfg
}

func (s *Service) currentUsageConfig() *config.Config {
	if s == nil {
		return nil
	}
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	if s.usageCommittedConfig != nil {
		return s.usageCommittedConfig
	}
	return s.cfg
}

func (s *Service) usageStatisticsEnabled() bool {
	cfg := s.currentUsageConfig()
	return cfg != nil && cfg.UsageStatisticsEnabled
}

func (s *Service) usagePersistenceSettings() usagePersistenceSettings {
	return usagePersistenceSettingsForConfig(s.currentUsageConfig())
}

func (s *Service) usageStatisticsFilePath() string {
	cfg := s.currentUsageConfig()
	if cfg == nil {
		return ""
	}
	return internalusage.StatisticsFilePath(cfg)
}

func (s *Service) usageStatisticsStore() *internalusage.RequestStatistics {
	if s != nil && s.usageStats != nil {
		return s.usageStats
	}
	return internalusage.GetRequestStatistics()
}

func (s *Service) startUsageWorkers() {
	s.runtimeConfigApplyMu.Lock()
	defer s.runtimeConfigApplyMu.Unlock()
	if s.runtimeConfigClosed.Load() {
		return
	}
	s.startUsageRestore()
	s.startUsagePersistenceLoop()
}

// A completed restore is one-shot. Replaying the same snapshot duplicates the
// live window, and using a sidecar after a different snapshot arrives would
// also replay the previously restored rows on the next startup.
func (s *Service) validateUsageResume(previous, next *config.Config) error {
	if previous == nil || !next.UsageStatisticsPersistence() {
		return nil
	}
	resumingCollection := !previous.UsageStatisticsEnabled && next.UsageStatisticsEnabled
	if previous.UsageStatisticsPersistence() && !resumingCollection {
		return nil
	}
	s.usageRestoreMu.Lock()
	applied, previousSource := s.usageRestoreApplied, s.usageRestoreSource
	s.usageRestoreMu.Unlock()
	if !applied && !s.usageStatisticsStore().HasSnapshotCheckpoint() {
		return nil
	}
	source, owned, err := s.usageStatisticsStore().InspectRestoreSource(internalusage.StatisticsFilePath(next))
	if err != nil && !errors.Is(err, internalusage.ErrUsageHistoryChanged) {
		return fmt.Errorf("inspect usage history before resuming persistence: %w", err)
	}
	if err != nil || (source.HasHistory() && !owned && !source.SameHistory(previousSource)) {
		return errors.New("usage history changed while persistence was paused; restart to load it before resuming snapshot writes")
	}
	return nil
}

func (s *Service) startUsageRestore() {
	cfg := s.currentUsageConfig()
	settings := usagePersistenceSettingsForConfig(cfg)
	if cfg == nil || !cfg.UsageStatisticsEnabled || !settings.enabled {
		return
	}
	path := internalusage.StatisticsFilePath(cfg)
	if strings.TrimSpace(path) == "" {
		return
	}

	s.usageRestoreMu.Lock()
	if s.usageRestoreActive || s.usageRestoreApplied {
		s.usageRestoreMu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	s.usageRestoreCancel = cancel
	s.usageRestoreDone = done
	s.usageRestoreActive = true
	s.usageRestoreApplied = false
	s.usageRestoreStartedAt = time.Now().UTC()
	s.usageRestoreCompletedAt = time.Time{}
	s.usageRestoreAdded = 0
	s.usageRestoreSkipped = 0
	s.usageRestoreErrorCode = ""
	s.usageRestoreMu.Unlock()

	stats := s.usageStatisticsStore()
	maxDetails, retentionDays := cfg.UsageMemoryLimits()
	expectedGeneration, finishTracking := stats.BeginRestore()
	finishStage := s.startupState.BeginStage("usage_snapshot_restore")
	go func() {
		defer close(done)
		defer finishTracking()
		source, owned, errPrepare := stats.InspectRestoreSource(path)
		var loaded bool
		var preparation internalusage.PreparedStatisticsRestore
		var result internalusage.MergeResult
		if errPrepare == nil && !owned {
			loaded, preparation, result, errPrepare = internalusage.PrepareRequestStatisticsWithPolicy(ctx, path, internalusage.PersistencePolicy{
				MemoryMaxDetails:    maxDetails,
				MemoryRetentionDays: retentionDays,
				DetailRetentionDays: settings.retentionDays,
				MaxBytes:            settings.maxBytes,
			})
		}
		prepared := preparation.Statistics
		errorCode := ""
		applied := false
		if errPrepare != nil {
			if errors.Is(errPrepare, context.Canceled) {
				errorCode = "usage_snapshot_restore_canceled"
			} else {
				errorCode = "usage_snapshot_restore_failed"
				log.WithError(errPrepare).Warn("failed to prepare usage statistics snapshot")
			}
		} else if loaded {
			liveResult, appliedRestore := stats.ApplyPreparedRestore(prepared, expectedGeneration)
			applied = appliedRestore
			if appliedRestore {
				result.Added += liveResult.Added
				result.Skipped += liveResult.Skipped
				removed := s.reconcileUsageStatistics("background-restore")
				log.WithFields(log.Fields{
					"added":   result.Added,
					"skipped": result.Skipped,
					"removed": removed,
				}).Info("usage statistics restored in background")
				if preparation.NeedsMigration {
					migrationResult, errMigration := internalusage.RewriteRequestStatisticsWithPolicy(path, stats, internalusage.PersistencePolicy{
						ExpectedStorage:     &source,
						DetailRetentionDays: settings.retentionDays,
						MaxBytes:            settings.maxBytes,
					})
					if errMigration != nil {
						errorCode = "usage_snapshot_migration_failed"
						log.WithError(errMigration).Warn("failed to migrate usage statistics snapshot")
					} else if migrationResult.Saved && preparation.MigrationSource != "" && filepath.Clean(preparation.MigrationSource) != filepath.Clean(path) {
						if errRemove := os.Remove(preparation.MigrationSource); errRemove != nil && !os.IsNotExist(errRemove) {
							errorCode = "usage_snapshot_legacy_cleanup_failed"
							log.WithError(errRemove).Warn("failed to remove migrated legacy usage snapshot")
						}
					}
				}
			} else if ctx.Err() == nil {
				// A persisted clear supersedes the old snapshot. An import also
				// invalidates the restore, but still needs the original history.
				applied = stats.HasSnapshotCheckpoint()
				errorCode = "usage_snapshot_restore_stale"
				log.Info("usage statistics restore discarded after a history change")
			}
		} else {
			applied = true
		}
		finishStage(result.Added, errorCode)

		s.usageRestoreMu.Lock()
		if s.usageRestoreDone == done {
			s.usageRestoreActive = false
			s.usageRestoreApplied = applied
			s.usageRestoreSource = source
			s.usageRestoreNeedsSidecar = !applied
			s.usageRestoreCancel = nil
			s.usageRestoreCompletedAt = time.Now().UTC()
			s.usageRestoreAdded = result.Added
			s.usageRestoreSkipped = result.Skipped
			s.usageRestoreErrorCode = errorCode
		}
		s.usageRestoreMu.Unlock()
	}()
}

func (s *Service) usageRestoreRuntimeSnapshot() internalusage.RestoreRuntimeSnapshot {
	if s == nil {
		return internalusage.RestoreRuntimeSnapshot{Status: "unavailable"}
	}
	enabled := s.usageStatisticsEnabled() && s.usagePersistenceSettings().enabled
	s.usageRestoreMu.Lock()
	snapshot := internalusage.RestoreRuntimeSnapshot{
		Source:        s.usageRestoreSource,
		Enabled:       enabled,
		Active:        s.usageRestoreActive,
		Applied:       s.usageRestoreApplied,
		NeedsSidecar:  s.usageRestoreNeedsSidecar,
		Added:         s.usageRestoreAdded,
		Skipped:       s.usageRestoreSkipped,
		SafeErrorCode: s.usageRestoreErrorCode,
	}
	if !s.usageRestoreStartedAt.IsZero() {
		startedAt := s.usageRestoreStartedAt
		snapshot.StartedAt = &startedAt
	}
	if !s.usageRestoreCompletedAt.IsZero() {
		completedAt := s.usageRestoreCompletedAt
		snapshot.CompletedAt = &completedAt
	}
	s.usageRestoreMu.Unlock()
	switch {
	case !enabled:
		snapshot.Status = "disabled"
	case snapshot.Active:
		snapshot.Status = "running"
	case snapshot.SafeErrorCode != "":
		snapshot.Status = "failed"
	case snapshot.Applied:
		snapshot.Status = "completed"
	default:
		snapshot.Status = "idle"
	}
	return snapshot
}

// stopUsageRestore cancels and joins the background loader. It reports whether
// live history must be preserved in the pending sidecar instead of replacing
// an unapplied main snapshot.
func (s *Service) stopUsageRestore() bool {
	if s == nil {
		return false
	}
	s.usageRestoreMu.Lock()
	cancel := s.usageRestoreCancel
	done := s.usageRestoreDone
	s.usageRestoreMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	s.usageRestoreMu.Lock()
	needsSidecar := s.usageRestoreNeedsSidecar
	s.usageRestoreDone = nil
	s.usageRestoreCancel = nil
	s.usageRestoreActive = false
	s.usageRestoreMu.Unlock()
	return needsSidecar
}

func (s *Service) persistUsageStatistics(reason string) error {
	cfg := s.currentUsageConfig()
	settings := usagePersistenceSettingsForConfig(cfg)
	shutdown := reason == "shutdown"
	if !settings.enabled || (!shutdown && settings.interval <= 0) {
		return nil
	}

	s.usageRestoreMu.Lock()
	active, applied, pending := s.usageRestoreActive, s.usageRestoreApplied, s.usageRestoreNeedsSidecar
	source := s.usageRestoreSource
	s.usageRestoreMu.Unlock()
	// Automatic checkpoints must never replace history that has not been
	// incorporated into the live store, including after a failed restore.
	if active || (!shutdown && (!applied || pending)) {
		return nil
	}
	path := internalusage.StatisticsFilePath(cfg)
	if strings.TrimSpace(path) == "" {
		return nil
	}
	stats := s.usageStatisticsStore()
	if shutdown && (!applied || pending) {
		if !stats.HasPendingPersistence() {
			return nil
		}
		if stats.HasSnapshotCheckpoint() {
			// A sidecar would replay the previously saved live window.
			pending = false
			source = internalusage.StatisticsStorageSnapshot{}
		} else if !pending {
			// Startup can fail before the background restore is even launched.
			storage, errInspect := internalusage.InspectStatisticsStorage(path)
			if errInspect != nil {
				return fmt.Errorf("inspect usage history before shutdown: %w", errInspect)
			}
			pending = storage.HasHistory() && !stats.OwnsSnapshot(storage)
		}
		if pending {
			if errSave := internalusage.PersistPendingRequestStatistics(path, stats); errSave != nil {
				return fmt.Errorf("save pending usage history: %w", errSave)
			}
			return nil
		}
	}
	if shutdown || reason == "periodic" {
		s.reconcileUsageStatistics(reason)
	}
	result, err := internalusage.PersistRequestStatisticsWithPolicy(path, stats, internalusage.PersistencePolicy{
		ExpectedStorage:     &source,
		DetailRetentionDays: settings.retentionDays,
		MaxBytes:            settings.maxBytes,
	})
	if err != nil {
		if !shutdown {
			log.WithError(err).Warnf("failed to persist usage statistics during %s", reason)
		}
		return fmt.Errorf("persist usage statistics during %s: %w", reason, err)
	}
	if !result.Saved {
		return nil
	}
	if result.Pruned > 0 {
		log.WithFields(log.Fields{
			"pruned":       result.Pruned,
			"size_bytes":   result.SizeBytes,
			"detail_count": result.DetailCount,
		}).Info("usage statistics retention applied")
	}
	if shutdown {
		log.Infof("usage statistics persisted to %s during shutdown", path)
	} else {
		log.Debugf("usage statistics persisted to %s (%s)", path, reason)
	}
	return nil
}

func (s *Service) nextUsagePersistenceWait() time.Duration {
	settings := s.usagePersistenceSettings()
	if !s.usageStatisticsEnabled() || !settings.enabled {
		return usagePersistenceDisabledPollInterval
	}
	interval := settings.interval
	if interval <= 0 {
		return usagePersistenceDisabledPollInterval
	}
	return interval
}

func (s *Service) startUsagePersistenceLoop() {
	if s == nil {
		return
	}
	settings := s.usagePersistenceSettings()
	if !s.usageStatisticsEnabled() || !settings.enabled || settings.interval <= 0 {
		return
	}
	s.usagePersistenceMu.Lock()
	defer s.usagePersistenceMu.Unlock()
	if s.usagePersistenceCancel != nil {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	s.usagePersistenceCancel = cancel
	s.usagePersistenceDone = done

	go func() {
		defer close(done)
		for {
			wait := s.nextUsagePersistenceWait()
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

			settings := s.usagePersistenceSettings()
			if s.usageStatisticsEnabled() && settings.enabled && settings.interval > 0 {
				s.persistUsageStatistics("periodic")
			}
		}
	}()
}

func (s *Service) stopUsagePersistenceLoop() {
	if s == nil {
		return
	}
	s.usagePersistenceMu.Lock()
	cancel := s.usagePersistenceCancel
	done := s.usagePersistenceDone
	s.usagePersistenceCancel = nil
	s.usagePersistenceDone = nil
	s.usagePersistenceMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

func (s *Service) restartUsagePersistenceLoop() {
	if s == nil {
		return
	}
	s.stopUsagePersistenceLoop()
	s.startUsagePersistenceLoop()
}

func (s *Service) applyUsageConfigChange(previousCfg, newCfg *config.Config) {
	if s == nil || newCfg == nil {
		return
	}
	previousMax, previousDays := previousCfg.UsageMemoryLimits()
	maxDetails, retentionDays := newCfg.UsageMemoryLimits()
	if previousCfg == nil || previousMax != maxDetails || previousDays != retentionDays {
		s.usageStatisticsStore().SetMemoryRetention(maxDetails, retentionDays)
	}

	previousCollection := previousCfg != nil && previousCfg.UsageStatisticsEnabled
	previousSettings := usagePersistenceSettingsForConfig(previousCfg)
	currentCollection := newCfg.UsageStatisticsEnabled
	currentSettings := usagePersistenceSettingsForConfig(newCfg)

	if previousSettings.enabled && !currentSettings.enabled {
		s.stopUsageRestore()
		s.stopUsagePersistenceLoop()
	}
	if previousCollection && !currentCollection {
		s.stopUsageRestore()
	}
	if currentCollection && currentSettings.enabled && (!previousCollection || !previousSettings.enabled) {
		s.startUsageRestore()
	}
	if previousCollection != currentCollection || previousSettings != currentSettings {
		s.restartUsagePersistenceLoop()
	}
}

func (s *Service) shutdownUsage(manager *sdkusage.Manager) error {
	s.stopRuntimeConfig()
	s.stopUsagePersistenceLoop()
	s.stopUsageRestore()

	// Shutdown callers can stop waiting without canceling the shared drain.
	// No producer can slip a record between the drain boundary and the save.
	if errDrain := manager.StopAndDrain(context.Background()); errDrain != nil {
		return fmt.Errorf("drain usage dispatcher: %w", errDrain)
	}
	return s.persistUsageStatistics("shutdown")
}

func (s *Service) buildValidUsageAuthIndexes() map[string]struct{} {
	if s == nil || s.coreManager == nil {
		return nil
	}
	cfg := s.currentUsageConfig()
	authDir := ""
	if cfg != nil {
		authDir = strings.TrimSpace(cfg.AuthDir)
	}
	auths := s.coreManager.List()
	indexes := make(map[string]struct{}, len(auths))
	for _, auth := range auths {
		if auth == nil || !authExistsForUsage(auth, authDir) {
			continue
		}
		if index := strings.TrimSpace(auth.EnsureIndex()); index != "" {
			indexes[index] = struct{}{}
		}
	}
	return indexes
}

func (s *Service) reconcileUsageStatistics(reason string) int {
	if s == nil || !s.usageStatisticsEnabled() {
		return 0
	}
	valid := s.buildValidUsageAuthIndexes()
	removed := s.usageStatisticsStore().PruneAuthIndexes(valid)
	if removed > 0 {
		log.Infof("usage statistics reconciled (%s): removed %d stale records", reason, removed)
	}
	return removed
}

func (s *Service) usageAuthIndexesForIDs(ids []string) []string {
	if s == nil || !s.usageStatisticsEnabled() || len(ids) == 0 || s.coreManager == nil {
		return nil
	}
	indexSet := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		auth, ok := s.coreManager.GetByID(id)
		if !ok || auth == nil {
			continue
		}
		if index := strings.TrimSpace(auth.EnsureIndex()); index != "" {
			indexSet[index] = struct{}{}
		}
	}
	if len(indexSet) == 0 {
		return nil
	}
	indexes := make([]string, 0, len(indexSet))
	for index := range indexSet {
		indexes = append(indexes, index)
	}
	return indexes
}

func (s *Service) removeUsageStatisticsForAuthIndexes(indexes []string, reason string) int {
	if s == nil || !s.usageStatisticsEnabled() || len(indexes) == 0 {
		return 0
	}
	removed := s.usageStatisticsStore().RemoveAuthIndexes(indexes)
	if removed > 0 {
		log.Infof("usage statistics updated after %s: removed %d records for %d auth(s)", reason, removed, len(indexes))
		s.persistUsageStatistics("auth-delete")
	}
	return removed
}

func (s *Service) removeUsageStatisticsForAuthIDs(ids []string, reason string) int {
	return s.removeUsageStatisticsForAuthIndexes(s.usageAuthIndexesForIDs(ids), reason)
}

func (s *Service) handleManagementAuthDelete(ctx context.Context, auths []*coreauth.Auth) {
	if s == nil || s.coreManager == nil || len(auths) == 0 {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	usageIndexes := make(map[string]struct{}, len(auths))
	for _, deleted := range auths {
		if deleted == nil || strings.TrimSpace(deleted.ID) == "" {
			continue
		}
		deleted = deleted.Clone()
		lockedCtx, unlockMutation, errLock := s.coreManager.LockAuthMutation(ctx, deleted)
		if errLock != nil {
			log.WithError(errLock).WithField("auth_id", deleted.ID).Warn("failed to lock management delete cleanup")
			continue
		}
		if _, exists := s.coreManager.GetByID(deleted.ID); exists {
			unlockMutation()
			continue
		}
		codexcookie.Default.Forget(deleted.ID)
		s.cancelModelSyncTask(deleted.ID)
		executorhelps.CloseProxyTransportCachesForAuth(deleted.ID)
		s.antigravityModelCapabilities.Delete(deleted.ID)
		s.cleanupChatGPTWebModelResourcesAfterDelete(lockedCtx, deleted.ID, deleted.RuntimeInstanceID())
		index := strings.TrimSpace(deleted.EnsureIndex())
		if index != "" {
			usageIndexes[index] = struct{}{}
		}
		unlockMutation()
	}
	if len(usageIndexes) == 0 {
		return
	}
	indexes := make([]string, 0, len(usageIndexes))
	for index := range usageIndexes {
		indexes = append(indexes, index)
	}
	s.removeUsageStatisticsForAuthIndexes(indexes, "management auth delete")
}
