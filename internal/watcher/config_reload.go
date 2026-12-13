// config_reload.go implements debounced configuration hot reload.
// It detects material changes and reloads clients when the config changes.
package watcher

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/diff"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	log "github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"
)

func (w *Watcher) stopConfigReloadTimer() {
	w.configReloadMu.Lock()
	if w.configReloadTimer != nil {
		w.configReloadTimer.Stop()
		w.configReloadTimer = nil
	}
	w.configReloadMu.Unlock()
}

func (w *Watcher) scheduleConfigReload() {
	w.scheduleConfigCheck(false)
}

// Allow a slow peer to finish syncing its file without tying up the event
// loop. New events reset the retry budget and take precedence over retries.
func (w *Watcher) scheduleConfigCheck(retry bool) {
	w.configReloadMu.Lock()
	defer w.configReloadMu.Unlock()
	if w.stopped.Load() {
		return
	}
	delay := configReloadDebounce
	if retry {
		if w.configReloadTimer != nil {
			return
		}
		if w.configReloadRetries >= 5 {
			log.Warn("configuration file is still changing or locked; waiting for the next file event")
			return
		}
		delay <<= w.configReloadRetries
		w.configReloadRetries++
	} else {
		w.configReloadRetries = 0
		if w.configReloadTimer != nil {
			w.configReloadTimer.Stop()
		}
	}
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		w.configReloadMu.Lock()
		if w.configReloadTimer != timer {
			w.configReloadMu.Unlock()
			return
		}
		w.configReloadTimer = nil
		w.configReloadMu.Unlock()
		w.reloadConfigIfChanged()
	})
	w.configReloadTimer = timer
}

// Events may arrive while a runtime callback is blocked. Always perform a
// fresh disk check after it completes, even for an undo to the previous hash.
// Never hold a watcher lock across callbacks or wait for an active pass.
func (w *Watcher) reloadConfigIfChanged() {
	w.configReloadMu.Lock()
	if w.stopped.Load() {
		w.configReloadMu.Unlock()
		return
	}
	if w.configReloadRunning {
		w.configReloadPending = true
		w.configReloadMu.Unlock()
		return
	}
	w.configReloadRunning = true
	for {
		w.configReloadPending = false
		w.configReloadMu.Unlock()
		w.reloadConfigPass()
		w.configReloadMu.Lock()
		if !w.configReloadPending || w.stopped.Load() {
			w.configReloadRunning = false
			w.configReloadMu.Unlock()
			return
		}
	}
}

func (w *Watcher) reloadConfigPass() {
	diskTag, err := config.FileSourceETag(w.configPath)
	if err != nil {
		if errors.Is(err, config.ErrConfigFileBusy) || errors.Is(err, config.ErrConfigSourceChanged) {
			w.scheduleConfigCheck(true)
		} else {
			log.Errorf("failed to read config file for hash check: %v", err)
		}
		return
	}
	if diskTag == config.SourceETag(nil) {
		log.Debug("ignoring empty config file write event")
		return
	}
	w.clientsMutex.RLock()
	currentHash := w.lastConfigHash
	w.clientsMutex.RUnlock()
	if currentHash != "" && currentHash == strings.Trim(diskTag, "\"") {
		w.queueConfigPersistence(diskTag, true)
		return
	}
	log.Infof("config file changed, reloading: %s", w.configPath)
	if tag := w.reloadConfigVersion(); tag != "" {
		w.persistConfigAsync(tag)
	}
}

func (w *Watcher) reloadConfig() bool {
	return w.reloadConfigVersion() != ""
}

func (w *Watcher) reloadConfigVersion() string {
	log.Debug("=========================== CONFIG RELOAD ============================")
	log.Debugf("starting config reload from: %s", w.configPath)

	w.clientsMutex.RLock()
	initial := w.config
	w.clientsMutex.RUnlock()
	newConfig, errLoadConfig := config.LoadConfig(w.configPath)
	if errLoadConfig != nil {
		if errors.Is(errLoadConfig, config.ErrConfigFileBusy) || errors.Is(errLoadConfig, config.ErrConfigSourceChanged) {
			w.scheduleConfigCheck(true)
		} else {
			// Decoder diagnostics can contain submitted key material.
			log.Error("failed to reload config; check the YAML stream and configuration settings")
		}
		return ""
	}

	if w.mirroredAuthDir != "" {
		newConfig.AuthDir = w.mirroredAuthDir
	} else {
		if resolvedAuthDir, errResolveAuthDir := util.ResolveAuthDir(newConfig.AuthDir); errResolveAuthDir != nil {
			log.Errorf("failed to resolve auth directory from config: %v", errResolveAuthDir)
		} else {
			newConfig.AuthDir = resolvedAuthDir
		}
	}

	w.clientsMutex.RLock()
	oldRuntimeConfig := w.config
	if initial != oldRuntimeConfig && (oldRuntimeConfig == nil || oldRuntimeConfig.SourceETag != newConfig.SourceETag) {
		w.clientsMutex.RUnlock()
		return ""
	}
	configApply := w.configApply
	var oldConfig *config.Config
	_ = yaml.Unmarshal(w.oldConfigYaml, &oldConfig)
	w.clientsMutex.RUnlock()

	rollbackIdentities, errIdentities := w.prepareReloadedAPIIdentities(newConfig, oldRuntimeConfig)
	if errIdentities != nil {
		if errors.Is(errIdentities, config.ErrConfigFileBusy) || errors.Is(errIdentities, config.ErrConfigSourceChanged) {
			w.scheduleConfigCheck(true)
		} else {
			log.Error("failed to prepare API credentials; previous runtime retained")
		}
		return ""
	}
	appliedTag := newConfig.SourceETag
	w.clientsMutex.RLock()
	current := w.config
	w.clientsMutex.RUnlock()
	if w.stopped.Load() || current != oldRuntimeConfig && (current == nil || current.SourceETag != appliedTag) {
		return ""
	}
	appliedConfig := newConfig
	if configApply != nil {
		var errApply error
		appliedConfig, errApply = configApply(newConfig)
		if errApply != nil {
			rollbackIdentities()
			if errors.Is(errApply, config.ErrRuntimeRollbackIncomplete) {
				log.Error("configuration reload failed and runtime rollback was incomplete")
			} else {
				log.Error("failed to apply reloaded configuration")
			}
			return ""
		}
		if appliedConfig == nil {
			rollbackIdentities()
			log.Error("config apply returned no runtime snapshot; previous runtime retained")
			return ""
		}
	}

	// Management may call SetConfig from inside the callback. Keep a newer
	// publication, but allow the callback's own version. A deduplicated
	// runtime may still refer to an older stream with identical settings.
	if appliedConfig.SourceETag != appliedTag {
		snapshot, err := config.Clone(appliedConfig)
		if err != nil {
			log.Error("failed to snapshot reloaded configuration")
			return ""
		}
		snapshot.SourceETag = appliedTag
		appliedConfig = snapshot
	}
	nextYAML, _ := yaml.Marshal(newConfig)
	w.clientsMutex.Lock()
	if w.config != oldRuntimeConfig && (w.config == nil || w.config.SourceETag != appliedTag) {
		w.clientsMutex.Unlock()
		return ""
	}
	w.oldConfigYaml = nextYAML
	w.config = appliedConfig
	w.lastConfigHash = strings.Trim(appliedTag, "\"")
	w.clientsMutex.Unlock()

	var affectedOAuthProviders []string
	if oldConfig != nil {
		_, affectedOAuthProviders = diff.DiffOAuthExcludedModelChanges(oldConfig.OAuthExcludedModels, newConfig.OAuthExcludedModels)
	}

	util.SetLogLevel(appliedConfig)
	if oldRuntimeConfig != nil && oldRuntimeConfig.Debug != appliedConfig.Debug {
		log.Debugf("log level updated - debug mode changed from %t to %t", oldRuntimeConfig.Debug, appliedConfig.Debug)
	}

	if oldConfig != nil {
		details := diff.BuildConfigChangeDetails(oldConfig, newConfig)
		if len(details) > 0 {
			log.Debugf("config changes detected:")
			for _, d := range details {
				log.Debugf("  %s", d)
			}
		} else {
			log.Debugf("no material config field changes detected")
		}
	}

	authDirChanged := oldRuntimeConfig == nil || oldRuntimeConfig.AuthDir != appliedConfig.AuthDir
	retryConfigChanged := oldRuntimeConfig != nil && (oldRuntimeConfig.RequestRetry != appliedConfig.RequestRetry || oldRuntimeConfig.MaxRetryInterval != appliedConfig.MaxRetryInterval || oldRuntimeConfig.MaxRetryCredentials != appliedConfig.MaxRetryCredentials)
	forceAuthRefresh := oldRuntimeConfig != nil && (oldRuntimeConfig.ForceModelPrefix != appliedConfig.ForceModelPrefix || !oauthModelAliasRoutingEqual(oldRuntimeConfig.OAuthModelAlias, appliedConfig.OAuthModelAlias) || !reflect.DeepEqual(oldRuntimeConfig.AuthModelExclusions, appliedConfig.AuthModelExclusions) || retryConfigChanged)

	log.Infof("config successfully reloaded, triggering client reload")
	w.reloadClientsWithOptions(authDirChanged, affectedOAuthProviders, forceAuthRefresh, false, configApply == nil)
	return appliedTag
}

func (w *Watcher) prepareReloadedAPIIdentities(next, previous *config.Config) (func(), error) {
	changed, err := synthesizer.PrepareManagedCredentialsWithPrevious(next, previous)
	if err != nil || !changed {
		return func() {}, err
	}
	original, err := config.ReadConfigFile(w.configPath)
	if err != nil {
		return nil, err
	}
	saved, errSave := config.SaveManagedCredentialsFromSnapshot(w.configPath, next, original)
	if errSave != nil {
		return nil, fmt.Errorf("persist API credential identities: %w", errSave)
	}
	return func() {
		if errRestore := config.WriteConfigFileFromSnapshot(w.configPath, saved, original); errRestore != nil {
			log.WithError(errRestore).Error("failed to restore config after API credential migration")
		}
	}, nil
}
