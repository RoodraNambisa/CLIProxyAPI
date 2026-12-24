package executor

import (
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcompat"
	log "github.com/sirupsen/logrus"
)

// Close cancels provider-owned acquisition work and waits for background
// re-login workers to exit.
func (e *ChatGPTWebExecutor) Close() error {
	if e == nil {
		return nil
	}
	e.closeOnce.Do(e.shutdown)
	return nil
}

func (e *ChatGPTWebExecutor) shutdown() {
	// Wait for the current reconfiguration, then seal reload and worker
	// admission together. Never wait for a worker while holding either lock.
	e.configUpdateMu.Lock()
	e.backgroundMu.Lock()
	e.closed = true
	cancel := e.lifecycleCancel
	e.backgroundMu.Unlock()
	e.configUpdateMu.Unlock()
	if cancel != nil {
		cancel()
	}
	e.imageTaskRegistry().Close()
	if e.browserRegion != nil {
		e.browserRegion.Close()
	}
	if e.accountInfo != nil {
		e.accountInfo.close()
	}
	e.refreshWG.Wait()
	if e.backgroundQueue != nil {
		e.backgroundQueue.close()
	}
	e.reloginWG.Wait()
	e.loginWG.Wait()
	if e.sentinelRuntime != nil {
		e.sentinelRuntime.Close()
	}
	if e.sentinelCompute != nil {
		e.sentinelCompute.Close()
	}
	if e.usageCache != nil {
		e.usageCache.Close()
	}
}

// UpdateConfig replaces the immutable runtime configuration snapshot without
// interrupting in-flight login or request operations.
func (e *ChatGPTWebExecutor) UpdateConfig(cfg *config.Config) {
	if e == nil {
		return
	}
	e.configUpdateMu.Lock()
	defer e.configUpdateMu.Unlock()
	if e.closed {
		return
	}
	if cfg == nil {
		e.cfg.Store(nil)
		if e.browserRegion != nil {
			e.browserRegion.UpdateConfig(config.ChatGPTWebConfig{})
		}
		e.configureImageAdmissions(config.ChatGPTWebImageConfig{}.Resolved())
		if e.backgroundQueue != nil {
			policy := config.ChatGPTWebConfig{}.ResolvedAutoRelogin()
			e.backgroundQueue.setConfig(false, policy.Workers, policy.QueueSize)
		}
		if e.sentinelRuntime != nil {
			e.sentinelRuntime.UpdateConfig(chatgptwebauth.SentinelRuntimeConfig{})
		}
		if e.sentinelCompute != nil {
			_ = e.sentinelCompute.UpdateConfig("local", config.ChatGPTWebSentinelConfig{}.Remote, chatgptwebauth.SentinelRuntimeConfig{})
		}
		if e.accountInfo != nil {
			e.accountInfo.updateConfig(nil)
		}
		return
	}
	snapshot, errClone := config.CloneChatGPTWebRuntime(cfg)
	if errClone != nil {
		log.WithError(errClone).Error("chatgpt web executor: retain previous configuration after snapshot failure")
		return
	}
	if errValidate := snapshot.Images.ChatGPTWeb.Validate(); errValidate != nil {
		log.WithError(errValidate).Error("chatgpt web executor: retain previous configuration after image policy validation failure")
		return
	}
	policy, errPolicy := sentinelcompat.Compile(snapshot.ChatGPTWeb.Sentinel.GoVMCompatibility)
	if errPolicy != nil {
		log.WithError(errPolicy).Error("chatgpt web executor: retain previous configuration after Sentinel policy validation failure")
		return
	}
	if err := snapshot.ChatGPTWeb.Sentinel.Validate(); err != nil {
		log.WithError(err).Error("chatgpt web executor: retain previous Sentinel configuration")
		return
	}
	snapshot.ChatGPTWeb.Sentinel.GoVMPolicy = policy
	if err := snapshot.ChatGPTWeb.BrowserRegion.Validate(); err != nil {
		log.WithError(err).Error("chatgpt web executor: retain previous browser region configuration")
		return
	}
	e.cfg.Store(snapshot)
	if e.browserRegion != nil {
		e.browserRegion.UpdateConfig(snapshot.ChatGPTWeb)
	}
	e.configureImageAdmissions(snapshot.Images.ChatGPTWeb.Resolved())
	if e.backgroundQueue != nil {
		policy := snapshot.ChatGPTWeb.ResolvedAutoRelogin()
		e.backgroundQueue.setConfig(snapshot.ChatGPTWeb.AutoRelogin, policy.Workers, policy.QueueSize)
		// Constructor initialization runs before account-info and service hooks are
		// ready. Startup reconciliation is scheduled explicitly after bootstrap;
		// subsequent hot updates can reconcile immediately.
		if snapshot.ChatGPTWeb.AutoRelogin && e.accountInfo != nil {
			e.scheduleBackgroundReloginReconcile(false)
		}
	}
	if e.usageCache != nil {
		usageCache := snapshot.ChatGPTWeb.UsageCache.Resolved()
		retention := time.Duration(usageCache.OrphanRetentionMinutes) * time.Minute
		if errPrepare := e.usageCache.Prepare(usageCache.Path, retention); errPrepare != nil {
			log.WithError(errPrepare).Warn("chatgpt web executor: usage cache orphan cleanup failed")
		}
	}
	if e.sentinelRuntime != nil {
		e.sentinelRuntime.UpdateConfig(chatGPTWebSentinelRuntimeConfig(snapshot))
	}
	if e.sentinelCompute != nil {
		if err := e.sentinelCompute.UpdateConfig(snapshot.ChatGPTWeb.Sentinel.Mode, snapshot.ChatGPTWeb.Sentinel.Remote, chatGPTWebSentinelRuntimeConfig(snapshot)); err != nil {
			log.WithError(err).Error("chatgpt web executor: retain previous Sentinel compute configuration")
		}
	}
	if e.accountInfo != nil {
		e.accountInfo.updateConfig(snapshot)
		e.accountInfo.restoreImportAccountInfoIntents()
	}
}
