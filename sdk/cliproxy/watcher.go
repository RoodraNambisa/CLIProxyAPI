package cliproxy

import (
	"context"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func (s *Service) newWatcher(reload func(*config.Config)) (*WatcherWrapper, error) {
	cfg := s.currentConfig()
	if s.watcherFactory != nil {
		return s.watcherFactory(s.configPath, cfg.AuthDir, reload)
	}
	store, _ := s.coreManager.CredentialStoreSnapshot()
	w, err := watcher.NewWatcherWithStore(s.configPath, cfg.AuthDir, reload, store)
	if err != nil {
		return nil, err
	}

	return &WatcherWrapper{
		refreshConfiguredAuths: w.RefreshConfiguredAuths,
		start: func(ctx context.Context) error {
			return w.Start(ctx)
		},
		stop: func() error {
			return w.Stop()
		},
		setConfig: func(cfg *config.Config) {
			w.SetConfig(cfg)
		},
		setConfigApply: func(apply func(*config.Config) (*config.Config, error)) {
			w.SetConfigApply(apply)
		},
		snapshotAuths:        func() []*coreauth.Auth { return w.SnapshotCoreAuths() },
		seedCurrentFileAuths: func(auths []*coreauth.Auth) { w.SeedCurrentFileAuths(auths) },
		setUpdateQueue: func(queue chan<- watcher.AuthUpdate) {
			w.SetAuthUpdateQueue(queue)
		},
		setUpdateObserver: func(observer func(watcher.AuthUpdate)) {
			w.SetAuthUpdateObserver(observer)
		},
		dispatchRuntimeUpdate: func(update watcher.AuthUpdate) watcher.RuntimeAuthUpdateResult {
			return w.DispatchRuntimeAuthUpdateResult(update)
		},
		waitForAuthUpdates: func(ctx context.Context) error {
			return w.WaitForAuthUpdates(ctx)
		},
	}, nil
}
