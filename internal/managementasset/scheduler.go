package managementasset

import (
	"context"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"golang.org/x/sync/singleflight"
)

// Updater belongs to one listener. An instance has at most one periodic
// worker and one current source. Manual and bootstrap requests share its work.
type Updater struct {
	mu      sync.Mutex
	target  *updateTarget
	started bool
	closed  bool
	stop    chan struct{}
	workers sync.WaitGroup
}

type panelSource struct {
	dir, proxy, repository string
	disabled, manualOnly   bool
}

type updateTarget struct {
	panelSource
	lifetime    context.Context
	cancel      context.CancelFunc
	publish     sync.Mutex
	flight      singleflight.Group
	lastAttempt time.Time // only accessed by the single flight
}

// Configure accepts a committed configuration. Keep no reference to the
// configuration object, which also contains unrelated credentials.
func (u *Updater) Configure(configPath string, cfg *config.Config) {
	source := panelSource{dir: StaticDir(configPath), disabled: true}
	if cfg != nil {
		source.proxy = cfg.ProxyURL
		source.repository = cfg.RemoteManagement.PanelGitHubRepository
		source.disabled = cfg.RemoteManagement.DisableControlPanel
		source.manualOnly = cfg.RemoteManagement.DisableAutoUpdatePanel
	}
	u.configure(source)
}

func (u *Updater) configure(source panelSource) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed || u.target != nil && u.target.panelSource == source {
		return
	}
	u.target.retire()
	lifetime, cancel := context.WithCancel(context.Background())
	u.target = &updateTarget{panelSource: source, lifetime: lifetime, cancel: cancel}
}

func (t *updateTarget) retire() {
	if t == nil {
		return
	}
	t.publish.Lock()
	t.cancel()
	t.publish.Unlock()
}

// Start launches the CLI-owned worker once. Embedded servers remain idle
// until explicitly started. The first check follows successful listener setup.
func (u *Updater) Start() {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed || u.started {
		return
	}
	u.started = true
	stop := make(chan struct{})
	u.stop = stop
	u.workers.Go(func() {
		ticker := time.NewTicker(updateCheckInterval)
		defer ticker.Stop()
		for {
			u.update(context.Background(), false, true)
			select {
			case <-stop:
				return
			case <-ticker.C:
			}
		}
	})
}

// Close prevents further publication and cancels in-flight requests.
func (u *Updater) Close() {
	u.mu.Lock()
	if !u.closed {
		u.closed = true
		u.target.retire()
		u.target = nil
		if u.stop != nil {
			close(u.stop)
		}
	}
	u.mu.Unlock()
	u.workers.Wait()
}

func (u *Updater) Ensure() bool {
	return u.update(context.Background(), false, false).LocalExists
}

func (u *Updater) Update(ctx context.Context) ManagementHTMLStatus {
	return u.update(ctx, true, false)
}

func (u *Updater) update(ctx context.Context, force, periodic bool) ManagementHTMLStatus {
	u.mu.Lock()
	t := u.target
	u.mu.Unlock()
	if t == nil || t.disabled || periodic && t.manualOnly {
		return ManagementHTMLStatus{CheckedAt: time.Now().UTC(), Disabled: t == nil || t.disabled, AutoUpdateDisabled: t != nil && t.manualOnly}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(t.lifetime, cancel)
	defer func() { stop(); cancel() }()
	return t.sync(ctx, force)
}
