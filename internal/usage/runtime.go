package usage

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// Runtime binds admission, aggregation and query barriers to one service.
// The nil runtime is the SDK's process-wide compatibility scope. Only the
// owner of a private runtime may end admission and stop its batch worker.
type Runtime struct {
	started    atomic.Bool
	path       string
	statistics *RequestStatistics
	dispatcher *coreusage.Manager
}

// NewRuntime starts with a private statistics store when stats is nil.
// A supplied store must belong exclusively to this runtime.
func NewRuntime(stats *RequestStatistics) *Runtime {
	if stats == nil {
		stats = newRequestStatistics(true)
	}
	return &Runtime{statistics: stats, dispatcher: coreusage.NewFilteredManager(&LoggerPlugin{stats: stats}, compactUsageContext)}
}

// NewServiceRuntime fixes the snapshot path for every read, write, restore
// and management task. A process-wide log directory may serve other tenants.
func NewServiceRuntime(directory string) *Runtime {
	r := NewRuntime(nil)
	r.path = filepath.Join(directory, StatisticsFileName)
	return r
}

// FilePath preserves the historical log-directory lookup for shared stores.
func (r *Runtime) FilePath(cfg *config.Config) string {
	if r != nil && r.path != "" {
		return r.path
	}
	return StatisticsFilePath(cfg)
}

func (r *Runtime) Statistics() *RequestStatistics {
	if r == nil {
		return GetRequestStatistics()
	}
	return r.statistics
}

func (r *Runtime) Dispatcher() *coreusage.Manager {
	if r == nil {
		return coreusage.DefaultManager()
	}
	return r.dispatcher
}

func (r *Runtime) SetEnabled(enabled bool) {
	r.Statistics().disabled.Store(!enabled)
	if r != nil && enabled && r.started.Load() {
		r.startAggregation()
	}
}

func (r *Runtime) Start(ctx context.Context) {
	r.Dispatcher().Start(ctx)
	if r != nil {
		r.started.Store(true)
		r.startAggregation()
	}
}

// A restored history also needs periodic retention sweeps when collection
// becomes active after startup, even before the first new request arrives.
func (r *Runtime) startAggregation() {
	if r.statistics.Enabled() && r.statistics.batch != nil {
		r.statistics.batch.start()
	}
}

// Drain synchronizes an unowned dispatcher without stopping it. A private
// dispatcher stops accepting new records before draining the aggregation
// queue. Stored data remains readable after the worker has exited.
func (r *Runtime) Drain(ctx context.Context) error {
	if r == nil {
		err := r.Dispatcher().Barrier(ctx)
		if errors.Is(err, coreusage.ErrManagerClosed) {
			return r.Dispatcher().StopAndDrain(ctx)
		}
		return err
	}
	if err := r.dispatcher.StopAndDrain(ctx); err != nil {
		return err
	}
	return r.statistics.batch.stop(ctx)
}
