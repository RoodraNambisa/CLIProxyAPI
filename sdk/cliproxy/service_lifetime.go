package cliproxy

import (
	"context"
	"errors"
	"sync"
)

// A Service owns a single run. Closing it cancels any active initialization
// before waiting for the resources it is still registering. The two host
// lifecycle hooks run outside registration so either may initiate shutdown.
type serviceLifetime struct {
	mu                sync.Mutex
	cancel            context.CancelFunc
	stopping          bool
	started           bool
	registering       sync.WaitGroup
	detachMaintenance func()
}

var errServiceStarted = errors.New("cliproxy: service has already been started")

func (l *serviceLifetime) begin(parent context.Context) (context.Context, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopping {
		return nil, errServiceShuttingDown
	}
	if l.started {
		return nil, errServiceStarted
	}
	l.started = true
	ctx, cancel := context.WithCancel(parent)
	l.cancel = cancel
	return ctx, nil
}

func (l *serviceLifetime) register(start func() error) error {
	l.mu.Lock()
	if l.stopping {
		l.mu.Unlock()
		return errServiceShuttingDown
	}
	l.registering.Add(1)
	l.mu.Unlock()
	defer l.registering.Done()
	return start()
}

// The subscription belongs to this run, even when the host owns the
// credential manager. Registration itself never calls an observer.
func (l *serviceLifetime) attachMaintenance(subscribe func() func()) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopping || l.detachMaintenance != nil {
		return false
	}
	l.detachMaintenance = subscribe()
	return true
}

func (l *serviceLifetime) stop() {
	l.mu.Lock()
	l.stopping = true
	cancel, detach := l.cancel, l.detachMaintenance
	l.cancel, l.detachMaintenance = nil, nil
	l.mu.Unlock()
	if detach != nil {
		detach()
	}
	if cancel != nil {
		cancel()
	}
}

func (s *Service) startRouting(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	authCount, err := s.loadStartupAuth(ctx)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.loadStartupProviders(ctx, authCount); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.bootstrapRouting(ctx, authCount); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.startCopilotCatalogRefresh(ctx)
	if !s.isolated {
		s.startXAIVersionUpdater(ctx)
	}
	s.startCodexState(ctx)
	s.startupState.MarkReady()
	s.startUsageWorkers()
	return nil
}
