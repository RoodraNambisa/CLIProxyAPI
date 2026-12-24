package api

import (
	"context"
	"errors"
	"fmt"
	log "github.com/sirupsen/logrus"
	"time"
)

// Publishing shutdown under configUpdateMu seals new starts, reloads and
// deferred commits. Closing done publishes the final result to every waiter.
type serverShutdown struct {
	done chan struct{}
	err  error
}

func (stop *serverShutdown) wait(ctx context.Context) error {
	select {
	case <-stop.done:
		return stop.err
	case <-ctx.Done():
		select {
		case <-stop.done:
			return stop.err
		default:
			return ctx.Err()
		}
	}
}

// ListenerDrainTimeout reads the currently applied configuration, including
// the session budget that precedes HTTP shutdown on a shared listener.
func (s *Server) ListenerDrainTimeout() time.Duration {
	return s.currentConfig().ListenerDrainTimeout()
}

// Stop drains a listener once. A second caller may stop waiting without
// shortening the original caller's deadline or closing active connections.
func (s *Server) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.configUpdateMu.Lock()
	if stop := s.shutdown; stop != nil {
		s.configUpdateMu.Unlock()
		return stop.wait(ctx)
	}
	stop := &serverShutdown{done: make(chan struct{})}
	s.shutdown = stop
	s.configUpdateMu.Unlock()

	stop.err = s.stopServices(ctx)
	close(stop.done)
	return stop.err
}

func (s *Server) stopServices(ctx context.Context) error {
	if s.isolated != nil {
		s.isolated.logs.Broker().SetEnabled(false)
		defer s.isolated.logs.Close()
	}
	log.Debug("Stopping API server...")
	s.logCleaner.Stop()
	solverDone := make(chan error, 1)
	if s.sentinelSolver != nil {
		go func() { solverDone <- s.sentinelSolver.Stop(ctx) }()
	} else {
		solverDone <- nil
	}
	if s.codexLive != nil {
		s.codexLive.Close()
	}

	if s.keepAliveEnabled {
		select {
		case s.keepAliveStop <- struct{}{}:
		default:
		}
	}

	// Cancel management-owned work while the HTTP server drains active requests.
	managementDone := make(chan error, 1)
	if s.mgmt != nil {
		go func() {
			managementDone <- s.mgmt.Shutdown(ctx)
		}()
	} else {
		managementDone <- nil
	}
	errSolver := <-solverDone
	// Stateful solver RPCs need the shared listener until the drain completes.
	errShutdown := s.drainHTTP(ctx)
	errManagement := <-managementDone
	var shutdownErrors []error
	if errSolver != nil {
		shutdownErrors = append(shutdownErrors, fmt.Errorf("failed to shutdown solver: %w", errSolver))
	}
	if errShutdown != nil {
		shutdownErrors = append(shutdownErrors, fmt.Errorf("failed to shutdown HTTP server: %w", errShutdown))
	}
	if errManagement != nil {
		shutdownErrors = append(shutdownErrors, fmt.Errorf("failed to shutdown management tasks: %w", errManagement))
	}
	if len(shutdownErrors) > 0 {
		return errors.Join(shutdownErrors...)
	}

	log.Debug("API server stopped")
	return nil
}
