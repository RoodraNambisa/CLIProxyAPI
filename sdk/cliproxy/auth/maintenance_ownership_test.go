package auth

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type maintenanceCloseProbe struct {
	maintenanceTestExecutor
	closed chan struct{}
}

func (p *maintenanceCloseProbe) Close() error { close(p.closed); return nil }

func TestMaintenanceReplacementFromCallbackDoesNotCloseActiveExecutor(t *testing.T) {
	m, a, _ := maintenanceFixture(t)
	executor := &maintenanceCloseProbe{closed: make(chan struct{})}
	m.RegisterExecutor(executor)
	result := make(chan error, 1)
	go func() {
		result <- m.RunAuthMaintenance(t.Context(), a.ID, func(ctx context.Context, _ *Auth, _ ProviderExecutor) error {
			m.RegisterExecutor(maintenanceTestExecutor{})
			select {
			case <-executor.closed:
				return errors.New("closed provider before callback returned")
			default:
			}
			return ctx.Err()
		})
	}()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("replacement waited on its own operation")
	}
	if err := m.CloseExecutors(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-executor.closed:
	default:
		t.Fatal("shutdown did not wait for retirement")
	}
}

type maintenanceResolver struct {
	ProxyResolver
	started chan struct{}
	resume  chan struct{}
}

func (r *maintenanceResolver) Resolve(context.Context, *Auth) (ResolvedProxy, error) {
	close(r.started)
	<-r.resume
	return ResolvedProxy{}, nil
}

func TestMaintenanceRejectsLateProxyResult(t *testing.T) {
	m, a, _ := maintenanceFixture(t)
	resolver := &maintenanceResolver{started: make(chan struct{}), resume: make(chan struct{})}
	m.SetProxyResolver(resolver)
	done := make(chan error, 1)
	go func() {
		done <- m.RunAuthMaintenance(t.Context(), a.ID, func(context.Context, *Auth, ProviderExecutor) error {
			t.Error("late resolver entered the provider")
			return nil
		})
	}()
	<-resolver.started
	m.SetStore(nil)
	close(resolver.resume)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("late resolver error = %v", err)
	}
	if m.AuthMaintenanceActive(a.ID) {
		t.Fatal("maintenance gate left active")
	}
}

func TestMaintenanceUnavailableAfterExecutorShutdown(t *testing.T) {
	m, a, _ := maintenanceFixture(t)
	if err := m.CloseExecutors(); err != nil {
		t.Fatal(err)
	}
	called := false
	err := m.RunAuthMaintenance(t.Context(), a.ID, func(context.Context, *Auth, ProviderExecutor) error { called = true; return nil })
	if err == nil || called || m.AuthMaintenanceActive(a.ID) {
		t.Fatal("closed executors still accept maintenance")
	}
}

func TestMaintenanceStoreChangeDuringDrain(t *testing.T) {
	m, a, _ := maintenanceFixture(t)
	_, finish, ok := a.BeginRuntimeExecution(t.Context())
	if !ok {
		t.Fatal("could not establish lease")
	}
	defer finish()
	var called atomic.Bool
	done := make(chan error, 1)
	go func() {
		done <- m.RunAuthMaintenance(t.Context(), a.ID, func(context.Context, *Auth, ProviderExecutor) error { called.Store(true); return nil })
	}()
	awaitMaintenance(t, m, a.ID)
	m.SetStore(nil)
	finish()
	select {
	case err := <-done:
		if err == nil || called.Load() || m.AuthMaintenanceActive(a.ID) {
			t.Fatal("maintenance crossed a storage change")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("abandoned maintenance")
	}
}

func TestMaintenanceRetirementInterruptsWorker(t *testing.T) {
	for _, action := range []string{"shutdown", "unregister", "replace"} {
		t.Run(action, func(t *testing.T) {
			m, a, _ := maintenanceFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			entered, finish, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			go func() {
				result <- m.RunAuthMaintenance(ctx, a.ID, func(work context.Context, _ *Auth, _ ProviderExecutor) error {
					close(entered)
					<-work.Done()
					close(finish)
					return work.Err()
				})
			}()
			<-entered
			stopped := make(chan struct{})
			go func() {
				switch action {
				case "shutdown":
					_ = m.CloseExecutors()
				case "unregister":
					m.UnregisterExecutor(a.Provider)
				case "replace":
					m.RegisterExecutor(&maintenanceTestExecutor{})
				}
				close(stopped)
			}()
			select {
			case <-finish:
			case <-time.After(3 * time.Second):
				t.Error("retirement did not cancel in-flight maintenance")
				cancel()
			}
			if err := <-result; !errors.Is(err, context.Canceled) {
				t.Errorf("operation error = %v", err)
			}
			<-stopped
			if m.AuthMaintenanceActive(a.ID) {
				t.Error("maintenance leaked")
			}
		})
	}
}
