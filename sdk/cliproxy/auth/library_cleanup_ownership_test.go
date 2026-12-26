package auth

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	web "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

type observedCleanup struct {
	ProviderExecutor
	run func(context.Context, func(web.LibraryCleanupProgress)) error
}

func (*observedCleanup) Identifier() string { return web.Provider }
func (e *observedCleanup) CleanupLibrary(ctx context.Context, _ *Auth, onProgress func(web.LibraryCleanupProgress)) (web.LibraryCleanupProgress, error) {
	err := e.run(ctx, onProgress)
	return web.LibraryCleanupProgress{Deleted: 1}, err
}

func cleanupRegistration(t *testing.T, run func(context.Context, func(web.LibraryCleanupProgress)) error) (*Manager, LibraryCleanupTarget) {
	t.Helper()
	m := NewManager(nil, nil, nil)
	m.RegisterExecutor(&observedCleanup{run: run})
	a, err := m.Register(t.Context(), &Auth{ID: "test.json", FileName: "test.json", Status: StatusActive, Provider: web.Provider})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.CloseExecutors(); err != nil {
			t.Error(err)
		}
	})
	return m, LibraryCleanupTarget{Name: a.FileName, AuthID: a.ID, InstanceID: a.RuntimeInstanceID()}
}

func TestLibraryCleanupRejectsForeignOwnerAndStaleTarget(t *testing.T) {
	var runs atomic.Int32
	execute := func(context.Context, func(web.LibraryCleanupProgress)) error { runs.Add(1); return nil }
	first, target := cleanupRegistration(t, execute)
	second, next := cleanupRegistration(t, execute)
	for _, tc := range []struct {
		name    string
		manager *Manager
		target  LibraryCleanupTarget
	}{
		{"foreign-manager", second, next},
		{"same-name-replacement", first, next},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tasks := first.LibraryCleanup()
			task, err := tasks.Start([]LibraryCleanupTarget{tc.target}, 1, tc.manager)
			if task != nil || err == nil {
				if wait := tasks.Done(); wait != nil {
					<-wait
				}
				t.Error("enqueued an unrelated credential")
			}
		})
	}
	if first.LibraryCleanup().Snapshot() != nil || runs.Load() != 0 || target.InstanceID == next.InstanceID {
		t.Error("target checks must precede publication")
	}
}

func TestLibraryCleanupDetachedSnapshotsAndCallbacks(t *testing.T) {
	var observe func(web.LibraryCleanupProgress)
	m, target := cleanupRegistration(t, func(_ context.Context, report func(web.LibraryCleanupProgress)) error {
		observe = report
		return nil
	})
	tasks := m.LibraryCleanup()
	if _, err := tasks.Start([]LibraryCleanupTarget{target}, 1, m); err != nil {
		t.Fatal(err)
	}
	<-tasks.Done()
	first := tasks.Snapshot()
	stamp := *first.FinishedAt
	*first.FinishedAt = time.Time{}
	if next := tasks.PublicSnapshot(1); next.FinishedAt == nil || *next.FinishedAt != stamp {
		t.Error("snapshot shares its completion time with the stored result")
	}
	old := observe
	if _, err := tasks.Start([]LibraryCleanupTarget{target}, 1, m); err != nil {
		t.Fatal(err)
	}
	<-tasks.Done()
	old(web.LibraryCleanupProgress{Stage: "deleting", Deleted: 20})
	if got := tasks.Snapshot().Results[0]; got.Stage != "completed" || got.Deleted != 1 {
		t.Error("delayed progress from the previous job replaced a terminal result")
	}
}

func TestLibraryCleanupSelectionTracksInstancesNotStatus(t *testing.T) {
	m, target := cleanupRegistration(t, func(context.Context, func(web.LibraryCleanupProgress)) error { return nil })
	revision := m.LibraryCleanupRevision()
	a, _ := m.GetByID(target.AuthID)
	a.StatusMessage = "changed"
	m.mu.Lock()
	m.installAuthLocked(a.ID, a)
	m.rebuildAuthIndexesLocked(nil, false)
	m.mu.Unlock()
	if _, err := m.Register(t.Context(), &Auth{ID: "other", Provider: "unrelated", Status: StatusActive}); err != nil {
		t.Fatal(err)
	}
	if revision != m.LibraryCleanupRevision() {
		t.Fatal("status, index rebuild or unrelated registration changed the selection")
	}
	b, err := m.Update(WithForceRuntimeReplacement(t.Context()), a)
	if err != nil {
		t.Fatal(err)
	}
	if b.RuntimeInstanceID() == target.InstanceID || revision == m.LibraryCleanupRevision() {
		t.Fatal("same-name replacement was invisible")
	}
	if _, err := m.LibraryCleanup().Start([]LibraryCleanupTarget{target}, 1, m); err == nil {
		t.Fatal("stale identity was admitted")
	}
}

func TestLibraryCleanupBindsToOriginalStore(t *testing.T) {
	m, target := cleanupRegistration(t, func(context.Context, func(web.LibraryCleanupProgress)) error { t.Error("stale cleanup"); return nil })
	original, revision := m.CredentialStoreLifetime()
	stale := m.WithCredentialStoreRevision(t.Context(), revision)
	m.SetStore(nil)
	if _, _, err := m.LibraryCleanup().StartForBinding(stale, []LibraryCleanupTarget{target}, 1, m); !errors.Is(err, ErrCredentialStoreChanged) {
		t.Fatalf("stale store accepted: %v", err)
	}
	selection := maintenanceSelection{id: target.AuthID, instance: target.InstanceID, store: original.Done()}
	if err := m.runMaintenance(t.Context(), selection, func(context.Context, *Auth, ProviderExecutor) error { t.Error("late worker admitted"); return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if m.AuthMaintenanceActive(target.AuthID) {
		t.Fatal("left behind a reservation")
	}
}

func TestLibraryCleanupProviderCancellationIsNotSuccess(t *testing.T) {
	m, target := cleanupRegistration(t, func(context.Context, func(web.LibraryCleanupProgress)) error { return context.Canceled })
	jobs := m.LibraryCleanup()
	_, done, err := jobs.StartForBinding(t.Context(), []LibraryCleanupTarget{target}, 1, m)
	if err != nil {
		t.Fatal(err)
	}
	<-done
	snapshot := jobs.Snapshot()
	if snapshot == nil || snapshot.State != "completed_with_errors" || snapshot.Results[0].Stage != "canceled" || snapshot.ProcessedCredentials != 1 {
		t.Fatal("provider interruption reported as success")
	}
	if job := jobs.currentJob(); job.ctx != nil || job.stopStore != nil || job.cancel != nil {
		t.Fatal("retained caller scope")
	}
}

func TestLibraryCleanupForeignOwnerDoesNotResetCooldown(t *testing.T) {
	first, _ := cleanupRegistration(t, func(context.Context, func(web.LibraryCleanupProgress)) error { return nil })
	second, _ := cleanupRegistration(t, func(context.Context, func(web.LibraryCleanupProgress)) error { return nil })
	first.RegisterExecutor(&automaticLibraryTestExecutor{called: make(chan int64, 2)})
	jobs := first.LibraryCleanup()
	a, _ := first.GetByID("test.json")
	b, _ := second.GetByID("test.json")
	if !jobs.ScheduleAutomatic(a, 20, first) {
		t.Fatal("first automatic job")
	}
	<-jobs.Done()
	if jobs.ScheduleAutomatic(b, 20, second) || jobs.ScheduleAutomatic(a, 20, first) {
		t.Fatal("foreign owner invalidated cooldown")
	}
	first.SetStore(nil)
	if jobs.Snapshot() != nil || !jobs.ScheduleAutomatic(a, 20, first) {
		t.Fatal("new store inherited results or cooldown")
	}
	<-jobs.Done()
}

func TestLibraryCleanupZeroValueCannotBypassManagerAdmission(t *testing.T) {
	m, target := cleanupRegistration(t, func(context.Context, func(web.LibraryCleanupProgress)) error { return nil })
	var direct LibraryCleanupManager
	targets := []LibraryCleanupTarget{target}
	if _, err := direct.Start(targets, 1, m); err != nil {
		t.Fatal(err)
	}
	<-direct.Done()
	if m.LibraryCleanup() != &direct {
		t.Fatal("standalone gate not adopted")
	}
	var second LibraryCleanupManager
	if _, err := second.Start(targets, 1, m); err == nil {
		t.Fatal("second independent gate")
	}
	if err := m.CloseExecutors(); err != nil {
		t.Fatal(err)
	}
	if _, err := direct.Start(targets, 1, m); err == nil {
		t.Fatal("accepted work after manager shutdown")
	}
}

func TestLibraryCleanupGatePublishesOnce(t *testing.T) {
	m, _ := cleanupRegistration(t, func(context.Context, func(web.LibraryCleanupProgress)) error { return nil })
	gates := make(chan *LibraryCleanupManager, 32)
	for range cap(gates) {
		go func() { gates <- m.LibraryCleanup() }()
	}
	first := m.LibraryCleanup()
	for range cap(gates) {
		if <-gates != first {
			t.Fatal("more than one shared gate")
		}
	}
}
