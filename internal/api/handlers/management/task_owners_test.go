package management

import (
	"context"
	"errors"
	"sync"
	"testing"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestManagementShutdownSealsUninitializedTasks(t *testing.T) {
	h := &Handler{}
	if err := h.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.chatGPTWebTaskManager().create(t.Context(), nil); !errors.Is(err, errChatGPTWebLoginTaskClosed) {
		t.Fatalf("login: %v", err)
	}
	if _, _, err := h.chatGPTWebMutationTaskManager().create(t.Context(), chatGPTWebMutationTaskImport, nil); !errors.Is(err, errChatGPTWebLoginTaskClosed) {
		t.Fatalf("mutation: %v", err)
	}
	if _, _, err := h.codexAgentIdentityTaskManager().create(t.Context(), []codexAgentIdentityTaskResult{{}}); !errors.Is(err, errAgentIdentityTaskClosed) {
		t.Fatalf("identity: %v", err)
	}
	_, _, err := h.usagePruneTaskManagerSnapshot().submit(usagePrunePolicy{}, func(context.Context, usagePrunePolicy) usagePruneOutcome { return usagePruneOutcome{} })
	if !errors.Is(err, errUsagePruneTasksClosed) {
		t.Fatalf("prune: %v", err)
	}
	manager := coreauth.NewManager(nil, nil, nil)
	h.SetAuthManager(manager)
	tasks, bound := h.libraryTaskDependencies()
	if bound != manager || tasks == manager.LibraryCleanup() {
		t.Fatal("late request acquired shared SDK cleanup owner")
	}
	if _, err := tasks.Start([]coreauth.LibraryCleanupTarget{{AuthID: "fixture"}}, 1, bound); err == nil || err.Error() != "library cleanup is shutting down" {
		t.Fatalf("library: %v", err)
	}
}

func TestConcurrentTaskAccessAndShutdownShareOwners(t *testing.T) {
	h := &Handler{}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Go(func() {
			if err := h.Shutdown(t.Context()); err != nil {
				t.Error(err)
			}
		})
		wg.Go(func() {
			tasks := h.tasks.ready()
			if tasks.pruning != h.usagePruneTaskManagerSnapshot() || tasks.logins != h.chatGPTWebTaskManager() || tasks.identities != h.codexAgentIdentityTaskManager() || tasks.mutations != h.chatGPTWebMutationTaskManager() {
				t.Error("task owner changed")
			}
		})
	}
	wg.Wait()
}
