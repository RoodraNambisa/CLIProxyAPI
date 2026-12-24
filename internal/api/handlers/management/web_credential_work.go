package management

import (
	"context"
	"errors"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

// Capture the file root, callbacks, executor owner and store before consuming
// client input. Workers never look up a replacement through the HTTP handler.
type webCredentialWork struct {
	credentialTaskOperation
	logins    *chatGPTWebLoginTaskManager
	mutations *chatGPTWebMutationTaskManager
}

func (h *Handler) webCredentialWork() *webCredentialWork {
	if h == nil {
		return &webCredentialWork{}
	}
	tasks := h.tasks.ready()
	return &webCredentialWork{credentialTaskOperation: h.credentialTaskOperation(), logins: tasks.logins, mutations: tasks.mutations}
}

func webTaskExecutor[T any](op *webCredentialWork, capability string) (T, error) {
	var zero T
	manager := op.owner.manager
	if manager == nil {
		return zero, errors.New("core auth manager unavailable")
	}
	registered, ok := manager.Executor(chatgptwebauth.Provider)
	if !ok || registered == nil {
		return zero, errors.New("chatgpt web executor unavailable")
	}
	executor, ok := registered.(T)
	if !ok {
		return zero, errors.New("chatgpt web " + capability + " is unavailable")
	}
	return executor, nil
}

// Both kinds of batch work share cancellation, slot ownership and the
// transition to a commit owned by the service lifetime. Their queues remain independent.
type webMutationBatch struct {
	kind     string
	workers  int
	acquire  func(context.Context) bool
	release  func()
	canceled func(int) chatGPTWebMutationTaskResult
	execute  func(int, func() (context.Context, bool)) chatGPTWebMutationTaskResult
}

func (op *webCredentialWork) runBatch(ctx context.Context, id string, n int, batch webMutationBatch) {
	tasks := op.mutations
	if !tasks.start(batch.kind, id) {
		tasks.finish(batch.kind, id, true)
		return
	}
	dispatchCredentialBatch(ctx, n, batch.workers, func(index int) { batch.process(ctx, tasks, id, index) })
	tasks.finish(batch.kind, id, ctx.Err() != nil)
}

func (batch webMutationBatch) process(ctx context.Context, tasks *chatGPTWebMutationTaskManager, id string, index int) {
	if !batch.acquire(ctx) {
		tasks.setResult(batch.kind, id, index, batch.canceled(index))
		return
	}

	defer batch.release()
	if !tasks.markRunning(batch.kind, id, index) {
		return
	}
	result := batch.execute(index, func() (context.Context, bool) {
		if !tasks.beginCommit(batch.kind, id, index) {
			return nil, false
		}
		return taskCommitContext(ctx, tasks.lifecycleContext()), true
	})
	tasks.setResult(batch.kind, id, index, result)

}
