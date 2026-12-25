package executor

import (
	"context"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

// The handle lives for one management operation. Finished records need
// only the retirement signal, never a handler, manager or HTTP request.
type accountInfoTaskScope struct {
	runtime       *chatGPTWebAccountInfoRuntime
	owner         context.Context
	storeRevision uint64
}

// AccountInfoTasksFor binds submission and access to one credential directory.
// The executor's direct methods use a separate, executor-local scope.
func (e *ChatGPTWebExecutor) AccountInfoTasksFor(owner context.Context, storeRevision uint64) chatgptwebauth.AccountInfoTasks {
	if e == nil || e.accountInfo == nil || owner == nil || owner.Done() == nil {
		return nil
	}
	return accountInfoTaskScope{runtime: e.accountInfo, owner: owner, storeRevision: storeRevision}
}

func (scope accountInfoTaskScope) StartAccountInfoRefreshTask(targets []chatgptwebauth.AccountInfoRefreshTarget, force bool) (*chatgptwebauth.AccountInfoRefreshTask, error) {
	return scope.runtime.startTaskFor(scope.owner, scope.storeRevision, targets, force)
}

func (scope accountInfoTaskScope) AccountInfoRefreshTask(id string) (*chatgptwebauth.AccountInfoRefreshTask, bool) {
	return scope.runtime.taskFor(scope.owner.Done(), id, false)
}

func (scope accountInfoTaskScope) CancelAccountInfoRefreshTask(id string) (*chatgptwebauth.AccountInfoRefreshTask, bool) {
	return scope.runtime.taskFor(scope.owner.Done(), id, true)
}
