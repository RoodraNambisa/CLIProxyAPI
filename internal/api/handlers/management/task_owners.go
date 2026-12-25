package management

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// A handler always observes the same task managers, even when its first
// operation is Shutdown. Their own admission locks arbitrate concurrent starts.
type managementTasks struct {
	// Limited handlers have no proxy business endpoints or queues.
	disabled   bool
	once       sync.Once
	logins     *chatGPTWebLoginTaskManager
	mutations  *chatGPTWebMutationTaskManager
	identities *codexAgentIdentityTaskManager
	pruning    *usagePruneTaskManager
}

func (t *managementTasks) ready() *managementTasks {
	if t.disabled {
		return t
	}
	t.once.Do(func() {
		if t.logins == nil {
			t.logins = newChatGPTWebLoginTaskManager()
		}
		if t.mutations == nil {
			t.mutations = newChatGPTWebMutationTaskManager()
		}
		if t.identities == nil {
			t.identities = newCodexAgentIdentityTaskManager()
		}
		if t.pruning == nil {
			t.pruning = newUsagePruneTaskManager()
		}
	})
	return t
}

func (t *managementTasks) prune() {
	if t.disabled {
		return
	}
	t.ready()
	t.logins.prune()
	t.mutations.prune()
	t.identities.prune()
}

func (t *managementTasks) shutdowns() []func(context.Context) error {
	if t.disabled {
		return nil
	}
	t.ready()
	return []func(context.Context) error{t.logins.shutdown, t.mutations.shutdown, t.identities.shutdown, t.pruning.shutdown}
}

func (op credentialTaskOperation) currentTaskTarget() bool {
	return op.lifetime != nil && op.lifetime.Err() == nil && op.current()
}

func (op credentialTaskOperation) accept(c *gin.Context) bool {
	if op.currentTaskTarget() {
		return true
	}
	c.JSON(http.StatusConflict, gin.H{"error": editConflict, "error_category": "credential_changed"})
	return false
}

func writeCredentialAdmissionError(c *gin.Context, err error) {
	status := http.StatusTooManyRequests
	switch {
	case errors.Is(err, errCredentialOwnerChanged):
		c.JSON(http.StatusConflict, describeCredentialProblem(errEditConflict))
		return
	case errors.Is(err, errChatGPTWebLoginTaskClosed), errors.Is(err, errAgentIdentityTaskClosed):
		status = http.StatusServiceUnavailable
	case errors.Is(err, errChatGPTWebLoginEmailBusy):
		status = http.StatusConflict
	}
	c.JSON(status, gin.H{"error": err.Error()})
}

func taskCommitContext(ctx, lifetime context.Context) context.Context {
	if info := coreauth.GetRequestInfo(ctx); info != nil {
		return coreauth.WithRequestInfo(lifetime, info)
	}
	return lifetime
}
