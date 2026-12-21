package management

import (
	"context"
	"net/http"
	"sync"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// A handler always observes the same task managers, even when its first
// operation is Shutdown. Their own admission locks arbitrate concurrent starts.
type managementTasks struct {
	once       sync.Once
	logins     *chatGPTWebLoginTaskManager
	mutations  *chatGPTWebMutationTaskManager
	identities *codexAgentIdentityTaskManager
	pruning    *usagePruneTaskManager
}

func (t *managementTasks) ready() *managementTasks {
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
	t.ready()
	t.logins.prune()
	t.mutations.prune()
	t.identities.prune()
}

func (t *managementTasks) shutdowns() []func(context.Context) error {
	t.ready()
	return []func(context.Context) error{t.logins.shutdown, t.mutations.shutdown, t.identities.shutdown, t.pruning.shutdown}
}

func acceptCredentialTask(c *gin.Context, op *credentialOperation) bool {
	if op.current() {
		return true
	}
	c.JSON(http.StatusConflict, gin.H{"error": editConflict, "error_category": "credential_changed"})
	return false
}

func taskCommitContext(ctx, lifetime context.Context) context.Context {
	if info := coreauth.GetRequestInfo(ctx); info != nil {
		return coreauth.WithRequestInfo(lifetime, info)
	}
	return lifetime
}
