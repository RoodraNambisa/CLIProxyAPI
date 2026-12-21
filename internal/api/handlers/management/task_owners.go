package management

import (
	"context"
	"sync"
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
