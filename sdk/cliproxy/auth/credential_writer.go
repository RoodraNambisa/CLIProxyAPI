package auth

import (
	"strings"
	"sync"
)

// credentialWriter may update an existing directory and its indexes. It
// cannot perform I/O or publish changes to the scheduler. Operations that
// also change scheduling or lifecycle state stay in the manager transaction.
type credentialWriter struct {
	guard     sync.Locker
	directory *credentialDirectory
}

func (m *Manager) editCredentials() credentialWriter {
	if m == nil {
		return credentialWriter{}
	}
	return credentialWriter{guard: &m.mu, directory: &m.credentials}
}

// A store may replace the hash on its input. Capture the exact source and
// runtime owner before calling it, even when the old hash was empty.
type savedSource struct {
	id           string
	hash         string
	instance     string
	state        *authInstanceState
	installation string
}

func sourceBeforeSave(a *Auth) savedSource {
	return savedSource{id: strings.TrimSpace(a.ID), hash: authSourceHash(a), instance: a.instanceID, state: a.instanceState, installation: a.installationID}
}

func (s savedSource) matches(current *Auth) bool {
	return current != nil && !current.RuntimeInstanceRetired() &&
		current.instanceID == s.instance && current.instanceState == s.state &&
		current.installationID == s.installation && authSourceHash(current) == s.hash
}

// Publish the durable record and its runtime source marker atomically.
// A zero source means only the persisted view should be updated.
func (w credentialWriter) saved(auth *Auth, before savedSource) {
	if w.directory == nil || auth == nil {
		return
	}
	id := strings.TrimSpace(auth.ID)
	if id == "" {
		return
	}
	w.guard.Lock()
	defer w.guard.Unlock()
	if hash := authSourceHash(auth); hash != "" && before.id == id {
		if current := w.directory.get(id); before.matches(current) {
			if current.Attributes == nil {
				current.Attributes = make(map[string]string)
			}
			current.Attributes[SourceHashAttributeKey] = hash
		}
	}
	w.directory.savedLocked(id, auth)
}

func (w credentialWriter) invalidateDependencies() {
	if w.directory == nil {
		return
	}
	w.guard.Lock()
	defer w.guard.Unlock()
	w.directory.markChatGPTWebDependencyIndexDirtyLocked()
}
