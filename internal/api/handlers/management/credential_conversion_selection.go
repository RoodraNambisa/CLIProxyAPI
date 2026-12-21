package management

import (
	"errors"
	"path/filepath"
	"strings"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Queued file actions retain a name and the identity approved by the caller.
// No credential metadata or upstream credentials are retained by this guard.
type queuedCredential struct {
	name     string
	revision string
	missing  bool
}

func conversionSources(names []string, revisions credentialRevisions, jsonOnly bool) ([]queuedCredential, error) {
	seen := make(map[string]struct{}, len(names))
	sources := make([]queuedCredential, 0, len(names))
	for _, raw := range names {
		name := strings.TrimSpace(raw)
		if name == "" || isUnsafeAuthFileName(name) || (jsonOnly && !strings.EqualFold(filepath.Ext(name), ".json")) {
			return nil, errors.New("names contains an invalid auth file name")
		}
		key := managedAuthNameKey(name)
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		if revisions != nil && strings.TrimSpace(revisions[name]) == "" {
			return nil, errors.New("credential revisions must match all names")
		}
		sources = append(sources, queuedCredential{name: name, revision: revisions[name]})
	}
	if len(sources) == 0 {
		return nil, errors.New("at least one source name is required")
	}
	if revisions != nil && len(revisions) != len(sources) {
		return nil, errors.New("credential revisions must match all names")
	}
	return sources, nil
}

// A legacy caller can only be protected from the time CPA accepts the task.
// Use the existing index and disambiguate multiple backing files as usual.
func (q *queuedCredential) bind(op *credentialOperation) {
	if q.name == "" || q.revision != "" || q.missing {
		return
	}
	candidates := op.owner.manager.AuthsForManagedFileName(q.name)
	var current *coreauth.Auth
	if len(candidates) == 1 {
		current = candidates[0]
	} else if len(candidates) > 1 {
		current = op.findManagedFileAuth(q.name)
	}
	q.revision = current.ManagementEditRevision()
	q.missing = q.revision == ""
}

func (q queuedCredential) matches(current *coreauth.Auth) bool {
	return !q.missing && matchesEditTarget(current, "", q.revision)
}
