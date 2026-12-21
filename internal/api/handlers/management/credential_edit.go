package management

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

const editConflict = "credential changed; reload before editing"

const errEditConflict = staleCredentialEdit(editConflict)

// Omission is distinct from an explicitly empty or null condition.
type credentialRevision string

func (r *credentialRevision) UnmarshalJSON(data []byte) error {
	var value string
	if json.Unmarshal(data, &value) != nil || strings.TrimSpace(value) == "" {
		return errors.New("invalid credential revision")
	}
	*r = credentialRevision(value)
	return nil
}

func (v *credentialRevisions) UnmarshalJSON(data []byte) error {
	var values map[string]string
	if json.Unmarshal(data, &values) != nil || values == nil {
		return errors.New("invalid credential revisions")
	}
	*v = values
	return nil
}

// Older clients omit revisions. Once supplied, a batch is conditional for
// every named record. A misspelled key must not silently remove a condition.
type credentialRevisions map[string]string

func (revisions credentialRevisions) covers(names []string) bool {
	if revisions == nil {
		return true
	}
	if len(revisions) != len(names) {
		return false
	}
	for _, name := range names {
		if strings.TrimSpace(revisions[name]) == "" {
			return false
		}
	}
	return true
}

func matchesEditTarget(current *coreauth.Auth, expected, listed string) bool {
	if current == nil {
		return false
	}
	if listed == "" && expected == "" {
		return true
	}
	revision := current.ManagementEditRevision()
	return (expected == "" || expected == revision) && (listed == "" || listed == revision)
}

// credentialEdit owns the dependency and record locks in that order. Recheck
// both the submitted selection and the server's lookup after taking the locks.
// A renewal can supply fresher data for the same owner. Always edit that copy.
type credentialEdit struct {
	ctx     context.Context
	current *coreauth.Auth
	release func()
}

func (op credentialOperation) beginCredentialEdit(ctx context.Context, target *coreauth.Auth, listed string) (*credentialEdit, int, error) {
	if target == nil || op.owner.manager == nil || !op.current() {
		return nil, http.StatusConflict, errCredentialOwnerChanged
	}
	expected := target.ManagementEditRevision()
	if listed != "" && listed != expected {
		return nil, http.StatusConflict, errEditConflict
	}
	releaseDeps, err := op.resources.dependencies.lock(ctx)
	if err != nil {
		return nil, http.StatusRequestTimeout, errors.New("credential update canceled")
	}
	child, releaseAuth, err := op.owner.manager.LockAuthMutation(ctx, target)
	if err != nil {
		releaseDeps()
		if ctx.Err() != nil {
			return nil, http.StatusRequestTimeout, errors.New("credential update canceled")
		}
		return nil, http.StatusConflict, errEditConflict
	}
	release := func() { releaseAuth(); releaseDeps() }
	current, ok := op.owner.manager.GetByID(target.ID)
	if !ok || current == nil {
		release()
		return nil, http.StatusNotFound, errors.New("auth file not found")
	}
	if !op.current() || !matchesEditTarget(current, expected, listed) {
		release()
		return nil, http.StatusConflict, errEditConflict
	}
	return &credentialEdit{ctx: child, current: current, release: release}, http.StatusOK, nil
}

func (e *credentialEdit) close() {
	if e.release != nil {
		release := e.release
		e.release = nil
		release()
	}
}

// Release before calling hooks or writing an HTTP response. The storage
// precondition protects against an external file change after selection.
func (op credentialOperation) commitCredentialEdit(edit *credentialEdit, next *coreauth.Auth) (*coreauth.Auth, bool, error) {
	defer edit.close()
	if !op.current() {
		return nil, false, nil
	}
	manager := op.owner.manager
	if strings.TrimSpace(edit.current.Attributes[coreauth.SourceHashAttributeKey]) != "" && manager.SupportsSourceConditionalSave() {
		return manager.UpdateIfCurrentSourceHash(edit.ctx, edit.current, next)
	}
	return manager.UpdateIfCurrent(edit.ctx, edit.current, next)
}
