package management

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type authFileDeletePlan struct {
	names     []string
	revisions credentialRevisions
	cascade   bool
	all       bool
}

func requestedDeletePlan(c *gin.Context, all, cascade bool) (authFileDeletePlan, error) {
	plan := authFileDeletePlan{all: all, cascade: cascade, names: uniqueAuthFileNames(c.QueryArray("name"))}
	if c.Request.Body == nil {
		return plan, nil
	}
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		return plan, errors.New("failed to read body")
	}
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return plan, nil
	}
	if body[0] == '[' {
		var names []string
		if json.Unmarshal(body, &names) != nil {
			return plan, errors.New("invalid request body")
		}
		if len(plan.names) == 0 {
			plan.names = uniqueAuthFileNames(names)
		}
		return plan, nil
	}
	var request struct {
		Name      string              `json:"name"`
		Names     []string            `json:"names"`
		Revisions credentialRevisions `json:"credential_revisions"`
		Revision  credentialRevision  `json:"credential_revision"`
	}
	if json.Unmarshal(body, &request) != nil {
		return plan, errors.New("invalid request body")
	}
	if len(plan.names) == 0 {
		plan.names = uniqueAuthFileNames(append([]string{request.Name}, request.Names...))
	}
	plan.revisions = request.Revisions
	if request.Revision != "" {
		if len(plan.names) != 1 || request.Revisions != nil {
			return plan, errors.New("a single revision requires exactly one name")
		}
		plan.revisions = credentialRevisions{plan.names[0]: string(request.Revision)}
	}
	if plan.revisions != nil && (all || !plan.revisions.covers(plan.names)) {
		return plan, errors.New("credential revisions must match all names")
	}
	return plan, nil
}

// Verify the entire explicit selection before retaining or cascading any
// credential. A changed source may otherwise remove the wrong dependents.
// Each actual removal also verifies the runtime and storage generation.
func (operation *authDependencyDeleteContext) selectionCurrent(names []string) bool {
	if operation.revisions == nil {
		return true
	}
	for _, name := range names {
		record := operation.currentRuntimeAuth(name)
		if !matchesEditTarget(record, operation.managedAuth(name).ManagementEditRevision(), operation.revisions[name]) {
			for _, item := range names {
				operation.fail(item, http.StatusConflict, errEditConflict)
			}
			return false
		}
	}
	return true
}

func (operation *authDependencyDeleteContext) checkDeleteTarget(name string, previous, current *coreauth.Auth) bool {
	expected := previous.ManagementEditRevision()
	listed := operation.revisions[name]
	if expected == "" && listed == "" {
		return true
	}
	if matchesEditTarget(current, expected, listed) {
		return true
	}
	operation.fail(name, http.StatusConflict, errEditConflict)
	return false
}
