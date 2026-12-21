package management

import (
	"errors"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
)

// Mark only errors where a fresh selection is required. Other conflicts (such
// as a duplicate alias) need a different action even though they also use 409.
type staleCredentialEdit string

func (e staleCredentialEdit) Error() string { return string(e) }

type credentialProblem struct {
	Message  string `json:"error"`
	Category string `json:"error_category,omitempty"`
}

type credentialItemFailure struct {
	Name   string `json:"name"`
	Status int    `json:"status"`
	credentialProblem
}

func credentialSelectionChanged(err error) bool {
	var stale staleCredentialEdit
	return errors.As(err, &stale) || credentialOwnerChanged(err) || errors.Is(err, authfileguard.ErrPersistGenerationStale)
}

func describeCredentialProblem(err error) credentialProblem {
	reason := credentialProblem{Message: err.Error()}
	if credentialSelectionChanged(err) {
		reason.Category = "credential_changed"
	}
	return reason
}

func failedCredentialItem(name string, status int, err error) credentialItemFailure {
	return credentialItemFailure{Name: name, Status: status, credentialProblem: describeCredentialProblem(err)}
}
