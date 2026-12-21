package management

import (
	"context"
	"net/http"
	"sync/atomic"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// credentialDiagnostics pins the route before reading a request body. Never
// reselect a credential by name after a network wait. File owners survive a
// token renewal, but not a new registration under the same name.
type credentialDiagnostics struct {
	credentialView
	resources *credentialResources
	selected  *coreauth.Auth
	// Used by synchronous diagnostics for a saved channel only.
	publication *atomic.Pointer[config.Config]
}

func (h *Handler) diagnostics() credentialDiagnostics {
	return credentialDiagnostics{credentialView: h.credentialView(), resources: h.credentialResources()}
}

func (d *credentialDiagnostics) selectAuth(a *coreauth.Auth) {
	d.selected = a
}

func (d *credentialDiagnostics) bound() bool {
	if d.resources.binding.Load() != d.binding || d.resources.routing.generation.Load() != d.binding.generation || d.publication != nil && d.publication.Load() != d.config {
		return false
	}
	_, revision := d.manager.CredentialStoreSnapshot()
	return revision == d.binding.storeRevision
}

func (d *credentialDiagnostics) current() bool {
	return d.bound() && (d.selected == nil || d.manager.OwnsManagementSelection(d.selected))
}

const errDiagnosticChanged = staleCredentialEdit("credential changed during query; reload and retry")

func (d *credentialDiagnostics) check(c *gin.Context) bool {
	if d.current() {
		return true
	}
	d.writeConflict(c)
	return false
}

func (d *credentialDiagnostics) writeConflict(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusConflict, describeCredentialProblem(errDiagnosticChanged))
}

func (d *credentialDiagnostics) writeContext(ctx context.Context) context.Context {
	return d.manager.WithCredentialStoreRevision(ctx, d.binding.storeRevision)
}

func (d *credentialDiagnostics) reportManagementProxyFailure(ctx context.Context, auth *coreauth.Auth, err error) error {
	if d.manager == nil || !d.current() {
		return err
	}
	return d.manager.ReportProxyFailure(ctx, auth, err)
}

// The request ends on caller cancellation or retirement of its binding.
// Stop the callback at completion so a long-lived binding holds no requests.
func (d *credentialDiagnostics) context(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(d.binding.lifetime, cancel)
	return ctx, func() { stop(); cancel() }
}
