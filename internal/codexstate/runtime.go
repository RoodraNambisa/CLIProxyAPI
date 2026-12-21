package codexstate

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexcookie"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

// Runtime groups the three stores that share a credential namespace. Managed
// State gates model availability. A diagnostic probe must never open the gate.
type Runtime struct {
	Managed    *Manager
	Diagnostic *Manager
	Cookies    *codexcookie.Manager
}

// SharedRuntime retains the SDK defaults for unbound credentials.
func SharedRuntime() Runtime {
	return Runtime{Managed: Default, Diagnostic: Diagnostic, Cookies: codexcookie.Default}
}

// NewRuntime binds the State managers to a fresh model directory. Cookie
// probes use the same aliases as the corresponding request and preview.
func NewRuntime(directory *registry.ModelRegistry) Runtime {
	r := Runtime{Managed: newManager(directory), Diagnostic: newManager(directory), Cookies: codexcookie.NewManager()}
	r.Diagnostic.diagnostic = true
	directory.SetClientModelAvailability(r.Managed.Availability)
	return r
}

// Stop cancels work before waiting and leaves the stores ready for a new Sync.
func (r Runtime) Stop() {
	r.Cookies.Sync(false, nil)
	r.Managed.Sync(config.CodexStateOverrideConfig{}, nil)
	r.Diagnostic.Sync(config.CodexStateOverrideConfig{}, nil)
	r.Managed.Wait()
	r.Diagnostic.Wait()
}
