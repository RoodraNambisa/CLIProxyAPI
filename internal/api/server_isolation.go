package api

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

// isolatedRuntime identifies resources owned by an embedded instance. The
// host remains responsible for all process-wide defaults and catalog updates.
type isolatedRuntime struct{ logs *logging.ServiceLogs }

// WithIsolatedRuntime connects private logging and usage to the same service.
func WithIsolatedRuntime(logs *logging.ServiceLogs, statistics *usage.Runtime) ServerOption {
	return func(opts *serverOptionConfig) {
		opts.isolated = &isolatedRuntime{logs: logs}
		opts.usageRuntime = statistics
	}
}
