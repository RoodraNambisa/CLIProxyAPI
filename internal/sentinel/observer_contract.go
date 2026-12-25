package sentinel

import (
	"context"
)

// ObserverHandle is the request-scoped Session Observer used by
// authentication flows that require both Sentinel headers.
type ObserverHandle interface {
	Snapshot(context.Context) (string, error)
	Close()
}

// ObserverStarter binds authentication to the executor-owned Sentinel
// runtime without coupling the authentication package to executor helpers.
type ObserverStarter func(context.Context, SDKRequest) (ObserverHandle, error)
