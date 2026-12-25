# CLI Proxy SDK guide

[简体中文](sdk-usage_CN.md)

Use `sdk/cliproxy` to embed routing, upstream authentication, protocol translation and configuration reloads in a Go process. For incoming client keys see [request authentication](sdk-access.md). For custom executors see the [advanced guide](sdk-advanced.md).

## Install and import

Use the toolchain in [.go-version](../.go-version) and keep the `/v6` module path. To use this fork from another Go module, check out the matching server revision in `../CLIProxyAPI` and point your application at that checkout. Adjust the path to your local layout.

```sh
go mod edit -replace=github.com/router-for-me/CLIProxyAPI/v6=../CLIProxyAPI
go get github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy@v6.0.0
```

The local replacement determines which source is compiled. If you use upstream instead, omit the replacement and choose an upstream version that provides the interfaces you need.

## Minimal embed

Start from [config.example.yaml](../config.example.yaml). Both `WithConfig` and `WithConfigPath` are required. Use an absolute path or one relative to the process working directory.

```go
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func run(ctx context.Context, path string) error {
	cfg, err := config.LoadConfig(path)
	if err != nil {
		return err
	}
	svc, err := cliproxy.NewBuilder().WithConfig(cfg).WithConfigPath(path).Build()
	if err != nil {
		return err
	}
	return svc.Run(ctx)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, "config.yaml"); err != nil && !errors.Is(err, context.Canceled) {
		log.Print(err)
	}
}
```

`config.LoadConfig` applies [retention defaults](config-fields_CN.md#日志与历史存储默认值) to omitted fields. Zero disk limits in a manually constructed `config.Config` mean unlimited. Use `config.DefaultObservability()` for the defaults. To collect and persist usage, set `cfg.UsageStatisticsEnabled = true` and `cfg.UsageStatisticsPersistenceEnabled = new(true)` before building. Persistence is off by default.

## Choosing a service boundary

Use `cliproxy.NewIsolatedBuilder()` for independent servers in one process. In the example above, replace `cliproxy.NewBuilder()` with that constructor. Give each server its own listener, configuration file, credential directory and writable state directories.

| Resource | `NewBuilder()` | `NewIsolatedBuilder()` |
| --- | --- | --- |
| Default credentials | A new file store per service, or an explicitly registered non-file store | A new file store rooted at `auth-dir` |
| Active model registrations, cooldowns and Codex State | Shared directory | Service directory exposed by `svc.ModelRegistry()` |
| Usage statistics and plugins | Shared unless `WithIsolatedUsage` is set | Private by default |
| HTTP access logs and management log stream | Host logging configuration | Private stream and `.cli-proxy-api/logs/<config filename>/` beside the configuration file |
| Management and profiling | The host can enable `MANAGEMENT_PASSWORD` and pprof | Configure the management key per service. The host owns profiling, so enabling `pprof.enable` fails validation |

The builder copies the configuration. `WithCoreAuthManager`, `WithRequestAccessManager` and custom loaders use the objects you supply. Give each running service its own mutable managers. Sharing a store or an extension remains an explicit host decision. The service shuts down its executors, including those on an injected core manager.

Both builders scope returned Codex session aliases to one routing manager. HTTP and WebSocket share aliases across configuration reloads. Closing the executors clears them. Custom selectors can use `sdk/cliproxy/auth.SessionIDFromContext` with the request context to resolve known aliases. The context-free `sdk/cliproxy/auth.ExtractSessionID` derives identifiers from the supplied data alone. See the [session ownership tests](../sdk/cliproxy/auth/session_affinity_identity_test.go).

Built-in model definitions, host-registered translators and process logging remain host resources. An isolated service leaves process log levels and background catalog updates to the host. Use separate processes and separate writable state for untrusted tenants. See the [two-service example test](../sdk/cliproxy/embedded_runtime_test.go).

## Server options and hooks

Pass options from `sdk/api` to `WithServerOptions`. The example adds a response header and a public liveness route. That route reports that the HTTP listener responds. Check startup status separately before sending model requests. Protect any route that exposes private data.

```go
package embed

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func Build(cfg *config.Config, path string, hooks cliproxy.Hooks) (*cliproxy.Service, error) {
	builder := cliproxy.NewBuilder().WithConfig(cfg).WithConfigPath(path).WithHooks(hooks)
	return builder.WithServerOptions(
		api.WithMiddleware(func(c *gin.Context) { c.Header("X-Embed", "1"); c.Next() }),
		api.WithRouterConfigurator(func(e *gin.Engine, _ *handlers.BaseAPIHandler, _ *config.Config) {
			e.GET("/example/live", func(c *gin.Context) { c.Status(http.StatusNoContent) })
		}),
	).Build()
}
```

`api.WithEngineConfigurator` customizes the Gin engine early. `api.WithRequestLoggerFactory` supplies a request logger. Review the [logging policy](log-management_CN.md) before writing request bodies. Use `cliproxy.Hooks.OnBeforeStart` for configuration and `OnAfterStart` for listener setup. Credentials may still be loading. Use [`WithCustomProviderModels`](sdk-advanced.md#3-register-models) for models that follow credential registration.

When using the built-in manager, changes to routing in `OnBeforeStart` take effect before the listener starts. An injected core manager keeps its own selector at startup. At runtime, changing effective selector settings creates a new selector. Unrelated changes retain live bindings. See [routing and lifecycle](engineering_CN.md#状态边界). `OnBeforeStart` receives a configuration copy. Complete any adjustments before returning. Changing `auth-dir` requires rebuilding the service.

## Management API

Management uses `/v0/management` on the service port. Include `remote-management.access-path` when configured. For YAML-based access, set `remote-management.secret-key` and enable `remote-management.allow-remote` only when remote access is intended. With `NewBuilder()`, a nonempty `MANAGEMENT_PASSWORD` environment value also enables remote management. Keep it out of logs and shared configurations. Review [the management API](management-console_CN.md) before exposing the listener.

For login endpoints alone, use [api.NewManagementLoginService](../sdk/api/management.go). It creates sessions on demand and starts no console maintenance timer. The host must protect the routes it mounts and direct starts, callbacks, polls and cancellations to the same instance. Call `Shutdown(ctx)` at exit. You can wait again if your deadline expires. The existing `NewManagementTokenRequester` and `ManagementTokenRequester` keep their signatures.

## Core authentication and execution

The core manager selects upstream credentials, runs executors and schedules refreshes. Use `sdk/auth.NewFileTokenStore` with `SetBaseDir` for file storage. Supply the manager through `WithCoreAuthManager`. The builder supplies a transport provider only when one is missing. An existing `RoundTripperProvider` remains in effect. `WithAuthManager` is retained for source compatibility only. For standalone login, call the login manager directly.

`sdk/auth.Manager.Login` ends an interactive wait when the caller cancels or the manager changes stores. Calling `SetStore` also retires logins for the same store. A save already in progress stays with its original store. Check its result before retrying. File logins use the directory of the current operation. A bound remote mirror cannot move to a different directory. A login manager serializes writes to legacy stores that only expose `SetBaseDir`. Keep these mutable stores private to one manager.

The CLI selects a provider from [LoginCommands](../internal/cmd/login.go). Cancelling a login stops the built-in callback wait and polling. If your `LoginOptions.Prompt` can block, have it observe the login context. The SDK cannot interrupt a host function already in progress.

```go
package embed

import (
	"context"

	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func NewCore(cfg *config.Config, path string, transport core.RoundTripperProvider) (*cliproxy.Service, *core.Manager, error) {
	store := sdkAuth.NewFileTokenStore()
	store.SetBaseDir(cfg.AuthDir)
	m := core.NewManager(store, nil, nil)
	svc, err := cliproxy.NewBuilder().WithConfig(cfg).WithConfigPath(path).WithCoreAuthManager(m).Build()
	if err != nil {
		return nil, nil, err
	}
	if transport != nil {
		m.SetRoundTripperProvider(transport)
	}
	return svc, m, nil
}

func ReadStream(ctx context.Context, m *core.Manager, req executor.Request, opts executor.Options, consume func([]byte) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	opts.Stream = true
	result, err := m.ExecuteStream(ctx, []string{"gemini"}, req, opts)
	if err != nil {
		return err
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			return chunk.Err
		}
		if err := consume(chunk.Payload); err != nil {
			return err
		}
	}
	return ctx.Err()
}
```

Use `Manager.Execute` for a single response. For streaming, check both the error from `ExecuteStream` and each `StreamChunk.Err`. The returned `*executor.StreamResult` has `Headers` and `Chunks`. The service wires its built-in executors during startup. When using a manager alone, register your executors, credentials and models explicitly.

If services in one process use the same credential IDs with different models, replace the constructor in the example with `core.NewManagerWithIsolatedModels(store, nil, nil)`. Give each service its own manager and store. Use `m.ModelDirectory()` to register, inspect and remove models. Registrations, model cooldowns, Codex State and automatic cookies are scoped to that manager. This constructor scopes the model directory. Built-in definitions and host extensions remain shared. The service builder selects the usage scope. Use separate processes and storage for full tenant isolation.

## Per-service usage

The server executable keeps the existing log directory for snapshots and owns its usage queue, statistics and plugins. `NewBuilder()` uses process-wide statistics by default. `NewIsolatedBuilder()` already enables per-service usage. To isolate usage in an embedded service, give each service a separate credential manager and a separate snapshot directory. In the example, `plugin` implements [usage.Plugin](../sdk/cliproxy/usage/manager.go). Omit the registration line if you only need the built-in statistics.

```go
svc, err := cliproxy.NewBuilder().
	WithConfig(cfg).
	WithConfigPath(path).
	WithIsolatedUsage("").
	Build()
if err != nil {
	return err
}
svc.RegisterUsagePlugin(plugin)
return svc.Run(ctx)
```

An empty directory selects `.cli-proxy-api/usage/<config filename>/` beside the configuration file. An explicit directory is resolved at build time. Use a distinct directory when configurations share the same path. To continue using an existing `usage-statistics.snapshot`, pass its directory to one service only. Changing the directory does not migrate history. Rebuild the service to change it.

Within one process, stores using separate snapshot files can save concurrently. Operations on one store or overlapping snapshot, pending and legacy files run in sequence. This protects a checkpoint from a concurrent cleanup. It does not merge the histories of independent services or coordinate writes across processes.

- Publish with `usage.PublishRecord(ctx, record)` using the execution context. For a detached callback, use `usage.InheritManager(target, ctx)` to copy only the dispatcher binding. A fresh background context uses the shared dispatcher.
- Register plugins through `svc.RegisterUsagePlugin` before starting. The statistics switch controls built-in collection. Plugins can still receive records while collection is off.
- Shutdown drains accepted records before saving the final snapshot when persistence is enabled. The shared dispatcher stays open for other services. Only its process owner should call `usage.StopDefault()`. A plugin can initiate shutdown but must return before another caller waits for completion.

## Custom sources and shutdown

Use `WithTokenClientProvider` or `WithAPIKeyClientProvider` to replace a loader. Both take a provider with a `Load` method. The [provider contracts](../sdk/cliproxy/types.go) describe the corresponding `TokenClientResult` and `APIKeyClientResult`. Reporting a count alone does not register a credential.

The [watcher](sdk-watcher.md) tracks the configured file and credential directory. Cancel the parent context to stop the service. `Run` performs shutdown on exit. For explicit shutdown, call `svc.Shutdown(ctx)` with a separate, bounded context and check the returned error. Each `Service` can run once. A wait timeout leaves cleanup running. Call `Shutdown` with a fresh context to wait for the same cleanup, and build another service to restart.
