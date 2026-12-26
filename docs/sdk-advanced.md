# SDK executors and translators

[简体中文](sdk-advanced_CN.md)

Use the `/v6` imports and the Go toolchain in [.go-version](../.go-version). Follow the [SDK guide](sdk-usage.md) for module setup. The snippets on this page use local data to demonstrate the `myprov` interface. The runnable service example requires an upstream address.

## Concepts

An executor handles one provider. A translator maps an incoming format to a provider format and converts responses back. The model registry associates model IDs with credentials for routing and `/v1/models`. Registering a model does not create an executor or grant upstream access.

The executor directory trims and lowercases `Identifier()` for registration, fallback binding and removal. Replaced executors receive cleanup callbacks. Close only resources owned by that executor. The service releases sessions shared across replacements at shutdown. See the [executor directory](../sdk/cliproxy/auth/executor_directory.go).

## 1) Implement a Provider Executor

The [executor interface](../sdk/cliproxy/auth/conductor.go) requires six methods. The compile-time assertion catches a missing method or an incorrect return type. The example returns a fixed response and explicitly rejects unsupported operations.

```go
package myprov

import (
	"context"
	"errors"
	"net/http"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type Executor struct{}

var _ core.ProviderExecutor = Executor{}

func (Executor) Identifier() string { return "myprov" }

func (Executor) Execute(context.Context, *core.Auth, executor.Request, executor.Options) (executor.Response, error) {
	return executor.Response{Payload: []byte(`{"ok":true}`)}, nil
}

func (Executor) ExecuteStream(context.Context, *core.Auth, executor.Request, executor.Options) (*executor.StreamResult, error) {
	ch := make(chan executor.StreamChunk, 1)
	ch <- executor.StreamChunk{Payload: []byte("data: {\"done\":true}\n\n")}
	close(ch)
	return &executor.StreamResult{Headers: http.Header{"Content-Type": {"text/event-stream"}}, Chunks: ch}, nil
}

func (Executor) Refresh(_ context.Context, a *core.Auth) (*core.Auth, error) { return a, nil }

func (Executor) CountTokens(context.Context, *core.Auth, executor.Request, executor.Options) (executor.Response, error) {
	return executor.Response{}, errors.New("token counting is unavailable")
}

func (Executor) HttpRequest(context.Context, *core.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("raw HTTP is unavailable")
}
```

Use `manager.RegisterExecutor(Executor{})` before execution. For live streams, honor cancellation during reads and sends, close `Chunks` exactly once and report terminal failures through `StreamChunk.Err`. A caller receiving a non-nil HTTP response must close its body.

Use a separate provider name for an SDK extension. An explicit executor for a custom provider keeps precedence over the OpenAI-compatible fallback across credential changes and configuration reloads. The service still manages its built-in provider names. A replacement owns its own configuration and shutdown work. For a provider without a custom model declaration, `manager.UnregisterExecutor` allows automatic binding on a later refresh.

## 2) Register Translators

Register the request direction once. The same entry contains callbacks for the reverse response direction. Here both sides use the same payload format, so the functions pass the bytes through. Replace them with the transformations required by the provider.

```go
package myprov

import (
	"context"

	tr "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func RegisterTranslations() {
	const provider = tr.Format("myprov")
	tr.Register(tr.FormatOpenAI, provider,
		func(_ string, raw []byte, _ bool) []byte { return raw },
		tr.ResponseTransform{
			Stream:    func(_ context.Context, _ string, _, _, raw []byte, _ *any) [][]byte { return [][]byte{raw} },
			NonStream: func(_ context.Context, _ string, _, _, raw []byte, _ *any) []byte { return raw },
		})
}
```

Call `RegisterTranslations()` once during initialization. Use the [translator registry](../sdk/translator/registry.go) in the execution path. For requests, pass `tr.FormatOpenAI` as the source and `myprov` as the destination. For responses, reverse them. A streaming converter may emit zero or more byte slices per event. Keep its `param` state local to the stream.

For model-aware conversion, use `tr.Default().RegisterWithOptions` to register a transform accepting `tr.RequestOptions`. Read this attempt's capabilities with `options.Model(name, provider)` and use `options.PreserveThinking` for compatible history. Treat the snapshot as read-only and keep internal options out of the wire JSON. The lookup falls back to the shared directory when the caller supplies no snapshot. Callbacks run after the registry lock is released. A running conversion retains the function it selected.

Use `RegisterWithContext` and `TranslateRequestContext` if a transform needs the execution context. Pass the request context through the call chain. Keep account, session and payload state out of shared translators. `Register` and `RegisterWithOptions` remain available.

## 3) Register Models

When a service owns the credentials, use `WithCustomProviderModels` before `Build`. The HTTP listener can open before credentials are loaded. An enumeration in `OnAfterStart` can miss them. Register the executor on the manager passed to `WithCoreAuthManager`.

```go
manager.RegisterExecutor(Executor{})
builder.WithCoreAuthManager(manager).WithCustomProviderModels("myprov", []*cliproxy.ModelInfo{
    {ID: "myprov-pro-1", Object: "model", Type: "myprov", DisplayName: "MyProv Pro 1"},
})
```

The builder copies the definitions, trims provider names and matches them case-insensitively. A new declaration replaces the previous list for that provider. An empty list clears it for future builds. Model IDs are trimmed and compared case-insensitively. The first nonempty entry wins. The service applies exclusions and prefixes during credential registration and removes models on disable or deletion. Built-in providers and configured compatibility catalogs take precedence, including disabled channels. Choose a distinct name. A declared custom provider requires an explicit executor and does not acquire a compatibility fallback when the executor is removed. Retire the credentials before removing the executor.

For a standalone manager, register each credential directly in its own directory. Match the provider name to `Identifier()` and remove the registration when retiring the credential. `core.NewManager` uses the shared directory. `core.NewManagerWithIsolatedModels` creates a private directory. This code works with either constructor.

```go
package myprov

import (
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func RegisterModels(manager *core.Manager, authID string) func() {
	models := manager.ModelDirectory()
	models.RegisterClient(authID, "myprov", []*cliproxy.ModelInfo{
		{ID: "myprov-pro-1", Object: "model", Type: "myprov", DisplayName: "MyProv Pro 1"},
	})
	return func() { models.UnregisterClient(authID) }
}
```

To observe registrations in a private directory, call `manager.ModelDirectory().SetHook`. `cliproxy.GlobalModelRegistry()` and `cliproxy.SetGlobalModelRegistryHook` still work on the shared directory only. See [catalog updates and scope](model-catalog_CN.md#运行时作用范围).

The [HTTP example](../examples/http-request) uses a loopback server and synthetic credentials. Run `go run ./examples/http-request` to check both paths. The [custom provider example](../examples/custom-provider) starts a service from `config.yaml`. Use a separate test directory and a credential file with `type` set to `myprov`. Set `endpoint` to the complete, trusted HTTPS URL or a literal loopback IP address over HTTP. Use `api_key` for the upstream key. The example sends the request body to that address, refuses redirects and preserves the configured logging policy. It supports non-streaming responses up to 8 MiB. The local stream example above illustrates the separate streaming interface.

## Credentials and transports

For an embedded service, pass your core manager through `WithCoreAuthManager`. Use `Manager.SetRoundTripperProvider` for a custom per-credential `RoundTripperProvider`. A provider configured before `Build` takes precedence over the default. If the executor supports raw request preparation, implement `RequestPreparer.PrepareRequest` and use `Manager.InjectCredentials(req, authID)`. Verify the request destination before adding credentials.

Custom stores can implement the basic [Store](../sdk/cliproxy/auth/store.go) interface. When fill order is enabled, the manager saves the credential before committing its position. Stores implementing `SaveRollbackStore` can reuse the original data read during that write. Compensation runs only if the second step fails and must reject intervening writes. The [file store](../sdk/auth/filestore_rollback.go) restores the original bytes. Other stores use the known persisted record and may need a `List` call when the index is incomplete. Concurrent external writers also require version checks in the store.

For pending operations that can outlive a store change, capture `store, revision := manager.CredentialStoreSnapshot()` at admission. Pass the context from `manager.WithCredentialStoreRevision(ctx, revision)` when submitting a credential mutation to the manager. The manager checks the revision under the write lock and reports `core.ErrCredentialStoreChanged` on a mismatch. Reload the target before deciding whether to submit again. Direct writes to `store` still need their own concurrency controls.

For a long-running query, use `lifetime, revision := manager.CredentialStoreLifetime()`. Derive a cancellable context from the caller and register its cancel function with `context.AfterFunc(lifetime, cancel)`. Stop that registration when the query finishes. Calling `SetStore` cancels the previous lifetime, even when reinstalling the same backend. Check `manager.OwnsManagementSelection(selected)` before returning delayed results. When writing, still pass the captured revision to `manager.WithCredentialStoreRevision(ctx, revision)`.

Before handing a request to an independent worker, call `lifetime, revision, err := manager.CredentialStoreLifetimeFor(ctx)` to verify the caller's store condition. A different manager or revision returns `ErrCredentialStoreChanged`. Tie the worker to the service and store lifetimes so that a caller can stop waiting independently. Include the original revision on writes even when a callback supplies a fresh context.

Use `manager.LibraryCleanup()` to access the manager's cleanup gate. Keep the `InstanceID` of each runtime target returned by `SnapshotMaintenanceTargets`. For manual jobs tied to a management binding, pass its lifetime to `StartForBinding` and keep the returned completion channel. Observers only read snapshots. The manager stops shared jobs during shutdown.

For multiple services, create a separate store and core manager for each service. Configure the file store's base directory to match that service's `auth-dir` before injection. Management saves and deletions use the manager's store when available. Standalone handlers and managers without storage retain the handler's compatibility store. A policy reload does not change the process-wide credential directory. For separate statistics, see [per-service usage](sdk-usage.md#per-service-usage).

### Deleting a credential

A store that knows whether a delete took effect should wrap failures with `NewDeleteOutcomeError`. Confirmed commits retire the credential. A reported rollback preserves it for a normal delete. `DeleteWithOperation` retires the old instance before invoking the callback and uses a fresh instance on a reported rollback. `DeleteWithOperationFailClosed` keeps it out of selection even after a rollback.

If the store reports an uncertain result or the deletion callback panics, the manager removes that version from selection and invalidates the persisted dependency index. It does not issue a second delete. A panic still propagates after cleanup. A predicate or dependency lookup that fails before deletion leaves the runtime entry alone. Reload the store before deciding how to recover. A plain error from a legacy store counts as a rejected delete. A plain error from a custom operation counts as an uncertain result.

## Credential observers

Use `manager.SubscribeHook(observer)` when a component has a shorter lifetime than the manager. Call the returned function when the component stops. It only removes that subscription and can be called more than once. A callback already running may finish. Add permanent observers with `AddHook`. `SetHook` replaces the entire list, including service observers.

Registration is serialized. Notifications run in registration order outside the registry lock. Each observer receives a separate copy of JSON metadata and error details. Treat opaque runtime handles and custom plugin values as read-only. Dispatch without observers skips the callback copy. A service removes its own maintenance subscription on shutdown.

## Testing tips

Test non-streaming and streaming payloads, cancellation, malformed events and removal of a credential. Use synthetic data for diagnostics. Check `GET /v0/management/debug` and `GET /v0/management/request-log` before changing settings. See [logging and diagnostics](log-management_CN.md) for disk retention and temporary capture.

