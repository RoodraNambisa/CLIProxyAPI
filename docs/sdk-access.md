# SDK access control

[简体中文](sdk-access_CN.md)

Use `github.com/router-for-me/CLIProxyAPI/v6/sdk/access` to authenticate callers of the proxy. The [core manager](sdk-usage.md) selects credentials for upstream requests. Keep client keys, management secrets and upstream credentials separate.

## Provider registry and manager lifecycle

After [setting up the module](sdk-usage.md), import the package as `access`. `access.RegisterProvider` installs a provider instance under a type name. The first registration determines its position. Registering the same name again replaces the instance. `access.UnregisterProvider` removes it.

`access.NewManager()` starts empty. `SetProviders` copies the slice and `Providers` returns a snapshot. To use the current registry, call `manager.SetProviders(access.RegisteredProviders())`. Later registry changes do not alter an existing snapshot. Provider implementations must protect their own mutable state.

When you build a service with `cliproxy.NewBuilder`, the registry supplies extensions. The service builds its own `config-api-key` provider without publishing it to the global registry. To assemble a chain manually, call `access.ProvidersWithConfig(provider)`. It replaces the reserved entry or appends the provider if the entry is absent. Passing `nil` skips the reserved entry.

Use a separate request access manager for each service in the same process. Reloads preserve last-use timestamps for keys that remain configured. Removing and then restoring a key starts a new record. Explicitly sharing a manager also shares its configuration and usage records.

## Authenticating requests

A nil manager or an empty chain returns `nil, nil`. If your application requires authentication, check that the result is present before accepting the request. The first successful provider ends the chain. Errors have the following behavior in [Manager.Authenticate](../sdk/access/manager.go).

| Provider result | Effect |
| --- | --- |
| `NewNotHandledError()` | Try the next provider. |
| `NewNoCredentialsError()` | Continue. If no provider succeeds and none rejects a credential, return HTTP 401 for missing credentials. |
| `NewInvalidCredentialError()` | Continue. If none succeeds, invalid credentials take precedence over missing credentials, with HTTP 401. |
| `NewInternalAuthError(message, cause)` | Stop immediately with HTTP 500. |

Other errors propagate immediately. If all providers decline to handle the request, the manager reports missing credentials. Use `access.IsAuthErrorCode` to classify errors and `HTTPStatusCode()` to obtain the response status.

## Built-in client keys

The `config-api-key` provider checks the top-level `api-keys` list in `config.yaml`. Replace the sample values before use.

```yaml
api-keys:
  - "example-client-key"
```

Prefer a header. Query parameters may be recorded in URLs and access logs. `Result.Metadata["source"]` identifies the matching source. Treat `Result.Principal` as sensitive because it can contain the client key. Avoid logging request values or the entire result.

| Input | Source label |
| --- | --- |
| `Authorization: Bearer` | `authorization` |
| `X-Goog-Api-Key` | `x-goog-api-key` |
| `X-Api-Key` | `x-api-key` |
| `?key=` | `query-key` |
| `?auth_token=` | `query-auth-token` |

## Writing a provider

The sample accepts a verification function from the host. It skips requests without the custom header. A successful verification returns an account identifier for the principal. The example uses a private manager without changing global registration.

```go
package clientauth

import (
	"context"
	"net/http"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
)

type Provider struct{ Verify func(string) (string, bool) }

func (Provider) Identifier() string { return "custom" }

func (p Provider) Authenticate(_ context.Context, req *http.Request) (*access.Result, *access.AuthError) {
	if req == nil || req.Header.Get("X-Custom") == "" {
		return nil, access.NewNotHandledError()
	}
	if p.Verify == nil {
		return nil, access.NewInternalAuthError("verification unavailable", nil)
	}
	id, ok := p.Verify(req.Header.Get("X-Custom"))
	if !ok || id == "" {
		return nil, access.NewInvalidCredentialError()
	}
	return &access.Result{Provider: p.Identifier(), Principal: id, Metadata: map[string]string{"source": "x-custom"}}, nil
}

func Authenticate(req *http.Request, verify func(string) (string, bool)) (*access.Result, *access.AuthError) {
	if req == nil {
		return nil, access.NewNoCredentialsError()
	}
	m := access.NewManager()
	m.SetProviders([]access.Provider{Provider{Verify: verify}})
	return m.Authenticate(req.Context(), req)
}
```

## Embedding and hot reload

Register shared providers before calling `cliproxy.NewBuilder().Build()`. For an external package that registers providers in `init`, a blank import runs that initialization. The [builder](../sdk/cliproxy/builder.go) installs the service’s configured key provider together with the extension snapshot, including when you use `WithRequestAccessManager`. A provider list set only on that manager before building can be replaced.

Let the service handle [configuration reloads](sdk-watcher.md). If the host manages its own provider chain, refresh the custom provider instances and call `SetProviders` when applying a configuration change. Avoid importing the server’s internal packages from another Go module.
