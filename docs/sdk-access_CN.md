# SDK 请求鉴权

[English](sdk-access.md)

使用 `github.com/router-for-me/CLIProxyAPI/v6/sdk/access` 验证调用代理的客户端。[核心管理器](sdk-usage_CN.md)负责选择调用上游所需的凭证。请分别管理客户端密钥、管理密钥和上游凭证。

## 提供器注册与管理器生命周期

按 [SDK 使用指南](sdk-usage_CN.md)接入模块后，用 `access` 作为包名。`access.RegisterProvider` 按类型名注册实例，首次注册决定顺序。重复注册同名类型时替换实例。用 `access.UnregisterProvider` 移除该类型。

`access.NewManager()` 创建空管理器。`SetProviders` 复制传入的切片，`Providers` 返回快照。调用 `manager.SetProviders(access.RegisteredProviders())` 可载入当前注册表。后续注册表变化不会修改已有快照。提供器自身的可变状态仍需自行保护。

通过 `cliproxy.NewBuilder` 构建服务时，扩展提供器来自注册表，内置 `config-api-key` 提供器来自该服务的配置。它不写入全局注册表。手动组合时，`access.ProvidersWithConfig(provider)` 返回单独的链，替换预留位置或追加到末尾。传入 `nil` 会跳过预留位置。

在同一进程运行多个服务时，为每个服务使用单独的请求鉴权管理器。重载会为仍配置的密钥保留最近使用时间，移除后重新加入的密钥从空记录开始。显式共享管理器也会共享其配置与使用记录。

## 认证请求

管理器为 nil 或未配置提供器时返回 `nil, nil`。要求强制认证的应用应确认结果非空后再放行。某个提供器认证成功后，管理器停止遍历。[Manager.Authenticate](../sdk/access/manager.go) 按下表处理错误。

| 提供器返回值 | 行为 |
| --- | --- |
| `NewNotHandledError()` | 交给下一个提供器。 |
| `NewNoCredentialsError()` | 继续尝试。若最终没有成功结果且没有凭证被拒，按缺少凭证返回 HTTP 401。 |
| `NewInvalidCredentialError()` | 继续尝试。若最终没有成功结果，优先报告凭证无效，返回 HTTP 401。 |
| `NewInternalAuthError(message, cause)` | 立即停止并返回 HTTP 500。 |

其他错误会立即返回。如果所有提供器都跳过请求，管理器报告缺少凭证。使用 `access.IsAuthErrorCode` 区分错误类别，用 `HTTPStatusCode()` 取得响应状态。

## 内置客户端密钥

`config-api-key` 提供器检查 `config.yaml` 顶层的 `api-keys`。使用前请替换示例值。

```yaml
api-keys:
  - "example-client-key"
```

优先通过请求头传递密钥。查询参数可能出现在网址和访问日志里。`Result.Metadata["source"]` 表示匹配来源。`Result.Principal` 可能含有客户端密钥，应视作敏感信息。不要记录原始请求值或完整认证结果。

| 输入位置 | 来源标记 |
| --- | --- |
| `Authorization: Bearer` | `authorization` |
| `X-Goog-Api-Key` | `x-goog-api-key` |
| `X-Api-Key` | `x-api-key` |
| `?key=` | `query-key` |
| `?auth_token=` | `query-auth-token` |

## 编写自定义提供器

示例由宿主程序传入校验函数。请求未携带自定义请求头时交给下一提供器。验证成功后使用账号标识作为认证主体。这里使用独立管理器，不修改全局注册表。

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

## 嵌入服务与热更新

调用 `cliproxy.NewBuilder().Build()` 之前注册共享提供器。外部包如果在 `init` 中注册提供器，可通过匿名导入执行初始化。[构建器](../sdk/cliproxy/builder.go)将实例的客户端密钥提供器与扩展快照组合后交给该服务。即使使用 `WithRequestAccessManager` 注入了管理器，构建前仅设置在该管理器上的列表也可能被替换。

服务内的配置变更交给[文件监听器](sdk-watcher_CN.md)处理。宿主程序自行管理提供器链时，应用新配置后更新自定义实例并重新调用 `SetProviders`。外部 Go 模块应通过公开 API 接入，避免导入服务端内部包。
