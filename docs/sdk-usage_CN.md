# CLI Proxy SDK 使用指南

[English](sdk-usage.md)

使用 `sdk/cliproxy` 可以将路由、上游鉴权、协议转换和配置热更新嵌入 Go 进程。客户端密钥见[请求鉴权](sdk-access_CN.md)，自定义执行器见[高级指南](sdk-advanced_CN.md)。

## 安装与导入

使用 [.go-version](../.go-version) 指定的工具链，保留 `/v6` 模块路径。如需在其他 Go 模块中使用本分支，把对应版本的服务端检出到 `../CLIProxyAPI`，再将应用指向该目录。实际路径可按项目布局修改。

```sh
go mod edit -replace=github.com/router-for-me/CLIProxyAPI/v6=../CLIProxyAPI
go get github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy@v6.0.0
```

本地替换规则决定实际编译的源码。使用上游版本时，省略替换规则，选择提供所需接口的上游版本。

## 最小可用示例

从 [config.example.yaml](../config.example.yaml) 准备配置文件。`WithConfig` 和 `WithConfigPath` 都要设置。路径可使用绝对路径，或相对于进程工作目录的路径。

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

`config.LoadConfig` 为缺省字段应用[保留策略默认值](config-fields_CN.md#日志与历史存储默认值)。手动构造 `config.Config` 时，磁盘限制为零表示不限。可用 `config.DefaultObservability()` 查询默认值。若要同时收集和持久化用量，请在构建前设置 `cfg.UsageStatisticsEnabled = true` 和 `cfg.UsageStatisticsPersistenceEnabled = new(true)`。持久化默认关闭。

## 选择服务边界

同一进程中需要运行多个独立服务时，把上例的 `cliproxy.NewBuilder()` 换成 `cliproxy.NewIsolatedBuilder()`。每个服务使用独立的监听地址、配置文件、凭证目录和可写状态目录。

| 资源 | `NewBuilder()` | `NewIsolatedBuilder()` |
| --- | --- | --- |
| 默认凭证存储 | 各服务分别创建文件存储，也可使用显式注册的非文件存储 | 在 `auth-dir` 下创建独立文件存储 |
| 模型注册、冷却和 Codex State | 共享目录 | 独立目录，通过 `svc.ModelRegistry()` 访问 |
| 使用统计与插件 | 默认共享，可用 `WithIsolatedUsage` 隔离 | 默认独立 |
| HTTP 访问日志与管理日志流 | 使用宿主日志配置 | 日志流独立，目录为配置文件旁的 `.cli-proxy-api/logs/<config filename>/` |
| 管理鉴权与性能分析 | 宿主可启用 `MANAGEMENT_PASSWORD` 和 pprof | 每个服务单独配置管理密钥。性能分析由宿主管理，开启 `pprof.enable` 会导致配置校验失败 |

构建器会复制配置。`WithCoreAuthManager`、`WithRequestAccessManager` 和自定义加载器使用调用方提供的对象。每个运行中的服务应使用自己的管理器。是否共享存储或扩展由宿主决定。服务关闭时会停止执行器，包括通过核心管理器注入的执行器。

两个构建器都按路由管理器保存 Codex 返回的会话别名。HTTP 和 WebSocket 共用同一实例的映射，配置重载保留映射，关闭执行器时清空。自定义选择器在请求上下文中使用 `sdk/cliproxy/auth.SessionIDFromContext` 解析已知别名。无上下文的 `sdk/cliproxy/auth.ExtractSessionID` 只根据传入的数据解析，不读取其他实例的历史。见[会话归属测试](../sdk/cliproxy/auth/session_affinity_identity_test.go)。

内置模型定义、宿主注册的转换器和进程日志仍由宿主管理。隔离服务把进程日志级别与后台模型目录更新留给宿主。相互不信任的租户应使用独立进程与独立可写存储。参见[双服务示例测试](../sdk/cliproxy/embedded_runtime_test.go)。

## 服务器选项与启动钩子

通过 `WithServerOptions` 传入 `sdk/api` 的选项。示例添加响应头和公开的存活检查路由。该路由仅说明 HTTP 监听器能响应。发送模型请求前仍需检查启动状态。会返回私有数据的路由要单独鉴权。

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

`api.WithEngineConfigurator` 用于在早期配置 Gin 引擎。`api.WithRequestLoggerFactory` 可提供自定义请求日志记录器。写入请求体前请核对[日志策略](log-management_CN.md)。在 `cliproxy.Hooks.OnBeforeStart` 中处理启动前配置，在 `OnAfterStart` 中处理监听器就绪事件。此时凭证可能尚未加载。需要随凭证注册的自定义模型请使用 [`WithCustomProviderModels`](sdk-advanced_CN.md#3-注册模型)。

使用内置管理器时，`OnBeforeStart` 对路由策略的修改在开始监听前生效。注入的核心管理器在启动时保留自身的选择器。运行中修改生效的选择器配置会创建新选择器，无关配置变更会保留已有绑定。参见[路由与生命周期](engineering_CN.md#状态边界)。`OnBeforeStart` 收到的是配置副本，请在回调返回前完成调整。变更 `auth-dir` 需要重新构建服务。

## 管理 API

管理接口使用服务端口上的 `/v0/management`。配置了 `remote-management.access-path` 时要加上前缀。用 YAML 管理时设置 `remote-management.secret-key`，需要远程访问才开启 `remote-management.allow-remote`。使用 `NewBuilder()` 时，环境变量 `MANAGEMENT_PASSWORD` 非空也会允许远程管理，请避免写入日志或共享配置。开放端口前请查看[管理接口说明](management-console_CN.md)。

只嵌入登录端点时，使用 [api.NewManagementLoginService](../sdk/api/management.go)。它按需创建登录会话，不启动管理后台的定时维护。宿主负责保护自己挂载的路由，并把发起、回调、轮询和取消请求送给同一实例。退出时调用 `Shutdown(ctx)`，超时后可再次等待。原有 `NewManagementTokenRequester` 和 `ManagementTokenRequester` 保持原签名。

## 核心鉴权与请求执行

核心管理器负责选择上游凭证、调用执行器并安排刷新。使用文件存储时，调用 `sdk/auth.NewFileTokenStore` 并用 `SetBaseDir` 指定目录，通过 `WithCoreAuthManager` 注入管理器。构建器只补充缺失的传输提供器，已注入的 `RoundTripperProvider` 保持有效。`WithAuthManager` 仅保留旧版调用签名。独立登录可直接使用登录管理器。

`sdk/auth.Manager.Login` 在调用方取消或替换存储时结束交互等待。`SetStore` 也会使针对同一存储的旧登录失效。保存已开始时，写入仍使用原存储，调用方应先核对结果再决定是否重试。文件登录使用本次操作的目录。已绑定的远程镜像不能改到另一个目录。只实现 `SetBaseDir` 的旧存储由同一登录管理器串行使用，不要让多个管理器共用此类可变存储。

命令行登录由 [LoginCommands](../internal/cmd/login.go) 选择提供商。取消登录会停止内置的回调等待和轮询。自定义 `LoginOptions.Prompt` 由宿主提供。如果它会阻塞读取，请让它随登录上下文一起结束。即使登录已取消，SDK 也不能强制中止宿主正在执行的函数。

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

非流式请求调用 `Manager.Execute`。流式请求既要处理 `ExecuteStream` 返回的错误，也要检查每个 `StreamChunk.Err`。返回的 `*executor.StreamResult` 包含 `Headers` 和 `Chunks`。服务启动时会接入内置执行器。独立使用管理器时，需要显式注册执行器、凭证和模型。

同一进程中若要允许不同的服务使用相同的凭证 ID 和不同的模型列表，将示例中的构造函数换为 `core.NewManagerWithIsolatedModels(store, nil, nil)`，每个服务分别构造管理器和存储。使用 `m.ModelDirectory()` 注册、查看和注销模型。注册、冷却、Codex State 及自动 Cookie 随各自的管理器隔离。内置模型定义与宿主扩展仍在进程内共享。使用统计的作用范围由服务构建器决定。需要完整的租户隔离时使用独立进程和存储。

## 按服务隔离使用统计

服务端程序沿用原日志目录保存快照，每个服务独立管理用量队列、统计和插件。`NewBuilder()` 默认共享进程级统计，`NewIsolatedBuilder()` 默认启用独立统计。嵌入多个服务时，为每个服务分别提供凭证管理器和快照目录。示例中的 `plugin` 需要实现 [usage.Plugin](../sdk/cliproxy/usage/manager.go)。只使用内置统计时可以省略注册插件的代码。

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

目录传空字符串时，在配置文件旁使用 `.cli-proxy-api/usage/<配置文件名>/`。指定目录时，构建服务会将它解析为绝对路径。共用配置路径的服务需分别指定目录。要沿用已有的 `usage-statistics.snapshot`，将它所在的目录交给一个服务独占。修改目录需要重新构建服务，历史数据不会自动迁移。

同一进程内，不同统计库使用互不重叠的快照文件时可并行保存。同一统计库的操作，以及涉及相同快照、待合并文件或旧版文件的操作，依次执行，避免写入与清理相互覆盖。这项保护不会合并独立实例的历史，也不协调跨进程写入。

- 发布记录时，使用执行上下文调用 `usage.PublishRecord(ctx, record)`。异步回调需要脱离原请求时，用 `usage.InheritManager(target, ctx)` 仅继承队列归属。直接使用新的后台上下文会进入共享队列。
- 启动前通过 `svc.RegisterUsagePlugin` 注册插件。统计开关控制内置采集，关闭后插件仍可收到记录。
- 服务关闭时先处理已接收的记录，开启持久化时再保存最终快照。共享队列继续服务其他实例，仅由进程所有者调用 `usage.StopDefault()`。插件可以发起关闭，需先从回调返回，再由其他调用方等待关闭完成。

## 自定义来源与关闭

用 `WithTokenClientProvider` 或 `WithAPIKeyClientProvider` 替换加载器。两种提供器都需实现 `Load`。对应的 `TokenClientResult` 和 `APIKeyClientResult` 见[接口定义](../sdk/cliproxy/types.go)。只返回计数不会自动注册凭证。

[文件监听器](sdk-watcher_CN.md)跟踪配置文件和凭证目录。取消父上下文即可停止服务，`Run` 在退出时执行清理。需要主动关闭时，用单独设置了时限的上下文调用 `svc.Shutdown(ctx)` 并检查返回的错误。每个 `Service` 只能启动一次。等待超时后，服务会继续清理，可用新上下文再次调用 `Shutdown` 等待同一次清理结束。重启时构建新的服务。

