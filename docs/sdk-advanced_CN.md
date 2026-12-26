# SDK 执行器与翻译器

[English](sdk-advanced.md)

使用 `/v6` 导入路径和 [.go-version](../.go-version) 指定的 Go 工具链。模块接入见 [SDK 使用指南](sdk-usage_CN.md)。本页代码片段使用本地数据演示 `myprov` 接口。可运行的服务示例需要指定上游地址。

## 概念

执行器处理指定提供商的请求。翻译器将客户端格式转换为上游格式，再将响应转回。模型注册表把模型 ID 与凭证关联，用于选路和 `/v1/models`。注册模型不会自动创建执行器或授予上游使用权限。

执行器的 `Identifier()` 去除首尾空白并转为小写后作为目录键。注册、备用绑定和注销使用同一个键。替换后旧执行器会收到清理回调。执行器只关闭自己创建的资源，跨替换保留的会话由服务在关停时回收。详见[执行器目录](../sdk/cliproxy/auth/executor_directory.go)。

## 1) 实现 Provider 执行器

[执行器接口](../sdk/cliproxy/auth/conductor.go)要求实现六个方法。示例通过编译期断言检查方法是否完整、返回类型是否匹配。示例使用固定响应，对未实现的操作明确报错。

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

执行前调用 `manager.RegisterExecutor(Executor{})`。实现真实流式请求时，读取和发送都要响应取消，`Chunks` 只关闭一次，终态错误通过 `StreamChunk.Err` 传递。调用方收到非空 HTTP 响应后应关闭响应体。

SDK 扩展请使用独立的提供商名称。更新凭证或重载配置时，自定义提供商显式注册的执行器优先于 OpenAI 兼容回退实现。内置提供商名称仍由服务管理。替代实现负责自己的配置和关闭逻辑。未声明自定义模型时，调用 `manager.UnregisterExecutor` 注销后，后续刷新可再次自动绑定。

## 2) 注册翻译器

按请求方向注册一次，同一条记录包含响应反向转换的回调。示例两端使用相同的报文格式，直接传递字节。实际接入时，请按提供商协议替换转换函数。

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

初始化时调用一次 `RegisterTranslations()`。在执行路径中使用[翻译器注册表](../sdk/translator/registry.go)。请求从 `tr.FormatOpenAI` 转到 `myprov`，响应方向相反。流式转换可为每个事件返回零个或多个字节切片。`param` 中的状态只应在当前流中使用。

需要读取目标模型能力或处理思考历史时，用 `tr.Default().RegisterWithOptions` 注册接收 `tr.RequestOptions` 的转换函数。用 `options.Model(name, provider)` 读取本轮模型声明，按 `options.PreserveThinking` 判断是否保留兼容历史。把快照当作只读数据，避免将内部选项写入请求 JSON。只有旧调用没有提供快照时才查共享目录。执行回调前会释放注册表锁。正在执行的转换继续使用已取得的函数。

需要调用上下文的转换器通过 `RegisterWithContext` 注册，执行时使用 `TranslateRequestContext`。将当前请求的上下文沿调用链传入，避免在共享转换器中保存账号、会话或请求体。原有 `Register` 和 `RegisterWithOptions` 仍可使用。

## 3) 注册模型

由服务管理凭证时，在 `Build` 前通过 `WithCustomProviderModels` 声明自定义模型。HTTP 监听可能早于凭证加载完成，此时在 `OnAfterStart` 中遍历可能漏掉凭证。先将执行器注册到传给 `WithCoreAuthManager` 的管理器。

```go
manager.RegisterExecutor(Executor{})
builder.WithCoreAuthManager(manager).WithCustomProviderModels("myprov", []*cliproxy.ModelInfo{
    {ID: "myprov-pro-1", Object: "model", Type: "myprov", DisplayName: "MyProv Pro 1"},
})
```

构建器复制模型定义，去除提供商名称首尾空白，匹配时忽略大小写。同一提供商再次声明会替换列表，传入空列表可为后续构建清除声明。模型 ID 去除首尾空白后忽略大小写比较，空值跳过，重复时保留首项。服务在注册凭证时应用排除规则和前缀，停用或删除凭证时移除对应模型。内置提供商和已有兼容渠道的目录优先，已停用的渠道仍占用该名称。请选择独立名称。声明的自定义提供商需要显式注册执行器，移除执行器后不会自动改用兼容实现。移除执行器前先移除对应凭证。

独立使用管理器时，可逐个注册凭证。提供商名称应与 `Identifier()` 一致，移除凭证时要同步注销模型。`core.NewManager` 沿用共享目录，`core.NewManagerWithIsolatedModels` 创建独立目录。两种方式都能使用以下代码。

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

使用独立目录时，通过 `manager.ModelDirectory().SetHook` 观察本实例的注册变化。`cliproxy.GlobalModelRegistry()` 和 `cliproxy.SetGlobalModelRegistryHook` 仍只作用于共享目录。详见[目录刷新及作用范围](model-catalog_CN.md#运行时作用范围)。

[HTTP 示例](../examples/http-request)使用回环服务和合成凭证。运行 `go run ./examples/http-request` 可检查两种请求方式。[自定义提供商示例](../examples/custom-provider)从 `config.yaml` 启动服务。请使用独立的测试目录，将凭证文件的 `type` 设为 `myprov`，`endpoint` 填写可信的完整 HTTPS 地址，本机测试也可以使用 HTTP 回环 IP 地址。`api_key` 用于上游密钥。示例将请求体发往指定地址，拒绝重定向，沿用配置的日志策略。它支持最大 8 MiB 的非流式响应。流式接口见上文的本地示例。

## 凭证与传输

内嵌服务用 `WithCoreAuthManager` 注入核心管理器。用 `Manager.SetRoundTripperProvider` 按凭证指定 `RoundTripperProvider`。在 `Build` 前注入的实现优先于默认值。执行器如需预处理原始请求，实现 `RequestPreparer.PrepareRequest`，通过 `Manager.InjectCredentials(req, authID)` 调用。写入凭证前应先确认请求目标。

自定义存储实现 [Store](../sdk/cliproxy/auth/store.go) 即可。启用填充顺序时，管理器先保存凭证，再提交排序记录。支持 `SaveRollbackStore` 的存储可以复用一次写入中读取的原始数据。补偿动作只在第二步失败时运行，必须拒绝覆盖后来的写入。[文件存储](../sdk/auth/filestore_rollback.go)按原始字节恢复。其他存储使用已知的持久化记录，索引不完整时可能需要调用 `List`。外部并发写入还需要存储端的版本条件保护。

若异步操作可能遇到存储切换，在接收操作时用 `store, revision := manager.CredentialStoreSnapshot()` 记录目标。向管理器提交凭证时传入 `manager.WithCredentialStoreRevision(ctx, revision)` 返回的上下文。管理器在拿到写锁后检查版本，失效时返回 `core.ErrCredentialStoreChanged`。请重新加载目标再决定是否提交。绕过管理器直接写入 `store` 时仍须自行控制并发。

耗时查询可用 `lifetime, revision := manager.CredentialStoreLifetime()` 取得存储的生命周期和版本。从调用方上下文派生可取消的上下文，用 `context.AfterFunc(lifetime, cancel)` 注册取消函数，查询结束时解除注册。`SetStore` 会取消上一个生命周期，即使重新安装同一存储也会生效。返回延迟到达的结果前，通过 `manager.OwnsManagementSelection(selected)` 核对所选凭证。写入时仍要用 `manager.WithCredentialStoreRevision(ctx, revision)` 传入原版本。

独立工作线程接手已有请求时，先用 `lifetime, revision, err := manager.CredentialStoreLifetimeFor(ctx)` 核对调用方携带的存储条件。版本或管理器不符时会返回 `ErrCredentialStoreChanged`。让线程受服务与存储生命周期约束，调用方可以单独停止等待。即使回调提供了新的上下文，写入时也要带上原版本。

使用 `manager.LibraryCleanup()` 取得当前管理器的清理入口。通过 `SnapshotMaintenanceTargets` 取得运行实例，提交前保留目标的 `InstanceID`。需要随管理端绑定退出的手动任务使用 `StartForBinding`，传入绑定的生命周期并保存返回的完成通道。查看进度的客户端只读取快照。管理器关闭时负责停止共享任务。

多个服务共用进程时，各自使用独立的存储和核心管理器。注入文件存储前，将根目录设为该服务的 `auth-dir`。管理端保存和删除凭证时优先使用管理器绑定的存储。独立处理器和未绑定存储的管理器仍使用处理器的兼容存储。重载策略不会改变进程级凭证目录。统计隔离见[按服务隔离使用统计](sdk-usage_CN.md#按服务隔离使用统计)。

### 删除凭证

存储能判断删除是否生效时，请用 `NewDeleteOutcomeError` 包装错误。确认已提交后，管理器会停用旧实例。普通删除收到明确回滚结果时保留原凭证。`DeleteWithOperation` 在调用回调前先停用旧实例，确认回滚后以新实例恢复。`DeleteWithOperationFailClosed` 在回滚后仍让凭证退出调度。

存储明确报告结果不确定或删除回调触发 panic 时，管理器会让该版本退出调度，并使持久化依赖索引失效。管理器不会再次发起删除。清理后 panic 继续向上传播。删除前的条件判断或依赖检查失败时，运行中的凭证保持原状。决定如何恢复前，请重新读取存储。旧存储返回的普通错误按拒绝删除处理，自定义操作返回的普通错误按结果不确定处理。

## 凭证观察者

组件的生命周期比管理器短时，使用 `manager.SubscribeHook(observer)`。组件停止时调用返回的函数即可解除该次订阅，重复调用也是安全的。已经开始的回调可以执行完毕。长期观察者可使用 `AddHook`。调用 `SetHook` 会替换完整列表，包括服务自行注册的观察者。

注册操作依次执行，通知在注册锁外按注册顺序分发。每个观察者收到的 JSON 元数据和错误详情均为独立副本。运行时句柄和插件自定义对象按只读方式使用。没有观察者时跳过回调副本。服务关闭时会自行解除维护订阅。

## 测试建议

覆盖非流式和流式报文、取消、异常事件及凭证移除。使用合成数据排查问题。调整设置前先查看 `GET /v0/management/debug` 和 `GET /v0/management/request-log`。磁盘保留和临时抓取见[日志与诊断](log-management_CN.md)。

