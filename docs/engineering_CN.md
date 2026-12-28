# 服务端开发、验证与回退

一次改动先找持有状态的模块，写出能观察到行为变化的测试，再调整实现。要增加管理功能时，同时核对[管理契约](management-contract_CN.md)及管理面板。增加模型时请先读[目录更新流程](model-catalog_CN.md)。

## 服务端架构

[命令入口](../cmd/server/service.go)和 SDK 通过 [Builder](../sdk/cliproxy/builder.go)组装服务依赖。[Service](../sdk/cliproxy/service_lifecycle.go)负责启动、就绪、配置切换与关停。协议、调度和统计分别有自己的状态与生命周期。

[启动与关停](../sdk/cliproxy/service_lifetime.go)只管理一次运行。启动时先准备并验证配置副本，再启动依赖。关闭时停止接收新工作，取消仍在注册的资源，等待已接收的任务退出。宿主可在启动钩子中发起关闭。启动和停止交错的行为见[生命周期测试](../sdk/cliproxy/service_lifetime_test.go)。

`auth.Manager` 负责协调一次操作，`management.Handler` 负责组装管理接口。增加功能时，先找到负责数据的组件，再从协调器取得最小输入。比如查询凭证列表用只读的 `credentialView`，需要修改文件时用 `credentialOperation`，修改已列出的凭证还要核对 `credentialEdit` 的目标版本。已有路径和新增功能遵循相同边界。

| 流程 | 责任交接 | 扩展时保留的边界 |
| --- | --- | --- |
| 请求进入 | [访问规则](../internal/access/reconcile.go) → [入站鉴权](../sdk/access/manager.go) → [协议入口](../sdk/api/handlers/handlers.go) | 调用密钥决定可见范围。上游凭证由调度器选择。鉴权扩展可共享，配置密钥、权限和最近使用时间属于各自的访问管理器 |
| 模型定位 | [路由解析](../sdk/api/handlers/internal/modelroute/route.go) → [模型目录](../sdk/cliproxy/auth/model_catalog.go) → [候选选择](../sdk/cliproxy/auth/conductor_selection.go) | HTTP 与 WebSocket 统一解析后缀和 `auto`。指定凭证时只在目标内解析。模型已注册、当前可调度、上游实际支持分别验证 |
| 一次尝试 | [模型能力绑定](../sdk/cliproxy/auth/api_key_model_capabilities.go) → [执行器](../internal/runtime/executor) → [转换器](../sdk/translator/registry.go) | 选中凭证后绑定能力。同一尝试沿用快照，切换凭证重新绑定。转换器只接收所需的模型声明和协议选项，不回查整个服务 |
| 响应与完成 | [流转发](../sdk/api/handlers/stream_forwarder.go) → [结果处理](../sdk/cliproxy/auth/conductor_result.go)和[统计](../internal/usage) | 区分上游终态、客户端交付、取消和配额反馈。后台统计不持有请求体。重试边界见[请求调度与流式交付](execution_CN.md) |

### 改动应放在哪里

- 热更新需要区分可回退的准备工作和只能在提交后执行的操作。[服务事务](../sdk/cliproxy/service_reload.go)确认凭证同步和配置发布成功后，再[应用策略](../internal/api/server_reload.go)。请求写盘、统计开关、日志清理、网关断连及 Live 准入使用最后一次提交的版本作比较。新增操作要验证失败回退、重复提交和迟到回调。
- 增加路由策略时，在[策略构造](../sdk/cliproxy/routing_selector.go)中解析有效设置。启动钩子、[热更新与回退](../sdk/cliproxy/service_reload.go)共用这些设置。无关配置变化保留选择器及会话绑定。构建依赖失败时，调用方应能用原管理器重试，见[启动失败用例](../sdk/cliproxy/builder_ownership_test.go)。
- 接入自定义执行器时，通过[构建器声明模型](sdk-advanced_CN.md#3-注册模型)。监听开始后可能仍在加载凭证，复用凭证的注册与移除流程，避免在启动回调中遍历账号。
- 增加模型能力时，先区分[内置目录](model-catalog_CN.md)、[凭证注册](../sdk/cliproxy/service_registration.go)和单次尝试的覆盖。目录刷新只通知涉及的提供商。执行器从本次尝试读取能力，管理接口按当前请求的管理器查询。不同凭证共用同一模型名时，分别测试协议转换和展示。
- 增加异步任务时，说明谁发起、如何拒绝过期结果、谁停止接收和等待退出。例如[目录变更订阅](../internal/registry/model_refresh.go)把通知送到各个服务。关停只注销本实例并等待在途回调，不能在占用配置锁或凭证锁时等待。
- 依赖方向变化时，优先把所需的只读能力传给消费方。只有存在独立生命周期、需要隔离的可变状态或多种实现时，才引入专门的边界。重要取舍和回归用例与实现一起更新。
- 需要保存新状态时，明确归属到进程、服务、凭证安装、会话或单次请求。共享只读定义和宿主注册的扩展可以放在进程范围。会话数据、可写索引、网络连接和并发配额由使用它们的实例管理。若为旧 SDK 保留默认实现，要验证显式注入优先，并说明关停时谁释放资源。

### 凭证维护和 Web 后台任务

`last_refresh` 用于展示和调度。成功登录或刷新后，如果访问令牌的剩余有效期已短于提前刷新窗口，调度器在剩余时间过半时再尝试，最小间隔受 30 秒、提前量和到期时间共同限制。缺少访问令牌但具备刷新条件时优先获取令牌。失败重试仍遵循独立的退避时间。导入的时间戳和下次计划时间都不能作为续期成功的证明。

| 修改点 | 维护入口 | 需要同时成立的条件 |
| --- | --- | --- |
| 选择与受理 | [管理接口](../internal/api/handlers/management/chatgpt_web_library_tasks.go)与[任务范围](../internal/api/handlers/management/credential_task_scope.go) | 读取请求体前固定管理器、目录与存储。用列表提供的版本确认原选择。HTTP 请求结束后，已受理的任务仍由原绑定负责 |
| 凭证与调度 | [维护预约](../sdk/cliproxy/auth/maintenance.go)与[执行器登记](../sdk/cliproxy/auth/executor_maintenance.go) | 在同一把凭证锁内更新目录和调度资格。等待在途请求、解析代理、调用提供商和等待退出都在锁外执行。替换执行器时先撤销原调用，再释放旧资源 |
| 清理进度 | [共享入口](../sdk/cliproxy/auth/library_cleanup.go)与[单次任务](../sdk/cliproxy/auth/library_cleanup_job.go) | 每个管理器只受理一个清理任务。各任务持有自己的结果和完成通道。读取快照不会取得关停权。终态后的进度回调无效 |
| 自动重登录 | [调度队列](../internal/runtime/executor/chatgpt_web_relogin_queue.go)、[合并等待](../internal/runtime/executor/chatgpt_web_relogin_flights.go)与[条件提交](../internal/runtime/executor/chatgpt_web_relogin_commit.go) | 同一服务跨执行器共用并发额度。已取得名额的队列任务在提供商退出时归还一次。只有同一存储版本和凭证安装能共用登录结果，所有写回沿用最初的存储版本 |

初始化只建立[首份配置快照](../internal/api/handlers/management/config_publication.go)。切换凭证目录时才撤销旧目录的工作。代理池替换与配置重载按顺序进行，新池校验失败时保留已有绑定。

服务通过 `NewChatGPTWebExecutorWithLoginCoordinator` 显式注入协调器。旧式独立构造器保留进程内固定的后台并发上限。新增服务入口应复用自身的协调器。手动重登录的存储冲突与[令牌轮换后的持久化恢复](../sdk/cliproxy/auth/conductor_refresh_commit.go)有不同的处理规则。

修改这些路径时，先跑[管理实例切换](../internal/api/handlers/management/library_ownership_test.go)、[维护与快照](../sdk/cliproxy/auth/library_cleanup_ownership_test.go)、[队列容量](../internal/runtime/executor/chatgpt_web_relogin_capacity_test.go)和[跨存储写回](../internal/runtime/executor/chatgpt_web_relogin_store_test.go)中相关的用例。[结构检查](../tools/structure/ownership.go)约束显式依赖，取消顺序、回调捕获和关停等待仍需行为测试。

## 修改入口

| 要改变的行为 | 负责的位置 | 评审时验证 |
|---|---|---|
| 命令行登录 | [参数选择](../cmd/server/cli.go)、[登录命令](../internal/cmd/login.go)、[登录管理器](../sdk/auth/manager.go) | 新增入口给出参数名、顺序、模式和认证器，保留已有优先级。只有进程入口处理信号和退出，登录命令接收显式存储。用[命令测试](../internal/cmd/login_test.go)核对实际提供商与设备模式 |
| SDK 交互等待 | [浏览器回调](../internal/auth/callback/server.go)、[手动输入与取消](../sdk/auth/login_callback.go)、[存储测试](../sdk/auth/login_scope_test.go) | 各提供商负责状态校验和协议转换。每次监听使用独立通道，登录取消要结束等待。存储切换后不向新目录写回旧结果 |
| 登录记录和保存 | [新记录转换](../internal/auth/loginrecord/record.go)、[回调资源](../internal/api/handlers/management/oauth_redirect.go)、[管理登录提交](../internal/api/handlers/management/oauth_commit.go) | 命令行和管理端共用 Claude、Kimi、Antigravity 与 xAI 的初始记录。转换层只映射校验后的数据，不读存储。重登合并由提供商决定。普通管理登录共用提交与回执，Codex 另行核实安装和验证结果 |
| 登录、文件替换与重载 | [凭证索引](../sdk/cliproxy/auth/manager_indexes.go)、[刷新锁](../sdk/cliproxy/auth/conductor_refresh_lock.go) | 同名文件替换后，旧身份、会话和额度索引失效。迟到的刷新不能覆盖新账号 |
| 路由、重试、用量计数 | [执行流程](execution_CN.md)、[候选选择](../sdk/cliproxy/auth/conductor_selection.go) | 排队、取消、凭证容量和会话粘性都按一次逻辑请求核对。分别覆盖选中前、启动流前、交付流后退出 |
| 转换与流式协议 | `internal/translator`、`internal/runtime/executor`、`sdk/api/handlers` | 分块、终态、工具调用、取消和重放都用实际协议样例。网络断流与上游明确返回未完成分开统计 |
| 模型注册与别名 | [注册表](../internal/registry/model_registry_registration.go)、[目录清单](../internal/registry/models/catalog.lock.json) | 同名模型可由多个提供商注册。撤销一个提供商后复核剩余能力和别名。保留显式渠道配置 |
| 快照与历史 | [明细保留及归档](../internal/usage/archive.go)、[持久化](../internal/usage/persistence.go)、[服务生命周期](../sdk/cliproxy/service_usage.go) | 消费队列、内存明细和累计量各自核算。清空、导入、损坏及恢复期间到达的新请求都要测 |
| 文件和远程配置 | [文件事务](../internal/store/auth_file_transaction.go)、[配置镜像](../internal/store/config_mirror.go)、[Git 检查点](../internal/store/git_config_checkpoint.go) | 分别模拟写前失败、写后丢失确认、并发替换和回退。禁止旧副本覆盖无法判定的新版本 |

## 设计决定

浏览器语言、时区、设备标识和版本化目录由 [browserprofile](../internal/browserprofile) 维护。该包只处理值，不读取账号、配置文件或网络。凭证选择和客户端绑定保留在 [Web 认证](../internal/auth/chatgptweb) 中。目录顺序参与已保存身份的映射，修改时核对旧版本样例和元数据往返。

1. **按状态所有者拆分。** 公开 SDK 入口保持稳定。凭证索引随主记录在同一个更新范围内维护，读路径仅取需要的快照。文件锁只保护文件操作，远程等待由对应的存储模块管理。扩展索引时一起补充更新、删除、重建和多账号冲突测试。
2. **请求生命周期显式移交。** 流交付后由消费流程负责释放。关闭、取消和到达终态可能并发发生。检查每个退出分支是否恰好释放一次。缓存若要跨越本次读取，必须明确谁持有底层字节以及何时复制。处理器返回后不可再读取复用的扫描缓冲。
3. **将累计量与可淘汰明细分开。** 新维度同时核对明细查询、历史归档、旧快照恢复和导出再导入。历史原始证据缺失时保持未知。新增常驻集合需要列出容量、过期或随上级对象销毁的条件。
4. **构建输入跟随提交。** 编译时只使用提交中的三份目录。通过同步工具审查上游变动，保留运行时更新和自定义来源。复现历史版本时使用相同提交、工具链、目录和构建元数据。跨平台编译通过仍需在对应系统单独验证运行行为。

## 本地检查

部署或替换本地配置前可运行 `./cli-proxy-api -check-config -config data/config.yaml`。省略路径时先查找 `data/config.yaml`，再查找 `config.yaml`。仅允许与 `-config` 同用。命令以正常启动的配置解析器校验完整 YAML 流、策略和路由，再检查监听地址、TLS 证书与密钥配对、代理和提供商地址。端口为 0 会提示使用临时端口。

成功返回 0，读取或配置错误返回 1。诊断不输出配置原文。命令不读取 `.env` 或远程配置，不启动服务，不回写管理密钥，不检测端口占用、上游可达性或账号权限。未知字段沿用启动时的兼容规则。

使用 [.go-version](../.go-version) 指定的工具链。从受影响的包开始，按风险选择下表中的检查。只改说明时核对内容、链接、已有语言版本和隐私即可。

| 改动 | 建议检查 |
|---|---|
| 普通 Go 代码 | 运行 `gofmt`、相关单元和回归测试。例如 `go test -mod=readonly ./internal/usage -run TestUsage`。需要时对该包运行 `go vet` |
| 并发、调度、共享状态 | 对相关包增加 `-race`，如 `go test -race -count=1 ./sdk/cliproxy/auth`。覆盖冲突、取消、迟到写入和清理。用事件明确先后次序 |
| 性能 | 在相同输入和负载下比较耗时、分配或传输量。例如 `go test -run '^$' -bench '^BenchmarkManagerPickNext1000$' -benchmem ./sdk/cliproxy/auth`。需要整组预算时再用 [性能脚本](../tools/verify-performance.sh) |
| 管理 API、配置默认值 | 按[管理契约](management-contract_CN.md)核对路由、字段和兼容行为。只在影响面板时做跨仓检查 |
| 存储、关停与恢复 | 测试受影响的读写、取消和回滚路径。涉及重启时按[恢复指南](recovery_CN.md)运行进程测试 |
| 依赖、构建或平台 | 核对 `go.mod`、`go.sum`、模块来源和受影响的平台。按需运行 `go mod verify`、`go mod tidy -diff` 和目标构建。修改容器输入时验证 `go test ./tools/publiccheck` 和适用的镜像构建 |
| 核心重构或影响不易界定 | 按需运行 `go test -mod=readonly -p 2 ./...`，跨包共享状态可扩大竞态检测范围 |

[综合脚本](../tools/verify.sh)保留给需要整体验证的改动。`bash tools/verify.sh` 包含格式、模块、结构、静态分析、全量测试、性能预算、无 CGO 构建以及非 Windows 环境下的恢复演练。兼容参数 `--ci` 仅在本机附加重点包的竞态检查。日常修改无需运行整套脚本。

### 架构与构建

- 调整模块边界时可用 `go run ./tools/structure -base origin/main -check` 核对新增问题。[扫描器](../tools/structure/main.go)关注千行文件、达到 300 行或分支分数达到 80 的函数，以及达到 200 行且分数达到 40 的函数。优先分离可独立验证的职责，避免为压行数挪动逻辑。
- 更新依赖时核对来源、许可证、最低 Go 版本和传递依赖，按需使用 [govulncheck](https://go.dev/doc/security/vuln/)。更换 Go 版本时核对构建镜像及其摘要。
- 源码构建沿用 [Dockerfile](../Dockerfile)。本机二进制可用 `go build -mod=readonly ./cmd/server`。仅在改动涉及目标平台时验证相应平台，交叉编译无法覆盖实际运行行为。服务端没有自动发包或镜像发布任务。

## 实现约定

- Go 代码用 `gofmt` 整理，标准库和外部导入分组。代码注释用英文，修改含其他语言注释的代码时同步整理相关注释。用户可见的文案跟随当前界面语言。各级 `AGENTS.md` 使用中文并保留固定文件名。其他通用 Markdown 使用英文，中文指南使用 `_CN.md` 文件名。
- 入口返回带操作上下文的错误。区分不同步骤的错误变量，处理延迟关闭的错误。HTTP 处理器返回对应状态码。使用结构化日志，不把密钥、原始请求、签名地址或凭证字段写入日志。服务运行中避免 `log.Fatal` 和未处理的 panic。
- `internal/thinking` 先解析模型后缀和请求字段，再转换为统一表示并校验，最后由各提供商应用。后缀的优先级高于请求体。Gemini 和 Antigravity 分别选择推理格式，复用[生成配置编辑器](../internal/thinking/provider/internal/generation/fields.go)处理别名与摘要显示。修改这条路径要保留未知字段和重试原文，并对照[直接与包装请求](../test/thinking_generation_test.go)。[Interactions](../internal/thinking/interaction_fields.go) 共用字段清单，保留协议转换和原生请求各自的摘要优先级。执行器及其单元测试在 `internal/runtime/executor`，支持代码在 `internal/runtime/executor/helps`。
- Copilot、Codex 视频和 Devin 共享[请求 JSON 编辑器](../internal/jsondoc/doc.go)。每次尝试单独持有文档，原请求和 `Bytes()` 返回的切片按只读处理。拼接嵌套路径时对动态字段名逐段转义，保留重试输入。
- Copilot 的自由格式工具使用[单字段输入解码器](../internal/runtime/executor/helps/copilot_fusion/applypatch/input.go)。每次工具调用保留自己的解码状态。分片和完整快照使用相同语法，只有完整字符能进入增量事件。是否允许截断、如何比对已发前缀由[响应转换器](../internal/runtime/executor/helps/copilot_grok_response.go)决定。
- Gemini 和 Vertex 工具调用只沿用同一条调用中的原始元数据。Chat Completions 与 Responses 通过 `extra_content.google.thought_signature` 随调用往返，避免把服务端工具或相邻调用的信息写入客户端工具参数。分片参数按调用归属聚合。原生请求保留声明字段的大小写和签名，先按调用 ID 配对，缺少 ID 时才按顺序补齐名称。参见[工具元数据](../internal/translator/gemini/common/call_metadata.go)与[声明转换](../internal/translator/gemini/common/declarations.go)。
- 修改 `internal/translator` 时先用最小合成样例说明协议差异，再验证受影响方向的请求、响应和流式事件。避免将提供商特有规则带入公共协议层。
- 使用 `cmd/server` 启动服务前检查加载路径。测试使用隔离配置、凭证目录及数据目录。调试时可运行 `go run ./cmd/server`。服务的存储、热重载和独立管理界面分别由 `internal/store`、`internal/watcher` 和 `internal/tui` 负责。

### 网络和取消

凭证获取可设置超时。上游连接建立后，保持既有传输语义。不要为共享传输、长流或重试新增全局截止时间。已有的限定场景如下。

| 场景 | 边界 |
| --- | --- |
| 连接存活 | Codex WebSocket 和 `internal/wsrelay` 使用各自的会话存活检查 |
| [项目 Live 主连接](../internal/client/codex/live/project_socket.go) | 下游首条消息、上游 WebSocket 握手和启动确认分别限制为 30 秒。等待 `session.started` 时仍可取消。已发送的启动指令不重试，建立后取消读写时限。上游确认前关闭开关会取消建连，确认后由连接、凭证或服务生命周期结束会话 |
| [WebRTC 自动连接](../internal/client/codex/live/auto_setup.go) | 单次控制握手最多 6 秒，暂时性失败间隔 250 毫秒再尝试一次。改走中继前最多等 5 秒确认原通话关闭。调用方主动挂断时，先给结束事件最多 1.5 秒。这些时限不限制通话时长 |
| 管理 API 与工具 | 管理 API 调用和 `cmd/fetch_antigravity_models` 保留各自的超时 |
| 图片 | `images.codex-request-timeout-seconds` 和 `images.chatgpt-web.request-timeout-seconds` 默认关闭。启用后在一次逻辑请求内由重试、多图聚合共享，取消操作只影响请求自身 |
| Web 图片准备 | `images.chatgpt-web.bootstrap-timeout-seconds` 只约束首页 GET 的准备、重定向及响应读取，包含在逻辑预算内。该阶段使用独立连接，不可触发图片重复提交 |
| 计算服务 | [Sentinel](sentinel-compute_CN.md) 的远程 RPC 按一次计算共享预算。维护和退出可设等待上限，保持官方连接行为 |

## 状态边界

| 关注点 | 负责组件 | 主要不变量 |
| --- | --- | --- |
| 凭证与模型 | [凭证目录](../sdk/cliproxy/auth/credential_directory.go)、[目录写入](../sdk/cliproxy/auth/credential_writer.go)、[模型依赖](../sdk/cliproxy/auth/model_catalog.go) | 主记录与索引在同一事务内更新。文件保存结束时核对凭证实例、安装版本与保存前的来源标记。选择、预览和恢复使用同一目录，不同管理器可以持有不同目录 |
| 执行器与连接 | [执行器目录](../sdk/cliproxy/auth/executor_directory.go)、[退出与回收](../sdk/cliproxy/auth/executor_lifecycle.go)、[连接池](../sdk/proxyutil/transport_pool.go) | 名称归一后注册。目录切换与凭证写入使用独立的锁。目录发布后只读，遍历时不要修改。替换、注销、关停不能重复关闭同一个实现。清理回调和网络等待在锁外执行 |
| ChatGPT Web 后台操作 | [工作生命周期](../internal/runtime/executor/chatgpt_web_work.go)、[账号锁](../internal/runtime/executor/chatgpt_web_login_coordinator.go)、[等待队列](../internal/runtime/executor/chatgpt_web_relogin_queue.go) | 同一服务的账号锁可跨执行器替换。管理任务通过 `BeginLoginOperation` 持锁至写回结束，`Login` 只登记本次调用的取消和退出等待。直接调用也受执行器关闭约束。先停止接收新任务，再取消并等待实际工作退出。单个请求取消不能中止其他等待者需要的共享刷新。见[关闭与取消用例](../internal/runtime/executor/chatgpt_web_work_test.go) |
| Web 账号信息刷新 | [账号访问](../internal/runtime/executor/chatgpt_web_account_info_access.go)、[待处理队列](../internal/runtime/executor/chatgpt_web_pending.go)、[就绪队列](../internal/runtime/executor/chatgpt_web_ready_queue.go)、[延迟队列](../internal/runtime/executor/chatgpt_web_delayed_queue.go) | 任务只在原管理实例与存储版本内可见。执行前和写回时核对账号身份。就绪和等待队列移除失效条目。延迟队列同步更新堆、任务索引、账号索引与容量。保留触发策略的优先级，同级任务按到期时间和入队顺序选取。见[顺序与容量测试](../internal/runtime/executor/chatgpt_web_delayed_queue_test.go) |
| 会话与缓存 | [服务会话](../internal/runtime/executor/session_runtime.go)、[调用方历史](../internal/runtime/executor/helps/client_sessions.go)、[工具配对](../sdk/api/handlers/openai/responses_tool_registry.go) | 同一服务替换执行器时保留会话，由服务结束时释放。测试两个实例使用相同凭证名与会话 ID，确认内容、取消与资源回收互不影响 |
| 会话别名与回放 | [路由所有者](../sdk/cliproxy/auth/routing_snapshot.go)、[别名表](../internal/cache/codex_identity_alias.go)、[回放存储](../internal/runtime/executor/helps/codex_reasoning_replay_store.go) | 同一管理器跨选择器、HTTP、WebSocket 使用相同映射。独立执行环境持有各自的别名表。别名空闲一小时后失效，每个实例最多 10 万条、字符串合计 64 MiB。回放内容由服务会话另行管理。关闭时清空两类数据并拒绝迟到的写入，见[跨实例回归](../internal/runtime/executor/codex_alias_owner_test.go) |
| WebRTC 会话 | [通话登记](../internal/client/codex/live/sessions.go)、[控制连接](../internal/client/codex/live/auto_control.go)、[计量](../internal/client/codex/live/usage.go) | 发布前保留通话 ID 和容量，发布后由通话对象持有凭证租约。控制连接只有一个读取者。已交付 SDP 后只重连同一通话，最多恢复两次。用量仅采信上游事件，按会话去重。项目 API Key 入口只提交一次 |
| 并发凭证准备 | [请求准备](../sdk/cliproxy/auth/conductor_prepare.go)、[请求刷新](../sdk/cliproxy/auth/conductor_request_refresh.go) | 同一凭证可以复用准备或刷新操作。多个调用方拿到结果后各自持有副本，使用本次请求选中的代理绑定。不得在共享结果上写入代理、元数据或执行状态 |
| 凭证写入 | [注册和更新](../sdk/cliproxy/auth/conductor_registration.go)、[持久化](../sdk/cliproxy/auth/conductor_persistence.go)、[发布](../sdk/cliproxy/auth/credential_publication.go) | 先按身份串行化并核对版本，再写入凭证和填充顺序。两步都完成后才在同一把锁内更新主表与索引。释放写锁后才能调用外部钩子。删除重建、过期回调和第二步失败都要单独测试 |
| 删除与恢复 | [删除入口](../sdk/cliproxy/auth/conductor_delete.go)、[删除事务](../sdk/cliproxy/auth/credential_removal.go)、[关联来源检查](../sdk/cliproxy/auth/chatgpt_web_dependencies_reservations.go) | 选择删除方式之前先锁定目标。区分执行前拒绝、已提交、已回滚和不确定。清理在删除和依赖锁释放后通知观察者。对同名替换、回调异常与回滚后的重新选择分别验证 |
| 条件更新和通知 | [更新规则](../sdk/cliproxy/auth/credential_update.go)、[写入与发布](../sdk/cliproxy/auth/credential_update_commit.go)、[观察者](../sdk/cliproxy/auth/lifecycle_hooks.go) | 区分请求内准备、受控刷新、重新登录和后台刷新。用同一流程核对存储前后的目标和身份。发布后再清理旧会话并通知。观察者按所属组件解除订阅 |
| 兼容选择与 WebSocket 恢复 | [兼容选择](../sdk/cliproxy/auth/compatibility_selection.go)、[恢复检查](../sdk/cliproxy/auth/recovery_preview.go) | 单次选择中的模型别名、绑定和优先级规则使用同一版本。执行时核对实时容量。恢复检查只有读取权限，配置、别名或执行器的版本变化会使结果失效 |
| 调度与重试 | [单次选择](../sdk/cliproxy/auth/scheduler_attempt.go)、[单提供商](../sdk/cliproxy/auth/scheduler_pick.go)、[混合提供商](../sdk/cliproxy/auth/scheduler_mixed.go) | 在获取所需提供商的锁后检查到期和冷却。路由配置快照属于逻辑请求，实际可用性与限流按当次选择判断。已尝试的凭证仍参与分组，不能在同轮重复选中。临时筛选函数不得存入长期索引或限流器 |
| 渠道编辑 | [渠道规则](../internal/credentialedit)、[HTTP 适配](../internal/api/handlers/management/provider_credentials.go)、[配置提交](../internal/api/handlers/management/config_commit.go) | 规则层只修改私有候选配置。按 ID 和版本核对子密钥，替换集合后重建索引。响应基于同一份规范化候选配置。新增字段要同时测试省略、清空和重排 |
| 管理配置 | [字段入口](../internal/api/handlers/management/config_settings.go)、[密钥入口](../internal/api/handlers/management/provider_keys.go)、[提交与补偿](../internal/api/handlers/management/config_commit.go) | 一次修改绑定同一存储及应用回调。提交失败或回调异常时，使用原目标恢复，不能把补偿发送给新目标 |
| 凭证读取与修改 | [读取视图](../internal/api/handlers/management/credential_view.go)、[操作范围](../internal/api/handlers/management/credential_operation.go)、[编辑条件](../internal/api/handlers/management/credential_edit.go) | 列表、代理状态与摘要使用同一目录和配置。写入锁内再核对目标。核对的是选中账号的身份，整文件编辑还要核对原内容。见[同名替换用例](../internal/api/handlers/management/credential_edit_revision_test.go) |
| 管理登录 | [取消和交接](../internal/api/handlers/management/oauth_lifetime.go)、[会话](../internal/api/handlers/management/oauth_sessions.go)、[结果回执](../internal/api/handlers/management/oauth_result.go) | 确定目标后再读取输入。回调只交接一次，保存成功后不再保留回调内容。结果回执随实例失效，最多 256 条。查询方按[登录契约](management-contract_CN.md#登录回调和结果核实)区分已保存和无法核实 |
| Web 登录 | [服务装配](../internal/auth/chatgptweb/service.go)、[选择与预算](../internal/auth/chatgptweb/loginflow)、[重试与调度](../internal/auth/chatgptweb/login_coordinator.go)、[状态写回](../internal/auth/chatgptweb/credential_lifecycle.go) | 方法选择只读可用性标记。一次登录共享时间预算和地区快照，每次尝试独立管理客户端、邮箱基线和回调状态。新增验证方式把请求与判断放在协议组件中，账号变更留给外层。见[登录边界检查](../tools/structure/web_login.go) |
| Web 授权与刷新 | [OAuth 导航](../internal/auth/chatgptweb/login_authorization.go)、[Passkey](../internal/auth/chatgptweb/passkey_login.go)、[刷新](../internal/auth/chatgptweb/service_refresh.go)、[身份核对](../internal/auth/chatgptweb/credential_identity.go) | 授权码和校验值必须来自同一次尝试。校验回调来源和状态后才交换令牌。保留 Passkey 计数器的独立持久化时机。已完成的登录交由外层核对取消原因、账号和版本后保存。计算错误不能覆盖账号、触发代理故障处理或耗尽重登次数。见[重登写回测试](../internal/runtime/executor/chatgpt_web_login_ownership_test.go) |
| Sentinel | [登录契约](../internal/sentinelcontract)、[Web 适配器](../internal/auth/chatgptweb/sentinel_adapter.go)、[执行器装配](../internal/runtime/executor/chatgpt_web_executor_operations.go)、[计算核心](../internal/sentinel) | Web 账号包与计算核心互不导入。执行器向登录服务传入会话工厂，单次覆盖仅在当前登录中有效。浏览器请求、Cookie 和登录状态留在 Web 侧，计算侧持有运行时和观察器。配置替换时由旧实例在最后一个会话释放后关闭自有连接。见[依赖图检查](../tools/structure/computation_test.go) |
| 监听与后台服务 | [停机顺序](../internal/api/server_shutdown.go)、[计算服务](../internal/sentinelservice)、[面板更新](../internal/managementasset/scheduler.go) | 计算会话排空前保留共享监听。重复调用停止操作只能取消自己的等待。面板更新任务绑定服务实例，安装前核对当前目标 |
| 管理任务 | [任务所有者](../internal/api/handlers/management/task_owners.go)、[导入与转换](../internal/api/handlers/management/web_credential_work.go) | 上传前确定目标，读取后、等待写锁后和持久化前复核。切换后再切回也视为目标变化。任务进入提交阶段后，由服务负责收尾。见[切换用例](../internal/api/handlers/management/credential_tasks_owner_test.go) |
| 凭证诊断和批处理 | [凭证绑定](../internal/api/handlers/management/credential_view.go)、[诊断查询](../internal/api/handlers/management/credential_diagnostics.go)、[套餐任务](../internal/api/handlers/management/plan_refresh_controller.go) | 请求在读入参数前确定实例。存储切换会取消旧查询，返回结果和持久化前仍要检查所有者。暂停与重试保留原目标版本，不按同名文件重新选择 |
| 诊断与报表 | [账号诊断](../internal/api/handlers/management/account_diagnostics.go)、[日志入口](../internal/api/handlers/management/logs_endpoints.go)、[用量查询](../internal/api/handlers/management/usage_reports.go) | 报表在每次请求开始时绑定目录、统计库和脱敏规则。源变更后废弃对应缓存。完整账号诊断需要读取前后都允许。日志游标只能在签发它的实例使用 |
| 模型同步与凭证维护 | [同步队列](../sdk/cliproxy/service_model_sync.go)、[维护队列](../sdk/cliproxy/maintenance_queue_state.go) | 取消后释放队列项。迟到的任务不得删除或覆盖新一代凭证 |
| 使用统计 | [实例与队列](../internal/usage/runtime.go)、[明细与索引](../internal/usage/retained_window.go)、[恢复与写盘](../sdk/cliproxy/usage_workers.go) | [服务实例](sdk-usage_CN.md#按服务隔离使用统计)统一管理采集、查询、清空和快照。异步交付和重试继承原请求的队列。清空和裁剪在受理时确定统计对象、队列、文件路径和恢复状态提供者。只接收校验通过的恢复数据，明细与索引同时转移。关闭前先排空分发和聚合队列，SDK 共享队列由进程管理 |
| 多文件更新 | [路径锁](../internal/pathlock/lock.go)、[快照写入](../internal/usage/persistence_ownership.go)、[凭证文件](../internal/authfileguard/guard.go) | 按资源类别使用独立锁集合。一次提交申请涉及的全部路径，统一排序后获取，并在等待后重新解析符号链接。先锁统计库再锁快照路径，持有明细读写锁时不得等待文件锁。路径锁只协调进程内访问，文件权限与跨进程一致性由具体存储负责 |

[边界检查](../tools/structure/ownership.go)验证直接导入、显式字段和方法类型，也检查特定的服务状态是否被声明为包级变量。登录提供商、SDK 登录、计算服务和面板更新器由外层装配，不能反向引入命令、API 服务或具体执行器。登录监听器、回调会话、凭证任务和回放缓存需要明确的实例所有者。渠道编辑规则不得依赖 HTTP 层、持久化实现或运行服务。凭证变更和用量历史任务只持有各自需要的数据，避免把整个管理器或处理器传入后台。类型别名、闭包捕获以及锁顺序仍需人工审查和竞态测试。

## 公开文档和提交规范

参阅[仓库治理与安全发布](governance_CN.md)，包括对外文档、提交标题与正文、隐私检查、合并评审和发布物验证。
