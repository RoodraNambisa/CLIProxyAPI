# 服务端开发、验证与回退

一次改动先找持有状态的模块，写出能观察到行为变化的测试，再调整实现。要增加管理功能时，同时核对[管理契约](management-contract_CN.md)及管理面板。增加模型时请先读[目录更新流程](model-catalog_CN.md)。

## 修改入口

| 要改变的行为 | 负责的位置 | 评审时验证 |
|---|---|---|
| 登录、文件替换与重载 | [凭证索引](../sdk/cliproxy/auth/manager_indexes.go)、[刷新锁](../sdk/cliproxy/auth/conductor_refresh_lock.go) | 同名文件替换后，旧身份、会话和额度索引失效。迟到的刷新不能覆盖新账号 |
| 路由、重试、用量计数 | [执行流程](execution_CN.md)、[候选选择](../sdk/cliproxy/auth/conductor_selection.go) | 排队、取消、凭证容量和会话粘性都按一次逻辑请求核对。分别覆盖选中前、启动流前、交付流后退出 |
| 转换与流式协议 | `internal/translator`、`internal/runtime/executor`、`sdk/api/handlers` | 分块、终态、工具调用、取消和重放都用实际协议样例。网络断流与上游明确返回未完成分开统计 |
| 模型注册与别名 | [注册表](../internal/registry/model_registry_registration.go)、[目录清单](../internal/registry/models/catalog.lock.json) | 同名模型可由多个提供商注册。撤销一个提供商后复核剩余能力和别名。保留显式渠道配置 |
| 快照与历史 | [明细保留及归档](../internal/usage/archive.go)、[持久化](../internal/usage/persistence.go)、[服务生命周期](../sdk/cliproxy/service_usage.go) | 消费队列、内存明细和累计量各自核算。清空、导入、损坏及恢复期间到达的新请求都要测 |
| 文件和远程配置 | [文件事务](../internal/store/auth_file_transaction.go)、[配置镜像](../internal/store/config_mirror.go)、[Git 检查点](../internal/store/git_config_checkpoint.go) | 分别模拟写前失败、写后丢失确认、并发替换和回退。禁止旧副本覆盖无法判定的新版本 |

## 设计决定

1. **按状态所有者拆分。** 公开 SDK 入口保持稳定。凭证索引随主记录在同一个更新范围内维护，读路径仅取需要的快照。文件锁只保护文件操作，远程等待由对应的存储模块管理。扩展索引时一起补充更新、删除、重建和多账号冲突测试。
2. **请求生命周期显式移交。** 流交付后由消费流程负责释放。关闭、取消和到达终态可能并发发生。检查每个退出分支是否恰好释放一次。缓存若要跨越本次读取，必须明确谁持有底层字节以及何时复制。处理器返回后不可再读取复用的扫描缓冲。
3. **将累计量与可淘汰明细分开。** 新维度同时核对明细查询、历史归档、旧快照恢复和导出再导入。历史原始证据缺失时保持未知。新增常驻集合需要列出容量、过期或随上级对象销毁的条件。
4. **构建输入跟随提交。** 编译时只使用提交中的三份目录。通过同步工具审查上游变动，保留运行时更新和自定义来源。复现历史版本时使用相同提交、工具链、目录和构建元数据。跨平台编译通过仍需在对应系统单独验证运行行为。

## 本地检查

从仓库根目录使用 `.go-version` 中的工具链。工作树里的新 Go 文件要纳入版本控制，才能被基于 Git 的格式检查和干净检出覆盖。

```sh
bash tools/verify.sh
go test -mod=readonly -race -count=1 -p 2 ./...
```

[检查脚本](../tools/verify.sh)验证格式、模块完整性与清单、组织结构、静态分析、测试、分配预算和无 CGO 构建。非 Windows 原生环境还会启动刚编译的服务做[本地恢复演练](recovery_CN.md)。两仓 CI 用同一条命令 `bash tools/verify.sh --ci` 额外检查调度、用量及管理接口的并发访问。面板会在隔离的只读任务中检出已选定的后端提交，再比对双方的管理路由与公共默认值。联合交付时先推送服务端，再在面板的 `scripts/contracts/server-revision.txt` 中记录完整提交号。单独的后端变更仍需在该仓库检查。

- 生产文件达到 1,000 行、函数达到 300 行、分支评分达到 80，或者函数同时达到 200 行和 40 分，会触发检查。评分用于定位审查候选。按资源、协议或阶段边界拆分，并检查依赖方向和测试便利性。避免移动分支到无关助手或挤压格式。
- `go run ./tools/structure -base main -check` 可以单看分支新增问题。正式检查核对完整树。评分细则见[扫描器](../tools/structure/main.go)。
- `bash tools/verify-performance.sh` 检查 1,000 份凭证的选择、4,096 条会话绑定的全量与单凭证列表、10,000 条明细的三种查询，以及保留 1 MiB 历史的三种续接。核对每次分配量、分配次数和发送字节数。用例缺失也会失败。[限制表](../tools/allocation-limits.awk)与样本一起维护。
- 比较耗时时，使用相同机器和同一基准样本，在空闲时交替运行两个版本，报告中位数、离散程度和数据大小。记录数据库、网络和上游是否为模拟。单次墙钟时间不用于判断回归。

## 依赖与发布

查看 `go.mod` 和 `go.sum` 的差异并核对模块来源、传递依赖、最低 Go 版本和平台构建。Go 官方的 [govulncheck](https://go.dev/doc/security/vuln/) 会随公告库更新。记录检查日期、工具版本、平台和构建标签。使用隔离工具目录执行本轮检查的命令如下。

```sh
tools_dir="$(mktemp -d)"
GOBIN="$tools_dir" go install golang.org/x/vuln/cmd/govulncheck@v1.11.0
"$tools_dir/govulncheck" -version
"$tools_dir/govulncheck" ./...
```

升级后按受影响的网络协议、数据格式和存储驱动回归。更换 Go 版本时同步核对 `.go-version`、Docker 构建镜像及其摘要。更换 Actions 时核对发布方及版本，再更新固定提交。对 `.github/workflows`、`.goreleaser.yml` 和可复现归档做单独检查。

推送后端主线只执行常规检查。推送后端标签还可能触发归档和镜像发布。管理面板用自己的标签发布。发布任一端都要核对兼容版本、工作流状态和产物摘要。遇到问题使用[回退步骤](recovery_CN.md)。

## 实现约定

- Go 代码用 `gofmt` 整理，标准库和外部导入分组。代码注释用英文，修改含其他语言注释的代码时同步整理相关注释。用户可见的文案跟随当前界面语言。各级 `AGENTS.md` 使用中文并保留固定文件名。其他通用 Markdown 使用英文，中文指南使用 `_CN.md` 文件名。
- 入口返回带操作上下文的错误。区分不同步骤的错误变量，处理延迟关闭的错误。HTTP 处理器返回对应状态码。使用结构化日志，不把密钥、原始请求、签名地址或凭证字段写入日志。服务运行中避免 `log.Fatal` 和未处理的 panic。
- `internal/thinking` 先解析模型后缀和请求字段，再转换为统一表示并校验，最后由各提供商应用。后缀的优先级高于请求体。执行器及其单元测试在 `internal/runtime/executor`，支持代码在 `internal/runtime/executor/helps`。
- `internal/translator` 的变更由维护者处理，提交 PR 时遵循[目录检查](../.github/workflows/pr-path-guard.yml)。仅需调整翻译器时先确认目标仓库的写入权限，并用最小合成样例说明协议差异。
- 使用 `cmd/server` 启动服务前检查加载路径。测试使用隔离配置、凭证目录及数据目录。调试时可运行 `go run ./cmd/server`。服务的存储、热重载和独立管理界面分别由 `internal/store`、`internal/watcher` 和 `internal/tui` 负责。

### 网络和取消

凭证获取可设置超时。上游连接建立后，保持既有传输语义。不要为共享传输、长流或重试新增全局截止时间。已有的限定场景如下。

| 场景 | 边界 |
| --- | --- |
| 连接存活 | Codex WebSocket 和 `internal/wsrelay` 使用各自的会话存活检查 |
| 管理 API 与工具 | 管理 API 调用和 `cmd/fetch_antigravity_models` 保留各自的超时 |
| 图片 | `images.codex-request-timeout-seconds` 和 `images.chatgpt-web.request-timeout-seconds` 默认关闭。启用后在一次逻辑请求内由重试、多图聚合共享，取消操作只影响请求自身 |
| Web 图片准备 | `images.chatgpt-web.bootstrap-timeout-seconds` 只约束首页 GET 的准备、重定向及响应读取，包含在逻辑预算内。该阶段使用独立连接，不可触发图片重复提交 |
| 计算服务 | [Sentinel](sentinel-compute_CN.md) 的远程 RPC 按一次计算共享预算。维护和退出可设等待上限，保持官方连接行为 |

## 状态边界

| 关注点 | 负责组件 | 主要不变量 |
| --- | --- | --- |
| 凭证与模型 | [凭证目录](../sdk/cliproxy/auth/credential_directory.go)、[目录写入](../sdk/cliproxy/auth/credential_writer.go)、[模型依赖](../sdk/cliproxy/auth/model_catalog.go) | 主记录与索引在同一事务内更新。文件保存结束时核对凭证实例、安装版本与保存前的来源标记。选择、预览和恢复使用同一目录，不同管理器可以持有不同目录 |
| 调度与重试 | [单次选择](../sdk/cliproxy/auth/scheduler_attempt.go)、[单提供商](../sdk/cliproxy/auth/scheduler_pick.go)、[混合提供商](../sdk/cliproxy/auth/scheduler_mixed.go) | 在获取所需提供商的锁后检查到期和冷却。路由配置快照属于逻辑请求，实际可用性与限流按当次选择判断。已尝试的凭证仍参与分组，不能在同轮重复选中。临时筛选函数不得存入长期索引或限流器 |
| 任务与配置 | [管理任务](../internal/api/handlers/management/task_owners.go)、[配置版本](../internal/api/handlers/management/config_version.go) | 热更新只发布完整配置。关闭后不再接收新任务。外部回调在释放锁后调用 |
| 模型同步与凭证维护 | [同步队列](../sdk/cliproxy/service_model_sync.go)、[维护队列](../sdk/cliproxy/maintenance_queue_state.go) | 取消后释放队列项。迟到的任务不得删除或覆盖新一代凭证 |
| 使用统计 | [明细与索引](../internal/usage/retained_window.go)、[恢复与写盘](../sdk/cliproxy/usage_workers.go) | 只把已验证的恢复数据移交给当前实例。明细与索引同时转移，归档累计量和后台任务独立管理 |

[边界检查](../tools/structure/ownership.go)验证直接导入、显式字段和方法类型。类型别名、闭包捕获以及锁顺序仍需人工审查和竞态测试。

## 公开文档和提交规范

参阅[仓库治理与安全发布](governance_CN.md)，包括对外文档、提交标题与正文、隐私检查、合并评审和发布物验证。
