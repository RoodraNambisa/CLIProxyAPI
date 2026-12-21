# 日志与临时请求抓取

## 调试一次请求

1. 打开「日志查看 → 请求抓取」，选择「下一条」。按需要填写客户端模型、路径或凭证筛选。多人共用的服务建议先缩小范围。
2. 看参数改写时选「请求对比」，要同时看响应时选「四段正文」。头部和流事件可单独选择。在确认栏核对条件、采集内容和时限。
3. 从业务客户端发送要检查的请求。在「请求」下对比客户端和 CPA 出站参数，在「响应」下对比上游和返回客户端的内容。可切换实际发送、原文、JSON、差异和事件。
4. 看到 HTTP 200 时再核对业务终态。一次逻辑请求可能换过凭证、改用另一种传输或在返回首段后失败。用 CPA 请求 ID 对照运行日志、请求文件和使用统计。
5. 排查结束后选「清空并结束会话」。只想暂停新增时选「停止」，已取得的内容在各自保留期内仍可查看和下载。停止后需要新建会话才能继续抓取。

抓取默认关闭。商业模式、关闭文件日志、关闭实时管理日志、关闭 Usage 时都能单独启动。内存数据属于当前 CPA 进程，重启即清空。抓取期间已有的日志、Usage 和其他审计设置仍各自生效。需要避免产生请求文件时，将「请求写盘策略」设为「关闭」，并核对页面的实际状态。

## 入口与配置

普通管理界面的「日志查看」常驻。运行日志查看实时输出和主文件，请求抓取用于临时诊断，请求日志统一浏览普通请求文件与错误文件。错误文件可以单独筛选。点右上角「日志设置」快速修改并预览变更。「配置面板 → 维护与观测 → 日志与诊断」还提供抓取上限。进入页面或展开设置均不会启动抓取。

运行日志的追踪候选可按完整请求 ID 对照 [Usage 输出速度](management-console_CN.md#输出速度)。打开磁盘请求或已完成的抓取详情时，管理页按该 ID 最多读取两条 Usage 记录以判断是否唯一。无法匹配、存在多个候选、同一连接的多轮 WebSocket 记录或明细已淘汰时，日志详情省略 TPS。这个数值使用 Usage 执行时间，可能与日志中覆盖整个连接的时间不同，无需记录报文正文。

| 选项 | 控制范围 | 生效时机 |
| --- | --- | --- |
| `debug` | 增加运行日志细节，可能增大日志量 | 热更新 |
| `logging-to-file` | 运行日志写入 `main.log` 和轮转文件 | 热更新 |
| `remote-management.live-logs.enabled` | 向有权限的管理客户端推送运行事件 | 热更新。页面的实时连接只控制当前客户端的订阅 |
| `remote-management.diagnostics.detail-level` | 管理诊断用 `safe` 或 `full`，默认 `safe`。详细模式保留更多诊断上下文 | 热更新。两档都不会启动抓取或取消抓取脱敏 |
| `request-log` 和 `request-error-log` | 决定详细请求文件写入范围 | 热更新，新进入的请求采用新策略 |
| `commercial-mode` | 关闭高开销的请求文件中间件，保留内存抓取能力 | 改动须重启。界面按进程当前模式显示 |
| `request-log-retention` 和目录保留规则 | 控制已落盘历史的自动回收 | 热更新，配置事务成功后启用 |
| `remote-management.request-capture` | 允许管理员手动启动的范围及容量 | 热更新。关闭权限、收紧上限、管理密钥或远程访问权限变化会撤销原会话 |

### 请求文件

请求写盘默认关闭。升级前依赖省略配置来保留错误文件的实例，需显式设置 `request-error-log: true` 才会继续记录。已有的显式设置保持生效。关闭写盘不删除历史文件，不影响运行日志、内存抓取和已配置的清理规则。

| 请求写盘策略 | `request-log` | `request-error-log` | 普通模式下的结果 |
| --- | --- | --- | --- |
| 关闭（默认） | false 或省略 | false 或省略 | 停止新写入，旧文件仍可查 |
| 仅 HTTP 错误 | false 或省略 | true | 错误请求单独保存，预读请求体仅限已知长度的小请求，最多 1 MiB |
| 全部请求 | true | 保留原值 | 记录符合条件的请求和响应，含部分流式过程。恢复仅错误或关闭时再应用相应设置 |

省略是指移除整个键。YAML 中的 `request-log:` 空值按关闭处理，`request-error-log:` 空值或 `null` 会被拒绝。管理字段接口只接受布尔值，恢复默认值请用 `DELETE /config/request-log` 或 `DELETE /config/request-error-log`。

HTTP 错误模式可能遗漏 HTTP 200 后才发生的流内失败。排查此类问题可用抓取的「最终失败」。请求文件会保留业务信息，启用前请限制目录访问权限，并设定合理保留量。完整日志可能包含输入、出站内容、原始上游事件和返回结果，同一次请求的磁盘用量可明显超过请求体大小。

日志目录按启动环境确定，优先使用 `WRITABLE_PATH` 或 `writable_path` 下的 `logs`，通常为工作目录下的 `logs`，不可写时尝试认证目录下的 `logs`。主日志、默认请求写入器、索引和清理器共用启动时确定的路径。历史版本在其他目录留下的文件不会自动迁移。运行时修改路径后按新的启动环境重启。

清理按以下顺序执行。各项独立取默认值，显式填 0 关闭相应条件。升级后，原先省略容量的实例会按新容量上限清理已有文件。如需保留无限制的行为，请在升级前将对应项设为 0。已关闭请求写盘的实例仍会按保留策略清理旧文件。

- `error-logs-max-files` 单独限制错误文件数。默认 10。全部请求写盘产生的普通文件不受此项限制。
- `request-log-retention.days` 默认为 0，不限天数。`request-log-retention.max-total-size-mb` 默认 1024 MiB。普通请求文件及错误文件共用这组上限。例如只设 `days: 0` 时仍受 1024 MiB 限制。
- `logs-retention-days` 默认为 0，不限天数。`logs-max-total-size-mb` 默认 2048 MiB，管理整个日志目录中的受管文件。设置天数后，每组先按天数再按总量清理，最旧的历史先移除。请求文件也受目录上限约束。
- 自动清理有执行间隔，当前正在写入的主文件、临时文件及其他受保护文件仍占用空间。页面给出各分类逻辑字节和可用磁盘空间，分项限额无法替代磁盘配额。
- 手动清理先选类型和范围，预览数量及字节，再确认永久删除。目标变化时重新预览。新管理端从「系统信息」清理同样需要预览。旧客户端无类型的受限清理请求保留兼容入口。

目录扫描期间可能只返回部分结果，请留意 `indexing` 和 `partial`。索引最多维护 131072 个受管文件。历史文件缺少模型、状态或凭证时，按这些条件筛选得到的结果可能不完整。文件名有冲突时请选择具体记录。单个文件按不超过 8 MiB 的前缀脱敏预览和导出，分段无法可靠解析时会标明跳过。预览缓存最多两个文件，最长 20 秒。管理端不返回文件系统路径或未经处理的文件副本。

### 内存抓取上限

以下为可选的服务端策略。合并到已有的 `remote-management` 节点即可。

```yaml
remote-management:
  request-capture:
    allowed: true
    max-duration-seconds: 900
    max-retention-seconds: 1800
    max-records: 100
    max-memory-mib: 1024
    max-record-kib: 0
    max-in-flight: 0
```

| 维度 | 新建会话默认值 | 行为 |
| --- | --- | --- |
| 抓取时长 | 300 秒 | 达到时限后停止，已在处理的业务请求继续转发 |
| 每条保留 | 600 秒 | 从该记录结束时起算，停止不会续期 |
| 已完成条数 | 100 | 按完成顺序淘汰，内存紧张可能更早淘汰 |
| 共享容量 | 1 GiB | 按需申请，含在途载荷、脱敏工作区、留存块、摘要预算及正文分页。内存预算与整个进程的 RSS 有差异 |
| 单条额外上限 / 同时抓取数 | 均为 0 | 共用总预算。管理员可另设正数上限，单条按全部选中内容及尝试合计 |

服务端的前四个上限填 0 使用内置值。客户端的默认值会按服务器上限收窄。手动指定的正值应在当前范围内，`record_kib` 还受会话总量限制。小容器需为业务请求、连接、Usage、Go 堆和运行时留出余量。1 GiB 不会在启动时预占。

**采集边界**

- 记录的是应用层可见的内容。客户端入站经过原有传输解码，出站使用执行器准备好的内容或传输层实际消费的数据，CPA 自行压缩的请求优先保留压缩前的逻辑内容。TLS 字节、自动追加的传输头、未读响应和第三方内部重试不在观察范围内。
- HTTP、SSE、Responses WebSocket 和 Realtime 分别观察。Responses 按回合，Realtime 以 30 秒或 1 MiB 的分段边界轮换。连接中途开启时只看到新内容，已有握手不会补录。Realtime 跳过音频、二进制和超过 16 KiB 的文本帧。视频、图片及 multipart 保留可用的路由、状态和时序，跳过二进制或表单正文。
- 一个连续 JSON 文档或一条完整流消息最多 32 MiB。SSE 以事件边界为单位，关闭流事件后不保留 SSE 正文。WS 开启消息方向的正文抓取后，事件开关控制额外的事件索引。事件索引保留开头 50 条和最近 150 条，按字节分页的正文独立保存。尝试目录保留前段和末次，最多 64 项。达到保护边界时查看缺口原因。
- 凭证和出站模型到实际执行阶段才确定。等待匹配期间，超过 64 KiB 的客户端正文会标记 `before_match`。未命中尝试不会公开相应凭证和上游内容。多张图片来自不同范围时，无法安全拆开的合并响应标记 `other_attempt`。
- 尽量先按客户端模型、API Key 引用或路径筛选。仅失败和重试筛选需要等待业务结果，候选请求仍会消耗短期预算。`failed` 指最终失败，`retried` 包含多次调度或传输重发，独立控制消息不计重试。`cancelled`、`incomplete` 单独显示。
- 请求体释放、重试、并发和计费沿用业务规则。释放会撤销尚未完成处理的相应请求内容。已独立完成的脱敏快照仍按会话规则保留。抓取不会让已释放的请求恢复可重放状态。
- 队列饱和、超出预算、缺少完整输入、内容无法安全脱敏时，优先保留摘要和缺口。摘要本身也无法准入时累计 `dropped`。`truncated` 统计出现过缺口的记录。下载请核对 `complete` 及每个片段的 `omitted_reason`。完整下载仍可能包含有缺口的抓取。

**隐私和访问**

授权材料、Cookie、已识别的密钥字段、签名参数和媒体内容会过滤或省略。原文、格式化、对比和下载共用脱敏结果。自由文本中的个人信息或自定义业务字段仍可能出现，导出后需按敏感数据管理。只有受管理鉴权保护的接口可见，抓取不覆盖登录或管理请求。原有磁盘文件仍需独立保护。

每个实例最多保留一个会话。浏览器把查看凭据保存在本页内存，刷新页面、登出或切换服务可能失去查看权限。其他管理员可确认销毁遗留会话，无法直接接管内容。使用多个实例时，请确保管理请求及目标业务请求落到同一进程，并核对实例编号。

## 管理 API

详见 [OpenAPI 契约](log-management.openapi.yaml)。沿用管理认证和自定义前缀，以下路径省略 `/v0/management`。旧后端通过 `GET /config` 的能力标记区分。`log-management-v2-supported` 表示新版请求文件和清理接口，`request-capture-supported` 表示支持抓取。`commercial-mode-active` 表示当前进程的模式。

- 每个管理实例分别允许 4 个主日志读取请求和 4 个请求日志预览或下载请求并发执行。同类请求占满后返回 429，请稍后重试。不同实例之间独立计数。
- `GET /logs` 返回受限的最新运行日志和不透明 `cursor`。后续带同一游标增量拉取，避免漏掉同一秒内的多行。`gap` 表示部分行可能遗漏，`cursor_reset` 表示文件被截断或原代次丢失，应替换本地窗口。旧客户端仍可传 `after`。`GET /logs/stream` 订阅运行事件。
- `GET /config` 在顶层返回当前有效设置，在只读的 [`observability-defaults` 对象](config-fields_CN.md#日志与历史存储默认值)中返回省略各字段时的默认值。旧接口 `/request-log` 只读写全量开关。
- `GET /logs/status` 提供写入状态及占用。`mode` 是当前实际策略，商业模式下始终为 `off`。`GET /logs/requests` 分页返回元数据。选中后按文件 ID 读取目录、段落或脱敏副本。`POST /logs/prune/preview` 取得目标版本，`POST /logs/prune` 携原条件和版本执行。
- 先查 `GET /request-captures/current`。启动前生成 32 字节随机值，以 64 个十六进制字符放入 `X-CPA-Capture-Key` 请求头，后续请求使用相同的值。管理鉴权仍然必需。请勿放入 URL、日志、共享缓存或文档。同一持有者和相同设置重复提交时返回现有会话，时间不延长。
- `POST /request-captures` 接受下例。过滤条件跨字段取交集，列表内取并集，模型和路径精确匹配。路径为路由模板，不含查询参数。`credential_refs` 使用管理凭证的 `auth_index`，`key_refs` 使用流量面板的 Key 引用，即对原 Key 求 SHA-256 后取前 16 字节的 32 位小写十六进制表示。留空数组表示该维度不限。

```json
{
  "mode": "next",
  "duration_seconds": 300,
  "retention_seconds": 600,
  "filters": {
    "paths": ["/v1/responses"],
    "client_models": [],
    "upstream_models": [],
    "credential_refs": [],
    "key_refs": [],
    "outcome": "any"
  },
  "parts": ["client.request.body", "upstream.request.body", "upstream.response.body", "client.response.body"],
  "stream_events": true,
  "limits": {"records": 100, "memory_mib": 1024, "record_kib": 0, "in_flight": 0}
}
```

- 用 `GET /request-captures/{session}/records` 读摘要或订阅 `events`。`records/{id}` 返回发送和片段索引，`parts/{part}` 分页按 UTF-8 字节偏移读取，`export` 下载单条脱敏 JSON。每次发送有独立 `send` 编号，`number` 是调度尝试序号。`send=0` 表示没有观察到实际发出。`GET /usage/details?request_id=…` 精确查询留存范围内的明细。
- `POST /request-captures/{session}/stop` 停止新增，`DELETE /request-captures/{session}/records` 清空记录并撤销旧读取，`DELETE /request-captures/{session}` 销毁会话。清空进行中的会话仍继续抓取，清空已停止的会话不会重启。管理身份经二次确认可附加 `confirm=destroy` 强制销毁。
- 参数无效返回 400，无查看权限 403，会话冲突或文件清理范围变化 409，记录已过期 410，清理范围过大 422，读取繁忙 429。遇到 409 时重新获取当前状态或预览。遇到 410 时清除本地详情。401 和管理端封禁沿用原有规则。

## 源码入口

| 问题 | 路径 |
| --- | --- |
| 策略与热更新 | `internal/config/log_policy.go`、`internal/api/server_reload.go`、`sdk/cliproxy/service_reload.go` |
| 实时抓取生命周期、队列与预算 | `internal/requestcapture`、`internal/api/request_capture.go` |
| 管理 API、权限、下载 | `internal/api/handlers/management/request_capture.go`、`logs_requests.go`、`logs_preview.go`、`logs_cursor.go` |
| 脱敏与受控预览 | `internal/logpreview` |
| 文件写入、索引与清理 | `internal/logging`、`internal/api/middleware/request_logging.go`、`internal/api/middleware/response_writer.go` |
| 前端页面与配置 | `src/pages/LogsPage.tsx`、`src/features/logViewer`、`src/features/requestCapture`、`src/features/config/sections/LoggingSettings.tsx` |
