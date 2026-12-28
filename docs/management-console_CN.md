# 管理操作与源码索引

本分支管理路径为 `/v0/management`。下文省略这一段。如果实例设置了 `remote-management.access-path`，管理页面和管理接口共用相同路径前缀。客户端需要使用管理密钥。凭证列表、配置正文和管理响应可能含敏感数据，日志只记录排查需要的非敏感字段。

连续管理请求使用相同配置密钥时，每个管理处理器最多保留一次成功校验的进程内摘要，有效期 20 秒。摘要绑定当前配置哈希，命中不会延长有效期。切换密钥或重新生成其哈希后，下次请求重新验证。每次请求都执行来源、远程权限、封禁、实例与适用的写入条件检查。环境密钥和仅限本地使用的密码沿用各自的校验。

## 按问题找入口

| 问题 | 控制台 | 接口 |
| --- | --- | --- |
| 如何读一段视频或接入实时语音和画面 | 配置面板 → Codex → 短视频与实时会话 | [文件、Responses 与 Live](media_CN.md) |
| 如何调整全部凭证冷却时的返回码 | 配置面板 → 网络与路由 → 请求重试与冷却等待 | `routing.cooldown.status-code`，留空或 0 保留原状态码，400–599 覆盖本地冷却响应 |
| 哪些凭证能接到下一次请求 | 路由编排 → 选择模型和请求条件 → 查看候选 | [路由预览与凭证调整](routing-preview_CN.md) |
| Codex 续期为什么受阻 | 凭证列表 → 展开 Codex OAuth 续期记录 | [刷新与恢复](codex-refresh_CN.md) |
| 如何为原凭证重新登录 | 凭证列表 → 重新授权 → 核对保存与验证结果 | [Codex 凭证恢复](codex-recovery_CN.md) |
| 如何单独修改全局选择策略 | 路由编排 → 全局选择策略，或由客户端按字段修改 | [按字段管理配置](config-fields_CN.md) |
| 下次对话会以哪个档位发出 | 搜索「服务档位」查看全局与优先级规则，进入凭证编辑器预览已保存配置 | [POST /routing/service-tier-preview](service-tier_CN.md) |
| 某个客户端或凭证为什么在等待 | 搜索「并发上限」，或在凭证详情展开实时数字 | [GET /admission/options 和批量快照](management-limits_CN.md) |
| 实例当前处理多少逻辑请求 | 使用统计 → 实时流量 | `GET /usage/traffic?basis=admitted&mode=rolling&window_minutes=1` |
| 如何对比请求改写和上游响应 | 日志查看 → 请求抓取 | [临时抓取和查看](log-management_CN.md) |
| 如何查阅请求文件和释放磁盘空间 | 日志查看 → 请求日志 | [保留与清理](log-management_CN.md#请求文件) |
| 怎样比较不同模型和凭证的输出速度 | 使用统计 → 历史用量 | [单次与平均 TPS](#输出速度) |
| 请求明细如何刷新和继续翻页 | 使用统计 → 请求明细 | [GET /usage/details](#请求明细) |
| 一个维护任务是否真正结束 | 回到发起任务的页面查看状态及失败明细 | [任务查询与取消](management-tasks_CN.md) |

### 模型、额度和错误

- 在渠道的模型设置中可单独指定「支持会话内切换推理强度」。未指定时根据有效 Codex 客户端目录的 `supports_reasoning_effort_updates` 及上游模型名判断。能力随目录刷新，显式设置优先。目录中的标记只表示协议能力，实际访问权限以账号和上游响应为准。
- 在「配额管理 → Google AI Ultra」查看共享月额度和重置时间。旧接口只有各模型的额度时会分项展示。批量查询只刷新当前页。
- 模型池冷却时保留 `Retry-After`。未配置返回码时，普通模型冷却保留 429，已有凭证失败记录的不可用响应可保留 503。设置返回码不改变重试次数、冷却时长、上游限流或显式错误改写。
- HTTP 405 和明确的 Cloudflare 403 / 1010 按请求问题处理。只有一般的 403 或业务错误中出现同一串数字时，按原有规则判断。

### 请求明细

首次查询 `GET /usage/details` 时用 `from` 和 `to` 限定请求开始时间，含起点、排除终点。点「刷新」会保留筛选条件，以当前时间重新计算窗口并回到首页。

| 想查什么 | 传入的条件 |
| --- | --- |
| 请求、会话、账号或渠道 | 请求头 `X-CPA-Usage-Search`，取一个去除首尾空白的 UTF-8 字符串，使用无填充 Base64URL 编码。原文上限 256 字节 |
| 客户端 IP | 综合搜索可以输入部分地址。精确匹配时，将完整 IPv4 或 IPv6 地址按无填充 Base64URL 编码后放入请求头 `X-CPA-Usage-Client-IP`，原文最多 45 字节 |
| 已知完整 CPA 日志请求 ID | 优先使用 `X-CPA-Usage-Request-ID` 请求头，原文最长 128 字节，使用无填充 Base64URL 编码。区分大小写，精确匹配，使用已有索引 |
| 哪个客户端在调用 | 用 `GET /usage/facets?kind=caller&limit=100` 获取候选，将选中项的 `value` 原样传给 `caller_id`，显示时使用 `label`。查询候选可用同一搜索请求头 |
| 哪个上游凭证处理 | `auth_index` 精确匹配明细上的凭证。综合搜索也检查各次重试保留下来的凭证索引 |
| 当时记录的来源 | 从 `GET /usage/facets?kind=source` 选择来源，使用 `X-CPA-Usage-Source` 请求头精确匹配。原文最长 2048 字节，使用无填充 Base64URL 编码 |
| 请求路径、模型或结果 | `request_path` 按子串过滤，`model` 精确匹配，`failed` 取 `true` 或 `false` |

展开请求，在「请求与响应」查看最终上游目标。重试时，「逐次尝试」显示每次实际派发的目标。`upstream_target` 只记录协议、主机、端口和已知接口模板。自定义前缀、用户信息、查询参数和动态资源 ID 会被省略。未记录时留空，不根据当前配置推断。分享用量快照前留意自建服务域名和地址。

「更多筛选 → 执行情况」可按任一次尝试的 HTTP、SSE、WebSocket、连接恢复或目标变更筛选。只有在 `upstream_filters_supported` 为真时才能使用 `upstream_http`、`upstream_sse`、`upstream_ws`、`ws_fallback`、`ws_reconnect` 和 `target_switch`。一次请求可以命中多种协议。未记录的尝试不参与判断。

综合搜索匹配已保留的各次上游目标，按字面子串匹配，忽略大小写。范围包括 CPA、客户端和上游请求 ID，会话与父会话 ID，图片批次 ID，凭证索引、管理 ID、邮箱、文件名、渠道及父渠道、调用密钥备注与可见尾号，模型、上游返回模型、请求方法与路径、客户端 IP 和错误代码或类别。只查询所选时间内仍保留的明细和可解析的目录名称。未采集的 ID、完整密钥、请求正文和错误正文不参与匹配。

新记录用 `source_is_account` 标明来源来自账号资料。对已移除的凭证，如果旧记录无法证明来源是账号，综合搜索会跳过该来源，可用凭证索引或请求 ID 定位。文件名按末段匹配，搜索时省略目录。

一条记录只需匹配关键词涉及的任一字段，其他筛选条件必须同时满足。筛选完成后才分页。明细中的调用密钥均以脱敏标签返回，筛选时使用候选项的 `value`。带有 `source_masked: true` 的来源只供展示，不能作为精确 `source` 回传或用来推断上游凭证名称。同一邮箱可以对应多个凭证。

先检查 `search_supported`、`caller_filter_supported`、`request_id_supported` 和 `source_header_supported`。使用综合搜索、调用密钥或来源请求头时，每页分别核对 `search_applied`、`caller_filter_applied`、`source_header_applied`。精确查找 CPA 日志请求 ID 时，逐条核对原始 `request_id`，客户端或上游的 ID 不可替代。未通过校验时丢弃该页并暂停导出，避免旧服务或代理忽略筛选条件。

服务端按入口代理配置确定客户端 IP。明细中的 `client_ip` 可能是反向代理地址。旧记录可能没有此值。精确筛选优先使用请求头，逐页核对 `client_ip_header_supported`、`client_ip_header_applied` 和每条记录的地址。旧服务可用 `client_ip` 查询参数，访问日志可能保留该值。重复发送请求头、同时传入查询参数、在请求头中指定端口或区域标识都会返回 400。

面板默认隐藏客户端 IP 列，可以在单条请求中查看并复制地址。请求明细导出需要单独勾选才包含地址。共享列设置 `management-ui.usage-detail-columns` 保留其他版本的列标识。`GET /config` 中的 `usage-detail-columns-limit` 表示可保存的列数上限，当前为 128，未声明时按 64 处理。

精确查找时，如 `request_id_header_supported` 为真，使用请求头并核对 `request_id_header_applied`。旧后端只声明 `request_id_supported` 时仍可用 `request_id` 查询参数查找公开 ID。两种方式同时指定会返回 400。

查找上游凭证（`GET /usage/auths?paged=true`）、记录来源和调用密钥候选项时也可以使用 `X-CPA-Usage-Search`。发送搜索头后只使用明确返回 `search_applied: true` 的远程候选项。来源列表先移除受保护的值，再匹配、计数和排序。Base64URL 仅用于编码，请勿记录这些请求头。

重复或无效的筛选请求头、无效的 `caller_id`、同时指定 `api` 和 `caller_id`，或同时传入 `source` 和 `X-CPA-Usage-Source` 会返回 400。调用密钥的最后一条历史记录清除后，新查询没有匹配项。此时沿用原快照翻页会返回 409。

有下一页时，服务端返回 `next_offset` 和字符串 `snapshot`。继续查询时保持时间范围、排序和筛选条件不变，将这两个值分别原样传入 `offset` 和 `snapshot`。这样，早已发起但在翻页期间才完成的请求会留到下一次刷新展示。搜索匹配的凭证或调用方集合变化时，旧快照失效。客户端无需解析该字符串。

重启、清空、导入或清理历史后，旧的分页标记可能失效。收到 `409 usage_detail_snapshot_expired` 时，丢弃已加载的页面和标记，从首页重新查询。格式无效时返回 `400`。旧版客户端省略 `snapshot` 仍可按当前位置翻页。

### 上游结束原因

请求明细的 `execution.status` 记录单次上游响应如何结束。返回 `incomplete` 时，看 `execution.incomplete_reason`。同一轮对话可能包含多次响应，每次响应可以有独立的用量。

| 原因 | 含义 |
| --- | --- |
| `steered` | 上游收到新输入，在安全位置结束这次响应。是否已接续要看后续的 `response.created` |
| `interrupted` | 上游报告响应被中断。仅凭该值无法确定由谁触发 |
| `max_messages` | 达到消息数上限 |
| `max_output_tokens` | 达到输出 Token 上限，包含上游的 `max_tokens` 写法 |
| `content_filter` | 内容过滤 |
| `reasoning_deadline_exceeded` | 持续推理达到时限 |
| `other` 或缺失 | 原因未知。历史记录不根据耗时、Token 或下一条请求猜测原因 |

结束原因和传输结果分别记录。CSV 里的 `result` 保留原有成功和失败分类，查看单次响应请用 `execution_status` 和 `execution_incomplete_reason`。详见 [Responses WebSocket 事件](https://developers.openai.com/api/reference/resources/responses/websocket-events#response.steer)。

### 输出速度

TPS 表示一条 Usage 记录每秒产生的输出 Token 数。单次取 `output_tokens × 1000 ÷ latency_ms`，包括首字等待。平均值先分别累加有效样本的输出和毫秒数，再做一次除法。并发请求各自计时，不能将这个平均值当作整台服务每秒的吞吐量。

- 输出总数包含已报告的思考 Token，`reasoning_tokens` 只是其中的分项。隐藏思考可能发生在首个可观测事件之前。首字时间也可能对应工具参数或推理摘要，所以不扣除 `ttft_ms`，也不据此推算屏幕上的文字速度。参见 [OpenAI 的输出计数说明](https://developers.openai.com/api/docs/guides/token-counting#understand-output-token-counts)。
- 以最终 Usage 记录的执行耗时为准。它可能含同一次执行内的重发，不额外累加换凭证前的失败尝试或排队时间。上游只给出估算用量时，速度同样是估算值。
- 成功生成且输出、耗时都为正才计入。排除辅助记录、非生成请求、可识别的图片和音频输出、未完成或中断的执行，以及思考数量超过输出总数的记录。延迟统计单独计入有正耗时的主请求，包括失败请求。

例如第一条耗时 10 秒，首字等待 8 秒，输出 900 个 Token，其中 800 个用于思考，速度为 90 TPS。第二条耗时 1 秒，输出 200 个 Token。合计 `(900 + 200) ÷ (10 + 1) = 100 TPS`。

| 查询 | 返回字段 |
| --- | --- |
| `GET /usage/details` | 当前页各行的 `tps` 为数值或 `null`，缺失时不当作 0 |
| `GET /usage/summary` | `usage.performance` 以及各模型、各 API 和 API 下各模型的 `performance` |
| `GET /usage/auths?paged=true&sort_by=tps&sort_order=desc` | `tps_supported` 和各凭证的 `performance`。无样本的凭证排在末尾 |
| `GET /usage/auths/{auth_index}/models` | `auth.performance` 和 `models[].performance`。与父表传入相同 `from`、`to` 可对齐时段，省略时返回全部历史。`range_supported` 为真表示支持时段筛选 |
| `GET /usage/rates?window_minutes=30` | `performance` 按独立的最近窗口汇总，与 RPM、TPM 共用时间范围。`sparkline_truncated` 单独表示分钟图有无法拆分的历史 |

`performance.tps_samples`、`tps_output_tokens`、`tps_duration_ms` 对应同一批有效请求，`tps` 保留原始精度。`latency_samples`、`total_latency_ms` 和 `average_latency_ms` 使用延迟样本。没有观测时省略对应字段。时间范围含起点、排除终点。

淘汰明细时累计保留这些整数。旧版明细可据已有字段重建，旧归档缺少耗时的部分无法回算。若范围边界穿过无法拆分的历史分组，汇总通过 `truncated` 提示只包含能确定落在时段内的数据。

### 查询档位

1. 检查 `GET /config` 的 `service-tier-preview-supported`。有些旧版本可以编辑策略，尚未提供预览。
2. 用 `GET /auth-files?source=file` 取得文件名。API 渠道用 `GET /auth-files?source=api&include_config=true` 取得配置引用。包含子密钥的渠道使用具体子项。不要把查询并发的 `auth_index` 当作配置引用。
3. 向预览接口提交 `{"name":"demo.json","model":"gpt-5"}`。`model` 用上游的实际模型名。需要判断客户端选择是否被允许时，可补充公开模型名 `requested_model` 和客户端档位 `service_tier`。
4. 先看 `outbound_status`。只有 `set` 表示明确发送 `outbound_tier`。`omit` 表示省略，`unknown` 需要按 `reason` 补充信息或检查原有 Payload 规则。`source` 和 `layers` 解释命中顺序。

预览不会发送生成请求。核查昨天的请求时，请使用当时保留的使用记录。当前配置无法证明当时的上游选择。

### 查询流量

客户端 Key 的批量查询传 `key-ids` 映射值，凭证查询传 `auth_index`。每次最多 200 项，按返回的 `id` 关联。缺少条目时保留未知状态。排队数按 `queue_scope` 去重。凭证窗口的 `rpm_limit` 可能覆盖多分钟，需与 `window_minutes` 一起读。

实时范围在进程重启时重新开始。历史记录的收集、落盘和清理使用各自的设置。打开历史落盘后，快照间隔为 0 时保留启动恢复和正常退出保存。

### 接入脚本或智能体

- 查看状态可单独导入[只读查询定义](management-inspection.openapi.yaml)。其中三个 POST 只查询数据。
- [路由接口定义](routing-preview.openapi.yaml)包含只读诊断、会话绑定查询和凭证写入。只查询时可启用 GET、`POST /routing/diagnostics` 和只读的 `POST /routing/credential-options`。
- [任务定义](management-tasks.openapi.yaml)还包含发起操作和取消操作。历史清理会修改已存记录。调用方应区分查询与启动任务的权限。
- 按 HTTP 状态与 `code` 分支。新版错误保留 `error`，使用 `message` 展示原因。`retryable` 表示请求是否适合稍后再试。任务已经受理时，继续查询已有 ID，避免重复提交。
- `task_summary.terminal` 为 `true` 时停止轮询。`completed_with_errors` 需要再看失败项。`progress.total` 为 `null` 时只展示已处理数量。
- 当前版本使用服务器返回的强 `ETag` 做条件写入。`If-Match` 过期或渠道 `revision` 冲突时保留草稿，重新读取后比较。旧后端缺少强版本号时，客户端的保存前复核只能缩小冲突窗口。

## 内存明细与累计费用

Claude Messages 返回 `max_tokens` 或 `refusal` 时，请求明细分别记为达到输出上限或内容过滤。流式请求收到 `message_stop` 后才确认该状态。转换到 Responses 时保留已生成的内容和用量，`incomplete_details.reason` 分别为 `max_output_tokens` 或 `content_filter`。上游提供的拒绝类别和说明经脱敏后可见于 `incomplete_details.category` 和 `incomplete_details.explanation`，统计记录只保留分类。

- 在「使用统计 → 模型价格 → 计费规则」按全局、优先级和凭证单独调整估算。长上下文默认开，Fast 与 Ultrafast 共用加速开关，默认关。见[计费依据与历史重算](usage-model-prices_CN.md)。
- 在「使用统计 → 请求明细」选择工作模式、协议和续期列，展开一条请求查看转发和响应证据。见[持续工作状态](persistent-work_CN.md)。

在「配置面板 → 维护与观测 → 使用统计」中设置内存上限。新配置可热更新。

| 配置字段 | 缺省值 | 行为 |
| --- | ---: | --- |
| `usage-statistics-memory-max-details` | 1000000 | 正整数条数，最大 2147483647，0 恢复默认值 |
| `usage-statistics-memory-retention-days` | 0 | 滚动 24 小时为一天，最多 36500 天，0 仅限条数 |
| `management-ui.credential-usage-cost` | false | 「界面与功能 → 实时数据显示」中的凭证累计消耗开关 |

开启「使用统计」后，两个内存限制独立于历史落盘。任一超限即按请求时间移除最早的明细，同一时间按入库顺序移除。空闲时每分钟检查一次。图片尝试和辅助计费行也占用明细数量。单条大小随错误、重试和字符串而变化，请按实例可用内存选择条数。

清理明细时保留累计请求数、Token 分类及[按当前价格重算](usage-model-prices_CN.md)所需的统计值。整段历史可查累计值，明细检索、错误和来源筛选只覆盖仍有记录的部分。历史时间分布另外保留最近 400 天内最多 65536 个小时分组，超限合并到累计值。跨越已合并时间边界的分组无法精确拆分，费用返回 `truncated`，不会把差额摊给其他时间段。异常高基数下，累计保留 131072 个 API、模型与凭证组合，额外 8192 个模型汇总，超出后合并至 `(other)`。删除凭证沿用已有的凭证历史清理语义。清空全部统计会连同累计值一起删除。

「Usage 历史落盘」默认关闭。开启使用统计时，当前进程仍收集用量，已有快照不会自动恢复或改写。旧版依赖默认开启的实例要继续保存历史，请显式设置 `usage-statistics-persistence-enabled: true`。

| 快照字段 | 缺省值 | 行为 |
| --- | ---: | --- |
| `usage-statistics-persistence-enabled` | false | 控制自动恢复与写入 |
| `usage-statistics-persist-interval-seconds` | 0 | 开启落盘后，0 保留启动恢复和正常退出保存，正数增加定期写入 |
| `usage-statistics-detail-retention-days` | 0 | 快照明细保留天数，0 不限天数 |
| `usage-statistics-max-storage-megabytes` | 512 | 快照大小上限，单位 MB，0 不限容量 |

自动写入的快照保留累计值和当时尚存的明细。快照天数和容量只限制磁盘明细，逐项设置，超限时先移除最旧明细。容量不足以存放汇总时会报告错误并保留上次完整快照。再次调大保留上限无法找回已清理的明细。新版流式快照格式为 v3，兼容旧 JSON 和 v2。回退旧服务端前请保留旧快照备份。

手动清理前，先确认磁盘快照已恢复。存在尚未合并的历史时，`POST /usage/prune` 返回 `409 usage_history_not_loaded`。开启使用统计和历史落盘，等恢复完成后再清理。若清理期间文件发生变化，任务以 `usage_history_changed` 结束，请刷新存储状态。暂停自动落盘期间如果更换了快照，重启后再加载新文件，避免覆盖原有历史。

- `GET /usage/storage-config` 读取有效上限。`PUT /usage/storage-config` 支持单独修改任一项。
- `GET /usage/prices` 返回分档目录、计费规则、版本和自定义 `models`。`PUT /usage/billing` 只更新规则。`PATCH /usage/prices` 按模型合并。首次导入可带 `If-None-Match: *`，已有自定义项时返回 412。
- `GET /usage/auths?auth_index=...&include_cost=true` 按指定凭证批量查累计金额。省略时间范围。`cost.amount_micros` 单位为百万分之一美元。`status` 为 `complete`、`partial` 或 `unavailable`。无统计时省略 `cost`。
- 含汇总的管理导出使用版本 2，导入同时接受旧格式。汇总时间重叠且无法判定重复时返回 `409 usage_archive_overlap`，保持原数据。

## 来源地址

在「配置面板 → 网络与路由 → 压缩与连接限制 → 可信反向代理」点击「检查当前来源」，核对直连地址、收到的转发头和最终采用的客户端 IP。此检查只反映当前管理请求。业务请求可能经过不同入口。

自建反向代理时，如果客户端 IP 一直是容器网关地址，先确认 CPA 的监听端口只允许受控入口访问。以客户端直连的单层 Nginx 为例，入口应使用 `$remote_addr` 覆盖 `X-Forwarded-For` 和 `X-Real-IP`。前面还有 CDN 时，先在入口按 CDN 的可信来源还原访问者地址。

确认直连地址只代表受控代理后，将它加入配置文件顶层的 `trusted-proxies`，例如 `trusted-proxies: ["192.0.2.8"]`。请替换成实际直连地址，避免信任整个内网。重启 CPA 后重新检查，并用一条新请求核对使用统计。旧记录保留采集时的地址。仅保存在内存中的历史如需保留，请在重启前导出。

Zeabur 容器在未填写 `trusted-proxies`、平台标识齐全且能识别唯一受控入口网关时，从该入口的 `X-Forwarded-For` 取得客户端地址。识别条件不满足时使用直连地址。手动列表优先，显式 `[]` 关闭自动识别。

## 修改代码时从哪里开始

在仓库根目录运行 `go run ./tools/structure` 查看较大的文件和函数。开发分支上运行 `go run ./tools/structure --base main` 只检查相对本地基线新增或变大的条目。文件达到 1,000 行、函数达到 300 行或分支分数达到 80 时检查会失败。函数达到 200 行时，分支分数的检查线降至 40。分支分数用于安排审查顺序，拆分时先找清晰的状态归属和生命周期。测试和生成文件不计入。命令仅读取源码和本地 Git 对象。

| 变更 | 实现与回归 |
| --- | --- |
| 请求明细查询 | [请求头和目录](../internal/api/handlers/management/usage_search.go) · [调用方候选](../internal/api/handlers/management/usage_callers.go) · [匹配与并发扫描](../internal/usage/query_search.go) · [翻页](../internal/usage/query_search_page.go) |
| Codex 流式请求 | [HTTP 请求准备](../internal/runtime/executor/codex_http_preparation.go) · [HTTP 流](../internal/runtime/executor/codex_http_stream.go) · [WebSocket 连接](../internal/runtime/executor/codex_websocket_connection.go) · [事件循环](../internal/runtime/executor/codex_websocket_stream.go) |
| WebSocket 轮次与中断 | [控制帧](../sdk/api/handlers/openai/responses_websocket_control.go) · [上游状态](../sdk/cliproxy/executor/websocket_control.go) · [控制帧交付测试](../sdk/api/handlers/openai/responses_control_delivery_test.go) |
| 增加管理路由或能力标记 | [管理路由](../internal/api/server_management.go) · [能力摘要](../internal/api/handlers/management/config_basic.go) · [路由与文档校验](../internal/api/management_tasks_contract_test.go) |
| 配置加载、保存与热更新 | [加载](../internal/config/config_load.go) · [路由字段](../internal/config/config_routing.go) · [保存](../internal/config/config_save.go) · [合并 YAML](../internal/config/config_yaml_merge.go) · [服务重载](../sdk/cliproxy/service_reload.go) |
| 凭证列表与渠道更新 | [文件查找](../internal/api/handlers/management/auth_files_lookup.go) · [文件摘要](../internal/api/handlers/management/auth_files_summary.go) · [渠道配置](../internal/api/handlers/management/provider_credentials.go) |
| 服务档位解释和实际出站 | [预览](../internal/api/handlers/management/service_tier_preview.go) · [作用范围与优先级](../sdk/cliproxy/auth/service_tier.go) · [最终档位选择](../internal/runtime/executor/helps/service_tier_policy.go) |
| 统计与排队 | [管理端快照](../internal/api/handlers/management/traffic.go) · [增量统计](../internal/admission/traffic.go) · [排队](../internal/admission/queue.go) · [历史落盘](../internal/usage/persistence.go) |
| 后台任务 | [任务摘要](../internal/api/handlers/management/management_tasks.go) · [管理错误](../internal/api/handlers/management/request_error.go) · [任务测试](../internal/api/handlers/management/management_tasks_test.go) |
| 选号、执行、重试和收尾 | [选号](../sdk/cliproxy/auth/conductor_selection.go) · [执行](../sdk/cliproxy/auth/conductor_execution.go) · [重试](../sdk/cliproxy/auth/conductor_retry.go) · [流式](../sdk/cliproxy/auth/conductor_stream.go) · [结果处理](../sdk/cliproxy/auth/conductor_result.go) |
| 服务启动与模型同步 | [生命周期](../sdk/cliproxy/service_lifecycle.go) · [模型同步](../sdk/cliproxy/service_model_sync.go) · [凭证刷新](../sdk/cliproxy/auth/conductor_refresh.go) |

新增可调用操作时同步检查路由、实例角色、能力标记、OpenAPI、中文示例和客户端旧版回退。以下用例只依赖测试配置。

```sh
go test ./internal/api ./internal/api/handlers/management -run 'Test(Management.*DocumentedRoutes|ServiceTier|Traffic)'
go test ./internal/config ./internal/admission ./internal/runtime/executor/helps ./sdk/cliproxy/auth
```
