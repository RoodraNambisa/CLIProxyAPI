# 管理端限流与并发

排查等待或 429 时，先查客户端 Key，再查上游凭证。这里的限额由当前代理实例执行。Codex 的剩余额度来自上游响应，见[同步剩余额度](#同步剩余额度)。

只读接口的参数和响应示例见 [OpenAPI 定义](management-inspection.openapi.yaml)。下文路径相对于 `/v0/management`。如设置了管理访问前缀，将它放在该路径之前。沿用管理端鉴权，除完整 YAML 外，请求体使用 `Content-Type: application/json`。

## 从哪里查

| 目的 | 接口 | 看哪些字段 |
| --- | --- | --- |
| 查实例配置 | `GET /config` | 已发布的 `routing`、`api-key-groups`、`admission`，以及 `admission-supported`、`traffic-supported` |
| 查客户端 Key | `GET /api-keys`、`GET /api-key-groups` | `api-key-groups[].api-key` 对应客户端 Key。`key-ids` 将原始 Key 映射到查询 ID，批量查询只传映射值。响应含密钥，避免记录原文 |
| 查凭证 | `GET /auth-files?source=file` 或 `GET /auth-files?source=api&include_config=true` | 已加载记录的 `files[].request_limit` 给出有效限额。只用非空的 `auth_index` 查快照，不要用文件名、`id` 或档位预览的 `config_ref.id` |
| 查覆盖规则 | `GET /routing/priority-overrides`、`GET /routing/credential-options` | 前者返回 `priority-overrides`，后者的 `credentials[].id` 可用于指定凭证规则 |
| 查实时用量 | `POST /api-keys/traffic`、`POST /auth-files/traffic`、`GET /usage/traffic` | 前两项按 ID 批量读快照，最后一项看整个实例。三个接口都只读 |

凭证列表可带 `paged=true&page=1&page_size=20`。页码从 1 开始，每页默认 20 条，最多 100 条。仅当 `pagination.enabled=true` 时继续翻页。

`GET /auth-files` 和 `GET /api-keys` 已带 `traffic-supported`。需要细分能力时查 `GET /admission/options` 的 `features`，包括 `admission`、`traffic`、`credential_concurrency`、`key_rpm`、`queue`、`management_ui`。标记为 `true` 表示支持该功能，是否启用看配置。指定凭证规则另看 `GET /routing/priority-overrides` 的 `features.credential_request_limits`。

若路由返回 404 或 405，先核对前缀和实例角色。仅运行求解器的实例（`runtime-role=sentinel-solver`）没有上述流量路由。旧版缺少快照或摘要时，只显示能读到的配置和字段，缺失的用量和来源留空，不补 0，也不写回配置。

## 有效限额和来源

客户端 Key 的 `rpm-limit` 按自然分钟计数，`concurrency-limit` 限制同时占用的请求数。两者默认 0，各自表示不限。未单独配置的 Key 也使用默认值。Key 在请求获准时计一次，等待凭证、重试和流式输出期间一直占用并发名额。

凭证限额在 `routing` 下配置。`per-auth-request-limit` 默认 0，`per-auth-request-window-minutes` 默认 1，`per-auth-concurrency` 默认 0。次数或并发为 0 时，对应的通用限制关闭。请求按 UTC 固定窗口计数，例如 5 分钟窗口在每小时的第 0、5、10 分钟依次重置。内置执行器在准备阶段预留名额，本地校验未通过会释放，向上游发出后即使报错也计次。重试可能消耗多次凭证额度。

以下是 `GET /auth-files` 的脱敏示例，节选一条记录。该凭证每 5 分钟最多 20 次，同时最多 2 个请求。

```json
{
  "auth_index": "a100000000000005",
  "request_limit": {
    "priority": 5,
    "limit": 20, "window_minutes": 5, "source": "priority",
    "concurrency_limit": 2, "concurrency_source": "subscription", "concurrency_rule": 1
  }
}
```

`source` 和 `rule` 指向最后设置次数或窗口的规则。并发单独看 `concurrency_source` 和 `concurrency_rule`。上例的窗口策略来自优先级 5，并发来自该优先级的第 1 条 `subscription-overrides`。序号从 1 开始，没有对应子规则时省略。

| 来源 | 按下列顺序逐字段覆盖 |
| --- | --- |
| `global` | `routing` 下的全局值 |
| `priority` | `priority-overrides[]` 中与凭证 `priority` 相同的项 |
| `subscription` | 该优先级下 `subscription-overrides[]` 中不含指定凭证的首条匹配规则，按 `providers`、`plan-types` 筛选。只指定提供商时也匹配未知订阅类型 |
| `credential` | 同一数组中含 `credentials` 的首条匹配规则。凭证索引、完整 ID 或文件名按大小写精确匹配 |

同一规则中的筛选条件须同时满足。指定凭证的规则优先于提供商和订阅规则，即使它排在数组前面。省略字段会继承，显式写 0 可取消继承的通用次数上限或并发上限。

顺序填充（`fill-first`）优先使用正数的通用次数上限。通用上限为 0 时，旧版 `fill-first-per-auth-rpm` 若为正仍生效，摘要显示 `source=fill_first`、`window_minutes=1`。旧版限额默认 0，在该策略下与 `fill-first-range > 1` 互斥。

## 批量快照

`POST /api-keys/traffic` 和 `POST /auth-files/traffic` 都接收 `ids` 字符串数组。每批最多 200 项，每个 ID 最长 256 字节。重复项也占名额，可能重复返回。空数组返回空列表。未知 ID 会跳过，已知但空闲的对象仍返回限额。按 `items[].id` 关联，避免按数组位置拼接。以下用前面的凭证查询快照。

```json
{"ids":["a100000000000005"]}
```

响应中的 `as_of` 是采样时间。此时窗口还有 6 次，但两个并发名额都已占用，优先级 5 有 3 个请求在等。

```json
{
  "as_of": "2026-12-01T08:03:10Z",
  "items": [{
    "id": "a100000000000005", "as_of": "2026-12-01T08:03:10Z",
    "active": 2, "concurrency_limit": 2, "concurrency_source": "subscription",
    "rpm_limit": 20, "window_minutes": 5, "window_used": 14, "source": "priority",
    "rpm_60s": 6, "current_minute": 2, "completed_rpm_60s": 4,
    "queued": 3, "queue_scope": "route:5", "waiting_credentials": 0
  }]
}
```

| 要判断的问题 | 读法 |
| --- | --- |
| 次数还够吗 | `rpm_limit` 表示**整个窗口**的上限。为正时，剩余次数可按 `max(0, rpm_limit - window_used)` 估算。凭证的已用数可能含预留。Key 的窗口固定为 1 分钟 |
| 并发满了吗 | `concurrency_limit > 0` 且 `active >= concurrency_limit` 时已满。流式请求直到结束才释放名额 |
| 在哪排队 | Key 的 `queued` 是等待通过该 Key 限制的请求数，`waiting_credentials` 是已获准但还在等凭证的请求数，已计入 Key 的 `active`。凭证的 `queued` 按 `queue_scope` 汇总，同一 `route:<优先级>` 只计一次 |
| 最近有多忙 | `rpm_60s` 是最近 60 秒开始数，`current_minute` 是本自然分钟开始数，`completed_rpm_60s` 是最近 60 秒结束数，包含失败。三者都不能代替多分钟窗口的 `window_used` |

Key 快照省略 `source`、`concurrency_source` 和 `queue_scope`。凭证没有生效的次数上限时，快照仍用 `window_minutes=1` 和 `window_used` 显示本分钟开始数。

### 同步剩余额度

开启 `codex.observe-quota` 后，服务端会从实际请求的 HTTP 响应头或 WebSocket 事件更新内存中的额度。凭证页开启实时显示（`management-ui.credential-traffic`）时，每轮读取完成约 3 秒后再查询当前页。切到后台时暂停。请求量变化时，百分比可能保持原值，取决于上游是否提供了新数据。

1. 从 `GET /auth-files` 读取每条记录的 `auth_index`、`quota_observation_version`、`quota_observation_enabled` 和 `quota_observation`。版本是本次凭证实例的不透明字符串。
2. 调用 `POST /auth-files/traffic` 时，把需要同步的索引和各自的版本放入 `quota_versions`。每批最多 200 项，索引最长 256 字节，版本最长 64 字节。只传 `ids` 时沿用原流量响应。
3. 收到 `quota_unchanged: true` 时保留上次数据。收到新版本时，用同一条的开关和观测整体替换旧值。观测缺失表示当前没有可展示的数据，开关关闭时隐藏被动额度。两种标记均缺失时使用列表快照。更换服务、替换凭证或进程重启后，重新加载列表获取新版本。

```json
{"ids":["a100000000000005"],"quota_versions":{"a100000000000005":"<列表返回的版本>"}}
```

`quota_observation.pools` 最多包含 8 个额度池。各池分别使用自己的 `observed_at`，主额度取 `id=codex`。剩余百分比按 `100 - X-Codex-Primary-Used-Percent` 或 `100 - X-Codex-Secondary-Used-Percent` 计算，真实的零值照常显示。手动查询和被动观测按窗口比较，优先显示有效且较新的结果。API 渠道也可能仅提供剩余请求数或 Token 数。

## 排队设置

Key 用 `api-key-groups[].queue`，凭证用 `routing.queue`。匹配的 `routing.priority-overrides[].queue` 整组替换 `routing.queue`。排队只处理本地容量不足。Key 和凭证分别计时。凭证跨重试累计等待时长，排除上游执行时间。

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `queue.enabled` | `false` | 开启后，容量不足时允许等待 |
| `queue.max-waiting` | 0 | 每个 Key 或路由优先级的等待上限，0 时仅受进程总预算约束 |
| `queue.wait-timeout-seconds` | 0 | 0 至 86400 秒。0 表示不另设等待超时，客户端仍可取消 |
| `admission.max-queued-requests` | 1024 | 两类队列共享的请求数上限，填 0 也使用默认值 |
| `admission.max-queued-bytes` | 268435456 | 两类队列保留的请求体容量上限，默认 256 MiB，填 0 也使用默认值 |

## 实例流量和模型诊断

`GET /usage/traffic?window_minutes=30&mode=rolling&basis=admitted` 按逻辑请求统计。数据保存在当前进程，重启后重新计数。`started_at` 标明统计起点，`as_of` 标明采样时间。`active` 是已获准且尚未结束的请求数，`queued` 和 `queued_bytes` 汇总两类队列。等待凭证的请求可同时计入 `active` 和 `queued`。

- `window_minutes` 默认 30，范围 1 至 1440。默认 `mode=rolling` 时，顶层 `rpm` 为 `requests × 60 / window_seconds`。
- `mode=current_minute` 从本自然分钟开始统计，顶层 `rpm` 等于实际累计的 `requests`。此时仍校验传入的 `window_minutes`。
- `basis` 默认 `admitted`，按获准时间计数。选 `completed` 则按结束时间计数。`items[]` 最多 1200 个时间段，按 `bucket_seconds` 分段，每段含起点 `from`、不含终点 `to`，段内 `rpm` 按实际秒数折算。

若只关心某个模型，查 `GET /routing/diagnostics?provider=codex&model=gpt-5`，两个参数均必填。`routing.priorities[]` 按优先级列出通用请求窗口筛选前的 `ready_before_request_limit`、已达上限的 `request_limited` 和筛选后的 `eligible_now`。并发占用和旧版 `fill-first` 限额仍需看快照。

`request_capacity.mode` 的 `none`、`limited`、`unlimited`、`mixed` 分别表示没有就绪凭证、全部限次、全部不限次、两类都有。`configured_slots`、`remaining_slots` 和折算的 `configured_rpm` 只汇总设置了通用次数上限的就绪凭证，没有这类凭证时均为 `null`。已耗尽窗口的最早重置时间见 `earliest_request_limit_reset_at`。

## 写配置与并发冲突

| 范围 | 写法 |
| --- | --- |
| 全局凭证次数、窗口和旧版 RPM | `GET /routing/per-auth-request-limit`、`GET /routing/per-auth-request-window-minutes`、`GET /routing/fill-first-per-auth-rpm` 分别返回以路径末段命名的字段。向原路径 PUT 或 PATCH 含整数 `value` 的对象，如 `{"value":20}`。负次数归零，窗口最小 1 分钟 |
| 单个客户端 Key | `PATCH /api-key-groups` 用已配置的 `api-key` 定位，快照 ID 不适用。只传要改的字段，如 `{"api-key":"<已脱敏>","concurrency-limit":2}`。限额传 `null` 归零，`"queue":null` 重置队列。`PUT /api-key-groups` 用数组或含 `items` 数组的对象替换全部分组 |
| 优先级与凭证规则 | `PUT /routing/priority-overrides` 和 `PATCH /routing/priority-overrides` 都用 `value` 数组整体替换，空数组会清空全部规则。提交时保留其他优先级和[服务档位](service-tier_CN.md)等已有策略 |
| 全局并发、路由队列、进程预算 | 读取 `GET /config.yaml`，修改相应字段后用 `PUT /config.yaml` 发送完整 YAML 原文。上述设置没有独立写入路由 |

1. 修改字段前从 `GET /config` 取已发布配置的 `ETag`。编辑 YAML 时用 `GET /config.yaml` 返回的磁盘版本。热更新期间两者可能不同。
2. 写入时将取得的强标签连同双引号原样放入 `If-Match`。连续修改时使用上次保存返回的新标签，缺少标签就重新读取。旧版未返回标签时，无法用这个机制防止覆盖。省略该请求头仍可提交，但不会校验读取时的版本。
3. 收到 **412 `precondition_failed`** 或 **409 `config_changed`** 时，保留草稿，重新读取同一实例的配置，合并修改后再提交。前者表示版本条件不符，后者表示未带条件时服务端仍检测到配置变化。不要仅替换标签重发旧内容。若 409 来自任务提交，按[管理端异步任务](management-tasks_CN.md)处理。

## 快照查询失败

统计查询失败时，保留上次快照并标记过期。HTTP 400 需要先修正参数。HTTP 503 可退避后再查。旧服务可能只返回 `error`。例如请求 `GET /usage/traffic?basis=invalid` 会得到 HTTP 400。

```json
{"code":"traffic_invalid_query","error":"invalid traffic query","message":"invalid traffic query","retryable":false}
```

| 错误码 | 处理方式 |
| --- | --- |
| `traffic_invalid_window` | `window_minutes` 使用 1 至 1440 的整数 |
| `traffic_invalid_query` | `mode` 使用 `rolling` 或 `current_minute`，`basis` 使用 `admitted` 或 `completed` |
| `traffic_invalid_batch` | 检查 JSON 格式与 `ids` 数组，一次最多 200 项 |
| `traffic_invalid_id` | 单项最多 256 字节，使用列表返回的查询标识 |
| `traffic_unavailable` | 管理器暂不可用，稍后重新查询 |

## 其他常见错误

管理接口通常在响应顶层给出 `error`，部分错误另有 `message`。

| HTTP | 原因与处理 |
| --- | --- |
| 400 | `provide at most 200 ids` 时检查 JSON 格式、`ids` 类型和数量。`invalid traffic id` 表示单项超过 256 字节 |
| 400 | `window_minutes must be 1–1440` 需检查整数范围。`invalid traffic query` 需检查 `mode` 和 `basis` |
| 400 | `invalid routing config` 时检查重复优先级、同层规则重叠或 `fill-first` 参数冲突。Key 的次数、并发和队列参数不能为负 |
| 401 / 403 | 检查管理端鉴权与访问权限，避免误用客户端 Key 或查询 ID |
| 404 | `api key not found` 表示要修改的 Key 未配置。刷新 Key 列表后再核对 |
| 400 / 422 | 完整 YAML 解析失败为 400 `invalid_yaml`，配置校验失败为 422 `invalid_config`，详情见 `message` |
| 503 | `auth manager unavailable` 表示暂时无法读取运行时数据。保留上次快照及其采样时间 |

**业务请求的 429** 可结合快照判断。通用凭证窗口耗尽时，`error.code` 为 `auth_request_limited`，同层有 `limit`、`window_minutes`、`reset_seconds`。旧版顺序填充可能返回 `auth_rpm_limited`。凭证并发耗尽可能返回 `rate_limit_exceeded`，并发释放没有固定时间。

Key 受限时可见 `API key request rate limit exceeded` 或 `API key concurrent request limit exceeded`。队列已满和等待超时分别为 `Admission waiting queue is full`、`Admission queue wait timed out`。若响应有 `Retry-After`，按给出的秒数等待。上游也可能返回 429，仅凭状态码无法判断是哪一层受限。
