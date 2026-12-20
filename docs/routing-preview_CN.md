# 路由预览与凭证调整

在管理控制台打开「路由编排」，选择提供商、模型和连接方式。展开「请求条件」选择客户端 Key。启用会话粘性后还可选择绑定会话。点击候选数查看凭证。修改优先级或权重后，核对调整前后的候选，再确认保存。

[OpenAPI 3.1 定义](routing-preview.openapi.yaml)可供脚本和智能体导入。下文路径相对 `/v0/management`。配置了 `remote-management.access-path` 时，在管理路径前加上该前缀。请求使用 `Authorization: Bearer <管理密钥>` 或 `X-Management-Key`。

## 选用接口

| 需要 | 方法和路径 | 结果 |
| --- | --- | --- |
| 只看某个提供商和模型的容量 | `GET /routing/diagnostics?provider=codex&model=example-mini` | `routing.priorities[]` 和执行、选择计数 |
| 看候选、分页或对照草稿 | `POST /routing/diagnostics` | 新请求的预览或快照中的一页 |
| 查可用绑定 | `GET /routing/session-bindings?page=1&page_size=12` | 当前实例的会话句柄和到期时间 |
| 写入已核对的调整 | `PATCH /routing/credentials` | 一次渠道配置保存或逐文件结果 |

原有 GET 要求 `provider` 和 `model` 均非空。`ready_before_request_limit` 是通用请求窗口和并发筛选前的就绪数。先扣除 `request_limited`，再扣除 `concurrency_limited`，得到 `eligible_now`。省略的并发计数按 0 读。`request_and_concurrency_limited` 已计入 `request_limited`。`request_capacity` 的槽位只统计有限额的就绪凭证，`null` 表示没有对应的有限容量或重置时间。`request_execution_metrics` 和 `selection_metrics` 是累计值，范围超出当前查询。

使用新预览与写入前，确认 `GET /config` 返回 `"routing-board-supported": true`。缺少该标志时只使用服务已有的 GET。记录认证响应头 `X-CPA-SERVER-ID`，后续预览、翻页和写入均用 `X-CPA-Expected-Server-ID` 回传。`GET /server/server-id` 可核对 `server-id` 与 `persistent`。每个登录会话单独保管返回的句柄、版本和草稿。

## 读取候选

POST 和 PATCH 均使用 `Content-Type: application/json`，每次提交一个 JSON 对象，上限 128 KiB。示例中的 ID、版本和快照均为虚构值，调用时从同一实例的响应中取值。

先向 `POST /routing/diagnostics` 发送 `{}` 查看清单。未指定模型且绑定也没有提供模型时，跳过特定模型的匹配检查。指定 `priority` 可在同一次响应中取得该层的 `page`，包括优先级 0。

```json
{"provider":"codex","model":"example-mini","priority":3,"page":1,"page_size":25}
```

- `priorities[]` 按优先级从高到低排列，可能包含配置了覆盖规则的空层。`available` 是通过行级筛选的数量。`first_priority` 为 `null` 时没有首选层。`candidates` 是当前进入选择范围的数量。即使有可用行，客户端限额 `key_block` 或严格绑定 `strict_blocked` 也可能使候选数为 0。
- `strategy_source` 为 `global` 或 `priority`。`override` 只表示该层有覆盖规则。层上的并发上限和请求窗口是默认值，`limit_overrides` 统计生效上限或窗口不同的凭证数，省略时为 0。逐行看 `concurrency_source`、`request_source` 和 `reason`。`service_tier` 是档位策略，具体出站值另查[服务档位预览](service-tier_CN.md)。
- `rpm_60s` 统计近 60 秒开始执行的请求数，`window_used` 对应限额窗口。`retry_at_ms` 和 `earliest_retry_ms` 是已知的 Unix 毫秒时间。容量汇总包括当前受阻的行，排队数按所在层的队列读取。
- `key_id` 取 `keys[].id`。`binding` 取绑定列表中 `kind: "session"` 的 `session_id`，可用 `auth_index` 筛选绑定。`history` 仅供查看。绑定的 `provider` 为 `mixed` 时省略提供商，模型与绑定保持一致。`websocket: true` 模拟下游 WebSocket 条件。

在「会话绑定」中，可按名称、邮箱、文件名、渠道、模型、原始凭证索引或 `#会话号` 跨页搜索。页面中的十进制编号只用于识别当前绑定。重启或选择器更新后应重新查询。单条解绑用服务器返回的完整 `session_id`，它是管理操作句柄。批量解绑按唯一 `auth_index` 定位，名称只用于显示和确认。

- `GET /routing/session-bindings?search=demo&page=1&page_size=10` 先筛选再分页。可加 `auth_index` 限定账号，返回 `items`、匹配总数 `total` 和当前页的 `names`。旧服务缺少 `names` 时请只传完整 `auth_index`。
- `POST /routing/credential-options` 是只读查询。传 `{"page":1,"page_size":20,"search":"demo"}` 读取一页，或传 `{"indexes":["aabbccddeeff0011"]}` 批量补齐当前页名称。每页最多 100 项，按标识查询最多 200 项。搜索返回的 `indexes` 给出顺序。缺失或存在歧义的标识不能据名称推断归属。
- 以上接口只读本地数据，不刷新额度、不发起模型请求，也不延长会话有效期。

手动解绑使用 `POST /routing/session-bindings/unbind`，提交 `session_id` 或 `auth_index` 中的一项。`removed` 表示实际解除的有效绑定数量。解绑只作用于当前 CPA 实例。请求进行中可安全解绑，当前回答继续生成。下一轮可调度请求重新按策略选择凭证，有可能再次选中同一账号。密钥明确指定的凭证仍受该约束。

Responses WebSocket 无需为了释放旧偏好主动断开。上下文完整时 CPA 可用本地历史重放，不向新账号传递原账号的 `previous_response_id`。仅剩增量片段或原会话包含无法安全重放的实时控制时，客户端应在收到 `previous_response_not_found` 后去除旧 ID 并提交完整输入。

用对应预览返回的非空 `snapshot` 翻页。请求只带快照、优先级、分页和筛选参数。页码从 1 开始，默认每页 25 行，最多 100 行。响应只有 `snapshot` 和 `page`，客户端沿用原预览的汇总。`page.total` 为该层匹配行数，`state` 和 `search` 只筛选明细。

```json
{"snapshot":"SAMPLEPAGEHANDLE","priority":3,"page":2,"page_size":25,"state":"candidate"}
```

## 对照后保存

从 `page.items[]` 保留每行的 `auth_index`、`revision` 和 `kind`。缺少 `revision` 的行只读。`weight_editable` 为真时可改权重。权重 0 在加权轮询下排除该行。同一草稿最多 200 行，每个索引只出现一次。切换筛选条件后仍会校验被隐藏的修改。每行至少提交一个整数，`priority` 为有符号 32 位整数，`weight` 范围为 0 到 1000000。

向同一个 POST 发送原请求条件、非空 `draft` 和 `compare: true`，省略 `snapshot` 和 `priority`。草稿可混合渠道和文件。查看调整后的分页明细时，另发带 `draft` 和 `priority` 的普通预览。

```json
{
  "provider": "codex",
  "model": "example-mini",
  "compare": true,
  "draft": [{"auth_index":"0123456789abcdef","revision":"11111111111111111111111111111111","priority":6}]
}
```

响应顶层是调整后的预览，`before` 是同次计算的调整前预览。两侧共享采样时间、配置版本、客户端与绑定输入，均无 `page`，`snapshot` 均为空字符串。`before` 的 `keys`、`providers`、`models` 是空数组。复核时检查两侧的 `as_of` 是否相同、`config_etag` 是否非空且一致。草稿或条件变化后重新对照。

确认后向 `PATCH /routing/credentials` 提交同一批调整。`If-Match` 使用对照响应顶层 `config_etag` 的字符串值，保留双引号。这个[强版本](config-fields_CN.md)覆盖整个配置文件，每行仍需携带自己的 `revision`。接口允许省略版本头，自动化写入建议在缺少实例 ID 或强版本时停止。

```json
{
  "kind": "file",
  "changes": [{"auth_index":"0123456789abcdef","revision":"11111111111111111111111111111111","priority":6}]
}
```

- 每个写入请求限同一种 `kind`。服务先检查整批目标和各行版本。`api` 在一次配置保存中更新，检查 `status`、`applied` 和 `restart_required`。混合草稿先保存渠道，成功后用返回的新 `config_etag` 作为文件批次的 `If-Match`。缺少新版本时先停止并重新核对。两个批次各自生效。
- `file` 仅编辑受管理的顶层文件，按请求顺序逐项写入。HTTP 200 表示全部成功。207 表示至少一项失败，按 `items[].auth_index` 核对 `status` 和 `code`。`routing_changed` 需重读目标，`routing_write_failed` 需先核对文件状态。移除已确认成功的项，只保留待处理项。即使断线或取消，也要检查已提交的行。
- 保存后发起不带 `snapshot` 的完整预览，读取变动行的新版本。渠道写入后也刷新配置。需要再次提交时，先核对当前结果和剩余草稿。

## 失败与刷新

| 返回 | 处理 |
| --- | --- |
| 400 | 核对字段、请求大小和取值。`routing_unknown_key` 需重新选 Key。`routing_unsupported_change` 需检查该行是否支持权重。 |
| 401、403 | 检查管理密钥、远程管理与访问限制。 |
| 409 `server_id_mismatch` | 从 `error` 识别。暂停该连接，保留草稿，核对实例后重新登录。 |
| 409 `routing_snapshot_expired` 或 `routing_binding_changed` | 前者用原条件和草稿重新预览，后者重新选择或移除绑定。 |
| 409 `routing_read_only` | 从调整中移除只读目标。 |
| 409 `routing_changed`、`config_changed` 或 412 `precondition_failed` | 重读配置及目标行，核对变化后重新生成草稿和对照。 |
| 500、503、超时或结果不完整 | 读取可退避重试。写入先查当前状态，尤其是 `rollback_failed`。`retryable` 不能证明整批均未写入。 |

预览只评估一次新请求，不调用上游、不推进选择游标或预占容量。实际选择还受并发变化、重试和请求内容影响。完整预览需扫描凭证，同一管理实例串行构建。分页减少返回量，带筛选的翻页仍需扫描该层。当前快照最长保留 90 秒，每个管理实例最多缓存 4 份，合计最多 16 万行，可能提前淘汰。快照为空或要查看最新状态时，携带原条件和草稿重新查询。

## 开发索引

[接口定义](routing-preview.openapi.yaml) · [管理路由](../internal/api/server_management.go) · [GET 诊断](../internal/api/handlers/management/routing_diagnostics.go) · [分页与快照](../internal/api/handlers/management/routing_board.go) · [对照计算](../sdk/cliproxy/auth/routing_preview.go) · [候选选择](../sdk/cliproxy/auth/routing_preview_selection.go) · [批量写入](../internal/api/handlers/management/routing_board_edit.go) · [回归用例](../internal/api/handlers/management/routing_board_test.go)
