# Responses WebSocket 的增量、换号与恢复

在「凭证管理」编辑 Codex 凭证，按需启用 Websockets。使用自定义 Codex 客户端提供商时，请在提供商配置中核对 `wire_api = "responses"` 和 `supports_websockets = true`。反向代理要支持 `GET /v1/responses` 的连接升级。客户端与 CPA、CPA 与上游分别协商连接。普通 HTTP 请求仍使用原有传输方式。

打开「使用统计 → 请求明细 → 更多筛选」选择「WebSocket 请求」或「WS 恢复记录」。单击一行查看「传输与 WebSocket」。也可以在显示列里勾选客户端协议、上游协议、WS 传输方式、上游 WS 连接和 WS 恢复。这些观测需要正常启用使用统计，无需开启请求日志或抓取。

## 怎么判断一轮是否完成

`streaming.trust-upstream-sse` 默认关闭，通常保留默认即可。只在 HTTP 上游能够稳定返回完整 SSE、无需补全 `response.completed` 中的输出时开启。此开关不会启用或关闭 WebSocket，也不会改变 WebSocket 的增量续接。

HTTP 200 表示响应头已发出。上游完成后，CPA 还要把终态写给客户端。HTTP 要求写出并刷新对应帧，WebSocket 要求终态消息写入成功。这是服务端可观测的交付结果，客户端应用仍需自行消费事件。

- WebSocket 在未收到终态时关闭，可能返回 408。HTTP 首包已发送后发生错误，客户端应同时检查流中的错误事件。
- 如果上游已结算，但 CPA 检测到终态丢失、短写或刷新失败，Usage 主记录会标记失败，`failure_stage` 为 `delivery`，保留上游用量和执行状态。信任模式下不向透传内容追加伪造的完成事件。
- 同一连接上，不同轮次分别确认。损坏的上游 WebSocket 消息会使当前上游连接失效，避免迟到的终态被下一轮接收。

## 中断和追加消息

`response.interrupt` 使用正在处理的 `response_id`。同一连接上，重复中断或刚结束的响应收到迟到中断时，CPA 会忽略这次重复操作。原来的终态已经表明本轮结束。每条客户端连接最多记住最近 8 个已交付的终态 ID，包含本地预热响应。迟到的中断不会取消后续请求。未知、缺失、已淘汰或来自其他连接的 ID 仍会收到 400 和 `no matching active response on this connection`。

开启追加指令功能时，如果上游已正常结束、客户端还没收到结束事件，针对该响应的 `response.steer` 可以在终态成功送达后衔接。CPA 会复核 `previous_response_id`、原连接、授权和限额。失败、不完整或 ID 不匹配的终态不能触发这条衔接路径。已经写入上游的控制帧不会再次发送。

追加消息被接纳后，如果上游重放已确认交付的父响应终态，CPA 会忽略这条重复事件。后续响应单独结算用量。无关的创建事件和过期的回执不会清掉本次控制帧的 `event_id`。

排查时先对照同一连接的 `response.created`、终态和控制帧 ID，再看服务端的错误事件及其 `event_id`。若有重新连接，旧连接中的响应不能直接在新连接上中断。

## 哪些情况会重发

| 事件 | 处理 |
| --- | --- |
| 上一轮成功，凭证、会话及上游连接仍可用 | 优先复用连接，携带上一次成功的 `previous_response_id` 和本轮新增输入。 |
| 上一轮成功，当前请求需要换凭证或转 HTTP | 仅当引用匹配、上一轮请求完整且可重建时，合并输入、输出和本轮增量，移除旧 ID 后发送。 |
| 已有多轮增量，缺少完整历史或引用已失效 | 返回 `previous_response_not_found`。客户端应移除旧 ID，带完整历史重新发送。 |
| 完整请求在提交输出前被上游明确拒绝 | 可在原请求的重试预算内选择其他凭证。指定凭证、严格绑定、请求体已释放、已提交或不可重试时仍遵守原有限制。 |
| 增量请求收到额度或过载拒绝，有其他可用凭证，尚未输出实质内容 | 允许恢复的会话收到关闭码 `1012`。客户端应重连并重发完整输入。调度会重新检查实时容量。 |
| 无其他可用凭证 | 返回实际错误及可用的等待提示。明确的上游过载会在错误帧后发送 `1013`。本地冷却码仍由原有配置决定。 |
| 已经输出内容、工具调用，或写失败时无法确定是否送达 | CPA 不自动重复提交。对有副作用的工具，请先核对执行结果。 |
| Codex 普通上游连接意外丢失 | 允许保留下游连接，拒绝已过期的排队输入。后续完整请求可以重建连接。开启 response steering 的连接继续遵守原有绑定。 |

每条下游连接按线程、会话和请求类型隔离历史。每个作用域仅保留最近一次成功请求与输出及最多 32 个较早的响应 ID。换凭证、重连、切模型或改变可继承指令会使相关旧引用失效。早期分支无法可靠复原时要求重发。不会为每个响应 ID 再保存一份会话正文。

重发完整输入可能增加首字延迟和计费输入量。客户端还应保留已经执行过的工具及对应结果，避免重复执行。恢复到另一凭证后，从其新响应 ID 开始后续增量。

## 工具调用的保留范围

同一处理器内，重叠连接可以按原会话范围复用已经提交的调用和结果。最后一个连接释放引用时移除对应状态。不同服务即使使用相同的会话 ID，也各自管理工具记录。连接中断或失败时，尚未提交的临时配对不会覆盖已有结果。

调用和结果各最多保留 256 项，同一配对缓存内的内容与索引键合计受 64 MiB 预算约束。单轮暂存和已提交记录各自计量，多会话连接还会释放较早的引用。上限约束的是工具回放数据，连接缓冲、完整历史和其他活动会话仍有独立开销。超大结果按原请求转发，无法保留时不会用同一调用 ID 的旧结果补齐。客户端仍需保存后续执行所需的历史。参见[配对状态](../sdk/api/handlers/openai/responses_tool_memory.go)。

## 管理接口

`GET /v0/management/usage/details` 返回 `websocket_filters_supported: true` 时，可使用 `execution_filter=websocket` 或 `execution_filter=ws_recovery`。后者匹配恢复事件及需要补发历史的记录。查询在服务端分页前应用，沿用现有会话、时间、模型、凭证和分页快照条件。

单条记录的 `execution` 增加可选字段。字段缺失表示未观测到，旧记录不会根据延迟或重试次数推断传输方式。

| 字段 | 取值 |
| --- | --- |
| `client_transport`、`upstream_transport` | `http`、`websocket`。原有顶层 `upstream_transport` 保留 SSE 等更细粒度信息。 |
| `ws_transfer` | `full` 全量，`incremental` 增量，`replay` 由 CPA 补全，`replay_required` 需客户端重发。 |
| `ws_connection` | `new` 本次新建，`reused` 复用上游连接。 |
| `ws_recovery` | `switched` 换凭证，`reconnected` 上游重连，`fallback` 降级 HTTP，`replay_requested` 已要求客户端重发。 |

客户端重连后的新请求单独统计。仅凭上一条的重发提示不能证明下一条已成功恢复。若请求在本地校验阶段被拒绝且没有进入 Usage 统计，不会虚构上游调用。诊断字段均为有限枚举，不包含凭证、会话正文或响应 ID。

参考 [OpenAI WebSocket 模式](https://developers.openai.com/api/docs/guides/websocket-mode)、[上游完整请求换号](https://github.com/router-for-me/CLIProxyAPI/commit/a8c9c8a4a4d7997d086c9f496a20ae417f99f4a0)、[上游过载恢复](https://github.com/router-for-me/CLIProxyAPI/commit/df35c451a0fcbd679712dca3d3396cb4f7921745)和[上游连接丢失处理](https://github.com/router-for-me/CLIProxyAPI/commit/f73e66ac2a0d783c829e7c4fc2683206376a5fd4)。
