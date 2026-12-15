# 在请求明细中核对持续工作

打开「使用统计 → 请求明细」。先勾选「持续工作协议」「实际出站工作模式」「持续工作状态」。排查规则或续期时，再加上客户端、响应、截止时间和续期列。点开一条记录可对照同一次尝试的请求、出站及上游回报。使用统计开启即可，无需打开请求写盘或临时抓取。

## 两种协议

| 路径 | 要核对的证据 | 能说明什么 |
| --- | --- | --- |
| Codex 原生 | 实际出站的 `reasoning.effort` 或有效 `configuration_update` 为 `disabled` | 官方 Codex 把本地的 Persistent 转成这个值。若上游同样回报该值，双方参数一致。客户端还负责时间预算和指令 |
| 公开 Responses | `reasoning.experimental.persistent.deadline` 为 `24h`，工具含 `{"type":"clock"}` | 发出了公开持续推理设置。`output` 中明确的 `reasoning_deadline` 才能确认上游报告的截止时间 |

`disabled` 只在具备 Codex 语义的路径中按原生协议解读。其他提供者可以用它表示关闭推理。兼容客户端直接使用 `effort: persistent` 时，单独显示这种显式写法。模型名、HTTP 200、时钟调用、`current_time_reminder` 和一段时间很长的输出都不足以证明已启用。

[Codex 的推理档位转换](https://github.com/openai/codex/blob/6b5312b8cd19a173a6f71934ff5086ce015c3f94/codex-rs/protocol/src/openai_models/reasoning_effort.rs#L36-L37)和[会话内更新](https://github.com/openai/codex/blob/6b5312b8cd19a173a6f71934ff5086ce015c3f94/codex-rs/core/src/session/reasoning_effort.rs#L156-L177)定义了客户端发送的值。[时间提醒](https://github.com/openai/codex/blob/6b5312b8cd19a173a6f71934ff5086ce015c3f94/codex-rs/core/src/session/time_reminder.rs#L162-L175)使用模型提供的[预算字段](https://github.com/openai/codex/blob/6b5312b8cd19a173a6f71934ff5086ce015c3f94/codex-rs/protocol/src/openai_models.rs#L636-L690)。当前内置 `gpt-6.3-astra` 目录声明 `budget_seconds=86400`、`refresh_interval_seconds=43200`，这是给客户端使用的时长。CPA 不将其换算为上游确认的截止时间。

[公开 Responses 指南](https://developers.openai.com/api/docs/guides/persistent-reasoning)要求按该协议提供时钟和期限。不要同时指定一个固定推理强度。续期时在工具结果后添加带新期限的 `configuration_update`。仅在顶层重复同一设置不能证明续期。

## 如何读状态

| 状态 | 解读 |
| --- | --- |
| 仅见请求、无法确认 | 旧版记录只有请求侧迹象，或当前缺少可靠发送或响应证据。不能据此认定失败 |
| 已发送 | 有最终出站参数和传输证据，尚未看到匹配的上游回报 |
| 参数回显 | 上游给出了持续工作信息，当前缺少足以匹配出站协议的证据 |
| 响应参数一致 | 上游回显的工作模式与出站一致，包括原生 `disabled`。回显不能单独证明后台实际运行时长 |
| 上游已确认 | 收到有效 `reasoning_deadline` 及明确的激活原因。压缩后重复返回相同截止时间仍是原期限 |
| 沿用前次截止时间 | 相同有效链条明确引用已有响应，尚未到期，本次未提供替代证据 |
| 上游已确认新回合、已确认续期 | `turn_start` 指新回合，`updated` 指上游回报续期。相同响应链上截止时间未改变时，不据此多算 24 小时 |
| 已到时限 | 上游明确给出 `reasoning_deadline_exceeded`。保留已返回内容及未完成原因 |
| 响应参数不一致或变更提示 | 检查固定强度、模型后缀、会话内更新、Payload 强制覆盖、时钟缺失及续期指令是否被改写 |

## 转发与证据边界

- 原生支持会话内切换时保留更新顺序。需要兼容处理时，按能力处理最近有效强度并保留独立的续期内容。显式管理策略仍可改写出站参数。动态推理、Ultra 和持续工作按模型及当前路由能力分别处理。仅凭解析后的固定档位无法反推出客户端是否点选过 Ultra。
- 公开 Responses 参数和存储式父响应由能够承载它们的接口处理。OpenAI 兼容渠道需要支持 `/responses`。拒绝时保留真实错误，不再发送一份丢失控制参数的 Chat 请求。
- Codex API Key 的 HTTP 请求只有客户端明确同意存储时才保留相应的存储请求，仍服从管理员的 Payload 政策。ChatGPT OAuth 的无状态 HTTP 链路需要重放历史。只有父响应和增量工具结果、缺少必要历史的公开持续请求，会得到 `previous_response_not_found`。WebSocket 里的连接专属续接不能转到另一个连接上重发。
- `compact` 负责压缩。压缩返回成功不表明发生续期。SSE 和 WebSocket 在既有事件处理处读取证据，不进行额外上游探测。
- HTTP 和 SSE 的延续判断绑定客户端、会话、凭证、模型、上游地址及授权范围，还要求有效的父响应。每个执行器最多保留 1,024 个响应关联和 1,024 个普通响应去重标记。WebSocket 每条连接最多跟踪 128 个关联。只保留判断所需的元数据，不为本功能保存对话正文。新用户回合、冲突、过期、缓存淘汰和服务重启后均需要重新确认。
- 统计明细中的 `persistent` 包含 `client`、`outbound`、`response`、`sent` 及两侧的时钟、续期标志。结合 `execution` 的强度、`deadline_at`、`deadline_reason` 与 `incomplete_reason` 解读。旧数据缺少原始字段时保留未知，不依据客户端本地倒计时补写历史。

## 实现参考

[上游 CPA 的兼容折叠](https://github.com/router-for-me/CLIProxyAPI/blob/466d4c96b57575601b078317a09e5ee12a142f54/internal/thinking/configuration_update.go#L108-L144)和[模型目录过滤](https://github.com/router-for-me/CLIProxyAPI/blob/466d4c96b57575601b078317a09e5ee12a142f54/internal/client/codex/models/models.go#L1153-L1163)处理了部分场景。本项目另外区分请求与上游证据，并保留独立的期限更新。[请求转换测试](../internal/runtime/executor/codex_work_modes_test.go)、[响应链测试](../internal/runtime/executor/helps/usage_deadline_links_test.go)和[本地采集基准](../internal/runtime/executor/helps/usage_persistent_benchmark_test.go)覆盖这些行为。
