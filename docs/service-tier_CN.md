# 服务档位预览

用 `POST /v0/management/routing/service-tier-preview` 查看一次假设的上游请求会命中哪层策略，以及预计发出的 `service_tier`。接口只读已发布的配置和已加载的文件凭证，不发上游请求，不选择账号、不建池、不绑定、不保存。它不检查账号可用性、模型权限或上游是否会兑现档位。

**适用范围**为经过服务档位策略的 Codex Responses 请求（HTTP、流式、WebSocket 和 compact）及 OpenAI 兼容渠道的常规对话请求。Codex 原生搜索 `/v1/alpha/search`、原生图片生成和编辑 `/v1/images/generations`、`/v1/images/edits` 及 Live 等专用路径不适用。预览没有协议参数，单凭模型名无法判断实际走哪条路径。即使返回了 `forced`，也不能据此判断这些专用路径的出站档位。

机器可读的参数和响应示例见 [只读管理接口定义](management-inspection.openapi.yaml)。

## 查找凭证

下文的管理 API 路径均相对于 `/v0/management`。如设置了管理访问前缀，请放在该路径之前。沿用管理端鉴权，请求体使用 `Content-Type: application/json`。

| 读取接口 | 参数与返回值 |
| --- | --- |
| `GET /config` | 代理实例的 `service-tier-preview-supported` 为 `true` 时可预览。`service-tier-policy-supported` 仅表示可配置策略。仅运行求解器的实例（`runtime-role=sentinel-solver`）没有此预览路由 |
| `GET /auth-files?source=file` | 从 `files[]` 中选择已加载的 Codex 文件凭证，取 `name`。排除 `runtime_only=true` 的记录 |
| `GET /auth-files?source=api&include_config=true` | 从配置凭证的 `files[].config_ref.id` 取 `config_id`，不要用运行时的 `id` 或 `auth_index` 代替 |
| `GET /provider-credentials/{id}` | 将 ID 作为单个路径段编码。若 `is_parent=true`，从 `keys[].id` 选一个子 Key。子 Key 的 `parent_id` 指向父渠道 |

## 预览参数

`POST /routing/service-tier-preview` 接收不超过 8 KiB 的 JSON 对象。只传下表字段，无需发送密钥、令牌或原始业务请求。除 `service_tier` 外，所有字段必须是只出现一次的字符串，不能包含空字符、回车或换行。

| 字段 | 要求 | 填写方式 |
| --- | --- | --- |
| `name` | 与 `config_id` 二选一 | 已加载的 Codex 凭证文件名，含 `.json` 后缀 |
| `config_id` | 与 `name` 二选一 | Codex 或 OpenAI 兼容渠道的 `credential-id`。原样传入，首尾空格参与匹配。最长 256 字节，不能全为空白或含正反斜杠 |
| `model` | 必填 | 别名解析后的实际上游模型 ID，匹配 `service-tier-models` |
| `requested_model` | 可选 | 路由确定的公开模型名，匹配 Codex 的 `service-tier-rules`。省略、空字符串、`auto` 和 `auto(high)` 都表示公开名尚未确定 |
| `service_tier` | 可选 | 客户端请求的档位。模拟未传时省略整个字段。`null` 表示已传入无效值 |

两个模型字段都区分大小写，要求精确名称，不接受通配符。先去掉末尾的推理后缀，再检查基础名称的 256 字节上限。例如 `gpt-5(high)` 按 `gpt-5` 判断。接口不推断别名映射，若一个公开名可能走多个上游模型，请分别预览。

客户端使用 `auto` 选模型时，真实请求会先解析出具体的公开名。预览不进行这一步。如果各条规则和未匹配时的处理结果一致，预览仍会给出确定档位。结果有分歧时，填入解析后的 `requested_model` 再查。这里的模型名 `auto` 与档位值 `service_tier: "auto"` 分别处理。

例如，查看文件账号使用公开名 `assistant` 并请求 Fast 的结果。

```json
{"name":"example.json","model":"gpt-5","requested_model":"assistant","service_tier":"fast"}
```

查看渠道内某个 Key 在客户端未传档位时的结果。

```json
{"config_id":"example-child","model":"gpt-5"}
```

## 怎样看结果

假设第二个请求的 Key 继承了父渠道的优先级 3，父渠道为 `gpt-5` 单独设置了标准档，响应如下。

```json
{
  "priority": 3,
  "layers": [
    {"source":"model","policy":"inherit","selected":false},
    {"source":"credential","policy":"inherit","selected":false},
    {"source":"channel-model","policy":"force-standard","selected":true},
    {"source":"channel","policy":"default-fast","selected":false},
    {"source":"priority","policy":"force-fast","selected":false},
    {"source":"global","policy":"inherit","selected":false}
  ],
  "source": "channel-model",
  "policy": "force-standard",
  "outbound_status": "set",
  "outbound_tier": "default",
  "reason": "forced"
}
```

`priority` 是本次判断使用的凭证优先级。子 Key 可以继承父渠道的值，显式设置的 0 也有效。`layers` 从上到下列出适用的策略，首个非 `inherit` 的策略生效，标记为 `selected: true`。顶层的 `source` 和 `policy` 对应这一层。

| 来源 | 判断范围 |
| --- | --- |
| `model` | 当前凭证对实际上游模型的单独设置 |
| `credential` | 当前文件凭证、单 Key 或独立渠道的默认策略 |
| `channel-model` | 父渠道对实际上游模型的单独设置，仅子 Key 有此层 |
| `channel` | 父渠道的默认策略，仅子 Key 有此层 |
| `priority` | `routing.priority-overrides` 中对应优先级的策略 |
| `global` | `routing.service-tier-policy` |

命中显式策略后，以该策略决定最终档位，优先于旧版 `codex.allow-client-service-tier` 和管理员 Payload 规则。只有各层均为 `inherit` 时才沿用旧流程。

`force-fast` 固定发送 `priority`，`force-standard` 固定发送 `default`。`allow-client` 采用允许的客户端值，未传时省略字段。`default-fast` 只在客户端未传时补上 `priority`。无效值、`null`、重复字段和被规则过滤的值都属于已传，不能触发默认加速。

客户端可传 `priority`、`ultrafast`、`flex`、`auto` 或 `default`，`fast` 会转为 `priority`。Codex 按公开名优先匹配精确规则，再匹配 `*`。命中规则时始终允许 `default`，其他值需在允许列表内。没有匹配规则时，接受前述有效值。规则的 `default` 供客户端选择器使用，不会替客户端补发档位。OpenAI 兼容渠道不使用 Codex 的公开名规则。

## 预计发出的档位

| `outbound_status` | `reason` | 含义 |
| --- | --- | --- |
| `set` | `forced` | 策略强制指定 |
| `set` | `client` | 采用客户端值 |
| `set` | `default-fast` | 未传档位，采用默认 Fast |
| `omit` | `client-omitted` | 未传档位，省略字段 |
| `omit` | `client-filtered` | 客户端值无效或不在允许列表内，省略字段 |
| `unknown` | `requested-model-required` | 不同公开名的规则会得出不同结果，请补充 `requested_model` |
| `unknown` | `legacy-payload` | 全部继承，沿用原有客户端控制和 Payload 处理流程，Payload 规则可能改写或移除档位 |

只有 `set` 返回 `outbound_tier`。`omit` 表示预计不发送 `service_tier` 字段，与显式发送 `default` 有区别。`unknown` 另附 `message` 说明原因。全部继承时，顶层 `source` 和 `policy` 均为 `inherit`，各层均未选中，不能从客户端值推断最终档位。

预览按传入的客户端字段模拟一次请求。若来源协议用其他字段表达档位，请将其等效值填入 `service_tier`。重试更换账号、模型或配置更新后，结果可能变化。

### 公开名未确定的例子

假设某个 Codex Key 使用 `allow-client`，公开名 `assistant` 允许 `priority`，通配规则只允许 `flex`。请求如下。

```json
{"config_id":"example-codex","model":"gpt-5","requested_model":"auto","service_tier":"fast"}
```

HTTP 200 的响应节选如下。脚本应检查 `outbound_status` 和 `reason`，不要将缺少 `outbound_tier` 一律当作省略档位。

```json
{
  "outbound_status": "unknown",
  "reason": "requested-model-required",
  "message": "Provide the resolved public model in requested_model to check the client tier."
}
```

如果路由已把 `auto` 解析成 `assistant`，将 `requested_model` 改为 `assistant`，就会得到 `set` 和 `priority`。如果解析成仅匹配通配规则的另一个公开名，就会得到 `omit` 和 `client-filtered`。

## 预览错误示例

预览处理器返回 `code`、`message`、`retryable` 和兼容字段 `error`。调用方根据 `code` 判断原因。仅当配置或凭证管理器暂不可用时，可稍后重试这次只读查询。管理鉴权和启动保护仍使用各自的错误格式。

```json
{"code":"tier_preview_key_required","message":"provide the config_id of one key in this channel","error":"provide the config_id of one key in this channel","retryable":false}
```

下表展示错误码和处理方法。凭证名称和 ID 均为虚构值。

| HTTP | 示例请求或条件 | 错误码与处理 |
| --- | --- | --- |
| 400 | `{"name":"demo.json","config_id":"key","model":"gpt-5"}` | `tier_preview_invalid_target`，仅保留一种凭证标识 |
| 400 | `{"config_id":"parent","model":"gpt-5"}`，该渠道包含子 Key | `tier_preview_key_required`，改用 `keys[].id` |
| 400 | `{"config_id":"bad/id","model":"gpt-5"}` | `tier_preview_invalid_id`，检查 ID 的长度和字符 |
| 400 | `{"config_id":"key","model":"gpt-*"}` | `tier_preview_invalid_model`，填入具体模型名 |
| 400 | 请求体超过 8 KiB、含未知字段，或 `model` 重复出现、类型错误 | `tier_preview_invalid_request`，检查请求体 |
| 400 | 文件名无效，或凭证类型不支持 | `tier_preview_invalid_name` 或 `tier_preview_unsupported_provider`，核对凭证类型和名称 |
| 404 | `{"config_id":"missing","model":"gpt-5"}` | `tier_preview_channel_not_found`，重新读取配置凭证 ID，保留原始空格 |
| 404 | `{"name":"missing.json","model":"gpt-5"}` | `tier_preview_file_not_found`，检查文件名和加载状态 |
| 503 | 配置或文件凭证管理器暂不可用 | `tier_preview_config_unavailable` 或 `tier_preview_manager_unavailable`，检查服务状态 |

## 管理端修改策略

下表中的 PATCH 和 PUT 会保存配置。仅查看结果时只需调用预览。配置字段用连字符，预览输入的 `service_tier` 用下划线。

| 接口 | 参数与示例 |
| --- | --- |
| `PATCH /auth-files/fields` | 单个 Codex 文件使用 `{"name":"demo.json","service-tier-policy":"allow-client","service-tier-models":{"gpt-5":"force-standard"}}`。批量请求使用 `{"names":["a.json","b.json"],"fields":{"service-tier-policy":null}}` |
| `PATCH /provider-credentials/{id}` | 先从同一路径 GET 读取当前 `revision`，再传 `{"revision":"示例版本","values":{"service-tier-policy":"default-fast"}}`。使用父渠道 ID 修改父层，使用子 Key ID 修改凭证层 |
| `GET /routing/priority-overrides` | 读取 `priority-overrides` 和能力标志 `features.service_tier_policy` |
| `PUT /routing/priority-overrides` 或 `PATCH /routing/priority-overrides` | `value` 是完整替换列表。例如仅保留一条规则时传 `{"value":[{"priority":3,"service-tier-policy":"force-fast"}]}`。修改已有规则时应保留其他优先级和同层的其他字段 |

文件和渠道的 `service-tier-models` 会整体替换，键为实际上游模型 ID，值须为显式策略。省略某字段会保留原设置，传 `null` 清除该字段的覆盖。全局策略和公开模型规则分别位于配置的 `routing.service-tier-policy` 和 `codex.service-tier-rules`。

修改渠道凭证时，缺少 `revision` 返回 HTTP 400 和 `{"error":"revision is required"}`。版本过期返回 HTTP 409 和 `{"error":"configuration changed; refresh before saving"}`。配置写入若携带已过期的 `If-Match`，返回 HTTP 412 和 `{"error":"precondition_failed"}`。请重新读取配置并核对变更后再保存。

## SDK 配置快照

管理端发布的配置快照已建立凭证 ID 索引。直接用 Go SDK 手动构造配置并调用 `auth.ExplainServiceTierPolicy` 时，应在所有凭证及子 Key 准备完成后、发布共享配置前调用 `cfg.IndexAPICredentials()`，或使用 `config.Clone` 返回的已建索引快照。`Manager.SetConfig` 会单独编译出站路由策略，不能替代解释函数所需的索引。配置发布后保持只读。
