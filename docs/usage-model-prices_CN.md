# Usage 内置模型价格

截至 2026-12-15，[内置表](../internal/config/usage_default_prices.go) 收录 78 个小写模型 ID。在「使用统计 → 模型价格」中查找或覆盖。按去除首尾空白并转成小写的完整 ID 匹配，缺少价格的模型显示为未定价。

表内列出 78 个 Standard 文本价，其中 23 个有长上下文价。[加速价表](../internal/config/usage_accelerated_prices.go)有 20 个 Fast 价和 4 个 Ultrafast 价。单位为美元 / 百万 Token。三项依次为**未缓存输入、输出、缓存读取**。例如 `gpt-6.3-astra` 为 8 / 40 / 0.40。已命中的输入只按缓存读取价计算。

| 厂商 | ID 数 | 官方依据 | 主要未标价范围 |
| --- | ---: | --- | --- |
| OpenAI | 31 | [API 标准价](https://developers.openai.com/api/docs/pricing/) 和下列型号的独立价格页 | `gpt-6-chat-thinking`、`codex-auto-review`、`gpt-5.3-codex-spark`，以及未列缓存读取价的 Pro 型号 |
| Anthropic | 18 | [型号 ID](https://platform.claude.com/docs/en/about-claude/models/overview) 和 [Claude 基础价与缓存命中价](https://platform.claude.com/docs/en/about-claude/pricing) | Sonnet 3.7、Haiku 3.5 及渠道自定义后缀 |
| Google | 10 | [Gemini API](https://ai.google.dev/gemini-api/docs/pricing) 和 [Google Cloud 的 Gemini 2.5 标准价](https://cloud.google.com/vertex-ai/generative-ai/pricing) | `gemini-3-pro-preview`、`gemini-3.1-flash-lite-preview`、`latest` 别名 |
| xAI | 7 | [Grok 标准价](https://docs.grok.com/developers/pricing) 和 4.20 的 [推理版](https://docs.grok.com/developers/models/grok-4.20-0309-reasoning)、[非推理版](https://docs.grok.com/developers/models/grok-4.20-0309-non-reasoning)、[多智能体版](https://docs.grok.com/developers/models/grok-4.20-multi-agent-0309) | Grok 3 Mini、Build、Fast 等 |
| Moonshot AI | 3 | [Kimi API 计费说明](https://platform.moonshot.ai/docs/pricing/chat) 和 [官方模型价格卡](https://platform.kimi.ai/) | `kimi-k2`、`kimi-k2-thinking`、`kimi-k2.5` |
| Z.AI | 9 | [GLM 美元公开价](https://docs.z.ai/guides/overview/pricing) | 未明确映射到官方型号的渠道 ID |

[DeepSeek](https://api-docs.deepseek.com/quick_start/pricing) 单价按峰谷时段变化，当前三项固定单价无法自动区分时段，按需设置自定义价。GLM 价目表里的限时免费项目是缓存存储，缓存命中按正常读取价计算。Claude Haiku 5.5 在输入超过 10 万 Token 时使用长档。

以下 9 个 OpenAI 型号的官方页面已标记停用，保留其标准价供历史用量估算。具体价格见 [GPT-5](https://developers.openai.com/api/docs/models/gpt-5)、[5 mini](https://developers.openai.com/api/docs/models/gpt-5-mini)、[5 nano](https://developers.openai.com/api/docs/models/gpt-5-nano)、[4.1 nano](https://developers.openai.com/api/docs/models/gpt-4.1-nano)，以及 Codex [5](https://developers.openai.com/api/docs/models/gpt-5-codex)、[5.1](https://developers.openai.com/api/docs/models/gpt-5.1-codex)、[5.1 mini](https://developers.openai.com/api/docs/models/gpt-5.1-codex-mini)、[5.1 max](https://developers.openai.com/api/docs/models/gpt-5.1-codex-max)、[5.2](https://developers.openai.com/api/docs/models/gpt-5.2-codex)。

Kimi 当前计费页的公开文本未显示 K2 系列单价。`kimi-k2.6` 采用此前官方模型价格卡的 0.95 / 4 / 0.16，未向其他 K2 型号套用。

## 切换计费方式

打开「使用统计 → 模型价格 → 计费规则」。这里控制费用估算，转发参数由[服务档位策略](service-tier_CN.md)决定。

| 开关 | 默认 | 计算依据 |
| --- | --- | --- |
| 长上下文计费 | 开 | 按单次请求的输入总量选档，包含缓存命中。关闭后统一按短档计价 |
| 加速计费 | 关 | 开启后只按实际出站的 `effective_service_tier` 计费。`priority` 和 `fast` 使用 Fast，`ultrafast` 使用 Ultrafast |

每个开关独立取值。优先使用单个凭证或 API 渠道的设置，其次使用凭证当前所属的优先级，最后使用全局设置。只覆盖一项时，另一项继续从上级取值。无法核实凭证当前优先级时会跳过该级。模型价格页显示实际设置与来源。

```yaml
usage-billing:
  long-context: true
  accelerated: false
  priorities:
    "5": { accelerated: true }
  credentials:
    "aabbccddeeff0011": { long-context: false }
```

上例中，该凭证如果属于优先级 5，就按短档及实际出站速度计费。建议在界面按名称选择凭证。手写配置时使用管理端返回的 `auth_index`，不要填密钥、显示名或填充位置。

## 核算一笔请求

先选择上下文长度和速度档，再分别计算未缓存输入、命中缓存的输入和输出。每个分项是 Token 数乘以对应单价再除以 100 万。`input_tokens` 已包含缓存读取，只从中扣除一次缓存命中量。整次请求统一用选中档位，包括输出。输入和输出不能相加后选档，也不能将多条请求合计后选档。

- [GPT-6.3 Astra](https://developers.openai.com/api/docs/models/gpt-6.3-astra) 在 272,000 个输入 Token 时仍用短档，272,001 起用长档。Standard 短档 8 / 40 / 0.40，长档 16 / 60 / 0.80。Fast 对应 16 / 80 / 0.80 和 32 / 120 / 1.60。
- [Claude Haiku 5.5](https://platform.claude.com/docs/en/about-claude/pricing) 在 100,001 起用长档。[Gemini 3.1 Pro 和 2.5 Pro](https://ai.google.dev/gemini-api/docs/pricing) 在 200,001 起用长档。[Grok 对应型号](https://docs.grok.com/developers/pricing) 从 200,000 起用长档。
- [OpenAI 加速价格](https://developers.openai.com/api/docs/pricing/)按常规价收录。GPT-6.2 Astra 和 Sol 的 Ultrafast 采用常规 6 倍价。GPT-6.3 Astra 没有官方 Ultrafast 价。缺少匹配当前长度的加速价时回退到该长度的 Standard，并标记部分估算。
- 以 [Fast 请求](https://developers.openai.com/api/docs/guides/fast-mode)为例，CPA 发出 `priority`、上游回报 `default` 时，开启加速计费就按 Fast 估算。反过来按 Standard。厂商实际账单可能受降档、促销或订阅影响。

## 历史重算

保存开关、调整优先级或修改单价后，下一次查询按当前规则重算，包括保留的明细和新版归档汇总。原始请求、Token 和出站档位保持原样。快照是否跨重启恢复由 `usage-statistics-persistence-enabled` 独立控制。

- 新归档只为影响价格的组合额外保留分档计价量。旧汇总如果丢失单次长度或出站证据，只能按已知基数估算，不根据客户端意图和响应值补猜。已清空或未持久化且已重启的数据无法重建。
- 自定义模型价是固定三项单价，覆盖该 ID 的全部速度和长度，零价有效。删除自定义项恢复官方分档价。内置价格随后端更新，运行时不联网查价。
- 费用不包括缓存写入附加费、存储、Batch、Flex、工具调用、按图按秒或区域附加费。上游将缓存创建计入输入总量时，相应 Token 按普通输入估算。

## 管理接口

接口前缀为 `/v0/management`，有自定义访问路径时再加对应前缀。

| 操作 | 接口与响应 |
| --- | --- |
| 读价格、规则和版本 | `GET /usage/prices` 返回 `models`、`defaults`、`long_context_defaults`、`fast_defaults`、`ultrafast_defaults`、`defaults_as_of`、`billing` 和 `billing_revision`。长档下界 `min-input-tokens` 包含本数 |
| 保存规则 | `PUT /usage/billing` 提交最新 `billing_revision` 和完整 `billing` 对象。两个全局开关都要提供，删除的覆盖项应省略。成功返回最新价格及规则，旧版本写入返回 `409 usage_billing_changed`，请重新读取、核对后再提交 |
| 改自定义价格 | `PATCH /usage/prices` 按模型合并，`DELETE /usage/prices` 清除自定义项。两者均保留计费规则 |
| 核对汇总 | `GET /usage/costs` 的 `coverage.estimated` 与 `by_model[].estimated` 表示部分费率只能估算。`GET /usage/auths?auth_index=…&include_cost=true` 返回凭证累计消耗，`cost.status` 为 `complete`、`partial` 或 `unavailable`，`amount_micros` 是百万分之一美元 |

旧服务可能只返回固定价格。缺少规则和版本时，管理端隐藏分档开关。
