# Usage 内置模型价格

截至 2026-12-14，[内置表](../internal/config/usage_default_prices.go) 收录 78 个小写模型 ID。在「使用统计 → 模型价格」中查找或覆盖。按去除首尾空白并转成小写的完整 ID 匹配，缺少价格的模型显示为未定价。

按官方 API 普通上下文的 Standard 文本价估算，单位为美元 / 百万 Token。三项依次为**未缓存输入、输出、缓存读取**。例如 `gpt-6.3-astra` 为 8 / 40 / 0.40。已命中的输入只按缓存读取价计算。

| 厂商 | ID 数 | 官方依据 | 主要未标价范围 |
| --- | ---: | --- | --- |
| OpenAI | 31 | [API 标准价](https://developers.openai.com/api/docs/pricing/) 和下列型号的独立价格页 | `gpt-6-chat-thinking`、`codex-auto-review`、`gpt-5.3-codex-spark`，以及未列缓存读取价的 Pro 型号 |
| Anthropic | 18 | [型号 ID](https://platform.claude.com/docs/en/about-claude/models/overview) 和 [Claude 基础价与缓存命中价](https://platform.claude.com/docs/en/about-claude/pricing) | Sonnet 3.7、Haiku 3.5 及渠道自定义后缀 |
| Google | 10 | [Gemini API](https://ai.google.dev/gemini-api/docs/pricing) 和 [Google Cloud 的 Gemini 2.5 标准价](https://cloud.google.com/vertex-ai/generative-ai/pricing) | `gemini-3-pro-preview`、`gemini-3.1-flash-lite-preview`、`latest` 别名 |
| xAI | 7 | [Grok 标准价](https://docs.grok.com/developers/pricing) 和 4.20 的 [推理版](https://docs.grok.com/developers/models/grok-4.20-0309-reasoning)、[非推理版](https://docs.grok.com/developers/models/grok-4.20-0309-non-reasoning)、[多智能体版](https://docs.grok.com/developers/models/grok-4.20-multi-agent-0309) | Grok 3 Mini、Build、Fast 等 |
| Moonshot AI | 3 | [Kimi API 计费说明](https://platform.moonshot.ai/docs/pricing/chat) 和 [官方模型价格卡](https://platform.kimi.ai/) | `kimi-k2`、`kimi-k2-thinking`、`kimi-k2.5` |
| Z.AI | 9 | [GLM 美元公开价](https://docs.z.ai/guides/overview/pricing) | 未明确映射到官方型号的渠道 ID |

[DeepSeek](https://api-docs.deepseek.com/quick_start/pricing) 单价按峰谷时段变化，当前三项固定单价无法自动区分时段，按需设置自定义价。GLM 价目表里的限时免费项目是缓存存储，缓存命中按正常读取价计算。Claude Haiku 5.5 采用不超过 10 万输入 Token 的标准档。

以下 9 个 OpenAI 型号的官方页面已标记停用，保留其标准价供历史用量估算。具体价格见 [GPT-5](https://developers.openai.com/api/docs/models/gpt-5)、[5 mini](https://developers.openai.com/api/docs/models/gpt-5-mini)、[5 nano](https://developers.openai.com/api/docs/models/gpt-5-nano)、[4.1 nano](https://developers.openai.com/api/docs/models/gpt-4.1-nano)，以及 Codex [5](https://developers.openai.com/api/docs/models/gpt-5-codex)、[5.1](https://developers.openai.com/api/docs/models/gpt-5.1-codex)、[5.1 mini](https://developers.openai.com/api/docs/models/gpt-5.1-codex-mini)、[5.1 max](https://developers.openai.com/api/docs/models/gpt-5.1-codex-max)、[5.2](https://developers.openai.com/api/docs/models/gpt-5.2-codex)。

Kimi 当前计费页的公开文本未显示 K2 系列单价。`kimi-k2.6` 采用此前官方模型价格卡的 0.95 / 4 / 0.16，未向其他 K2 型号套用。

## 自定义与重算

在「模型价格」里可以带入官方价后修改。服务器只保存自定义价格。自定义零价有效，删除自定义项后恢复同名内置价格。修改价格会重算历史费用。官方表随服务端更新，运行时无需联网查价。

凭证管理里的「累计消耗」按当前价格估算。若某凭证使用了多个模型，其中一部分没有价格或缺少 Token 分类，页面只合计可计算部分并标记「部分估算」。仅有未定价用量时显示未定价状态。

估算使用普通上下文的标准文本价，不含限时优惠、订阅、Fast、Batch、长上下文、缓存写入附加费、存储、工具调用及区域附加费。若上游把缓存创建计入输入总量，相应 Token 按普通输入价估算。按图、按秒或混合计费的模型可按需要另设价格。实际费用以厂商账单为准。
