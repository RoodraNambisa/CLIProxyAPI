# ChatGPT Web 图片推理模式

[English](chatgpt-web-image-reasoning.md) · [图片生成与编辑](images_CN.md)

`images.chatgpt-web.reasoning-mode` 控制调用图片工具的对话模型及推理强度。它不会改变图片引擎、画质或上游安全检查，也无法保证每次请求都能生成图片。

```yaml
images:
  chatgpt-web:
    upstream-model: auto
    reasoning-mode: instant
```

## 选择模式

| 配置值 | 实际行为 |
| --- | --- |
| `auto`（默认） | 沿用 `upstream-model`，不额外指定推理强度。 |
| `instant` | 优先使用当前凭证缓存的官方 Instant 分类。缺少该分类时使用 `gpt-5-6`。仅适用于 `upstream-model: auto` 或未指定对话模型的情况。 |
| `low` | 选择模型声明支持的 `low` 或 `min`。 |
| `medium` | 选择 `medium` 或 `standard`。 |
| `high` | 选择 `high` 或 `extended`。 |
| `xhigh` | 选择 `extra_high`、`xhigh` 或 `max`。 |

指定推理强度时，CPA 只查所选凭证缓存的官方模型目录。对话模型为 `auto` 时，优先选官方默认的 Thinking 模型。指定了对话模型时，该模型必须明确支持所选强度。

## 排查不支持的强度

不同账号的目录可能不同。例如，目录中有 Thinking Mini，也可能只能使用固定强度。先核对当前凭证和模型声明的可选值。

缺少能力信息或强度不受支持时，CPA 会在请求发往上游前返回 `chatgpt_web_image_reasoning_unsupported`。仍按已有凭证重试限制处理，不会让该凭证进入冷却，也不会扣减其固定窗口请求次数。CPA 不会自动降低强度或在当前请求中同步拉取模型目录。

一次图片请求会固定模式和对话模型配置，包括切换凭证重试与 `n` 张图片的聚合。每次尝试只解析一次实际模型和强度，准备与提交使用同一组结果。热更新仅影响新请求。普通对话、只输入图片而不生图的请求、Codex、轮询、下载和已有的审核分类保持原有行为。

[请求策略测试](../internal/runtime/executor/chatgpt_web_image_reasoning_test.go)覆盖模型选择、不支持的设置和重试。
