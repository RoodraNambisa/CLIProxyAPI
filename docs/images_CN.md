# 配置图片生成与编辑

调用方式见 [README](../README.md#图片生成与编辑)。先确认客户端调用的接口、所选凭证及模型名称，再调整参数。

## 选择转发方式

| 使用场景 | 配置和行为 |
| --- | --- |
| Codex 的图片工具 | 默认走 Responses 的 `image_generation` 工具。`images.codex-model` 指定调用工具的外层模型。`images.image-model` 指定客户端省略 `model` 时的图片模型，默认 `gpt-image-2` |
| Codex 原生生成或编辑 | `images.native.generations.enabled` 和 `images.native.edits.enabled` 默认关闭，分别控制生成和编辑。两个接口的 `models` 和 `param-rules` 各自生效 |
| ChatGPT Web | 使用独立的模型别名、[推理模式](chatgpt-web-image-reasoning_CN.md)和聚合配置。启用 Codex 原生转发后，匹配的 Web 凭证仍可参与调度 |

工具方式默认提供 `gpt-image-2`，以及 `gpt-image-2.5` 和 `gpt-image-2.6` 两个系列。后两个系列均包含基础名、`-flare` 和 `-sunburst`。原生接口的默认名单另含 `gpt-image-1.5`。这些名称决定 CPA 可以选择哪些路由，账号能否使用由上游决定。完整默认值见[图片模型目录](../internal/config/images_models.go)。

- 用 `images.image-models` 指定工具方式的可选模型。单独修改旧字段 `images.image-model` 且不填写列表时，保留旧版单模型行为。
- 原生接口的 `models` 留空时使用内置名单。需要限制范围时列出允许的模型。`param-rules` 中的 `n` 表示删除该字段，`n=1` 表示覆盖。
- 免费计划默认不注册 Codex 图片模型。启用 `images.enable-free-plan-image-model` 仅改变 CPA 的路由资格。

## 常用选项

| 需要 | 配置 |
| --- | --- |
| 兼容要求返回 URL 的客户端 | 工具方式默认拒绝 `response_format=url`。`override-response-format-url` 允许转为 `b64_json`。`response-format-url-data-url` 可返回内联数据 URL，客户端需要能读取该格式 |
| 处理上游不支持的参数 | 默认透传 `background=transparent` 和 `input_fidelity`。可分别启用 `override-transparent-background` 改为 `auto`，或启用 `override-input-fidelity` 省略该参数。优先按需设置，避免旧字段 `override-unsupported-params` 同时改变多项行为 |
| 一次请求多张图 | 工具方式的 `enable-n-aggregation` 默认关闭。开启后 `n > 1` 会拆成多次上游调用，可能增加消耗。非流式合并图片与用量，流式逐张发送完成事件。Web 使用自己的 `max-n` |
| 限制请求时间 | `images.codex-request-timeout-seconds` 默认为 `0`。设定后，Codex 的重试与多图聚合共用一次请求的总预算。达到上限时本地可能收不到上游已经生成的图片 |
| 调整流式刷新 | `images.enable-stream-flush` 默认开启。图片专用的时间和字节阈值为 `0` 时使用 `streaming` 中的对应值 |

表中省略前缀的字段位于 `images` 下。示例见 [config.example.yaml](../config.example.yaml)。

## 排查

1. 模型不可用时，检查实际凭证类型、路由资格和对应接口的名单。
2. 参数错误时，先发送单图请求，并检查错误中涉及的字段。`images.unsupported-status-code` 控制工具路径不支持参数时的状态码。原生路径按各接口配置返回模型不匹配的错误。
3. 需要检查转发差异时，在[日志与诊断](log-management_CN.md)中短时抓取合成请求。出现超时或断流时先核对已交付的事件和用量，避免重复生成。
4. Web 上传受限时，区分存储空间和速率限制。使用[资料库清理](chatgpt-web-library-cleanup_CN.md)前先备份账号中的文件。清理不会撤销已发生的消耗。
