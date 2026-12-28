# CLIProxyAPI

CLIProxyAPI 为命令行工具、应用和 SDK 提供兼容 OpenAI、Gemini、Claude 和 Codex 的接口。可用 OAuth 或 API 密钥接入多个账号，按模型、优先级和会话选择上游凭证。

[配置示例](config.example.yaml) · [管理面板](https://github.com/RoodraNambisa/Cli-Proxy-API-Management-Center) · [管理接口](docs/management-console_CN.md) · [升级与恢复](docs/recovery_CN.md)

项目基于 [CLIProxyAPI 上游](https://github.com/router-for-me/CLIProxyAPI)。基础安装和接入步骤见[使用手册](https://help.router-for.me/cn/)。启用扩展功能前请核对运行版本及配置。

## 功能和配置

| 目标 | 配置或入口 |
| --- | --- |
| 管理凭证 | 在管理面板接入 OAuth 账号或 API 渠道。[后台任务](docs/management-tasks_CN.md)提供进度、失败原因和取消操作。启用 `auth-maintenance` 的自动删除策略前应备份凭证 |
| 选择上游 | [路由预览](docs/routing-preview_CN.md)显示选用凭证和优先级。`routing.strategy: random` 在同优先级的可用账号间随机选择 |
| 使用流式响应 | 支持 HTTP SSE 和 WebSocket。请求明细可查看[增量传输、凭证切换与恢复](docs/websocket-recovery_CN.md) |
| 使用多媒体 | [视频理解与实时会话](docs/media_CN.md)介绍录音附件、短视频上传、WebRTC 和原生 Live WebSocket。上传和实时会话需要单独开启 |
| 部署独立计算节点 | [Sentinel 计算服务](docs/sentinel-compute_CN.md)介绍节点配置、鉴权、容量和滚动更新 |
| 查看用量 | `usage-statistics-enabled` 控制统计。默认最多保留 [100 万条明细](docs/management-console_CN.md#内存明细与累计费用)，淘汰时保留累计量。历史恢复和写盘默认关闭，由 `usage-statistics-persistence-enabled` 控制 |
| 核对费用和排查请求 | [模型价格](docs/usage-model-prices_CN.md)说明分类计费与估算。可用[临时请求抓取](docs/log-management_CN.md)排查转发，不需要开启文件日志 |

修改本地配置后，可用 `./cli-proxy-api -check-config -config data/config.yaml` [只读检查配置](docs/engineering_CN.md#本地检查)。

Antigravity 默认沿用原登录方式。如需使用自己的 Unified OAuth 应用，请参阅[客户端和账号类型设置](docs/management-contract_CN.md#antigravity-登录方式)。

## 图片生成与编辑

- `POST /v1/images/generations` 根据提示生成图片。
- `POST /v1/images/edits` 接受 multipart 的 `image`、`image[]`、`mask`，也接受 JSON 的 `images[].image_url`。

Codex 凭证默认通过 Responses 的 `image_generation` 工具处理。外层模型由 `images.codex-model` 指定。请求省略图片模型时使用 `images.image-model`。可通过 `images.native.generations` 和 `images.native.edits` 分别设置原生转发，模型清单与参数规则按接口生效。可用模型仍取决于账号和上游支持。

将本机服务的调用密钥放入环境变量 `API_KEY` 后，可发送一次图片生成请求。该操作会使用上游额度。

```bash
curl http://127.0.0.1:8317/v1/images/generations \
  -H "Authorization: Bearer $API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt-image-2",
    "prompt": "一只橘猫坐在赛博朋克风格的窗台上",
    "size": "1024x1024",
    "quality": "high",
    "n": 1,
    "response_format": "b64_json"
  }'
```

默认返回 `b64_json`。多图聚合、返回格式和参数覆盖见[图片配置](config.example.yaml)与[图片接口说明](docs/images_CN.md)。使用 ChatGPT Web 凭证时，请先了解[图片推理模式](docs/chatgpt-web-image-reasoning_CN.md)和[资料库清理范围](docs/chatgpt-web-library-cleanup_CN.md)。清理会删除账号中符合条件的文件，包括手动上传的文件。

## Codex 自定义模型

上游已提供模型而本地目录尚未更新时，可通过 `codex-custom-models` 追加模型，并按账号计划控制可见范围。

```yaml
codex-custom-models:
  - id: "gpt-5.5-codex"
    display-name: "GPT 5.5 Codex"
    groups: ["plus", "pro", "team", "business", "go"]
```

- `groups` 支持 `free`、`plus`、`pro`、`team`、`business`、`go`。
- 该配置只作用于 Codex OAuth / 文件凭证；`codex-api-key` 继续使用自身的 `models` 配置。
- 如果需要给客户端暴露别名，继续使用 `oauth-model-alias.codex`。

## 管理 API 文档

本分支的管理接口使用 `/v0/management`。可从[管理操作与源码索引](docs/management-console_CN.md)查找接口、参数和测试。

- [服务档位预览](docs/service-tier_CN.md)和[限流与并发](docs/management-limits_CN.md)提供只读查询。脚本可导入[查询接口 OpenAPI](docs/management-inspection.openapi.yaml)。
- [后台任务](docs/management-tasks_CN.md)说明任务提交、进度、取消和失败处理。需要发起任务的工具可单独导入[任务接口 OpenAPI](docs/management-tasks.openapi.yaml)。

上游通用功能可参考[管理 API 手册](https://help.router-for.me/cn/management/api)。接入前请先核对实例返回的能力标记。

### 管理端访问路径

可为管理页面、管理 API 和回调入口配置统一前缀。使用独立的管理密钥，限制访问来源。

```yaml
remote-management:
  secret-key: "your-management-key"
  access-path: "my-random-path"
```

设置后管理页面会移动到 `/my-random-path/management.html`，管理 API 会移动到 `/my-random-path/v0/management/...`，OAuth 回调也会使用 `/my-random-path/{provider}/callback`。`access-path` 只是路径隐藏，不替代 `secret-key`，管理 API 仍然需要管理密钥。

### Codex Agent Identity 转换

普通凭证上传接口 `POST /v0/management/auth-files` 保持原有行为；已经包含完整 Agent Identity 字段的 Codex JSON 也可以直接通过该接口上传。Agent Identity 与 OAuth 是同一个 Codex 凭证的两种认证模式，转换已有账号时会原地更新同一个文件，不会复制出第二个账号。原始 Codex access token 需要使用独立的异步转换接口：

- `POST /v0/management/codex/agent-identity/conversion-tasks`：通过 `access_tokens`、已有凭证 `names`，或 multipart `files` 创建转换任务。`names` 可配合 `target_mode: "agentIdentity"` 或 `target_mode: "oauth"` 批量切换；未传时默认转换为 Agent Identity。原始 token 和 multipart 文件只支持转换为 Agent Identity。
- `GET /v0/management/codex/agent-identity/conversion-tasks/:id`：轮询任务及账号级进度。
- `DELETE /v0/management/codex/agent-identity/conversion-tasks/:id`：取消尚未完成的转换。

单个转换任务不设置账号数量上限，后台始终使用固定数量的 worker 逐步处理；管理请求仍受请求体大小限制，避免一次上传占用无界内存。

OAuth 转为 Agent Identity 后会保留原有 access/refresh token，便于以后切回；切回 OAuth 前必须仍有可用 access token 或 refresh token。账号列表会返回 `auth_mode`、`auth_mode_label`、`can_convert_to_agent_identity` 和 `can_convert_to_oauth`，显示名与 Sub2API 一致使用 `OAuth` / `Agent Identity`。额度检测接口保持不变，并会按照当前模式自动使用 Bearer 或 AgentAssertion。

任务完成后，每个成功结果都会返回 `target_name`；转换已有账号时该名称仍是原文件名。前端可继续调用 `GET /v0/management/auth-files/download?name=<target_name>` 获取包含当前模式完整认证材料的 JSON，用于下载、复制或预览；批量下载仍可使用 `/auth-files/archive`。普通账号列表不会返回 access token、refresh token、`agent_private_key` 或 `task_id`。以上接口均受 Management API 鉴权和可选 `access-path` 前缀保护。

## SDK 文档

- 使用文档：[docs/sdk-usage_CN.md](docs/sdk-usage_CN.md)
- 高级（执行器与翻译器）：[docs/sdk-advanced_CN.md](docs/sdk-advanced_CN.md)
- 认证：[docs/sdk-access_CN.md](docs/sdk-access_CN.md)
- 凭据加载 / 更新：[docs/sdk-watcher_CN.md](docs/sdk-watcher_CN.md)
- 自定义 Provider 示例：`examples/custom-provider`

## 贡献

[开发与验证](docs/engineering_CN.md) · [目录同步](docs/model-catalog_CN.md) · [管理契约](docs/management-contract_CN.md) · [升级与恢复](docs/recovery_CN.md)

提交 Pull Request 前，请阅读[公开文档和提交规范](docs/governance_CN.md)。在独立分支上完成变更，附最小复现步骤和回归测试。请使用合成数据展示配置和问题现象。

## 许可证

本项目采用 [MIT 许可证](LICENSE)。
