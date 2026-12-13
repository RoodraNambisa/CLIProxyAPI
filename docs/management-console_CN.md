# 管理操作与源码索引

本分支管理路径为 `/v0/management`。下文省略这一段。如果实例设置了 `remote-management.access-path`，管理页面和管理接口共用相同路径前缀。客户端需要使用管理密钥。凭证列表、配置正文和管理响应可能含敏感数据，日志只记录排查需要的非敏感字段。

连续管理请求使用相同配置密钥时，每个管理处理器最多保留一次成功校验的进程内摘要，有效期 20 秒。摘要绑定当前配置哈希，命中不会延长有效期。切换密钥或重新生成其哈希后，下次请求重新验证。每次请求都执行来源、远程权限、封禁、实例与适用的写入条件检查。环境密钥和仅限本地使用的密码沿用各自的校验。

## 按问题找入口

| 问题 | 控制台 | 接口 |
| --- | --- | --- |
| 哪些凭证能接到下一次请求 | 路由编排 → 选择模型和请求条件 → 查看候选 | [路由预览与凭证调整](routing-preview_CN.md) |
| Codex 续期为什么受阻 | 凭证列表 → 展开 Codex OAuth 续期记录 | [刷新与恢复](codex-refresh_CN.md) |
| 如何为原凭证重新登录 | 凭证列表 → 重新授权 → 核对保存与验证结果 | [Codex 凭证恢复](codex-recovery_CN.md) |
| 如何单独修改全局选择策略 | 路由编排 → 全局选择策略，或由客户端按字段修改 | [按字段管理配置](config-fields_CN.md) |
| 下次对话会以哪个档位发出 | 搜索「服务档位」查看全局与优先级规则，进入凭证编辑器预览已保存配置 | [POST /routing/service-tier-preview](service-tier_CN.md) |
| 某个客户端或凭证为什么在等待 | 搜索「并发上限」，或在凭证详情展开实时数字 | [GET /admission/options 和批量快照](management-limits_CN.md) |
| 实例当前处理多少逻辑请求 | 使用统计 → 实时流量 | `GET /usage/traffic?basis=admitted&mode=rolling&window_minutes=1` |
| 请求明细如何刷新和继续翻页 | 使用统计 → 请求明细 | [GET /usage/details](#请求明细) |
| 一个维护任务是否真正结束 | 回到发起任务的页面查看状态及失败明细 | [任务查询与取消](management-tasks_CN.md) |

### 请求明细

首次查询 `GET /usage/details` 时用 `from` 和 `to` 限定请求开始时间，含起点、排除终点。点「刷新」会保留筛选条件，以当前时间重新计算窗口并回到首页。

有下一页时，服务端返回 `next_offset` 和字符串 `snapshot`。继续查询时保持时间范围、排序和筛选条件不变，将这两个值分别原样传入 `offset` 和 `snapshot`。这样，早已发起但在翻页期间才完成的请求会留到下一次刷新展示。服务端只校验统计实例和记录序号，客户端无需解析该字符串。

重启、清空、导入或清理历史后，旧的分页标记可能失效。收到 `409 usage_detail_snapshot_expired` 时，丢弃已加载的页面和标记，从首页重新查询。格式无效时返回 `400`。旧版客户端省略 `snapshot` 仍可按当前位置翻页。

### 查询档位

1. 检查 `GET /config` 的 `service-tier-preview-supported`。有些旧版本可以编辑策略，尚未提供预览。
2. 用 `GET /auth-files?source=file` 取得文件名。API 渠道用 `GET /auth-files?source=api&include_config=true` 取得配置引用。包含子密钥的渠道使用具体子项。不要把查询并发的 `auth_index` 当作配置引用。
3. 向预览接口提交 `{"name":"demo.json","model":"gpt-5"}`。`model` 用上游的实际模型名。需要判断客户端选择是否被允许时，可补充公开模型名 `requested_model` 和客户端档位 `service_tier`。
4. 先看 `outbound_status`。只有 `set` 表示明确发送 `outbound_tier`。`omit` 表示省略，`unknown` 需要按 `reason` 补充信息或检查原有 Payload 规则。`source` 和 `layers` 解释命中顺序。

预览不会发送生成请求。核查昨天的请求时，请使用当时保留的使用记录。当前配置无法证明当时的上游选择。

### 查询流量

客户端 Key 的批量查询传 `key-ids` 映射值，凭证查询传 `auth_index`。每次最多 200 项，按返回的 `id` 关联。缺少条目时保留未知状态。排队数按 `queue_scope` 去重。凭证窗口的 `rpm_limit` 可能覆盖多分钟，需与 `window_minutes` 一起读。

实时范围在进程重启时重新开始。历史记录的收集、落盘和清理使用各自的设置。打开历史落盘后，快照间隔为 0 时保留启动恢复和正常退出保存。

### 接入脚本或智能体

- 查看状态可单独导入[只读查询定义](management-inspection.openapi.yaml)。其中三个 POST 只查询数据。
- [路由接口定义](routing-preview.openapi.yaml)包含只读诊断、会话绑定查询和凭证写入。只查询时可仅启用 GET 和 `POST /routing/diagnostics`。
- [任务定义](management-tasks.openapi.yaml)还包含发起操作和取消操作。历史清理会修改已存记录。调用方应区分查询与启动任务的权限。
- 按 HTTP 状态与 `code` 分支。新版错误保留 `error`，使用 `message` 展示原因。`retryable` 表示请求是否适合稍后再试。任务已经受理时，继续查询已有 ID，避免重复提交。
- `task_summary.terminal` 为 `true` 时停止轮询。`completed_with_errors` 需要再看失败项。`progress.total` 为 `null` 时只展示已处理数量。
- 当前版本使用服务器返回的强 `ETag` 做条件写入。`If-Match` 过期或渠道 `revision` 冲突时保留草稿，重新读取后比较。旧后端缺少强版本号时，客户端的保存前复核只能缩小冲突窗口。

## 修改代码时从哪里开始

| 变更 | 实现与回归 |
| --- | --- |
| 增加管理路由或能力标记 | [管理路由](../internal/api/server_management.go) · [能力摘要](../internal/api/handlers/management/config_basic.go) · [路由与文档校验](../internal/api/management_tasks_contract_test.go) |
| 配置加载、保存与热更新 | [加载](../internal/config/config_load.go) · [路由字段](../internal/config/config_routing.go) · [保存](../internal/config/config_save.go) · [合并 YAML](../internal/config/config_yaml_merge.go) · [服务重载](../sdk/cliproxy/service_reload.go) |
| 凭证列表与渠道更新 | [文件查找](../internal/api/handlers/management/auth_files_lookup.go) · [文件摘要](../internal/api/handlers/management/auth_files_summary.go) · [渠道配置](../internal/api/handlers/management/provider_credentials.go) |
| 服务档位解释和实际出站 | [预览](../internal/api/handlers/management/service_tier_preview.go) · [作用范围与优先级](../sdk/cliproxy/auth/service_tier.go) · [最终档位选择](../internal/runtime/executor/helps/service_tier_policy.go) |
| 统计与排队 | [管理端快照](../internal/api/handlers/management/traffic.go) · [增量统计](../internal/admission/traffic.go) · [排队](../internal/admission/queue.go) · [历史落盘](../internal/usage/persistence.go) |
| 后台任务 | [任务摘要](../internal/api/handlers/management/management_tasks.go) · [管理错误](../internal/api/handlers/management/request_error.go) · [任务测试](../internal/api/handlers/management/management_tasks_test.go) |
| 选号、执行、重试和收尾 | [选号](../sdk/cliproxy/auth/conductor_selection.go) · [执行](../sdk/cliproxy/auth/conductor_execution.go) · [重试](../sdk/cliproxy/auth/conductor_retry.go) · [流式](../sdk/cliproxy/auth/conductor_stream.go) · [结果处理](../sdk/cliproxy/auth/conductor_result.go) |
| 服务启动与模型同步 | [生命周期](../sdk/cliproxy/service_lifecycle.go) · [模型同步](../sdk/cliproxy/service_model_sync.go) · [凭证刷新](../sdk/cliproxy/auth/conductor_refresh.go) |

新增可调用操作时同步检查路由、实例角色、能力标记、OpenAPI、中文示例和客户端旧版回退。以下用例只依赖测试配置。

```sh
go test ./internal/api ./internal/api/handlers/management -run 'Test(Management.*DocumentedRoutes|ServiceTier|Traffic)'
go test ./internal/config ./internal/admission ./internal/runtime/executor/helps ./sdk/cliproxy/auth
```
