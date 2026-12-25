# 管理端异步任务

账号信息刷新、代理池检查和使用记录清理都沿用原有路由。单个任务的提交、查询和取消响应在顶层增加 `task_summary`。脚本和管理界面可共用这份摘要。完整字段见 [OpenAPI 定义](management-tasks.openapi.yaml)。

## 提交和查询

下表的路径相对于 `/v0/management`。设置了管理访问前缀时，将前缀放在 `/v0/management` 之前。沿用管理端鉴权，对路径中的池名和任务 ID 分别做 URL 编码。

| 任务 `kind` | POST 路径 | 请求体示例 | GET 路径 |
| --- | --- | --- | --- |
| `account_info_refresh` | `/chatgpt-web/account-info/refresh-tasks` | `{"names":["demo.json"],"force":false}` | `/chatgpt-web/account-info/refresh-tasks/{id}` |
| `proxy_pool_check` | `/proxy-pools/{name}/check-tasks` | `{"sample":10}` | `/proxy-pools/{name}/check-tasks/{task_id}` |
| `usage_prune` | `/usage/prune` | `{"older_than_days":30,"max_storage_megabytes":0}` | `/usage/prune/{task_id}` |

- 账号刷新请求最多 1 MiB，文件名去重后为 1 至 500 个。`force` 默认关闭。提交时可能已有逐项结果。
- 代理池检查覆盖已绑定节点。`sample` 控制未绑定节点的抽样数，范围 1 至 100，默认 10。查询时保留提交所用的池名。
- 清理会修改并保存使用记录。省略的限制沿用服务端设置，显式传 0 关闭该项限制。天数和容量都不能为负，至少一项生效。示例只按时间清理。
- **仅账号刷新可取消**。`cancelable` 为 `true` 时，对该任务的 GET 路径发 DELETE。HTTP 200 返回当前快照，`canceling` 时继续查询。同一个任务已结束时，DELETE 返回终态快照。

### ChatGPT Web 账号信息刷新

1. 从凭证列表保存选择时的完整文件名和 `credential_revision`。当 `GET /chatgpt-web/account-info` 声明 `supports_credential_revisions: true` 时，向 `POST /chatgpt-web/account-info/refresh-tasks` 发送本批的 `names` 和 `credential_revisions`。版本映射以完整文件名为键，只包含去重后的本批目标。
2. 版本映射为空、缺少条目或含有多余条目时返回 400。凭证已被替换或操作期间切换管理目标时返回 409，`error_category` 为 `credential_changed`。停止后续批次，重新读取列表并确认账号。不要去掉版本条件重试。目标在任务启动时切换，旧目标上的操作可能已经开始。
3. 查询和取消都在原管理实例及存储版本下进行。切换后再切回也不会恢复旧任务的可见性。查询返回 404 或 410 时停止轮询和后续提交，先核对已完成的操作。
4. 旧客户端可以省略映射。旧服务端未声明能力时只发送原协议字段，此时不能验证服务端收到请求前是否发生过同名替换。

### Codex 套餐刷新

`/auth-files/codex/plan-type-refresh` 使用独立的[任务快照](credentials.openapi.yaml)。POST 开始刷新，GET 查询进度，PATCH 暂停或继续，DELETE 关闭已暂停或已结束的任务。暂停会等待当前账号处理完毕。

- 暂停、继续、仅重试失败或关闭时，建议在查询参数中带上这一批的 `task_id`。服务端会在更改状态的同时检查任务编号。若另一页面已开始新任务，旧操作会收到 409 和当前任务快照。旧客户端仍可省略编号，此时操作针对当前任务。
- “仅重试失败”沿用原批次选中的凭证。等待期间移除或替换同名凭证时，旧目标会显示为已跳过。已经发出请求后发现凭证变化时，结果可能是失败。两种情况都会标记 `error_category: credential_changed`，都不会重试到新账号上。要更新新账号，请刷新列表并重新开始。
- 更换管理器、目录、存储或代理池实例会结束原任务的等待并隔离旧进度。已经提交的更改不会回滚。
- 409 可能返回当前任务快照，也可能返回凭证变更提示。前者用于同步任务状态，后者需要重新确认目标。

### 任务目标和取消

账号登录、导入、凭证转换和账号信息刷新绑定接收请求时的凭证目录。如果在接收内容时切换了管理器、存储或凭证目录，服务端可返回 409 和 `credential_changed`。只有明确返回已有任务标识时才跟进该任务。没有任务标识时重新读取目标，避免重复提交。已经受理的任务仍要核对逐项结果。

按文件名提交 `POST /chatgpt-web/conversion-tasks` 或 `POST /codex/agent-identity/conversion-tasks` 时，在 JSON 的 `names` 旁传入 `credential_revisions`。用所选文件名映射到列表返回的版本，映射不能缺项或包含其他文件。直接导入的数据没有文件选择，不携带这个字段。

任务使用提交时的版本核对源文件。旧客户端未传入时，服务端在入队时记住当时的凭证。若之后同名文件被替换，任务该项标记为 `source_changed`，不会改用新文件。重新选择后只提交仍需处理的项目。

停止轮询只中止当前客户端的读取。需要停止后台任务时，使用该任务支持的取消操作。进入持久化阶段的条目可能已经写入，重新提交前应查询最终结果。

## 读取摘要

HTTP 202 表示此次提交已受理，HTTP 200 表示收到查询或取消响应。两者都需要检查任务状态。下面是运行中的账号刷新响应节选。

```json
{
  "id": "demo-1",
  "state": "running",
  "task_summary": {
    "kind": "account_info_refresh",
    "id": "demo-1",
    "status": "running",
    "terminal": false,
    "cancelable": true,
    "progress": { "processed": 2, "total": 5, "succeeded": 1, "failed": 1 },
    "created_at": "2026-12-12T12:00:00Z",
    "started_at": "2026-12-12T12:00:01Z"
  }
}
```

| `status` | `terminal` | 客户端处理 |
| --- | --- | --- |
| `queued`、`running` | `false` | 等待后查询。只有账号刷新允许取消 |
| `canceling` | `false` | 等待取消完成，避免重复发送 DELETE |
| `completed` | `true` | 完成，按需读取业务结果 |
| `completed_with_errors` | `true` | 存在失败、部分完成或取消的项目，检查 `error` 和计数 |
| `failed` | `true` | 任务执行失败，读取 `error.code` 和 `error.message` |
| `canceled` | `true` | 已取消，停止查询。服务停止引发的取消也可能附带错误码 |

- `progress.processed` 统计已处理的账号、节点或使用明细。`total` 未知时为 `null`，例如未准备好节点列表或清理尚未返回。只在总数大于 0 时计算百分比。以 `terminal` 决定何时停止。
- `succeeded`、`failed`、`partial`、`canceled` 只在有相应计数时返回。账号的 `partial` 已计入 `succeeded`，不要再次相加。清理完成后的 `pruned` 表示删除的明细数，与处理总数不同。
- 时间均为 RFC 3339。`created_at` 必有，`started_at`、`completed_at` 在有记录时返回。摘要不包含账号文件名、节点地址、凭证或逐项错误。
- 任务记录保存在当前服务的内存中。重启或历史淘汰后，查询可能返回 404。停止轮询并提示记录不可用，避免自动重提，尤其是清理任务。

## 区分提交冲突和执行失败

请求失败时读 HTTP 状态和顶层 `code`、`message`、`retryable`，原有 `error` 字符串仍保留。管理端鉴权、启动等中间件可能只返回原有字段。HTTP 409 表示提交发生冲突。只有下表前两项可以跟进已有任务，跟进时保留原始 409，不能将已有任务的结果记为此次提交成功。

| HTTP | `code` | 处理 |
| --- | --- | --- |
| 409 | `proxy_check_task_active` | 同池检查仍在运行，使用原池名和 `task_summary.id` 查询 |
| 409 | `usage_prune_in_progress` | 已有清理任务，按其 ID 查询。其 `task.policy` 可能与本次请求不同 |
| 409 | `usage_restore_in_progress` | 正在恢复使用统计，没有可跟进的清理任务 |
| 409 | `account_info_credential_changed` | 账号或管理目标已变更，重新读取并选择目标 |
| 409 | `account_info_auto_refresh_disabled` | 自动刷新已关闭，没有可跟进的刷新任务 |
| 400、413 | `account_info_invalid_request`、`account_info_invalid_targets`、`account_info_request_too_large`、`proxy_check_invalid_request`、`proxy_check_invalid_sample`、`usage_prune_invalid_request` | 检查请求格式、数量和限制 |
| 404 | `account_info_task_not_found`、`proxy_check_task_not_found`、`usage_prune_task_not_found`、`proxy_pool_not_found` | 检查任务 ID 和池名 |
| 429、503 | `account_info_task_limit`、`proxy_check_task_capacity` | 已达任务容量，避免立即重复提交 |
| 500、503 | `proxy_check_create_failed`、`proxy_pool_unavailable`、`account_info_unavailable`、`usage_statistics_unavailable`、`usage_prune_tasks_unavailable` | 检查服务状态 |

`retryable` 只针对提交时的容量拒绝。只有 `account_info_task_limit` 和 `proxy_check_task_capacity` 返回 `true`，可等容量恢复后重新提交。旧版未返回该字段时，按 `false` 处理。超时或断线可能发生在任务已经受理之后，先查询已有任务，避免重复提交。

执行失败时，查询本身仍可返回 HTTP 200。读取 `task_summary.error`，例如 `{"code":"usage_storage_inspect_failed","message":"Could not inspect usage storage."}`。代码按任务分组。

| 任务 | 执行错误码 |
| --- | --- |
| 账号刷新 | `account_info_refresh_incomplete`、`account_info_refresh_failed` |
| 代理池检查 | `proxy_check_incomplete`、`proxy_check_failed`、`proxy_configuration_changed`、`proxy_check_canceled` |
| 使用记录清理 | `usage_prune_failed`、`usage_storage_inspect_failed`、`usage_statistics_unavailable`、`usage_restore_in_progress`、`usage_queue_unavailable`、`usage_prune_canceled` |

## 调用示例

### 脚本

下面的 JavaScript 接收已配置管理端地址和鉴权的 `request(path, options)`，返回标准 Fetch `Response`，保留非 2xx 响应。`path` 取自上表的 POST 路径。函数只提交一次，返回原始提交状态和当前任务，调用方可以稍后查询。

```js
async function submitOnce(request, path, body) {
  const response = await request(path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  const data = await response.json();
  const task = data.task_summary;
  const follow = response.status === 409 && (
    (data.code === 'proxy_check_task_active' && task?.kind === 'proxy_pool_check') ||
    (data.code === 'usage_prune_in_progress' && task?.kind === 'usage_prune')
  );
  if ((response.status !== 202 && !follow) || !task?.id) {
    throw Object.assign(new Error(data.message || data.error || 'Missing task'), {
      status: response.status, code: data.code,
    });
  }
  return { status: response.status, accepted: response.status === 202, code: data.code, task };
}

async function readOnce(request, path, task, cancel = false) {
  if (cancel && !task.cancelable) throw new Error('Task cannot be canceled');
  const response = await request(path + '/' + encodeURIComponent(task.id), {
    method: cancel ? 'DELETE' : 'GET',
  });
  const data = await response.json();
  if (!response.ok || data.task_summary?.id !== task.id) {
    throw Object.assign(new Error(data.message || data.error || 'Invalid task'), {
      status: response.status, code: data.code,
    });
  }
  return data.task_summary;
}
```

例如，`const result = await submitOnce(request, path, {sample: 10})` 提交代理池检查。`result.accepted` 为 `false` 时先报告冲突。需要跟进时，在 `!result.task.terminal` 的情况下间隔调用 `result.task = await readOnce(request, path, result.task)`，每次等上一次请求结束。

### 管理界面

操作开始时调用一次 `apiClient.captureConnection()`，提交、查询和取消都复用这份连接快照。连接快照包含管理端鉴权信息，只保存在内存中，不记录或序列化。切换服务时，页面应中止旧轮询并忽略迟到的响应。

统一客户端会记住返回的任务对象及冲突错误中 `activeTask` 的原连接。只保存 ID、复制任务对象或从列表恢复任务时，请显式传入原连接。查询使用 `managementTasksApi.get(task, signal, connection)`，取消账号刷新使用 `managementTasksApi.cancel(task, connection)`。传入的 `AbortSignal` 只中止本次读取。仅连接、路径和取消信号相同的并发查询复用在途请求。

```ts
import { apiClient, ManagementTaskError, managementTasksApi } from '@/services/api';
import type { ManagementTaskRequest } from '@/services/api';

async function submitAndInspect(
  input: ManagementTaskRequest,
  connection = apiClient.captureConnection(),
  signal?: AbortSignal
) {
  try {
    const task = await managementTasksApi.submit(input, connection);
    return { accepted: true, task };
  } catch (error) {
    if (!(error instanceof ManagementTaskError) || error.status !== 409 || !error.activeTask) {
      throw error;
    }
    const conflict = {
      accepted: false,
      status: error.status,
      code: error.code,
      activeTask: error.activeTask,
    };
    try {
      const task = await managementTasksApi.get(error.activeTask, signal, connection);
      return { ...conflict, task };
    } catch (lookupError) {
      // 查询失败仍保留原始 409、错误码和已有任务 ID，避免再次提交。
      return { ...conflict, lookupError };
    }
  }
}

// 每次按需选择一种任务
// await submitAndInspect({ kind: 'account_info_refresh', names: ['demo.json'] })
// await submitAndInspect({ kind: 'proxy_pool_check', pool: 'demo', sample: 10 })
// await submitAndInspect({ kind: 'usage_prune', older_than_days: 30, max_storage_megabytes: 0 })
```

## 兼容旧版本

| 场景 | 原字段或列表位置 | 统一读取方式 |
| --- | --- | --- |
| 账号刷新 | 顶层 `id`、`state`、`processed` | `task_summary` |
| 代理池单个检查 | `task.task_id`、`task.status`、`task.completed` | 顶层 `task_summary` |
| 使用记录清理 | 顶层 `task_id`、`status`、`processed` | `task_summary` |
| 正在运行的 409 | `task_id` 和 `task` | 顶层 `task_summary` |
| GET 代理池检查列表 | `tasks[]` | 每项的 `task_summary` |
| GET `/storage/history` | `usage.prune_tasks.active` 和 `usage.prune_tasks.recent[]` | 每项的 `task_summary`，没有运行中任务时省略 `active` |

旧代理池状态 `completed` 且存在失败节点时，摘要为 `completed_with_errors`。旧状态 `failed` 且错误码为 `proxy_check_canceled` 或 `usage_prune_canceled` 时，摘要为 `canceled`。这些转换只影响摘要。

旧后端缺少摘要时，前端 `normalizeManagementTask(target, payload)` 可从原字段转换。旧版同步清理没有任务 ID，统一客户端将其标为已完成，`id` 为空，无需查询。缺少 `processed` 时，使用清理前的明细数 `detail_count_before` 表示处理量。旧版仅支持同步代理检查时，管理界面继续沿用原有同步入口。
