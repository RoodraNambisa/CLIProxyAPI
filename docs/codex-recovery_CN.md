# Codex 凭证恢复

在管理端打开当前实例的凭证列表，选择需要重新授权的 Codex 文件。登录时使用原来的工作区和用户。在其他实例或独立客户端登录不会更新当前文件。浏览器页面完成跳转后，请以管理端轮询结果为准。

## 操作流程

下列路径均相对于 `/v0/management`，沿用现有管理鉴权和配置的访问前缀。示例使用虚构文件名和模型名。

1. 用 `GET /auth-files` 查询凭证。只有 `codex_reauthorize_supported: true` 的记录支持定向授权。分页列表使用相同字段。
2. 向 `POST /auth-files/codex/reauthorize` 发送一个 JSON 对象。用 `name` 或 `auth_index` 唯一指定目标，两者只能选一个。默认不做推理。

   ```json
   {"name":"example-codex.json"}
   ```

   如需在加载后发起一次可能消耗额度的文本推理，显式启用 `verify`。

   ```json
   {"auth_index":"0123456789abcdef","verify":true,"verify_model":"example-mini"}
   ```

   单独提供 `verify_model` 不会启动验证。未指定模型时，从该凭证注册的文本模型中优先选择名称含 `mini` 的模型。指定模型不可用时不会换模型或换账号。请求体上限为 8 KiB，不接受额外字段、重复字段、代理覆盖、回调地址或令牌。
3. 启动成功返回 `status: "ok"`、`url` 和 `state`。打开返回的授权 URL。WebUI 可沿用 `?is_webui=true` 启动本地回调转发。浏览器回调沿用现有 `/codex/callback`，手动粘贴沿用 `POST /oauth-callback` 和 `provider: "codex"`。定向会话的回调在内存中交接，同一会话只接收一次。请勿记录或分享授权 URL、回调内容和会话标识。
4. 用 `GET /get-auth-status?state=<state>` 轮询同一实例。可用 `DELETE /oauth-session?state=<state>` 取消等待或令牌交换。进入保存阶段后取消返回 `cancelled: false`。登录获取阶段限时 5 分钟，终态保留 30 分钟。服务重启或超过保留期后，旧的定向会话返回 `oauth_session_expired`，需重新检查文件。
5. 成功保存后，可随时使用现有 `POST /auth-files/verify` 单独验证，提交 `name` 和 `model`。不需要为了确认登录而立即强制刷新。

## 登录与刷新时间

普通登录和定向登录都检查授权码交换结果。HTTP 200 仍可能携带 OAuth 错误。缺少可用的 Bearer 访问令牌、有效期无效或可解析的 JWT 已过期时，登录失败。定向登录还要求用户与工作区匹配，并取得新的访问令牌和刷新授权。校验失败会保留原文件。

普通登录可保存尚未过期、仅含访问令牌的凭证。已有的这类凭证在有效期内仍可使用。没有刷新授权时，内置 Codex 执行器不会安排自动刷新，手动 OAuth 刷新返回 `unsupported`。访问令牌到期后需重新登录。使用独立凭证来源的 SDK 自定义执行器仍可按原有计划刷新。

定向登录成功后，文件与运行时的 `last_refresh` 都从本次登录开始计算，旧授权的刷新退避时间随之清除。停用、配额和请求冷却状态继续生效。例如设置 300 秒刷新间隔且距离到期还有一天时，下次检查安排在本次登录的 5 分钟后。

## 分辨结果

启动时的 `ok` 只表示已生成授权地址。轮询中的 `wait` 表示尚未结束。可选推理进行中也会返回 `wait`，并显示已完成的保存和加载。以下为未要求推理时的一种终态。

```json
{
  "status": "ok",
  "saved": true,
  "adopted": true,
  "verification_status": "not_requested",
  "inference_verified": false,
  "renewal_verified": false,
  "renewal_state": "awaiting_first_renewal",
  "recovery_stage": "loaded"
}
```

- `saved` 表示条件写入已提交。`credential_save_uncertain` 表示无法确认写入结果，应先检查当前文件，避免盲目重试。
- `adopted` 表示凭证已加载到运行时，停用状态仍然生效。若保存后被其他更新替代，轮询可返回 `saved: true`、`adopted: false` 和 `credential_not_adopted`。
- `verification_status` 的取值为 `not_requested`、`verifying`、`verified`、`disabled`、`unavailable` 或 `failed`。验证使用独立会话、固定短提示和当前路由的请求限制。只有当前凭证收到完整且有文本输出的响应并通过并发检查，才会记录 `inference_verified`。失败或跳过会保留已保存的授权，需单独检查此字段。
- `renewal_verified` 表示当前实例通过自动、手动或关联刷新安装了新的可用访问令牌。成功采用其他进程已经完成的加密刷新回执也会记为一次安装。只有持久化与当前版本检查都成功、访问令牌发生变化且能确认尚未过期时，才返回 `renewal_verified_at`。时间取本实例安装完成时的 UTC 时间。登录交换、推理成功、普通过期、文件的 `last_refresh`、元数据变更和空刷新结果均不能证明已续期。
- 验证记录只保存在运行时。切换存储、替换运行时实例、更换账号或授权、重启后，需重新取得证据。上传文件中的同名标记不能生成成功记录。
- 已确认续期后，如果后续尝试暂时失败，且账号、刷新授权和当前安装都未改变，`renewal_verified` 仍为 `true`，`renewal_verified_at` 保留最近一次确认安装的时间。当前尝试的结果见 `refresh_error`。退避期间 `renewal_state` 优先显示 `retry_scheduled`。退避到期后，如果仍有成功记录，状态恢复为 `renewal_verified`。正常的下一次检查时间不会延长重试状态。授权被拒绝或结果不明时，仍优先提示恢复授权。

## 凭证列表字段

| 字段 | 含义 |
| --- | --- |
| `codex_reauthorize_supported` | 是否可尝试定向授权。启动和提交时都会重新检查真实文件。 |
| `access_token_expires_at` | 可确定时返回 RFC3339 时间。访问令牌的过期声明优先于旧元数据，时间尚未到期不能证明令牌仍有效。 |
| `next_refresh_after` | 下一次可确定的未来检查时间，优先显示当前的等待或退避期限，再按刷新间隔、到期时间和提供商提前量计算。已到检查时间、停用、缺少刷新授权或只有动态判断时省略。 |
| `renewal_verified_at` | 此实例已确认续期的安装时间，使用 RFC3339 UTC，可含小数秒。只有 `renewal_verified: true` 时返回。 |
| `requires_sign_in`、`next_action` | 需要恢复授权时提示 `sign_in`。结果不明时也可先从成功完成刷新的实例恢复最新凭证。 |
| `refresh_error` | 最近一次已知刷新失败，包含本地生成的 `code`、`message`、`http_status`、`stage`。没有可信 HTTP 状态时为 0。 |
| `renewal_state` | `awaiting_first_renewal`、`renewal_verified`、`retry_scheduled`、`sign_in_required`、`expired_sign_in_required` 或 `refresh_outcome_unknown`。 |
| `recovery_stage` | 优先展示 `refresh_outcome_unknown`、`sign_in_required`、`quota_blocked`，否则展示 `renewal_verified`、`inference_verified` 或 `loaded`。仅有磁盘记录时不声称已加载。 |

`refresh_outcome_unknown` 表示上一次提交可能已消耗刷新授权。不要重放相同授权或删除刷新日志。访问令牌尚可用时，单独的刷新失败不会主动停用凭证。更换访问令牌不会解除同一刷新授权的拒绝状态。重新登录需要获得新授权。配额冷却、固定冷却和管理员停用状态单独管理。

手动刷新返回的 `ok` 表示是否取得并安装了新的可用访问令牌。仅修改备注、延长原令牌的到期字段或只换刷新授权时，该项返回 `ok: false` 和 `code: "refresh_failed"`。可在凭证列表查看 `refresh_error.code`。出现 `refresh_no_new_access` 时，旧访问令牌及其到期时间和 `last_refresh` 保持不变。若有通过身份校验的新刷新授权，系统会先保存它，下一次刷新使用新授权。请勿用旧文件覆盖刚保存的授权。

### 多进程刷新和恢复

若刷新日志显示 `pending`，可能还有一个实例正在提交回执。等对方完成后，可在本实例向 `POST /auth-files/refresh` 发送 `{"name":"example-codex.json"}`，再重新读取凭证列表。对于仍处于 `pending`、回执读写未确认、认领未确认或回执过期的受阻凭证，手动操作只查找现有回执及其后继。此过程不会重新认领授权、发送刷新请求或清除占用。没有有效回执时仍保持阻断。对于普通可刷新的凭证，这一接口会执行真实刷新。

- 对 `transport`、`response-read` 等无法确认是否消费授权的结果，保留刷新日志，从已成功的实例恢复或重新授权。
- 对 `invalid_client`，请先检查 OAuth 客户端配置，再重新登录。受支持的拒绝结果会保留可信 HTTP 状态，旧回执缺少状态时为 0。刷新端点的 HTTP 401 和推理错误分别处理。
- 定向登录和刷新都检查共享工作区内的用户。刷新允许省略可选 ID 令牌，也支持不透明访问令牌。若可比的工作区、用户 ID 或 `sub` 互相矛盾，拒绝安装并报告 `identity`。Agent Identity 切换模式时对保留 OAuth 材料的刷新沿用相同检查。

## 写入保护与错误处理

普通 Codex 登录仅创建新的凭证。若文件或运行时已存在同名记录，轮询返回 `credential_already_exists`。本地文件应从凭证列表发起定向重登。远端存储中的已有记录应由对应存储的受控更新流程处理。登录期间切换管理器、凭证目录或存储版本时，旧回调不能提交到新目标。

仅支持当前管理目录内由本地文件存储管理的普通 Codex OAuth 文件。API Key、Agent Identity、纯运行时记录、远程存储镜像、为关联账号保留的待删除记录、符号链接和无法证明身份的目标不可用。以工作区 `account_id` 和用户主体共同匹配。具有强标识时，至少一个可比的用户 ID 或 `sub` 必须一致，任何可比强标识冲突都会拒绝。旧记录缺少强标识时，要求工作区和邮箱一致，并要求新登录的 ID 令牌明确标注邮箱已验证。凭证中的 JWT 只用于本地比对，新的身份信息来自服务端 PKCE 交换。

原路径、关联标识、停用状态、优先级、代理和自定义元数据保留。回调与自动、手动及关联刷新按凭证串行提交，并在保存前检查管理器、存储版本、运行时安装版本、文件身份和内容。并发会话中先完成的有效保存会使旧快照失效。收到 `credential_changed` 时请重新读取列表。收到 `credential_identity_mismatch` 或 `credential_identity_unverifiable` 时应核对工作区和用户，不要通过修改文件声明绕过比对。

管理错误保留 `error` 字符串，同时包含 `code`、`message`、`retryable`。轮询沿用 HTTP 200 与 `status: "error"` 表示会话失败。可重试表示可重新发起操作，已处理的回调不会被再次消费。
