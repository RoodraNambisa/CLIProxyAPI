# 管理接口与兼容性

管理入口为可配置的访问前缀加 `/v0/management`。普通模式的[操作清单](../internal/api/testdata/management-routes.txt)由本地 Gin 测试服务导出。独立求解服务有自己的路由集合。清单记录方法、相对路径和操作名。冒号参数匹配单段，星号参数可以匹配余下路径。

持久实例 ID 跟随配置目录。嵌入多个相互独立的服务时，请使用不同目录。没有配置路径、记录无效或无法持久化时，各管理实例独立生成临时 ID，重载配置不会改变它。携带其他实例 ID 的操作在进入业务处理前返回 409。

## 项目 Live 的可用协议

`GET /config` 中，`media-settings-supported: true` 表示可以配置 `multimedia.live-sessions`。`codex-api-live-sessions-supported: true` 表示项目密钥也可以来自明确声明模型的 Codex API 渠道。`project-live-websocket-supported: true` 表示同一开关还支持 `GET /v1/live/sessions` 主连接。未声明时，面板仅提示 `POST` 的 WebRTC 用法。能力标记只描述服务端实现，不保证上游授权。

`codex-realtime-models` 只描述 Codex OAuth。项目 WebSocket 不改变该列表、Responses WebSocket 或 WebRTC 中继设置。面板不为协议提示新增 YAML 字段。

`project-live-models` 和 `project-media-models` 分别列出项目 Live 名称和项目 Realtime、文件音频能力。`project-live-extensions` 中的 `attach` 表示可附加控制连接。`tools`、`connections` 和 `storage` 分别对应 `multimedia.live-tools`、`multimedia.live-connections` 和 `multimedia.live-storage`，均须先启用 `multimedia.live-sessions`。缺少对应字段时保留旧版功能范围。`multimedia.realtime`、`multimedia.audio` 独立启用。`multimedia.realtime-client-secrets` 仅在项目 Realtime 开启时有效，详见[项目渠道选择](media_CN.md#项目-realtime-与文件音频)。

## WebRTC 传输策略

`GET /config` 的 `webrtc-modes-supported: true` 表示支持 `codex.live-media-relay.mode`。取值为 `direct`、`auto`、`relay`。没有声明能力时，面板保留旧版 `enabled` 开关，不写入新策略。保存原始 YAML 时也要检查目标服务的能力，未修改策略的旧文件可以继续编辑。

请求明细中 `media_usage` 的可选字段 `webrtc_mode`、`webrtc_transport` 和 `webrtc_control` 分别表示配置、协商的媒体路径和控制来源。存在重连、中继降级或计量缺口时，读取 `webrtc_reconnects`、`webrtc_fallback` 和 `webrtc_gap`。用量证据仍以 `status` 为准。旧记录未提供的字段不从当前配置推断。

## 变更范围

- 有操作名的接口按对应 OpenAPI 文档维护。保留已有的操作名、状态码、响应字段类型、缺省行为和脱敏语义。变更时优先增加可选字段和明确的能力声明。客户端在收到支持标记后才使用新功能。
- 标记为 `-` 的接口尚无独立的机器可读说明。它们同样可能被旧客户端使用。清单能发现路由变化，具体参数、权限和状态仍需查看处理器和回归测试。
- 读取类请求可以在确认版本和会话归属后重新发起。配置冲突要先重新读取。不得自动重放有副作用的调用，尤其是扣费探测、图片提交、批量删除和凭证刷新。批量操作返回 207 时分别处理已成功和失败的条目。
- 旧服务可能忽略不认识的查询条件。私有搜索词只放入对应请求头，并核对回显的能力和应用标记。不要把请求头、文件内容或真实账号信息写进日志、固定样本或发布说明。
- 生成的[默认值清单](../internal/api/testdata/server-defaults.json)只包含程序内置的公共常量。配置编辑器要保留显式零值、显式关闭、未知键和自定义模型名。缺省值与实际配置分开处理。

## 登录回调和结果核实

登录入口返回的 `state` 只属于发起请求的管理实例。多实例部署时，请让开始登录、提交回调、查询与取消请求回到同一实例。回调中的授权码、完整回调链接和状态值均不应写入日志或问题报告。

- 浏览器重定向与 `POST /oauth-callback` 都由原登录会话接收。回调被接收只表示可以继续处理。第一次提交后轮询结果，避免重复提交。旧客户端仍可在凭证目录通过同目录改名发布完整的普通回调文件，最大 1 MiB。请勿使用符号链接、目录或管道。定向的 Codex 凭证恢复只在内存接收回调。
- 登录任务的有效期与结果保留期相互独立。查询不会延长登录时限。任务超时后，迟到的授权结果不能开始保存。
- `DELETE /oauth-session?state=…` 只能取消待处理登录。`cancelled: false` 时写入可能已开始，应在原连接继续查询。关闭面板或中止查询本身不保证后台操作已取消。
- 当 `GET /config` 返回 `oauth-result-tracking-supported: true` 时，普通登录使用 `GET /get-auth-status?state=…&require_known=true`。读取响应中的 `status`。等待或保存中是 `wait`，已保存是 `ok`。若 `status` 为 `error` 且 `code` 为 `oauth_result_unavailable`，结果无法核实，先检查凭证列表再决定是否重新登录。
- 每个实例最多保留 256 个普通登录的保存标记。标记在 30 分钟后失效，查询不会续期。服务重启、凭证目标更换或容量淘汰后，可能无法核实原结果。省略 `require_known` 时，沿用普通登录找不到状态也返回 `ok` 的旧约定。定向恢复仍使用[独立的保存和验证结果](codex-recovery_CN.md)。

### Antigravity 登录方式

命令行和面板的新授权共用服务进程的环境设置。默认使用原有客户端。使用已注册且具备相应访问权限的 Unified OAuth 应用时，在启动服务前设置以下环境变量。

| 变量 | 用途 |
| --- | --- |
| `CPA_ANTIGRAVITY_OAUTH_CLIENT` | 设为 `unified` 后，新登录使用授权码和 PKCE。未设置或为 `consumer` 时沿用原登录方式 |
| `CPA_ANTIGRAVITY_UNIFIED_CLIENT_ID` | 注册应用的客户端 ID。刷新已有 Unified 凭证也需要同一 ID |
| `CPA_ANTIGRAVITY_UNIFIED_CLIENT_SECRET` | 应用要求时通过部署环境提供，避免写入仓库、面板配置或凭证文件 |
| `CPA_ANTIGRAVITY_ACCOUNT_TRACK` | 新登录的账号类型。默认 `consumer`，组织账号可选 `business` |

为应用登记当前使用的回调地址 `http://localhost:<回调端口>/oauth-callback`。已有凭证按自身的 `oauth_client` 和 `account_track` 刷新。更换客户端 ID 后需重新授权。Unified 刷新只在明确的范围错误时以较小范围重试一次，仍需项目和邮箱权限。账户类型只发往受支持的 Google Cloud Code HTTPS 接口。使用自定义上游地址时，该请求头不会自动添加。

## 渠道编辑与冲突

支持 `api-credential-management-supported` 的服务使用 `/provider-credentials` 创建渠道，按 ID 和 `revision` 修改或删除。子密钥版本覆盖自身和父渠道的公共设置。修改父渠道的 `api-key-entries` 时，数组确定成员和顺序，已有密钥按 `credential-id` 合并字段。省略字段保留原值，空密钥保留已存密钥。明确提交 `false`、`0`、空代理地址或可空配置的 `null` 可覆盖或清除相应配置。重复或不属于当前渠道的 ID 会被拒绝。

七类兼容列表的 GET 响应在可用时返回已发布配置的强 `ETag`。写请求携带相同的 `If-Match`。版本变化返回 412，凭证版本冲突返回 409。冲突后保留草稿并重新读取。旧服务未提供条件写入时，最终复读只能缩短并发覆盖窗口。若写入后失去响应，先核对实际结果，避免重复创建。

写入 YAML 前，服务端记录本次草稿修改了哪些凭证列表。自动补齐索引和标识时只合并管理字段。编辑可见凭证会保留同一列表内未参与加载的条目。若改动会使重复凭证被重新加载，接口返回 HTTP 400 和 `inactive_credential_conflict`，原文件保持不变。请先核对 YAML 中的重复项。验证编辑时同时检查运行时、对外快照、编辑草稿和从磁盘重新加载的配置。

## 计算服务配置

管理接口 `GET /sentinel-solver` 同时返回配置和状态。用[配置版本](sentinel-compute_CN.md#更新与重启)保护 `PATCH`，刷新运行状态时保留草稿原有的版本。测试配置文件其他段落发生变化、并发写入以及旧客户端省略条件的情况。

## 文件凭证的条件更新

`GET /auth-files` 和 `GET /auth-files/selection` 可在文件行中返回 `credential_revision`。新客户端保留用户选中该行时的值。它只用来确认是同一凭证，不能代替文件内容比对，也不能代替渠道配置的版本号。

| 操作 | 传入条件 | 失败时的处理 |
| --- | --- | --- |
| 修改状态、字段或文件内容 | `PATCH /auth-files/status`、`PATCH /auth-files/fields` 或 `PUT /auth-files/content` 的顶层传 `credential_revision`。整文件仍需 `original` 与 `content` | 目标变化返回 409。保留草稿，重新读取并确认目标 |
| 批量修改字段 | 在 `names`、`fields` 旁传 `credential_revisions`，按完整文件名映射到版本 | 207 逐项检查 `failed`，只处理未成功的目标 |
| 按名称删除 | `DELETE /auth-files` 使用 JSON 请求体同时携带 `names` 和 `credential_revisions`。单文件也可用 `name` 和 `credential_revision` | 处理依赖前先核对整批选择，实际删除时再检查。单项冲突返回 409，多项失败查看 207 的逐项状态。并发下可能部分完成 |
| 恢复、清除冷却 | `POST /auth-files/restore` 与 `name` 同级传 `credential_revision`。清除选定冷却时在 `items` 的每一项里传入对应版本 | 在执行前核对。若在后续写入期间目标变化，先刷新列表确认已经完成的操作 |
| 重新登录 | `POST /chatgpt-web/auth-files/{name}/relogin` 用 `X-CPA-Credential-Revision` 请求头携带版本，同步和异步请求均适用 | 保留该请求头，发生冲突后重新选择 |
| Web 账号信息刷新 | [支持版本检查时](management-tasks_CN.md#chatgpt-web-账号信息刷新)，在每批 `names` 旁传 `credential_revisions` | 遇到 `account_info_credential_changed` 停止后续批次。旧任务不可见时核对已生效的结果 |
| [Web 资料库清理](chatgpt-web-library-cleanup_CN.md#确认清理范围) | 进度查询声明支持版本核对时，指定凭证使用 `credential_revisions`，全部账号使用确认时的 `selection_revision` | 收到 `credential_changed` 时撤销原确认，重新选择。任务忙或请求超时先查进度 |
| 文件转换任务 | 按名称提交时附带 `credential_revisions`，详见[任务说明](management-tasks_CN.md) | 逐条检查任务结果，跳过已被替换的源文件 |

模型探测、推理验证、API 代调、渠道模型查询和 Grok 目录刷新都按请求开始时的实例处理。等待期间切换凭证管理器、目录或存储，或用新账号替换所选文件时，接口以 409 和 `credential_changed` 拒绝旧结果。已发出的请求可能产生用量，客户端应重新选择目标后再决定是否重试。同一文件的正常凭证续期可以保留查询结果。

单项冲突或批量操作的失败项返回 409 且 `error_category` 为 `credential_changed` 时，需要刷新列表并重新选择凭证。别名占用、依赖保留等冲突可能同样返回 409，应按具体原因处理。

版本映射必须覆盖全部所选文件且没有多余项。不可同时传两种条件，也不可和 `all=true` 合用。经过代理时要确保删除请求的 JSON 请求体能到达服务端。旧版没有版本字段时可按原协议操作，保护范围仅限服务端本次读取与写入之间。同名替换后需重新选择，不能把冲突重试为无条件写入。参见[请求示例与断言](../internal/api/handlers/management/credential_edit_revision_test.go)。

用量归档上传期间切换统计库会返回 409，原库和新库均不合并该归档。若错误为 `usage_archive_overlap`，先核对归档是否重复。两种情况下都应先核对目标和已导入内容。

## 契约入口

| 场景 | 文档 |
|---|---|
| 按字段读取与提交配置 | [配置字段](config-fields.openapi.yaml) |
| 运行日志、请求抓取及明细搜索 | [日志管理](log-management.openapi.yaml) |
| 指标、用量、费用和导入导出 | [Usage](usage.openapi.yaml) |
| 凭证分页、文件、批量编辑和模型探测 | [凭证管理](credentials.openapi.yaml) |
| 模型来源、可用列表和解除绑定 | [模型与绑定](catalogs.openapi.yaml) |
| 任务、状态、历史和清理 | [管理任务](management-tasks.openapi.yaml) |
| 并发、配额和服务档位 | [检查接口](management-inspection.openapi.yaml) |
| 路由预览、会话查询和路由调整 | [路由预览](routing-preview.openapi.yaml) |

## 审查步骤

接口或公共默认值变化时，先运行相关处理器用例及路由和默认值检查。新增能力、字段或协议时按影响覆盖成功、无数据、输入无效、并发冲突和旧客户端行为。

```sh
go test ./internal/api -run '^Test(ManagementRouteInventory|PanelDefaultsContract)$' -count=1
```

确认差异符合预期后才重新生成。测试会核对默认入口和自定义前缀的完整路由，检查文档中的方法、路径参数与操作名。部分高频接口还与 Go 类型及空数据、有数据时的实际响应进行比较。

```sh
go test ./internal/api -run '^Test(ManagementRouteInventory|PanelDefaultsContract)$' -count=1 -args -update-management-contract
git diff -- internal/api/testdata
```

前端只携带清单副本，不要求构建机同时检出两个仓库。涉及面板接口或公共默认值时，在面板仓库执行 `npm run check:api -- /path/to/CLIProxyAPI`。先阅读差异，再同步路由清单与默认值并重跑两端检查。新增文档需确认被 Git 跟踪。
