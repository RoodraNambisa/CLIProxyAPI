# Sentinel 独立计算服务

[English](sentinel-compute.md) · [配置示例](../config.example.yaml)

CPA 默认在本机计算。按需启用远程计算后，凭证、图片生成、轮询、下载及发往官方服务的 HTTP 请求仍由调用端负责。请将管理密钥和计算密钥分开，计算接口必须启用鉴权。跨公网使用 HTTPS，明文 HTTP 地址只接受明确的私有 IP 和 `localhost`。

## 部署独立节点

为第二个 CPA 进程准备独立配置，替换示例中的两处密钥。同一主机上的两个进程应使用不同的监听端口。

```yaml
host: 127.0.0.1
port: 8317
remote-management:
  secret-key: "replace-with-management-secret"
sentinel-solver:
  enabled: true
  access-path: "/compute/Sentinel"
  api-keys: ["replace-with-solver-secret"]
  sdk-fallback-enabled: false
  memory-budget-mib: 512
```

```sh
./cli-proxy-api --sentinel-solver-only --config /path/to/solver.yaml
```

管理和计算接口共用主服务的 `host`、`port` 和 TLS 配置。可以由同一 HTTPS 反向代理终止 TLS。此例的管理页为 `/management.html`，健康检查地址为 `/compute/Sentinel/health`，需使用计算服务自己的 Bearer 密钥。自定义路径不提供加密或身份验证。

独立模式跳过 PostgreSQL、Git 和对象存储中的凭证加载、认证文件扫描、登录与刷新任务、模型更新和代理路由，即使存在对应的存储环境变量也一样。普通代理实例也可以在主监听端口启用计算接口。

旧版 `sentinel-solver.listen` 和 `sentinel-solver.tls` 在 YAML、JSON 和旧管理客户端的更新中均会被忽略。已有配置可以保留这两个字段，它们不会开启额外监听或加载独立证书。新序列化的配置省略这两项，其他字段仍按原规则校验。

## 配置调用端

```yaml
chatgpt-web:
  sentinel:
    mode: remote
    sdk-runtime-enabled: true
    remote:
      scopes: [images]
      budget-seconds: 30
      nodes:
        - name: primary
          url: "https://solver.example.com/compute/Sentinel"
          api-key: "replace-with-solver-secret"
        - name: secondary
          url: "https://solver-2.example.com/compute/Sentinel"
          api-key: "replace-with-other-solver-secret"
```

节点 URL 要写完整计算路径，大小写必须匹配。省略路径时使用 `/v1/sentinel`。使用自定义路径时无需再追加默认路径。节点的 `access-path` 与 `remote-management.access-path` 分别配置。

- `scopes` 可选 `images`、`chat` 和 `login`。省略时只选择图片生成，显式传入空列表表示均不使用远程计算。普通对话附图仍属于聊天。
- `budget-seconds` 可设为 1 到 3,600 秒，默认 30 秒。每轮挑战共用一份 RPC 时间预算，排队、计算和重试累计计时，等待官方 HTTP 响应的时间不计入。如果上层请求剩余时间更短，则以它为准。上层取消后不再尝试本地 SDK 回退。
- 新会话在可用节点间轮询。一次会话的所有阶段必须由同一个节点进程处理。若节点后有负载均衡器，应保证会话粘性。

远程计算失败时，调用端可以复用原有的要求令牌和挑战数据在本机回退，不会为此再次提交图片请求或冷却账号。已有 Go 实现负责 requirements 和 proof 的回退，SDK 处理 Turnstile 与 Observer。

使用 `login` 范围时，如果登录因计算节点不可用而停止，CPA 会返回 `sentinel_compute_unavailable`。此时保留原账号状态，丢弃未完成的登录副本，后台不会为此消耗账号重登次数。请检查计算节点的健康状态和配置，恢复后重新发起登录。账号本身的登录错误仍按原有规则处理。

## 更新与重启

节点按版本保存兼容规则。新会话使用新版，已有会话和本地 SDK 重建继续使用各自固定的版本。

| 调整项 | 生效时间 |
| --- | --- |
| 启用或停用计算服务、更新密钥或容量 | 热更新。先让调用端使用新密钥，再撤销旧密钥。 |
| 修改 `access-path` | 重启节点后生效。重启前继续使用旧路径，状态页会显示当前路径和待重启状态。 |
| 修改主服务监听地址、端口或 TLS | 需要重启实例。 |

管理接口 `GET /sentinel-solver` 返回配置和运行状态。若响应含 `ETag`，保存时将原值放入 `PATCH /sentinel-solver` 的 `If-Match` 请求头。该版本覆盖整个配置文件，其他设置变更也可能引起 HTTP 412。保留草稿，核对差异后再重新载入配置。仅刷新运行状态时不要更新草稿版本。旧客户端仍可省略版本条件。

停止服务时先等待已有计算会话结束，再关闭共享的 HTTP 监听。启用服务时，为 `sentinel-solver.drain-timeout-seconds` 预留 1 到 3600 秒，默认 120 秒。HTTP 关停另用顶层 `shutdown-timeout`，范围 0 到 3600 秒，0 表示使用 30 秒的默认值。进程管理器的退出时限应覆盖这两个阶段。外部传入的更短时限会缩短实际等待。

滚动更新时，至少保留两个独立节点进程。先停止向目标节点分配新会话，等待已有会话结束，再替换程序。节点意外离线时，活跃会话可能回退到本机。若计算服务和代理运行在同一进程，升级程序仍需重启该代理。通信协议或官方 HTTP 流程发生不兼容变化时，调用端也可能需要升级。

计算节点和本地回退实例分别管理 SDK 下载连接。默认客户端在首次使用时创建，切换配置后，旧配置对应的连接在最后一个会话结束时释放。调用方注入的下载器仍由调用方管理。关闭单个节点不影响其他实例。

## 容量与数据范围

每个保留的会话预留 128 MiB，每个进行中的 RPC 预留 96 MiB，用于运行时、输入、结果、SDK 与 JSON 缓冲。创建会话时同时申请两部分资源，避免会话占满预算却无法开始计算。`memory-budget-mib` 至少为 256，`max-sessions` 也会限制会话数。每个程序仍受执行步数、值数量和堆内存限制。预留预算无法限制进程的实际常驻内存。应为 Go 运行时留出余量，按需配置容器或 cgroup 内存上限，通过已鉴权的健康检查和管理计数器调整容量。

RPC 请求体含有敏感挑战数据，不写入常规代理请求日志。计算节点无需接收账号令牌、密码、Cookie、提示词或图片。SDK 仅从经过验证的官方 HTTPS 资源获取，并对每个会话检查完整性。v1 接口提供健康检查、创建会话、计算、快照、保活和幂等关闭。
