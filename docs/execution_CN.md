# 请求调度与流式交付

## 改动入口

普通请求、Token 计数和流式请求分别从 [Execute、ExecuteCount、ExecuteStream](../sdk/cliproxy/auth/conductor_execution.go) 进入。入口保留各自的准入、用量和最终响应处理。三条路径共用轮次控制、凭证准备和刷新决策。

| 场景 | 修改位置 | 行为约束 |
|---|---|---|
| 重试与冷却 | [requestRounds.afterFailure](../sdk/cliproxy/auth/retry_round.go) | 等待凭证可用时保留本轮已尝试集合。进入下一轮才增加轮次并重建集合。空轮不能覆盖上一条真实错误 |
| 选凭证或准备代理 | [credentialRound.pick 和 next](../sdk/cliproxy/auth/conductor_mixed_selection.go) | 选择阶段确定路由快照。Token 计数跳过生成专用规则，流式选择保留 WebSocket 恢复 |
| 401 后刷新 | [credentialRound.prepareReplay](../sdk/cliproxy/auth/conductor_mixed_selection.go) | 同一凭证准备和执行共用刷新机会。刷新后再次检查取消、请求体和视频能力。仅清理日志副本时仍能重试 |
| 普通执行或计数 | [executeModels 和 callUnary](../sdk/cliproxy/auth/conductor_mixed.go) | 共用模型池。计数调用 CountTokens，不套用生成的响应改写和图片费用投影 |
| 流式执行 | [openStream](../sdk/cliproxy/auth/conductor_mixed_stream.go) | 接收前失败由当前尝试释放执行权。成功交付流后，释放责任移交给流的结束处理 |
| 错误如何影响凭证 | [准备及执行失败](../sdk/cliproxy/auth/conductor_failure.go) | 保留状态码、来源、冷却与请求级停止策略。流式延迟报告由 streamFailure 处理 |
| AI Studio 事件 | [aiStudioStream](../internal/runtime/executor/aistudio_stream.go) | 分开处理 SSE 帧、完整 HTTP 返回和错误。取消时退出等待与交付。终态与用量可能分两帧到达 |

跨轮次的 `requestRounds` 只维护重试决策需要的信息。单轮的 `credentialRound` 引用该轮请求和选项，`mixedCredential` 持有当前凭证和模型路由。不要把一次请求的输入、连接或回调存入全局调度器。检查请求体是否可重放与释放凭证执行权是两个独立步骤。

### 热更新与并发

[路由策略](../sdk/cliproxy/auth/routing_snapshot.go)在逻辑请求开始时固定选择、重试、服务档位及错误处理选项。执行器和[模型解析](../sdk/cliproxy/auth/model_resolution.go)按尝试绑定，模型池轮转只能由实际执行推进。预览只读取模型和候选状态。凭证是否退役、模型是否可用、实时容量和额度许可仍需在使用时检查。已经撤销的额度许可不能靠重新开启设置恢复。

[就绪索引](../sdk/cliproxy/auth/scheduler_model.go)按优先级降序维护。只在持有对应渠道锁时借用优先级切片，避免原地修改或在解锁后保留。临时冷却仍参与重试层级，永久阻塞不参与。只有仍有可选 WebSocket 凭证时才限制传输方式。修改这一逻辑时对照[组合筛选测试](../sdk/cliproxy/auth/scheduler_priorities_test.go)。

[执行分派](../sdk/cliproxy/auth/provider_dispatch.go)在普通、流式和额度回退路径中共用图片与摘要规则。需要新增协议参数时，检查请求体释放、上游刷新、模型池重试和流结束后的清理。调度耗时通过管理器的 `SelectionMetricsSnapshot()` 按实例读取，同名包函数保留 SDK 的进程累计值。

## 增加一条重试规则

先区分规则作用于整轮、单个凭证还是单个模型。整轮的等待和预算在 `afterFailure` 中处理。仅跟某个提供商有关的协议错误在该执行器中分类，再由调度层按已有错误类型决定是否换号。对于需要兼容所有入口的改动，先在[共同用例](../sdk/cliproxy/auth/conductor_mixed_contract_test.go)里覆盖执行、计数与流式三种情况。

## 验证

在仓库根目录执行。基准测试使用本地模拟执行器。结构检查基线可替换为改动前的提交。

```sh
go test ./sdk/cliproxy/auth -run 'MixedRound|CredentialRetryRound|RefreshedCredential'
go test ./internal/runtime/executor -run 'AIStudio|GeminiStream'
go test -race ./sdk/cliproxy/auth ./sdk/cliproxy/executor ./internal/runtime/executor
go test ./sdk/cliproxy/auth -run '^$' -bench '^BenchmarkMixedRound$' -benchmem
go run ./tools/structure -base main
```
