# 内置模型目录维护

内置目录来自 [router-for-me/models](https://github.com/router-for-me/models)。[版本清单](../internal/registry/models/catalog.lock.json)记录上游提交、上游文件摘要和本项目实际打包的摘要。读模型时用名称和渠道识别，摘要只用于构建校验。

## 运行时作用范围

内置定义与运行时加载的来源由进程共享。[发布目录](../internal/registry/catalog_sources.go)完成后，[刷新订阅](../internal/registry/model_refresh.go)通知每个活跃服务重新登记受影响的模型。各服务分别管理订阅。停止一个服务后，其余订阅继续工作。Codex 目录更新会保留仍然有效的冷却状态，并清理移除路线对应的状态。

动态注册属于核心管理器选用的目录。默认管理器沿用共享目录。需要同名凭证独立注册时，参考 [SDK 注册示例](sdk-advanced_CN.md#3-注册模型)，并为不同服务分别指定存储、配置和监听地址。独立目录不会隔离进程级日志、默认插件、默认用量管理器或内置定义来源。

排查“列表有模型但请求不可用”时，按顺序核对目标服务的动态注册、调用密钥的可见范围、凭证当前的可用性和协议入口。管理端汇总与受限密钥看到的列表可能不同。对照[双实例刷新](../sdk/cliproxy/codex_catalog_refresh_test.go)、[指定凭证与后缀解析](../sdk/api/handlers/internal/modelroute/route_test.go)及[尝试期间模型能力变化](../internal/runtime/executor/helps/model_scope_test.go)。

## 更新与核对

准备一个独立的上游模型仓库副本。从 CPA 仓库根目录运行以下命令。

```sh
git -C ../models fetch origin main
go run ./tools/catalogsync -source ../models -ref origin/main -check
```

检查只读工作区与上游提交。内容或清单不同会返回非零状态。先确认差异来自上游更新，保留有意的本地改动。确认需要更新时再写入。

```sh
go run ./tools/catalogsync -source ../models -ref origin/main
git diff --stat -- internal/registry/models
go test ./tools/catalogsync ./internal/registry ./sdk/cliproxy ./sdk/api/handlers/openai
```

同步工具先把引用解析成一个提交，再读取其中的三个 Git 对象。未提交的本地修改不会混入。要复核历史版本，把 `origin/main` 替换为清单中的完整提交号。提交前一并核对默认模型、各订阅分组、最低客户端版本、可切换的推理强度和模型输入输出能力。使用 `go test ./...` 检查提供商及协议转换的关联行为。

- 普通目录省略已移除的 Gemini CLI 分组及 Codex 的逐模型请求头覆盖。Codex 客户端模板和 Devin 目录保留上游原文。模型数据不能修改本地凭证或客户端配置。
- 旧版远程目录缺少 Copilot、Meta 或 Google Ultra 时，回退到当前包的相应分组。图片、Live、Realtime 在各自的凭证和协议条件满足后才注册。
- 升级时退出默认列表的旧型号只保留[兼容元数据](../internal/registry/legacy_models.json)，来源是升级前的目录。明确配置的旧别名可以引用原有渠道与订阅范围中的型号，仍受排除规则限制。自定义目录优先，别名不会给账号增加上游权限。筛选器的允许列表只筛选已有模型。
- 若提供商共享同一模型 ID，优先选取指定提供商的静态能力。自定义渠道显式输入能力、上下文与参数选项仍有优先权。
- Copilot 的协议、默认工具选择和推理设置还要核对 [兼容表](../internal/auth/copilot/compat.json)。以账号可用端点为准，切换协议时不能套用原端点的默认值。Devin 的模型 ID 要同时核对推理档位、上下文后缀及默认选择。
- Claude Opus 和 Sonnet 5.5、5.6 的强制工具选择转成 `auto`，保留原有推理历史。5.6 仅使用自适应推理，关闭思考的请求默认映射到 `low`。显式请求参数规则仍在适配后生效。
- 切换目录时按模型名定位测试样例。校验客户端模板时保留大整数精度、旧版指令修正与未来字段，避免把数组顺序当作模型身份。

## 导出单个账号的可用模型

[Antigravity 导出工具](../cmd/fetch_antigravity_models)读取指定目录中首个启用的 Antigravity 凭证，向上游查询该账号可见的模型。请使用单独的测试目录。输出路径指向已有普通文件时，成功导出会替换该文件，建议先备份。导出结果仅供核对，不会更新内置目录。

```sh
go run ./cmd/fetch_antigravity_models --auths-dir ./test-auths --output ./antigravity_models.json
```

各来源共用 30 秒预算，单次响应上限为 16 MiB。代理无效、连接失败、响应不完整或过滤后没有可用模型时，工具不会用空结果覆盖原文件。只在同目录临时文件写入完成后替换输出，不跟随输出路径的符号链接。

## 发布和回退

构建只读标签提交里的文件。启动时与运行中的目录更新机制不变，`--local-model` 和自定义来源仍按原策略工作。判断故障时先区分内置数据与运行时覆盖，记录实际来源、更新时间、配置及生效的凭证分组。需要回退内置数据时，恢复上一个经验证提交里的三份目录和清单，重跑契约、兼容和完整测试后发布新版本。运行时来源问题单独处理。
