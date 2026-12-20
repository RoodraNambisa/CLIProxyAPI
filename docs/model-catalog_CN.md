# 内置模型目录维护

内置目录来自 [router-for-me/models](https://github.com/router-for-me/models)。[版本清单](../internal/registry/models/catalog.lock.json)记录上游提交、上游文件摘要和本项目实际打包的摘要。读模型时用名称和渠道识别，摘要只用于构建校验。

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
- 切换目录时按模型名定位测试样例。校验客户端模板时保留大整数精度、旧版指令修正与未来字段，避免把数组顺序当作模型身份。

## 发布和回退

构建只读标签提交里的文件。启动时与运行中的目录更新机制不变，`--local-model` 和自定义来源仍按原策略工作。判断故障时先区分内置数据与运行时覆盖，记录实际来源、更新时间、配置及生效的凭证分组。需要回退内置数据时，恢复上一个经验证提交里的三份目录和清单，重跑契约、兼容和完整测试后发布新版本。运行时来源问题单独处理。
