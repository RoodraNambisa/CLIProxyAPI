# CPA 服务端与 SDK 开发指南

修改前先查[工程指南](docs/engineering_CN.md)，确认哪个模块负责相关数据和行为。同步分支、提交 PR 或发布版本时，遵循[仓库治理与安全发布规范](docs/governance_CN.md)。

## 修改边界

- 保持 SDK 接口签名、存储格式、配置默认值和协议行为兼容。涉及管理面板时，按[管理接口契约](docs/management-contract_CN.md)核对两端变化。
- 在同一把锁的保护下更新凭证和关联索引。完成 I/O 后，先确认凭证身份和版本仍然有效，再写回结果。使用注入的模型目录，按[更新流程](docs/model-catalog_CN.md)同步上游数据。
- 保持[请求生命周期](docs/execution_CN.md)和[流式恢复](docs/websocket-recovery_CN.md)的语义。调整超时前先核对相应阶段的网络时限。
- 遵循 [Go 实现约定](docs/engineering_CN.md#实现约定)和翻译器目录的变更规则。按影响补充取消、迟到响应和故障恢复的回归用例。

## 验证

使用 [.go-version](.go-version) 指定的工具链。对改动的 Go 文件运行 `gofmt`，先测试受影响的包。发布前运行 `bash tools/verify.sh --ci`。涉及共享状态时，另行运行 `go test -mod=readonly -race -count=1 -p 2 ./...`。独立构建和重启恢复演练见工程指南。

## 维护说明

根目录和子目录的 `AGENTS.md` 随代码提交。子目录只写本目录特有的约束，详细说明放在 `docs`。规则变更时同步更新文档、测试和检查脚本。

修改代码时核对文档影响，在同一批变更中更新受影响的说明。已有多种语言版本的文档要[同步更新并验证](docs/governance_CN.md#代码与多语言文档同步)。

示例使用合成数据，推送前检查文件、提交说明和发布物中是否含有敏感信息。
