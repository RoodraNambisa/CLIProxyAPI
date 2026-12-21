# SDK 文件监听与凭证更新

[English](sdk-watcher.md)

[内嵌服务](sdk-usage_CN.md)会监听配置文件和凭证目录。单个凭证发生变化时，服务可以只更新受影响的记录。以下说明默认监听器的行为，以及宿主程序可以控制的部分。

## 更新队列契约

- `watcher.AuthUpdate` 包含凭证标识 `ID` 和操作 `Action`。凭证变更分为 `add`、`modify` 和 `delete`。新增和修改携带 `Auth` 快照，删除时可以省略。
- 启动时，`Service.Run` 调用 `ensureAuthUpdateQueue`，创建容量为 256 的缓冲通道并启动 `consumeAuthUpdates`。随后调用 `WatcherWrapper.SetAuthUpdateQueue` 接入通道，再启动监听器。
- 消费端调用 `handleAuthUpdate`，在处理积压更新的同时检查取消信号。内部控制消息还负责协调依赖更新和处理完成通知。

## 高频变更处理

[分发器](../internal/watcher/dispatcher.go)用映射保存待发更新，另用列表记录首次到达的顺序。**批次发出前**，同一凭证 ID 的新事件可以替换旧事件。例如先修改再删除，可能只发出删除事件。已经交给消费端的上一批事件仍可能生效。

分发和消费分别运行。服务通道写满时，投递可能延迟。256 条的容量限制只适用于通道，待发映射仍会随不同凭证 ID 的数量增加。业务逻辑不应依赖每个中间状态都可见。停止监听器时会取消分发。

## 宿主程序接入

1. 将配置和路径交给 `cliproxy.NewBuilder`，构建服务后调用 `Run(ctx)`。服务负责创建队列和启动默认监听器。宿主程序无需调用未导出的内部函数。
2. 需要自定义创建过程时再使用 `WithWatcherFactory`。配置重载与凭证增量更新分别处理。参见[启动顺序](../sdk/cliproxy/service_startup.go)和[消费逻辑](../sdk/cliproxy/service_auth_updates.go)。
3. 如果持有支持等待的 `WatcherWrapper`，可调用 `WaitForAuthUpdates(ctx)`，为等待设置截止时间。它只等待此前已分发的更新，尚未产生文件事件的改动不在保证范围内。处理取消和队列停止的情况。
4. 关闭服务时取消运行上下文。测试连续保存、同名替换、删除、排队中的更新及取消。
