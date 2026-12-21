# SDK watcher integration

[简体中文](sdk-watcher_CN.md)

The [embedded service](sdk-usage.md) watches the configured file and credential directory. A credential edit can update the running service without reloading every credential. This guide describes the default watcher and the parts a host application can control.

## Update queue contract

- `watcher.AuthUpdate` carries an `ID` and an `Action`. Credential changes use `add`, `modify` and `delete`. Additions and edits carry an `Auth` snapshot. Deletions can omit it.
- During startup, `Service.Run` calls `ensureAuthUpdateQueue` to create a buffered channel of 256 entries and start `consumeAuthUpdates`. It then invokes `WatcherWrapper.SetAuthUpdateQueue` before starting the watcher.
- The consumer calls `handleAuthUpdate` and drains pending updates while checking for cancellation. Internal control messages also coordinate dependency reconciliation and completion.

## High-frequency changes

The [dispatcher](../internal/watcher/dispatcher.go) keeps a map of pending updates and a list of their keys in arrival order. A second update for the same credential ID can replace the first **before the batch leaves the dispatcher**. For example, an edit followed by a deletion can be delivered as one deletion. An earlier batch already handed to the consumer can still take effect.

Dispatch and consumption run independently. A full service channel can delay delivery. The 256-entry limit applies to the channel, while the pending map can still grow with distinct IDs. Avoid depending on every intermediate state. Stopping the watcher cancels dispatch.

## Integrating a host application

1. Supply the configuration and its path to `cliproxy.NewBuilder`. Start the built service with `Run(ctx)`. The service owns its queue and starts the default watcher. A host does not call the unexported queue helpers.
2. Use `WithWatcherFactory` only if you need to customize creation. Keep configuration reloads separate from credential updates. See the [startup sequence](../sdk/cliproxy/service_startup.go) and [consumer](../sdk/cliproxy/service_auth_updates.go).
3. If you own a `WatcherWrapper` that implements waiting, use `WaitForAuthUpdates(ctx)` with a deadline to wait for previously dispatched updates. Changes still waiting for a filesystem event are outside that guarantee. Handle cancellation or a stopped queue.
4. Cancel the service context when shutting down. Test repeated saves, replacement with the same name, deletion, queued work and cancellation.
