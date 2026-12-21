# AGENTS.md

This repository contains the CPA server and SDK. Start with the [maintenance guide](docs/engineering_CN.md) for ownership, validation and rollback. Use the toolchain in [.go-version](.go-version).

## Maintaining these instructions

Track shared instructions in Git at the root and in the directories they govern. Put project-wide rules here. Use a nested AGENTS.md only for additional local constraints, link to the owning guide or check, and review it with the code it describes. Keep private notes in local excludes and secrets outside documentation.

## Public changes

Write for project users and maintainers. Keep examples reproducible with synthetic data. Exclude private hostnames, emails, machine paths, request data, credentials, personal preferences and task journals. Use `type(scope): summary` for a focused commit. Explain rationale, compatibility and verification in the body for substantive changes. Review the staged patch, all outgoing commits, author identity and release assets using the [publication checklist](docs/engineering_CN.md#公开文档和提交规范).

## Repositories and scope

- The project repository is [RoodraNambisa/CLIProxyAPI](https://github.com/RoodraNambisa/CLIProxyAPI). Use [router-for-me/CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI) for upstream comparisons. Confirm the remote and working tree before publishing.
- The [management panel](https://github.com/RoodraNambisa/Cli-Proxy-API-Management-Center) has its own build, release tag and AGENTS.md. Follow the [management contract](docs/management-contract_CN.md). Update the panel's pinned server commit after the coordinated server changes are published.
- Preserve SDK signatures, configuration compatibility, stored snapshots and wire behavior. Document migration and rollback for intentional changes. Releasing a version and deploying a service are separate operations.

## Working on a change

1. Identify the owner of each mutable state and what can invalidate it. Keep primary records, indexes and revisions atomic. Preserve lock order. Recheck ownership after external I/O before applying results.
2. Use the manager's injected model queries for selection, preview, retries and WebSocket recovery. Publish quota and cooldown changes after checking the active instance. See [execution](docs/execution_CN.md) and [WebSocket recovery](docs/websocket-recovery_CN.md).
3. Use the [catalog sync procedure](docs/model-catalog_CN.md). Review the upstream commit, locked inputs and local overrides together. Preserve custom catalogs and runtime refresh. Do not replace locked catalogs at build time.
4. Write behavior tests, including failure, replacement and recovery where relevant. For hot paths compare allocations and payload size on the same fixtures. Use disposable stores and synthetic credentials. Keep real secrets out of fixtures and reports.
5. Update the linked guide and corresponding automated checks when changing a boundary, command or contract. Keep thresholds in the [structure check](tools/structure/main.go) and [allocation limits](tools/allocation-limits.awk).

## Commands

Run from the repository root. Format changed Go files and review untracked files. Use a disposable output for the required compile check.

```sh
gofmt -w path/to/changed.go
go test -mod=readonly -run TestName ./path/to/pkg
out=$(mktemp -d)
go build -o "$out/test-output" ./cmd/server && rm "$out/test-output" && rmdir "$out"
bash tools/verify.sh --ci
go test -mod=readonly -race -count=1 -p 2 ./...
```

[Verification](tools/verify.sh) includes module integrity, formatting, structure, vet, full tests, performance budgets, production build and native [restart drill](docs/recovery_CN.md). The CI flag adds races for key shared-state packages. Run the full race command for cross-cutting concurrency changes.

Local development uses `go run ./cmd/server`. Configuration and auth directories can load credentials and .env settings. Use an isolated checkout, configuration and home for integration tests. Server tags may publish binaries and container images. Use server tags for server releases.

## Architecture
- `cmd/server/` — Server entrypoint
- `internal/api/` — Gin HTTP API (routes, middleware, modules)
- `internal/thinking/` — Main thinking/reasoning pipeline. `ApplyThinking()` (apply.go) parses suffixes (`suffix.go`, suffix overrides body), normalizes config to canonical `ThinkingConfig` (`types.go`), normalizes and validates centrally (`validate.go`/`convert.go`), then applies provider-specific output via `ProviderApplier`. Do not break this "canonical representation → per-provider translation" architecture.
- `internal/runtime/executor/` — Per-provider runtime executors (incl. Codex WebSocket)
- `internal/translator/` — Provider protocol translators (and shared `common`)
- `internal/registry/` — Model registry + remote updater (`StartModelsUpdater`); `--local-model` disables remote updates
- `internal/store/` — Storage implementations and secret resolution
- `internal/managementasset/` — Config snapshots and management assets
- `internal/cache/` — Request signature caching
- `internal/watcher/` — Config hot-reload and watchers
- `internal/wsrelay/` — WebSocket relay sessions
- `internal/usage/` — Usage and token accounting. Keep lifetime totals independent of retained detail and disk policy. Test index eviction, snapshots and replay together.
- `internal/tui/` — Bubbletea terminal UI (`--tui`, `--standalone`)
- `sdk/cliproxy/` — Embeddable SDK entry (service/builder/watchers/pipeline)
- `test/` — Cross-module integration tests

## Code Conventions
- Keep changes small and simple (KISS)
- Comments in English only
- If editing code that already contains non-English comments, translate them to English (don’t add new non-English comments)
- For user-visible strings, keep the existing language used in that file/area
- New Markdown docs should be in English unless the file is explicitly language-specific (e.g. `README_CN.md`)
- As a rule, do not make standalone changes to `internal/translator/`. You may modify it only as part of broader changes elsewhere.
- If a task requires changing only `internal/translator/`, run `gh repo view --json viewerPermission -q .viewerPermission` to confirm you have `WRITE`, `MAINTAIN`, or `ADMIN`. If you do, you may proceed; otherwise, file a GitHub issue including the goal, rationale, and the intended implementation code, then stop further work.
- `internal/runtime/executor/` should contain executors and their unit tests only. Place any helper/supporting files under `internal/runtime/executor/helps/`.
- Follow `gofmt`; keep imports goimports-style; wrap errors with context where helpful
- Do not use `log.Fatal`/`log.Fatalf` (terminates the process); prefer returning errors and logging via logrus
- Shadowed variables: use method suffix (`errStart := server.Start()`)
- Wrap defer errors: `defer func() { if err := f.Close(); err != nil { log.Errorf(...) } }()`
- Use structured logrus fields and keep secrets out of logs
- Avoid panics in HTTP handlers; prefer logged errors and meaningful HTTP status codes
- Timeouts are allowed only during credential acquisition; after an upstream connection is established, do not set timeouts for any subsequent network behavior. Intentional exceptions that must remain allowed are the Codex websocket liveness deadlines in `internal/runtime/executor/codex_websocket_session.go`, the wsrelay session deadlines in `internal/wsrelay/session.go`, the management APICall timeout in `internal/api/handlers/management/api_tools.go`, and the `cmd/fetch_antigravity_models` utility timeouts
- Explicitly configured logical image request budgets (`images.codex-request-timeout-seconds` and `images.chatgpt-web.request-timeout-seconds`) are also allowed. They default to disabled, share one start time across retries and n aggregation, and cancel request-owned work without adding global transport timeouts.
- The opt-in `images.chatgpt-web.bootstrap-timeout-seconds` budget may bound a pre-generation homepage GET, including redirects and body reads. It uses isolated request-owned connections and shares the logical image budget across retries; it must not introduce global transport deadlines or replay image submissions.
- Explicit remote Sentinel RPC budgets and bounded solver maintenance/drain lifetimes are allowed. RPC phases and retries share one computation budget; official HTTP connections retain their existing timeout behavior.
