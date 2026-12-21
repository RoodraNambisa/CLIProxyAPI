# CPA server and SDK

Use the [engineering guide](docs/engineering_CN.md) to locate the owner of a change. Read the [repository and release rules](docs/governance_CN.md) before publishing.

## Change boundaries

- Keep SDK signatures, stored data, config defaults and protocol behavior compatible. Follow the [management contract](docs/management-contract_CN.md) for coordinated panel changes.
- Keep credentials and indexes consistent under their owner's lock. Recheck identity after I/O. Use the injected model catalog and the [catalog update procedure](docs/model-catalog_CN.md).
- Preserve [request lifetimes](docs/execution_CN.md) and [stream recovery](docs/websocket-recovery_CN.md). Check the documented network budgets before changing timeouts.
- Follow the [Go conventions](docs/engineering_CN.md#实现约定) and the translator path policy. Add regression cases for cancellation, stale results and recovery where relevant.

## Verification

Use [.go-version](.go-version), format changed Go files and run focused tests. Run `bash tools/verify.sh --ci` before release. For shared-state changes also run `go test -mod=readonly -race -count=1 -p 2 ./...`. See the engineering guide for the standalone build and recovery drill.

## Shared instructions

Track root and nested `AGENTS.md` files with the code they govern. Keep only directory-specific differences in nested files. Update the guide, tests and checks together. Use synthetic examples and review all outgoing files, commits and artifacts for sensitive data.
