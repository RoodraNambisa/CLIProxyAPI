package executor

// RequiresCodexRefreshGrant marks executors that cannot renew access without
// a local OAuth grant. SDK executors may use an independent credential source.
func (*CodexExecutor) RequiresCodexRefreshGrant() {}

// RequiresCodexRefreshGrant mirrors the HTTP executor used by Refresh.
func (*CodexAutoExecutor) RequiresCodexRefreshGrant() {}
