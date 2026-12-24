package management

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

func (sessions *oauthSessionStore) waitCodeCallback(ctx context.Context, dir, provider, state string) (map[string]string, bool) {
	if provider == "codex" && isCodexRecoveryState(state) {
		return sessions.waitCodexRecovery(ctx, state)
	}
	path := filepath.Join(dir, fmt.Sprintf(".oauth-%s-%s.oauth", provider, state))
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil && sessions.IsPending(state, provider) {
		if data, err := os.ReadFile(path); err == nil {
			var payload map[string]string
			_ = json.Unmarshal(data, &payload)
			_ = os.Remove(path)
			return payload, true
		}
		select {
		case <-ctx.Done():
			return nil, false
		case <-ticker.C:
		}
	}
	return nil, false
}
