package executor

import (
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// SessionRuntime belongs to one service. Replacing an executor changes the
// transport configuration, but leaves ongoing conversations with their owner.
// Call Close only when that owner stops. A zero value is ready to use.
type SessionRuntime struct {
	codex      codexWebsocketSessionStore
	xai        codexWebsocketSessionStore
	xaiIDs     xaiWebsocketIDStateStore
	originOnce sync.Once
	origins    *codexTurnStateOriginTracker
}

func (r *SessionRuntime) turnOrigins() *codexTurnStateOriginTracker {
	r.originOnce.Do(func() { r.origins = newCodexTurnStateOriginTracker(codexTurnStateOriginLimit, codexTurnStateOriginTTL) })
	return r.origins
}

// Codex binds both transports to the same account history.
func (r *SessionRuntime) Codex(cfg *config.Config) *CodexAutoExecutor {
	return newCodexAutoExecutor(&CodexExecutor{cfg: cfg, turnOrigins: r.turnOrigins()}, &r.codex, true)
}

// XAI preserves ID mappings as well as sockets across configuration refreshes.
func (r *SessionRuntime) XAI(cfg *config.Config) *XAIAutoExecutor {
	return &XAIAutoExecutor{
		httpExec:       NewXAIExecutor(cfg),
		wsExec:         &XAIWebsocketsExecutor{XAIExecutor: NewXAIExecutor(cfg), store: &r.xai, idStore: &r.xaiIDs},
		sharedSessions: true,
	}
}

// Close seals the stores before closing individual sockets. Delayed dials
// and queued turns cannot repopulate the maps via an old executor.
func (r *SessionRuntime) Close() {
	codex := r.codex.detachAll(nil, true)
	xai := r.xai.detachAll(&r.xaiIDs, true)
	origins := r.turnOrigins()
	origins.mu.Lock()
	origins.origins = nil
	origins.mu.Unlock()
	for _, sess := range codex {
		closeCodexWebsocketSession(sess, "service_shutdown")
		sess.notifyUpstreamDisconnect(errCodexWebsocketSessionTerminated)
	}
	for _, sess := range xai {
		closeXAIWebsocketSession(sess, "service_shutdown")
		sess.notifyUpstreamDisconnect(errXAIWebsocketSessionTerminated)
	}
}

// The transport lock always precedes the optional transcript lock. Removing
// ID entries unlinks idle timers and makes any outstanding release a no-op.
func (store *codexWebsocketSessionStore) detachAll(ids *xaiWebsocketIDStateStore, seal bool) map[string]*codexWebsocketSession {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.closed = store.closed || seal
	sessions := store.sessions
	store.sessions = nil
	if ids != nil {
		ids.mu.Lock()
		ids.closed = ids.closed || seal
		for id := range ids.sessions {
			ids.removeLocked(id)
		}
		ids.sessions = nil
		ids.mu.Unlock()
	}
	return sessions
}
