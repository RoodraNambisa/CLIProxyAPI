package executor

import (
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"golang.org/x/sync/singleflight"
)

// SessionRuntime belongs to one service. Replacing an executor changes the
// transport configuration, but leaves ongoing conversations with their owner.
// Call Close only when that owner stops. A zero value is ready to use.
type SessionRuntime struct {
	metaRefresh      singleflight.Group
	clients          helps.ClientSessions
	aliases          cache.CodexIdentityAliases
	codex            codexWebsocketSessionStore
	xai              codexWebsocketSessionStore
	xaiIDs           xaiWebsocketIDStateStore
	conversationOnce sync.Once
	conversations    *cache.Conversations
	originOnce       sync.Once
	origins          *codexTurnStateOriginTracker
}

func (r *SessionRuntime) turnOrigins() *codexTurnStateOriginTracker {
	r.originOnce.Do(func() { r.origins = newCodexTurnStateOriginTracker(codexTurnStateOriginLimit, codexTurnStateOriginTTL) })
	return r.origins
}

// Codex binds both transports to the same account history.
func (r *SessionRuntime) Codex(cfg *config.Config) *CodexAutoExecutor {
	return newCodexAutoExecutor(&CodexExecutor{cfg: cfg, clients: &r.clients, aliases: &r.aliases, turnOrigins: r.turnOrigins()}, &r.codex, true)
}

func (r *SessionRuntime) conversationCache() *cache.Conversations {
	r.conversationOnce.Do(func() { r.conversations = cache.NewConversations() })
	return r.conversations
}

// Claude uses the same service-owned search history as Responses.
func (r *SessionRuntime) Claude(cfg *config.Config) *ClaudeExecutor {
	return &ClaudeExecutor{cfg: cfg, clients: &r.clients}
}

// Antigravity preserves the caller's tool replay across upstream failover.
func (r *SessionRuntime) Antigravity(cfg *config.Config) *AntigravityExecutor {
	e := NewAntigravityExecutor(cfg)
	e.conversations = r.conversationCache()
	return e
}

// Meta coalesces refreshes only among executors owned by this service.
func (r *SessionRuntime) Meta(cfg *config.Config) *MetaExecutor {
	return &MetaExecutor{cfg: cfg, refresh: &r.metaRefresh}
}

// Devin keeps a per-caller turn counter when an executor is reconfigured.
func (r *SessionRuntime) Devin(cfg *config.Config) *DevinExecutor {
	return &DevinExecutor{cfg: cfg, clients: &r.clients}
}

// XAI preserves ID mappings as well as sockets across configuration refreshes.
func (r *SessionRuntime) XAI(cfg *config.Config) *XAIAutoExecutor {
	e := &XAIExecutor{cfg: cfg, clients: &r.clients, conversations: r.conversationCache()}
	return &XAIAutoExecutor{
		httpExec:       e,
		wsExec:         &XAIWebsocketsExecutor{XAIExecutor: e, store: &r.xai, idStore: &r.xaiIDs},
		sharedSessions: true,
	}
}

// Close seals the stores before closing individual sockets. Delayed dials
// and queued turns cannot repopulate the maps via an old executor.
func (r *SessionRuntime) Close() {
	r.clients.Close()
	r.aliases.Close()
	r.conversationCache().Close()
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
