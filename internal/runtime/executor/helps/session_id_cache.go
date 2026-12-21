package helps

import (
	"context"
	"crypto/sha256"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

const sessionIDTTL = time.Hour
const maxClientSessions = 16384

// Short-lived continuity data belongs to the same service as the sockets.
// Keep only fixed-size lookup keys. No request or account material is held.
type clientHistory struct {
	users    *cache.IdleLRU[string]
	profiles *cache.IdleLRU[ClaudeDeviceProfile]
	once     sync.Once
	sessions *cache.IdleLRU[string]
	turns    *cache.IdleLRU[uint64]
}

func (s *ClientSessions) history() *clientHistory {
	h := &s.owner().transient
	h.once.Do(func() {
		h.users = cache.NewIdleLRU[string](userIDTTL, maxClientSessions, 4<<20)
		h.profiles = cache.NewIdleLRU[ClaudeDeviceProfile](claudeDeviceProfileTTL, 4096, 4<<20)
		h.sessions = cache.NewIdleLRU[string](sessionIDTTL, maxClientSessions, maxClientSessions*64)
		h.turns = cache.NewIdleLRU[uint64](0, defaultMaxSessionTurnCounters, defaultMaxSessionTurnCounters)
	})
	return h
}

func (h *clientHistory) close() {
	h.users.Close()
	h.profiles.Close()
	h.sessions.Close()
	h.turns.Close()
}

func historyKey(namespace, owner, value string) string {
	digest := sha256.New()
	for _, part := range []string{namespace, owner, value} {
		var size [20]byte
		digest.Write(strconv.AppendInt(size[:0], int64(len(part)), 10))
		digest.Write([]byte{':'})
		digest.Write([]byte(part))
	}
	var result [32]byte
	return string(digest.Sum(result[:0]))
}

func stableSessionID(store *cache.IdleLRU[string], key string, create func() string) string {
	if v, ok := store.Get(key); ok {
		return v
	}
	candidate := create()
	return store.Update(key, func(v string, found bool) (string, int64) {
		if !found {
			v = candidate
		}
		return v, int64(len(v))
	})
}

func (s *ClientSessions) CachedSessionID(scope string) string {
	if scope == "" {
		return uuid.NewString()
	}
	return stableSessionID(s.history().sessions, historyKey("session", "", scope), uuid.NewString)
}

func (s *ClientSessions) ComposerSessionID(ctx context.Context, req core.Request, opts core.Options, model, id string) string {
	return stableSessionID(s.history().sessions, historyKey(model, explicitCaller(ctx, req, opts), id), uuid.NewString)
}

// turn is zero-based and advances only this caller's conversation. The
// upstream session ID is unmodified; this key never goes on the wire.
func (s *ClientSessions) turn(owner, sessionID string) int {
	id := strings.TrimSpace(sessionID)
	if id == "" {
		return 0
	}
	next := s.history().turns.Update(historyKey("turn", owner, id), func(total uint64, _ bool) (uint64, int64) { return total + 1, 1 })
	return int(next - 1)
}

// DevinConversation carries the counter owner through encoding without
// retaining headers, credentials or the request payload.
type DevinConversation struct {
	sessions *ClientSessions
	caller   string
}

func (s *ClientSessions) DevinConversation(ctx context.Context, req core.Request, opts core.Options) DevinConversation {
	return DevinConversation{sessions: s, caller: historyKey("devin", "", explicitCaller(ctx, req, opts))}
}
