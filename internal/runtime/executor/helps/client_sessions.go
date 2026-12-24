package helps

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// ClientSessions keeps client-visible continuity inside one service. It may
// be shared by successive executor configurations. A zero value is ready.
type ClientSessions struct {
	transient    clientHistory
	replay       codexReplayHistory
	prompts      sessionValueCache
	instructions sessionValueCache
	results      sessionValueCache
}

var standaloneClients ClientSessions

func (s *ClientSessions) owner() *ClientSessions {
	if s == nil {
		return &standaloneClients
	}
	return s
}

func (s *ClientSessions) Close() {
	if s == nil {
		return
	}
	s.history().close()
	s.replay.close()
	s.prompts.close()
	s.instructions.close()
	s.results.close()
}

const maxPrompts = 16384

func promptCacheLookupKey(from translator.Format, caller, model, clientID string) [32]byte {
	encoded, _ := json.Marshal([4]string{from.String(), caller, model, clientID})
	return sha256.Sum256(encoded)
}

// PromptCacheID is shared by HTTP and WebSocket. Explicit Responses keys
// pass through unchanged. Synthesized IDs are private to one caller.
func (s *ClientSessions) PromptCacheID(ctx context.Context, from translator.Format, req core.Request, opts core.Options) (string, error) {
	var model, clientID string
	switch from {
	case translator.FormatOpenAIResponse:
		return gjson.GetBytes(req.Payload, "prompt_cache_key").String(), nil
	case translator.FormatClaude:
		user := gjson.GetBytes(req.Payload, "metadata.user_id")
		if !user.Exists() {
			return "", nil
		}
		model, clientID = req.Model, user.String()
	case translator.FormatOpenAI:
	default:
		return "", nil
	}
	caller := explicitCaller(ctx, req, opts)
	if caller == "" && from == translator.FormatOpenAI {
		return "", nil
	}
	key := promptCacheLookupKey(from, caller, model, clientID)
	store := &s.owner().prompts
	resolve := func(candidate string) string {
		return store.load(key, candidate, false, time.Now(), time.Hour, maxPrompts, maxPrompts*64)
	}
	if value := resolve(""); value != "" {
		return value, nil
	}
	candidate, err := NewCodexUUIDv7()
	if err != nil {
		return "", err
	}
	// A racing initial request may have won during generation. Use the winner.
	if id := resolve(candidate); id != "" {
		return id, nil
	}
	// A late request after shutdown must not populate the store.
	return candidate, nil
}
