package auth

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/session"
	"github.com/tidwall/gjson"
)

// sessionPattern matches Claude Code user_id format:
// user_{hash}_account__session_{uuid}
var sessionPattern = regexp.MustCompile(`_session_([a-f0-9-]+)$`)

// ExtractSessionID extracts session identifier from multiple sources.
// Priority order:
//  1. metadata.user_id (Claude Code format with _session_{uuid}) - highest priority for Claude Code clients
//  2. X-Session-ID header
//  3. Session-Id / Session_id header (Codex)
//  4. X-Client-Request-Id header (PI)
//  5. metadata.user_id (non-Claude Code format)
//  6. conversation_id field in request body
//  7. Explicit prompt_cache_key
//  8. Stable hash from first few messages content (fallback)
func ExtractSessionID(headers http.Header, payload []byte, metadata map[string]any) string {
	primary, _ := extractSessionIDs(headers, payload, metadata)
	return primary
}

// extractSessionIDs returns (primaryID, fallbackID) for session affinity.
// primaryID: full hash including assistant response (stable after first turn)
// fallbackID: short hash without assistant (used to inherit binding from first turn)
func extractSessionIDs(headers http.Header, payload []byte, metadata map[string]any) (string, string) {
	return extractSessionIDsWithHistory(nil, headers, payload, metadata, true)
}

// SessionResolver reads only aliases registered for this request's manager.
func SessionResolver(ctx context.Context) session.Resolver {
	if aliases := CodexAliasesFromContext(ctx); aliases != nil {
		return session.Resolver{Aliases: aliases}
	}
	return session.Resolver{}
}

// SessionIDFromContext applies the same identity lookup used by the selector.
func SessionIDFromContext(ctx context.Context, headers http.Header, payload []byte, metadata map[string]any) string {
	primary, _ := extractSessionIDsWithHistory(ctx, headers, payload, metadata, true)
	return primary
}

func extractSessionIDsWithHistory(ctx context.Context, headers http.Header, payload []byte, metadata map[string]any, useHistory bool) (string, string) {
	if grok, _ := metadata[grokSessionIdentityMetadataKey].(bool); grok {
		if identity, ok := SessionResolver(ctx).ExtractGrokExplicitIdentity(headers, payload, ""); ok {
			return identity.SessionID, ""
		}
		if !useHistory {
			return "", ""
		}
		return extractMessageHashIDs(payload)
	}
	if sid := strings.TrimSpace(headers.Get("X-Grok-Session-Id")); sid != "" {
		return "grok:" + sid, ""
	}
	// 1. metadata.user_id with Claude Code session format (highest priority)
	userID := affinityBodyField(payload, "metadata.user_id").String()
	if len(payload) > 0 {
		if userID != "" {
			// Old format: user_{hash}_account__session_{uuid}
			if matches := sessionPattern.FindStringSubmatch(userID); len(matches) >= 2 {
				id := "claude:" + matches[1]
				return id, ""
			}
			// New format: JSON object with session_id field
			// e.g. {"device_id":"...","account_uuid":"...","session_id":"uuid"}
			if len(userID) > 0 && userID[0] == '{' {
				if sid := gjson.Get(userID, "session_id").String(); sid != "" {
					return "claude:" + sid, ""
				}
			}
		}
	}

	// 2. X-Session-ID header
	if headers != nil {
		if sid := headers.Get("X-Session-ID"); sid != "" {
			return "header:" + sid, ""
		}
	}

	// 3. Session-Id / Session_id header (Codex)
	if headers != nil {
		if sid := headers.Get("Session-Id"); sid != "" {
			return "codex:" + SessionResolver(ctx).Canonical(sid), ""
		}
		if sid := headers.Get("Session_id"); sid != "" {
			return "codex:" + SessionResolver(ctx).Canonical(sid), ""
		}
	}

	// 4. X-Client-Request-Id header (PI)
	if headers != nil {
		if rid := headers.Get("X-Client-Request-Id"); rid != "" {
			return "clientreq:" + rid, ""
		}
	}

	if len(payload) == 0 {
		if sid := strings.TrimSpace(headers.Get("X-Grok-Conv-Id")); sid != "" {
			return "grok:" + sid, ""
		}
		return "", ""
	}

	// 5. metadata.user_id (non-Claude Code format)
	if userID != "" {
		return "user:" + userID, ""
	}

	// 6. conversation_id field
	if convID := affinityBodyField(payload, "conversation_id").String(); convID != "" {
		return "conv:" + convID, ""
	}

	// 7. Preserve explicit conversation identifiers ahead of the cache key.
	if util.JSONMayContainAnyField(payload, "prompt_cache_key") {
		if id := SessionResolver(ctx).PromptCacheIdentity(payload); id != "" {
			return id, ""
		}
	}

	if sid := strings.TrimSpace(headers.Get("X-Grok-Conv-Id")); sid != "" {
		return "grok:" + sid, ""
	}
	// 8. Hash-based fallback from message content
	if !useHistory {
		return "", ""
	}
	return extractMessageHashIDs(payload)
}

func affinityBodyField(payload []byte, path string) gjson.Result {
	field, _, _ := strings.Cut(path, ".")
	if !util.JSONMayContainAnyField(payload, field) {
		return gjson.Result{}
	}
	return gjson.GetBytes(payload, path)
}

func extractMessageHashIDs(payload []byte) (primaryID, fallbackID string) {
	var systemPrompt, firstUserMsg, firstAssistantMsg string

	// OpenAI/Claude messages format
	messages := affinityBodyField(payload, "messages")
	if messages.Exists() && messages.IsArray() {
		messages.ForEach(func(_, msg gjson.Result) bool {
			role := msg.Get("role").String()
			content := extractMessageContent(msg.Get("content"))
			if content == "" {
				return true
			}

			switch role {
			case "system":
				if systemPrompt == "" {
					systemPrompt = content
				}
			case "user":
				if firstUserMsg == "" {
					firstUserMsg = content
				}
			case "assistant":
				if firstAssistantMsg == "" {
					firstAssistantMsg = content
				}
			}

			if systemPrompt != "" && firstUserMsg != "" && firstAssistantMsg != "" {
				return false
			}
			return true
		})
	}

	// Claude API: top-level "system" field (array or string)
	if systemPrompt == "" {
		topSystem := affinityBodyField(payload, "system")
		if topSystem.Exists() {
			if topSystem.IsArray() {
				topSystem.ForEach(func(_, part gjson.Result) bool {
					if text := part.Get("text").String(); text != "" && systemPrompt == "" {
						systemPrompt = text
						return false
					}
					return true
				})
			} else if topSystem.Type == gjson.String {
				systemPrompt = topSystem.String()
			}
		}
	}

	// Gemini format
	if systemPrompt == "" && firstUserMsg == "" {
		sysInstr := affinityBodyField(payload, "systemInstruction.parts")
		if sysInstr.Exists() && sysInstr.IsArray() {
			sysInstr.ForEach(func(_, part gjson.Result) bool {
				if text := part.Get("text").String(); text != "" && systemPrompt == "" {
					systemPrompt = text
					return false
				}
				return true
			})
		}

		contents := affinityBodyField(payload, "contents")
		if contents.Exists() && contents.IsArray() {
			contents.ForEach(func(_, msg gjson.Result) bool {
				role := msg.Get("role").String()
				msg.Get("parts").ForEach(func(_, part gjson.Result) bool {
					text := part.Get("text").String()
					if text == "" {
						return true
					}
					switch role {
					case "user":
						if firstUserMsg == "" {
							firstUserMsg = text
						}
					case "model":
						if firstAssistantMsg == "" {
							firstAssistantMsg = text
						}
					}
					return false
				})
				if firstUserMsg != "" && firstAssistantMsg != "" {
					return false
				}
				return true
			})
		}
	}

	// OpenAI Responses API format (v1/responses)
	if systemPrompt == "" && firstUserMsg == "" {
		if instr := affinityBodyField(payload, "instructions").String(); instr != "" {
			systemPrompt = instr
		}

		input := affinityBodyField(payload, "input")
		if input.Type == gjson.String {
			firstUserMsg = input.Str
		} else if input.IsArray() {
			input.ForEach(func(_, item gjson.Result) bool {
				itemType := item.Get("type").String()
				if itemType == "reasoning" {
					return true
				}
				// Skip non-message typed items (function_call, function_call_output, etc.)
				// but allow items with no type that have a role (inline message format).
				if itemType != "" && itemType != "message" {
					return true
				}

				role := item.Get("role").String()
				if itemType == "" && role == "" {
					return true
				}

				// Handle both string content and array content (multimodal).
				content := item.Get("content")
				var text string
				if content.Type == gjson.String {
					text = content.String()
				} else {
					text = extractResponsesAPIContent(content)
				}
				if text == "" {
					return true
				}

				switch role {
				case "developer", "system":
					if systemPrompt == "" {
						systemPrompt = text
					}
				case "user":
					if firstUserMsg == "" {
						firstUserMsg = text
					}
				case "assistant":
					if firstAssistantMsg == "" {
						firstAssistantMsg = text
					}
				}

				if firstUserMsg != "" && firstAssistantMsg != "" {
					return false
				}
				return true
			})
		}
	}

	// Shared templates alone do not identify a conversation.
	if firstUserMsg == "" {
		return "", ""
	}

	return messageHashIDs(systemPrompt, firstUserMsg, firstAssistantMsg)
}

func messageHashIDs(systemPrompt, userMsg, assistantMsg string) (string, string) {
	// Fixed role slots and presence bits prevent text from forging a role
	// boundary. Hash each complete initial message once without concatenating
	// large strings, and reuse the first-turn digest for binding inheritance.
	var framed [1 + 3*sha256.Size]byte
	for role, text := range [...]string{systemPrompt, userMsg} {
		if text != "" {
			framed[0] |= 1 << role
			digest := messageTextDigest(text)
			copy(framed[1+role*sha256.Size:], digest[:])
		}
	}
	shortHash := fmt.Sprintf("msg:%x", sha256.Sum256(framed[:]))
	if assistantMsg == "" {
		return shortHash, ""
	}
	framed[0] |= 1 << 2
	digest := messageTextDigest(assistantMsg)
	copy(framed[1+2*sha256.Size:], digest[:])
	return fmt.Sprintf("msg:%x", sha256.Sum256(framed[:])), shortHash
}

func messageTextDigest(text string) (digest [sha256.Size]byte) {
	// Converting an entire long string to []byte for sha256.Sum256 allocates a
	// second copy. A bounded scratch buffer keeps that cost independent of size.
	hasher := sha256.New()
	var scratch [4096]byte
	for len(text) > 0 {
		n := copy(scratch[:], text)
		_, _ = hasher.Write(scratch[:n])
		text = text[n:]
	}
	hasher.Sum(digest[:0])
	return digest
}

// extractMessageContent extracts text content from a message content field.
// Handles both string content and array content (multimodal messages).
// For array content, extracts text from all text-type elements.
func extractMessageContent(content gjson.Result) string {
	// String content: "Hello world"
	if content.Type == gjson.String {
		return content.String()
	}

	// Array content: [{"type":"text","text":"Hello"},{"type":"image",...}]
	if content.IsArray() {
		var texts []string
		content.ForEach(func(_, part gjson.Result) bool {
			// Handle Claude format: {"type":"text","text":"content"}
			if part.Get("type").String() == "text" {
				if text := part.Get("text").String(); text != "" {
					texts = append(texts, text)
				}
			}
			// Handle OpenAI format: {"type":"text","text":"content"}
			// Same structure as Claude, already handled above
			return true
		})
		if len(texts) > 0 {
			return strings.Join(texts, " ")
		}
	}

	return ""
}

func extractResponsesAPIContent(content gjson.Result) string {
	if !content.IsArray() {
		return ""
	}
	var texts []string
	content.ForEach(func(_, part gjson.Result) bool {
		partType := part.Get("type").String()
		if partType == "input_text" || partType == "output_text" || partType == "text" {
			if text := part.Get("text").String(); text != "" {
				texts = append(texts, text)
			}
		}
		return true
	})
	if len(texts) > 0 {
		return strings.Join(texts, " ")
	}
	return ""
}

// extractSessionID is kept for backward compatibility.
// Deprecated: Use ExtractSessionID instead.
func extractSessionID(payload []byte) string {
	return ExtractSessionID(nil, payload, nil)
}
