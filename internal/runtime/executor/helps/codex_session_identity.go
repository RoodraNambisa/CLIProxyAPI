package helps

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// CodexSessionIdentity is the canonical session identity projected into a
// Codex request body and transport headers.
type CodexSessionIdentity struct {
	InstallationID string
	SessionID      string
	ThreadID       string
	TurnID         string
	WindowID       string
	RequestKind    string
	ParentThreadID string
}

// CodexSessionIdentityHeaderSource contains identity values supplied through
// one header priority tier.
type CodexSessionIdentityHeaderSource struct {
	InstallationID string
	SessionID      string
	ThreadID       string
	WindowID       string
	TurnMetadata   string
	ParentThreadID string
}

// CodexSessionIdentityProjection controls forced per-credential identity while
// preserving the existing fill-missing behavior for ordinary session spoofing.
type CodexSessionIdentityProjection struct {
	FallbackMetadata          []byte
	Transform                 *CodexIdentityTransform
	ProtectedPromptCacheKey   string
	InstallationID            string
	ForcedIdentity            CodexSessionIdentity
	ProjectSession            bool
	ConvergeRequestID         bool
	CredentialRequestID       string
	PromptCacheKeyAlias       string
	PromptCacheKeyReplacement string
	ContextWindowScope        string
	KnownReplacements         []CodexResponseIdentityReplacement
	ContextReplacements       *[]CodexResponseIdentityReplacement
}

type codexSessionIdentityRawField struct {
	key   []byte
	value []byte
}

// ProjectCodexSessionIdentity merges identity sources into client_metadata and
// returns the same canonical turn metadata for the transport header.
func ProjectCodexSessionIdentity(
	payload []byte,
	admin CodexSessionIdentityHeaderSource,
	confused CodexSessionIdentityHeaderSource,
	client CodexSessionIdentityHeaderSource,
	defaults CodexSessionIdentity,
) ([]byte, CodexSessionIdentity, string, error) {
	return ProjectCodexSessionIdentityWithProjection(
		payload, admin, confused, client, defaults,
		CodexSessionIdentityProjection{ProjectSession: true},
	)
}

// ProjectCodexSessionIdentityWithProjection applies optional per-credential
// convergence in the same top-level JSON rebuild used by session spoofing.
func ProjectCodexSessionIdentityWithProjection(
	payload []byte,
	admin CodexSessionIdentityHeaderSource,
	confused CodexSessionIdentityHeaderSource,
	client CodexSessionIdentityHeaderSource,
	defaults CodexSessionIdentity,
	projection CodexSessionIdentityProjection,
) ([]byte, CodexSessionIdentity, string, error) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return nil, CodexSessionIdentity{}, "", fmt.Errorf("Codex request payload must be a JSON object")
	}

	var rawClientMetadata []byte
	rawFields := make([]codexSessionIdentityRawField, 0, 12)
	err := visitCodexTopLevelFields(trimmed, func(rawKey, rawValue []byte) {
		if codexJSONKeyEquals(rawKey, "client_metadata") {
			rawClientMetadata = rawValue
		}
		rawFields = append(rawFields, codexSessionIdentityRawField{key: rawKey, value: rawValue})
	})
	if err != nil {
		return nil, CodexSessionIdentity{}, "", err
	}

	metadata, err := decodeCodexJSONObject(rawClientMetadata, "client_metadata", true)
	if err != nil {
		return nil, CodexSessionIdentity{}, "", err
	}
	if len(projection.FallbackMetadata) > 0 {
		fallback, _ := decodeCodexJSONObject(projection.FallbackMetadata, "original client_metadata", true)
		for key, value := range fallback {
			if _, exists := metadata[key]; !exists {
				metadata[key] = value
			}
		}
	}
	bodyTurn, err := decodeCodexTurnMetadata(metadata["x-codex-turn-metadata"], "client_metadata.x-codex-turn-metadata", true)
	if err != nil {
		return nil, CodexSessionIdentity{}, "", err
	}
	adminTurn, err := decodeCodexTurnMetadata([]byte(admin.TurnMetadata), "credential X-Codex-Turn-Metadata", false)
	if err != nil {
		return nil, CodexSessionIdentity{}, "", err
	}
	clientTurn, err := decodeCodexTurnMetadata([]byte(client.TurnMetadata), "client X-Codex-Turn-Metadata", false)
	if err != nil {
		return nil, CodexSessionIdentity{}, "", err
	}

	if t := projection.Transform; t != nil {
		t.object(metadata)
		t.object(bodyTurn)
		t.object(adminTurn)
		t.object(clientTurn)
		admin = t.source(admin)
		client = t.source(client)
		defaults.InstallationID = t.Map("installation_id", defaults.InstallationID)
		defaults.SessionID = t.Map("session_id", defaults.SessionID)
		defaults.ThreadID = t.Map("thread_id", defaults.ThreadID)
		defaults.TurnID = t.Map("turn_id", defaults.TurnID)
		defaults.WindowID = t.Map("window_id", defaults.WindowID)
	}
	installationID := firstCodexIdentityValue(
		admin.InstallationID, codexTurnString(adminTurn, "installation_id"),
		projection.InstallationID,
		confused.InstallationID,
		codexTurnString(bodyTurn, "installation_id"), codexRawJSONString(metadata["x-codex-installation-id"]),
		client.InstallationID, codexTurnString(clientTurn, "installation_id"),
		defaults.InstallationID,
	)
	if projection.Transform != nil {
		projection.Transform.Converge("installation_id", firstCodexIdentityValue(codexTurnString(bodyTurn, "installation_id"), codexRawJSONString(metadata["x-codex-installation-id"]), client.InstallationID), installationID)
		projection.Transform.object(metadata)
		projection.Transform.object(bodyTurn)
	}
	if !projection.ProjectSession {
		if installationID == "" && projection.ContextWindowScope == "" && projection.Transform == nil {
			return nil, CodexSessionIdentity{}, "", fmt.Errorf("Codex installation identity is incomplete")
		}
		if installationID != "" {
			setCodexRawString(metadata, "x-codex-installation-id", installationID)
		}
		turnMetadata := cloneCodexRawMap(clientTurn)
		overlayCodexRawMap(turnMetadata, bodyTurn)
		overlayCodexRawMap(turnMetadata, adminTurn)
		parentThreadID := projectCodexRelatedIdentities(metadata, turnMetadata, admin, client, CodexSessionIdentity{}, projection)
		thread := ""
		if projection.Transform != nil {
			thread = firstCodexIdentityValue(codexTurnString(turnMetadata, "thread_id"), codexTurnString(metadata, "thread_id"), client.ThreadID)
		}
		syncCodexProjectedAliases(metadata, turnMetadata, installationID, thread, "", projection)
		turnMetadataJSON := []byte(nil)
		if len(turnMetadata) > 0 || len(metadata["x-codex-turn-metadata"]) > 0 {
			if installationID != "" {
				setCodexRawString(turnMetadata, "installation_id", installationID)
			}
			turnMetadataJSON, err = json.Marshal(turnMetadata)
			if err != nil {
				return nil, CodexSessionIdentity{}, "", fmt.Errorf("encode Codex turn metadata: %w", err)
			}
			setCodexRawString(metadata, "x-codex-turn-metadata", string(turnMetadataJSON))
		}
		metadataJSON, err := json.Marshal(metadata)
		if err != nil {
			return nil, CodexSessionIdentity{}, "", fmt.Errorf("encode Codex client_metadata: %w", err)
		}
		out := rebuildCodexSessionIdentityPayload(trimmed, rawFields, metadataJSON, projection)
		if projection.Transform == nil {
			return out, CodexSessionIdentity{InstallationID: installationID, ParentThreadID: parentThreadID}, string(turnMetadataJSON), nil
		}
		return out, CodexSessionIdentity{InstallationID: installationID, ParentThreadID: parentThreadID, SessionID: firstCodexIdentityValue(codexTurnString(turnMetadata, "session_id"), codexTurnString(metadata, "session_id"), client.SessionID), ThreadID: thread, WindowID: firstCodexIdentityValue(codexTurnString(turnMetadata, "window_id"), codexTurnString(metadata, "x-codex-window-id"), client.WindowID)}, string(turnMetadataJSON), nil
	}

	bodySessionID := codexRawJSONString(metadata["session_id"])
	bodyThreadID := codexRawJSONString(metadata["thread_id"])
	bodyTurnID := codexRawJSONString(metadata["turn_id"])
	bodyWindowID := codexRawJSONString(metadata["x-codex-window-id"])

	sessionID := firstCodexIdentityValue(
		admin.SessionID, codexTurnString(adminTurn, "session_id"),
		projection.ForcedIdentity.SessionID,
		confused.SessionID,
		codexTurnString(bodyTurn, "session_id"), bodySessionID,
		client.SessionID, codexTurnString(clientTurn, "session_id"),
	)
	threadID := firstCodexIdentityValue(
		admin.ThreadID, codexTurnString(adminTurn, "thread_id"),
		projection.ForcedIdentity.ThreadID,
		confused.ThreadID,
		codexTurnString(bodyTurn, "thread_id"), bodyThreadID,
		client.ThreadID, codexTurnString(clientTurn, "thread_id"),
	)
	usingDefaultIdentity := sessionID == "" && threadID == ""
	if usingDefaultIdentity {
		sessionID = firstCodexIdentityValue(defaults.SessionID)
		threadID = firstCodexIdentityValue(defaults.ThreadID)
	}
	if threadID == "" {
		threadID = sessionID
	}
	if sessionID == "" {
		sessionID = threadID
	}
	windowID := firstCodexIdentityValue(
		admin.WindowID, codexTurnString(adminTurn, "window_id"),
		projection.ForcedIdentity.WindowID,
		confused.WindowID,
		codexTurnString(bodyTurn, "window_id"), bodyWindowID,
		client.WindowID, codexTurnString(clientTurn, "window_id"),
	)
	if windowID == "" && usingDefaultIdentity {
		windowID = firstCodexIdentityValue(defaults.WindowID)
	}
	if windowID == "" && threadID != "" {
		windowID = threadID + ":0"
	}

	identity := CodexSessionIdentity{
		SessionID: sessionID,
		ThreadID:  threadID,
		TurnID: firstCodexIdentityValue(
			codexTurnString(adminTurn, "turn_id"),
			projection.ForcedIdentity.TurnID,
			codexTurnString(bodyTurn, "turn_id"), bodyTurnID,
			codexTurnString(clientTurn, "turn_id"), defaults.TurnID,
		),
		WindowID: windowID,
		RequestKind: firstCodexIdentityValue(
			codexTurnString(adminTurn, "request_kind"), codexTurnString(bodyTurn, "request_kind"),
			codexTurnString(clientTurn, "request_kind"), defaults.RequestKind,
		),
	}
	if identity.RequestKind == "" {
		identity.RequestKind = "turn"
	}
	if identity.SessionID == "" || identity.ThreadID == "" || identity.TurnID == "" || identity.WindowID == "" {
		return nil, CodexSessionIdentity{}, "", fmt.Errorf("Codex session identity defaults are incomplete")
	}
	if projection.PromptCacheKeyAlias != "" {
		projection.PromptCacheKeyReplacement = identity.SessionID
	}

	turnMetadata := cloneCodexRawMap(clientTurn)
	overlayCodexRawMap(turnMetadata, bodyTurn)
	overlayCodexRawMap(turnMetadata, adminTurn)
	if t := projection.Transform; t != nil {
		t.Converge("session_id", firstCodexIdentityValue(codexTurnString(bodyTurn, "session_id"), bodySessionID, client.SessionID, defaults.SessionID), identity.SessionID)
		t.Converge("thread_id", firstCodexIdentityValue(codexTurnString(bodyTurn, "thread_id"), bodyThreadID, client.ThreadID, defaults.ThreadID), identity.ThreadID)
		t.Converge("turn_id", firstCodexIdentityValue(codexTurnString(bodyTurn, "turn_id"), bodyTurnID, codexTurnString(clientTurn, "turn_id"), defaults.TurnID), identity.TurnID)
		t.Converge("window_id", firstCodexIdentityValue(codexTurnString(bodyTurn, "window_id"), bodyWindowID, client.WindowID, defaults.WindowID), identity.WindowID)
		t.object(metadata)
		t.object(turnMetadata)
	}
	identity.ParentThreadID = projectCodexRelatedIdentities(metadata, turnMetadata, admin, client, identity, projection)
	syncCodexProjectedAliases(metadata, turnMetadata, installationID, identity.ThreadID, identity.WindowID, projection)
	setCodexRawString(turnMetadata, "session_id", identity.SessionID)
	setCodexRawString(turnMetadata, "thread_id", identity.ThreadID)
	setCodexRawString(turnMetadata, "turn_id", identity.TurnID)
	setCodexRawString(turnMetadata, "window_id", identity.WindowID)
	setCodexRawString(turnMetadata, "request_kind", identity.RequestKind)
	if shouldRewriteCodexPromptCacheAlias(codexTurnString(turnMetadata, "prompt_cache_key"), projection) {
		setCodexRawString(turnMetadata, "prompt_cache_key", projection.PromptCacheKeyReplacement)
	}
	if projection.InstallationID != "" || (projection.Transform != nil && installationID != "") {
		identity.InstallationID = installationID
		setCodexRawString(turnMetadata, "installation_id", installationID)
	}
	turnMetadataJSON, err := json.Marshal(turnMetadata)
	if err != nil {
		return nil, CodexSessionIdentity{}, "", fmt.Errorf("encode Codex turn metadata: %w", err)
	}

	setCodexRawString(metadata, "session_id", identity.SessionID)
	setCodexRawString(metadata, "thread_id", identity.ThreadID)
	setCodexRawString(metadata, "turn_id", identity.TurnID)
	setCodexRawString(metadata, "x-codex-window-id", identity.WindowID)
	setCodexRawString(metadata, "x-codex-turn-metadata", string(turnMetadataJSON))
	if projection.InstallationID != "" || (projection.Transform != nil && installationID != "") {
		setCodexRawString(metadata, "x-codex-installation-id", installationID)
	}
	metadataJSON, err := json.Marshal(metadata)
	if err != nil {
		return nil, CodexSessionIdentity{}, "", fmt.Errorf("encode Codex client_metadata: %w", err)
	}
	out := rebuildCodexSessionIdentityPayload(trimmed, rawFields, metadataJSON, projection)
	return out, identity, string(turnMetadataJSON), nil
}

func rebuildCodexSessionIdentityPayload(
	payload []byte,
	rawFields []codexSessionIdentityRawField,
	metadataJSON []byte,
	projection CodexSessionIdentityProjection,
) []byte {
	out := make([]byte, 0, len(payload)+512)
	out = append(out, '{')
	fields := 0
	for _, field := range rawFields {
		if codexJSONKeyEquals(field.key, "client_metadata") {
			continue
		}
		value := field.value
		if projection.Transform != nil {
			key, _ := strconv.Unquote(string(field.key))
			if CodexIdentityRole(key) != "" {
				old := codexRawJSONString(value)
				if key == "prompt_cache_key" {
					old = exactCodexIdentityString(value)
				}
				if next := projection.Transform.Map(key, old); next != old {
					value = []byte(strconv.Quote(next))
				}
			}
		}
		if codexJSONKeyEquals(field.key, "prompt_cache_key") &&
			shouldRewriteCodexPromptCacheAlias(codexRawJSONString(value), projection) {
			value = []byte(strconv.Quote(projection.PromptCacheKeyReplacement))
		}
		out = appendCodexRawJSONField(out, &fields, field.key, value)
	}
	out = appendCodexNamedJSONField(out, &fields, "client_metadata", string(metadataJSON))
	out = append(out, '}')
	return out
}

func shouldRewriteCodexPromptCacheAlias(value string, projection CodexSessionIdentityProjection) bool {
	return projection.ProtectedPromptCacheKey == "" && projection.PromptCacheKeyAlias != "" &&
		projection.PromptCacheKeyReplacement != "" &&
		value == projection.PromptCacheKeyAlias
}

func decodeCodexJSONObject(raw []byte, field string, missingAllowed bool) (map[string]json.RawMessage, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 && missingAllowed {
		return make(map[string]json.RawMessage), nil
	}
	if len(raw) < 2 || raw[0] != '{' || raw[len(raw)-1] != '}' {
		return nil, fmt.Errorf("%s must be a JSON object", field)
	}
	decoded := make(map[string]json.RawMessage)
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return nil, fmt.Errorf("%s must be a valid JSON object: %w", field, err)
	}
	return decoded, nil
}

func decodeCodexTurnMetadata(raw []byte, field string, encoded bool) (map[string]json.RawMessage, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return make(map[string]json.RawMessage), nil
	}
	if encoded {
		if raw[0] == '"' {
			var value string
			if err := json.Unmarshal(raw, &value); err != nil {
				return nil, fmt.Errorf("%s must contain a valid JSON object: %w", field, err)
			}
			raw = []byte(strings.TrimSpace(value))
		}
	} else {
		raw = []byte(strings.TrimSpace(string(raw)))
	}
	return decodeCodexJSONObject(raw, field, false)
}

func codexJSONKeyEquals(rawKey []byte, expected string) bool {
	if bytes.Equal(rawKey, []byte(strconv.Quote(expected))) {
		return true
	}
	if !bytes.Contains(rawKey, []byte{'\\'}) {
		return false
	}
	key, err := strconv.Unquote(string(rawKey))
	return err == nil && key == expected
}

func codexRawJSONString(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return ""
	}
	return strings.TrimSpace(value)
}

func codexTurnString(metadata map[string]json.RawMessage, key string) string {
	return codexRawJSONString(metadata[key])
}

func firstCodexIdentityValue(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}

func cloneCodexRawMap(source map[string]json.RawMessage) map[string]json.RawMessage {
	cloned := make(map[string]json.RawMessage, len(source)+5)
	overlayCodexRawMap(cloned, source)
	return cloned
}

func overlayCodexRawMap(target, source map[string]json.RawMessage) {
	for key, value := range source {
		target[key] = bytes.Clone(value)
	}
}

func setCodexRawString(target map[string]json.RawMessage, key, value string) {
	target[key] = json.RawMessage(strconv.Quote(value))
}
