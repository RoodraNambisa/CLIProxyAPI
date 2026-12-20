package helps

import (
	"encoding/json"
	"fmt"
)

// The field values borrow the original request for one projection. Parse
// only metadata and write the large input directly into the final buffer.
type codexIdentityEnvelope struct {
	metadata, bodyTurn, adminTurn, clientTurn map[string]json.RawMessage
}

func (e *codexIdentityEnvelope) decode(rawClientMetadata, fallbackMetadata []byte, adminMetadata, clientMetadata string) error {
	metadata, err := decodeCodexJSONObject(rawClientMetadata, "client_metadata", true)
	if err != nil {
		return err
	}
	if len(fallbackMetadata) > 0 {
		fallback, _ := decodeCodexJSONObject(fallbackMetadata, "original client_metadata", true)
		for key, value := range fallback {
			if _, exists := metadata[key]; !exists {
				metadata[key] = value
			}
		}
	}
	bodyTurn, err := decodeCodexTurnMetadata(metadata["x-codex-turn-metadata"], "client_metadata.x-codex-turn-metadata", true)
	if err != nil {
		return err
	}
	adminTurn, err := decodeCodexTurnMetadata([]byte(adminMetadata), "credential X-Codex-Turn-Metadata", false)
	if err != nil {
		return err
	}
	clientTurn, err := decodeCodexTurnMetadata([]byte(clientMetadata), "client X-Codex-Turn-Metadata", false)
	if err != nil {
		return err
	}
	e.metadata, e.bodyTurn = metadata, bodyTurn
	e.adminTurn, e.clientTurn = adminTurn, clientTurn
	return nil
}

func (e *codexIdentityEnvelope) mergedTurn() map[string]json.RawMessage {
	turn := cloneCodexRawMap(e.clientTurn)
	overlayCodexRawMap(turn, e.bodyTurn)
	overlayCodexRawMap(turn, e.adminTurn)
	return turn
}

func (e *codexIdentityEnvelope) installation(installationID string, turnMetadata map[string]json.RawMessage, admin, client CodexSessionIdentityHeaderSource, projection CodexSessionIdentityProjection) (CodexSessionIdentity, error) {
	metadata := e.metadata
	if installationID == "" && projection.ContextWindowScope == "" && projection.Transform == nil {
		return CodexSessionIdentity{}, fmt.Errorf("Codex installation identity is incomplete")
	}
	if installationID != "" {
		setCodexRawString(metadata, "x-codex-installation-id", installationID)
	}
	parentThreadID := projectCodexRelatedIdentities(metadata, turnMetadata, admin, client, CodexSessionIdentity{}, projection)
	thread := ""
	if projection.Transform != nil {
		thread = firstCodexIdentityValue(codexTurnString(turnMetadata, "thread_id"), codexTurnString(metadata, "thread_id"), client.ThreadID)
	}
	syncCodexProjectedAliases(metadata, turnMetadata, installationID, thread, "", projection)
	if installationID != "" && (len(turnMetadata) > 0 || len(metadata["x-codex-turn-metadata"]) > 0) {
		setCodexRawString(turnMetadata, "installation_id", installationID)
	}
	identity := CodexSessionIdentity{InstallationID: installationID, ParentThreadID: parentThreadID}
	if projection.Transform != nil {
		identity.SessionID = firstCodexIdentityValue(codexTurnString(turnMetadata, "session_id"), codexTurnString(metadata, "session_id"), client.SessionID)
		identity.ThreadID = thread
		identity.WindowID = firstCodexIdentityValue(codexTurnString(turnMetadata, "window_id"), codexTurnString(metadata, "x-codex-window-id"), client.WindowID)
	}
	return identity, nil
}

func (e *codexIdentityEnvelope) encode(fields []codexSessionIdentityRawField, identity CodexSessionIdentity, turnMetadata map[string]json.RawMessage, projection CodexSessionIdentityProjection) ([]byte, CodexSessionIdentity, string, error) {
	var turn string
	if len(turnMetadata) > 0 || len(e.metadata["x-codex-turn-metadata"]) > 0 {
		raw, err := json.Marshal(turnMetadata)
		if err != nil {
			return nil, CodexSessionIdentity{}, "", fmt.Errorf("encode Codex turn metadata: %w", err)
		}
		turn = string(raw)
		setCodexRawString(e.metadata, "x-codex-turn-metadata", turn)
	}
	metadataJSON, err := json.Marshal(e.metadata)
	if err != nil {
		return nil, CodexSessionIdentity{}, "", fmt.Errorf("encode Codex client_metadata: %w", err)
	}
	out := rebuildCodexSessionIdentityPayload(fields, metadataJSON, projection)
	return out, identity, turn, nil
}
