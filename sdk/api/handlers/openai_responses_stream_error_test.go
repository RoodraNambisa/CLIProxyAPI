package handlers

import (
	"encoding/json"
	"net/http"
	"testing"
)

func TestBuildOpenAIResponsesStreamErrorChunk(t *testing.T) {
	chunk := BuildOpenAIResponsesStreamErrorChunk(http.StatusInternalServerError, "unexpected EOF", 0)
	var payload map[string]any
	if err := json.Unmarshal(chunk, &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if payload["type"] != "error" {
		t.Fatalf("type = %v, want %q", payload["type"], "error")
	}
	if payload["code"] != "internal_server_error" {
		t.Fatalf("code = %v, want %q", payload["code"], "internal_server_error")
	}
	if payload["message"] != "unexpected EOF" {
		t.Fatalf("message = %v, want %q", payload["message"], "unexpected EOF")
	}
	if payload["sequence_number"] != float64(0) {
		t.Fatalf("sequence_number = %v, want %v", payload["sequence_number"], 0)
	}
}

func TestBuildOpenAIResponsesStreamErrorChunkExtractsHTTPErrorBody(t *testing.T) {
	chunk := BuildOpenAIResponsesStreamErrorChunk(
		http.StatusInternalServerError,
		`{"error":{"message":"oops","type":"server_error","code":"internal_server_error"}}`,
		0,
	)
	var payload map[string]any
	if err := json.Unmarshal(chunk, &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if payload["type"] != "error" {
		t.Fatalf("type = %v, want %q", payload["type"], "error")
	}
	if payload["code"] != "internal_server_error" {
		t.Fatalf("code = %v, want %q", payload["code"], "internal_server_error")
	}
	if payload["message"] != "oops" {
		t.Fatalf("message = %v, want %q", payload["message"], "oops")
	}
}

func TestResponsesCloudflareSignatureBlock(t *testing.T) {
	for _, tc := range []struct {
		status     int
		text, code string
	}{
		{403, "error code: 1010", "unauthorized_client"},
		{403, "responses stream terminated after 2ms: Error Code: 1010", "unauthorized_client"},
		{403, "error code: 10100", "permission_denied"},
		{403, `{"error":{"message":"error code: 1010"}}`, "permission_denied"},
		{502, "error code: 1010", "internal_server_error"},
	} {
		chunk := BuildOpenAIResponsesStreamErrorChunk(tc.status, tc.text, 13)
		var got openAIResponsesStreamErrorChunk
		if err := json.Unmarshal(chunk, &got); err != nil || got.Code != tc.code || got.Type != "error" || got.SequenceNumber != 13 {
			t.Errorf("status %d: chunk = %s, want %s", tc.status, chunk, tc.code)
		}
	}
}
