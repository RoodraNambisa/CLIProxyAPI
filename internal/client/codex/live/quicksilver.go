package live

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"

	"github.com/gorilla/websocket"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// The legacy Codex intent selects a Realtime WebSocket. The public
// Realtime endpoint accepts neither that intent nor the legacy session
// discriminator. Only adapt this explicitly selected client protocol.
// A WebRTC attach never passes through this adapter.
type quicksilverInput struct {
	frame *bufio.Reader
}

func (q *quicksilverInput) adapt(kind int, src io.Reader) (io.Reader, error) {
	if kind != websocket.TextMessage {
		return src, nil
	}
	if q.frame == nil {
		q.frame = bufio.NewReaderSize(src, 256)
	} else {
		q.frame.Reset(src)
	}
	// Skip buffering audio, tool outputs, and other ordinary events.
	prefix, _ := q.frame.Peek(64)
	if key := gjson.GetBytes(prefix, "type"); key.Str != "" && key.Str != "session.update" && len(key.Raw) > 1 && key.Raw[len(key.Raw)-1] == '"' {
		return q.frame, nil
	}
	data, err := io.ReadAll(io.LimitReader(q.frame, MaxLiveEnvelope+1))
	if err != nil {
		return nil, err
	}
	if len(data) > MaxLiveEnvelope {
		// Never truncate a payload when its event type appears late.
		return io.MultiReader(bytes.NewReader(data), q.frame), nil
	}
	return bytes.NewReader(quicksilverUpdate(data)), nil
}

func quicksilverUpdate(data []byte) []byte {
	if gjson.GetBytes(data, "type").Str != "session.update" || !json.Valid(data) {
		return data
	}
	session := liveFields(liveFields(data)["session"])
	if liveString(session["type"]) != quicksilverIntent {
		return data
	}
	converted, err := sjson.SetBytes(data, "session.type", "realtime")
	if err != nil {
		return data
	}
	// Cove is the legacy client's fixed voice. Omitting it selects the
	// provider's default without overriding any supported explicit choice.
	if gjson.GetBytes(data, "session.audio.output.voice").Str == "cove" {
		if converted, err = sjson.DeleteBytes(converted, "session.audio.output.voice"); err != nil {
			return data
		}
	}
	return converted
}
