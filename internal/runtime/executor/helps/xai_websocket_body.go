package helps

import (
	"bytes"
	"errors"
	"strings"

	"github.com/tidwall/gjson"
)

// XAIWebsocketBody converts a validated Responses envelope in one scan.
// Never decode the conversation into generic values. The returned frame is
// independent of the caller and can be resent unchanged on a full retry.
func XAIWebsocketBody(body []byte) ([]byte, error) {
	body = bytes.TrimSpace(body)
	if len(body) < 2 || body[0] != '{' || body[len(body)-1] != '}' {
		return nil, errors.New("xai: expected a Responses object")
	}
	type field struct {
		key, value   []byte
		instructions bool
	}
	fields := make([]field, 0, 16)
	const prefix = `{"type":"response.create","store":true`
	size := len(prefix) + 1
	previous := false
	err := visitCodexTopLevelFields(body, func(key, value []byte) {
		name := key[1 : len(key)-1]
		if bytes.IndexByte(name, '\\') >= 0 {
			name = []byte(gjson.ParseBytes(key).String())
		}
		switch string(name) {
		case "type", "store", "stream", "stream_options", "background":
			return
		case "previous_response_id":
			previous = previous || strings.TrimSpace(gjson.ParseBytes(value).String()) != ""
		}
		fields = append(fields, field{key, value, string(name) == "instructions"})
		size += len(key) + len(value) + 2
	})
	if err != nil {
		return nil, errors.New("xai: invalid Responses object")
	}
	if previous {
		for _, f := range fields {
			if f.instructions {
				size -= len(f.key) + len(f.value) + 2
			}
		}
	}
	out := make([]byte, 0, size)
	out = append(out, prefix...)
	count := 2
	for _, f := range fields {
		if previous && f.instructions {
			continue
		}
		out = appendCodexRawJSONField(out, &count, f.key, f.value)
	}
	return append(out, '}'), nil
}
