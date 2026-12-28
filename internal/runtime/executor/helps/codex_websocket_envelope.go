package helps

import "bytes"

// CodexWebsocketEnvelope borrows a validated response.create as read-only.
// Otherwise insert or replace just the top-level type. Do not decode input
// items or copy the original request again on write retry.
func CodexWebsocketEnvelope(body []byte) []byte {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return nil
	}
	const kind = `"response.create"`
	start, end := 0, 0
	err := visitCodexTopLevelFieldsOffsets(trimmed, func(key, value []byte, offset int) bool {
		if string(key) != `"type"` && !(bytes.IndexByte(key, '\\') >= 0 && codexJSONKeyEquals(key, "type")) {
			return true
		}
		start, end = offset, offset+len(value)
		return false
	})
	if err != nil {
		return nil
	}
	if start > 0 {
		if string(trimmed[start:end]) == kind {
			return body
		}
		wire := make([]byte, 0, len(trimmed)-(end-start)+len(kind))
		wire = append(wire, trimmed[:start]...)
		wire = append(wire, kind...)
		return append(wire, trimmed[end:]...)
	}
	const field = `"type":` + kind
	head := trimmed[:len(trimmed)-1]
	wire := make([]byte, 0, len(trimmed)+len(field)+1)
	wire = append(wire, head...)
	if len(bytes.TrimSpace(head[1:])) != 0 {
		wire = append(wire, ',')
	}
	wire = append(wire, field...)
	return append(wire, '}')
}
