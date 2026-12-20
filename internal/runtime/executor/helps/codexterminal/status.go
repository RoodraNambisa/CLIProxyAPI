// Package codexterminal classifies transport errors shared by Responses and WebSocket controls.
package codexterminal

import (
	"unsafe"

	"github.com/tidwall/gjson"
)

// Result contains no references to the potentially large event.
type Result struct {
	HTTPStatus int
	HasError   bool
	Valid      bool
}

// OK checks the envelope only. The caller must still check the event kind
// and the response's completion status.
func (r Result) OK() bool { return r.Valid && !r.HasError && r.HTTPStatus == 0 }

var errorPaths = [...]string{"response.error", "body.error", "error"}

// ErrorNode returns an owned node, since failure handling can outlive payload.
func ErrorNode(payload []byte) gjson.Result {
	for _, path := range errorPaths {
		if node := gjson.GetBytes(payload, path); node.Type != gjson.Null {
			return node
		}
	}
	return gjson.Result{}
}

// Inspect reads explicit transport errors without inferring a status from
// model output, tool calls, or the message text.
func Inspect(payload []byte) Result {
	if !gjson.ValidBytes(payload) {
		return Result{}
	}
	// The read-only view and all JSON nodes are local to this call.
	root := gjson.Parse(unsafe.String(unsafe.SliceData(payload), len(payload)))
	result := Result{Valid: true}
	if !mayHaveFailure(root, true) {
		return result
	}
	for _, path := range errorPaths {
		if root.Get(path).Type != gjson.Null {
			result.HasError = true
			break
		}
	}
	// Preserve the original path precedence, including duplicate keys.
	for _, path := range []string{
		"status", "status_code", "response.status_code", "body.status", "body.status_code",
		"body.error.status_code", "body.error.status", "error.status_code", "error.status",
		"response.error.status_code", "response.error.status", "error.code", "response.error.code", "code",
	} {
		value := root.Get(path)
		if n := value.Int(); value.Type == gjson.Number && n >= 400 && n <= 599 && value.Float() == float64(n) {
			result.HTTPStatus = int(n)
			break
		}
	}
	return result
}

// A normal completion may contain megabytes of output. Walk only the
// top-level object and its two envelopes instead of scanning that output
// again for every possible status path. Resolve ambiguous cases above.
func mayHaveFailure(node gjson.Result, outer bool) bool {
	if !node.IsObject() {
		return false
	}
	var found bool
	node.ForEach(func(key, v gjson.Result) bool {
		switch key.Str {
		case "error":
			found = v.Type != gjson.Null
		case "status", "status_code", "code":
			found = v.Type == gjson.Number && v.Num >= 400 && v.Num <= 599
		case "response", "body":
			found = outer && mayHaveFailure(v, false)
		}
		return !found
	})
	return found
}
