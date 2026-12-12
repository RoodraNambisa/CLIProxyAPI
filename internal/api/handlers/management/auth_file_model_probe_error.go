package management

import (
	"errors"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

// Error status describes a stream failure independently of the HTTP handshake.
type modelProbeErrorDetails struct {
	Code       string `json:"code,omitempty"`
	Type       string `json:"type,omitempty"`
	Message    string `json:"message"`
	StatusCode int    `json:"status_code,omitempty"`
	// A probe pins one credential and uses the single-attempt policy.
	WillRetry bool `json:"will_retry"`
}

func probeErrorDetails(err error) *modelProbeErrorDetails {
	result := &modelProbeErrorDetails{Message: err.Error(), WillRetry: false}
	var status core.StatusError
	if errors.As(err, &status) {
		result.StatusCode = status.StatusCode()
	}
	raws := [][]byte{[]byte(result.Message)}
	var body interface{ ResponseBody() []byte }
	if errors.As(err, &body) {
		raws = append(raws, body.ResponseBody())
	}
	for _, raw := range raws {
		if !gjson.ValidBytes(raw) {
			continue
		}
		// Prefer the reported status over a generic gateway fallback.
		if code := helps.CodexTerminalHTTPStatus(raw); code != 0 {
			result.StatusCode = code
		}
		root := gjson.ParseBytes(raw)
		node := root.Get("error")
		if !node.IsObject() {
			node = root.Get("response.error")
		}
		if !node.IsObject() {
			node = root
		}
		if value := node.Get("code"); value.Type == gjson.String || value.Type == gjson.Number {
			result.Code = value.String()
		}
		if value := node.Get("type"); value.Type == gjson.String && value.String() != "error" {
			result.Type = value.String()
		}
		for _, key := range []string{"message", "detail"} {
			if value := node.Get(key); value.Type == gjson.String && value.String() != "" {
				result.Message = value.String()
				break
			}
		}
	}
	return result
}
