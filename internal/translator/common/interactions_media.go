package common

import (
	"path/filepath"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	"github.com/tidwall/gjson"
)

// InteractionsMediaString rejects object and numeric values in media fields.
func InteractionsMediaString(part gjson.Result, keys ...string) string {
	for _, key := range keys {
		if value := part.Get(key); value.Type == gjson.String {
			if s := strings.TrimSpace(value.String()); s != "" {
				return s
			}
		}
	}
	return ""
}

// InteractionsInlineMedia splits a base64 data URL or uses the file's MIME
// type for a raw inline payload. External URIs are never fetched.
func InteractionsInlineMedia(value, filename, mime string) (string, string, bool) {
	if len(value) >= 5 && strings.EqualFold(value[:5], "data:") {
		header, payload, ok := strings.Cut(value[5:], ",")
		if !ok || strings.TrimSpace(payload) == "" {
			return "", "", false
		}
		fields := strings.Split(header, ";")
		mime = strings.TrimSpace(fields[0])
		for _, field := range fields[1:] {
			if strings.EqualFold(strings.TrimSpace(field), "base64") && mime != "" {
				return mime, strings.TrimSpace(payload), true
			}
		}
		return "", "", false
	}
	if mime == "" {
		mime = misc.MimeTypes[strings.ToLower(strings.TrimPrefix(filepath.Ext(filename), "."))]
	}
	return mime, value, value != "" && mime != ""
}
