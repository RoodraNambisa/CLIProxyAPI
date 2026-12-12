package config

import (
	"bytes"
	"encoding/base64"
	"strings"
)

// NormalizeRequestBodyRelease clamps request body release settings.
func NormalizeRequestBodyRelease(in RequestBodyReleaseConfig) RequestBodyReleaseConfig {
	out := in
	if out.AfterSeconds < 0 {
		out.AfterSeconds = 0
	}
	if out.MinBodyBytes < 0 {
		out.MinBodyBytes = 0
	}
	return out
}

// NormalizeRequestBodyAudit canonicalizes request body audit settings and compiles byte keywords.
func (cfg *Config) NormalizeRequestBodyAudit() {
	if cfg == nil {
		return
	}
	cfg.RequestBodyAudit = NormalizeRequestBodyAudit(cfg.RequestBodyAudit)
}

// NormalizeRequestBodyAudit canonicalizes request body audit settings and compiles byte keywords.
func NormalizeRequestBodyAudit(in RequestBodyAuditConfig) RequestBodyAuditConfig {
	out := in
	out.Keywords = normalizeRequestBodyAuditKeywords(in.Keywords)
	out.KeywordsBase64 = normalizeRequestBodyAuditBase64Keywords(in.KeywordsBase64)
	if out.MaxBodyBytes < 0 {
		out.MaxBodyBytes = 0
	}
	out.Error = NormalizeRequestBodyAuditError(out.Error)
	out.compiledKeywords = compileRequestBodyAuditKeywords(out.Keywords, out.KeywordsBase64, out.CaseSensitive)
	return out
}

// NormalizeRequestBodyAuditError fills safe defaults for a request body audit error response.
func NormalizeRequestBodyAuditError(in RequestBodyAuditErrorConfig) RequestBodyAuditErrorConfig {
	out := in
	if out.StatusCode < 100 || out.StatusCode > 599 {
		out.StatusCode = DefaultRequestBodyAuditStatusCode
	}
	out.Message = strings.TrimSpace(out.Message)
	if out.Message == "" {
		out.Message = DefaultRequestBodyAuditMessage
	}
	out.Type = strings.TrimSpace(out.Type)
	if out.Type == "" {
		out.Type = DefaultRequestBodyAuditType
	}
	out.Code = strings.TrimSpace(out.Code)
	if out.Code == "" {
		out.Code = DefaultRequestBodyAuditCode
	}
	return out
}

// CompiledRequestBodyAuditKeywords returns byte keywords ready for request-body scanning.
func CompiledRequestBodyAuditKeywords(cfg RequestBodyAuditConfig) [][]byte {
	if len(cfg.compiledKeywords) > 0 {
		return cloneByteSlices(cfg.compiledKeywords)
	}
	normalized := NormalizeRequestBodyAudit(cfg)
	return cloneByteSlices(normalized.compiledKeywords)
}

func normalizeRequestBodyAuditKeywords(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, raw := range values {
		value := strings.TrimSpace(raw)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

func normalizeRequestBodyAuditBase64Keywords(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, raw := range values {
		value := strings.TrimSpace(raw)
		if value == "" {
			continue
		}
		if _, err := base64.StdEncoding.DecodeString(value); err != nil {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

func compileRequestBodyAuditKeywords(keywords []string, base64Keywords []string, caseSensitive bool) [][]byte {
	total := len(keywords) + len(base64Keywords)
	if total == 0 {
		return nil
	}
	out := make([][]byte, 0, total)
	for _, keyword := range keywords {
		data := []byte(keyword)
		if !caseSensitive {
			data = bytes.ToLower(data)
		}
		if len(data) > 0 {
			out = append(out, data)
		}
	}
	for _, encoded := range base64Keywords {
		data, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil || len(data) == 0 {
			continue
		}
		if !caseSensitive {
			data = bytes.ToLower(data)
		}
		out = append(out, data)
	}
	return out
}

func cloneByteSlices(values [][]byte) [][]byte {
	if len(values) == 0 {
		return nil
	}
	out := make([][]byte, 0, len(values))
	for _, value := range values {
		if len(value) == 0 {
			continue
		}
		out = append(out, bytes.Clone(value))
	}
	return out
}
