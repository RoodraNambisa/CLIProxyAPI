// Package clienterror identifies request faults shared by auth and response writers.
package clienterror

import (
	"errors"
	"net/http"
	"strings"
	"time"
)

// HTTPStatusFromError reads the status through any transport wrappers.
func HTTPStatusFromError(err error) int {
	var sc interface{ StatusCode() int }
	if errors.As(err, &sc) {
		return sc.StatusCode()
	}
	return 0
}

// IsRequestFault recognizes method rejections and plain-text Cloudflare 1010 blocks.
func IsRequestFault(status int, err error) bool {
	if status <= 0 {
		status = HTTPStatusFromError(err)
	}
	return status == http.StatusMethodNotAllowed || (status == http.StatusForbidden && IsCloudflareSignatureBlock(status, err))
}

// IsCloudflareSignatureBlock uses the outer response before any nested summary.
func IsCloudflareSignatureBlock(status int, err error) bool {
	if err == nil {
		return false
	}
	if status <= 0 {
		status = HTTPStatusFromError(err)
	}
	if status != http.StatusForbidden {
		return false
	}
	type signatureBlock interface{ IsCloudflareSignatureBlock() bool }
	var body interface{ ResponseBody() []byte }
	if errors.As(err, &body) {
		// A provider can classify its own response before redacting the body.
		if block, ok := body.(signatureBlock); ok {
			return block.IsCloudflareSignatureBlock()
		}
		if raw := body.ResponseBody(); len(raw) > 0 {
			return IsCloudflareSignatureBlockText(string(raw))
		}
	}
	var block signatureBlock
	if errors.As(err, &block) {
		return block.IsCloudflareSignatureBlock()
	}
	return IsCloudflareSignatureBlockText(err.Error())
}

// IsCloudflareSignatureBlockText accepts only the complete plain-text rejection,
// optionally prefixed by the Responses stream termination diagnostic.
func IsCloudflareSignatureBlockText(text string) bool {
	text = strings.TrimSpace(text)
	const prefix = "responses stream terminated after "
	if len(text) > len(prefix) && strings.EqualFold(text[:len(prefix)], prefix) {
		duration, detail, ok := strings.Cut(text[len(prefix):], ":")
		if !ok {
			return false
		}
		if _, err := time.ParseDuration(duration); err != nil {
			return false
		}
		text = strings.TrimSpace(detail)
	}
	return strings.EqualFold(text, "error code: 1010")
}
