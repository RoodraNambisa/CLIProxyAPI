package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"sync/atomic"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	// SignatureCacheTTL is how long signatures are valid
	SignatureCacheTTL = 3 * time.Hour

	// SignatureTextHashLen is the length of the hash key (16 hex chars = 64-bit key space)
	SignatureTextHashLen = 16

	// MinValidSignatureLen is the minimum length for a signature to be considered valid
	MinValidSignatureLen = 50
)

// hashText creates a stable, Unicode-safe key from text content
func hashText(text string) string {
	h := sha256.Sum256([]byte(text))
	return hex.EncodeToString(h[:])[:SignatureTextHashLen]
}

// CacheSignature records a value in the standalone translator scope.
func CacheSignature(modelName, text, signature string) {
	standalone.CacheSignature("", modelName, text, signature)
}

func (c *Conversations) CacheSignature(caller, modelName, text, signature string) {
	if text == "" || len(signature) < MinValidSignatureLen || int64(len(signature)) > c.signatures.budget {
		return
	}
	c.signatures.store(replayKey{cacheKeyPart(GetModelGroup(modelName)), caller + "\x00" + hashText(text)}, strings.Clone(signature), int64(len(signature)))
}

func GetCachedSignature(modelName, text string) string {
	return standalone.GetCachedSignature("", modelName, text)
}

func (c *Conversations) GetCachedSignature(caller, modelName, text string) string {
	group := GetModelGroup(modelName)
	if text != "" {
		if signature, ok := c.signatures.load(replayKey{cacheKeyPart(group), caller + "\x00" + hashText(text)}); ok {
			return signature
		}
	}
	if group == "gemini" {
		return "skip_thought_signature_validator"
	}
	return ""
}

// ClearSignatureCache affects only the compatibility cache.
func ClearSignatureCache(modelName string) {
	if modelName == "" {
		standalone.signatures.reset(false)
		return
	}
	standalone.signatures.clearGroup(cacheKeyPart(GetModelGroup(modelName)))
}

// HasValidSignature checks if a signature is valid (non-empty and long enough)
func HasValidSignature(modelName, signature string) bool {
	return (signature != "" && len(signature) >= MinValidSignatureLen) || (signature == "skip_thought_signature_validator" && GetModelGroup(modelName) == "gemini")
}

func GetModelGroup(modelName string) string {
	if strings.Contains(modelName, "gpt") {
		return "gpt"
	} else if strings.Contains(modelName, "claude") {
		return "claude"
	} else if strings.Contains(modelName, "gemini") {
		return "gemini"
	}
	return modelName
}

var signatureCacheEnabled atomic.Bool
var signatureBypassStrictMode atomic.Bool

func init() {
	signatureCacheEnabled.Store(true)
	signatureBypassStrictMode.Store(false)
}

// SetSignatureCacheEnabled switches Antigravity signature handling between cache mode and bypass mode.
func SetSignatureCacheEnabled(enabled bool) {
	previous := signatureCacheEnabled.Swap(enabled)
	if previous == enabled {
		return
	}
	if !enabled {
		log.Info("antigravity signature cache DISABLED - bypass mode active, cached signatures will not be used for request translation")
	}
}

// SignatureCacheEnabled returns whether signature cache validation is enabled.
func SignatureCacheEnabled() bool {
	return signatureCacheEnabled.Load()
}

// SetSignatureBypassStrictMode controls whether bypass mode uses strict protobuf-tree validation.
func SetSignatureBypassStrictMode(strict bool) {
	previous := signatureBypassStrictMode.Swap(strict)
	if previous == strict {
		return
	}
	if strict {
		log.Debug("antigravity bypass signature validation: strict mode (protobuf tree)")
	} else {
		log.Debug("antigravity bypass signature validation: basic mode (R/E + 0x12)")
	}
}

// SignatureBypassStrictMode returns whether bypass mode uses strict protobuf-tree validation.
func SignatureBypassStrictMode() bool {
	return signatureBypassStrictMode.Load()
}
