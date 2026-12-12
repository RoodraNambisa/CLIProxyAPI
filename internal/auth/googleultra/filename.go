package googleultra

import (
	"crypto/sha256"
	"fmt"
	"strings"
)

// SubjectCredentialFileName returns a safe filename derived solely from the stable Google subject.
func SubjectCredentialFileName(accountID string) string {
	sub := strings.TrimSpace(accountID)
	if sub == "" {
		return ProviderID + "-account.json"
	}
	if safe := sanitizeFilenameSegment(sub); safe != "" {
		return ProviderID + "-" + safe + ".json"
	}
	sum := sha256.Sum256([]byte(sub))
	return fmt.Sprintf("%s-%x.json", ProviderID, sum[:8])
}

func sanitizeFilenameSegment(raw string) string {
	if len(raw) == 0 || len(raw) > 128 {
		return ""
	}
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		switch {
		case r >= 'a' && r <= 'z':
			b.WriteRune(r)
		case r >= 'A' && r <= 'Z':
			b.WriteRune(r)
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '-' || r == '_':
			b.WriteRune(r)
		default:
			return ""
		}
	}
	return b.String()
}
