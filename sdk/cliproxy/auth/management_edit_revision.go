package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
)

// ManagementEditRevision identifies the file credential an administrator
// selected. It is opaque, local to this manager and never persisted. A verified
// refresh or an unrelated cooldown can change the file without replacing its
// owner. A new registration, restored file or different account must not
// inherit an outstanding edit. Config-backed channels have their own revision.
func (a *Auth) ManagementEditRevision() string {
	if a == nil || a.requestRefreshFamilyID == "" || a.Attributes["config_id"] != "" {
		return ""
	}
	var storage [384]byte
	buf := storage[:0]
	add := func(v string) {
		buf = strconv.AppendInt(buf, int64(len(v)), 10)
		buf = append(buf, ':')
		buf = append(buf, v...)
	}
	add(a.requestRefreshFamilyID)
	add(a.ID)
	add(a.Provider)
	add(a.Attributes["credential_uid"])
	for _, k := range []string{"credential_uid", "email", "account_id", "accountId", "chatgpt_account_id", "user_id", "chatgpt_user_id", "sub"} {
		text, _ := a.Metadata[k].(string)
		add(strings.TrimSpace(text))
	}
	sum := sha256.Sum256(buf)
	return hex.EncodeToString(sum[:16])
}
