package management

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"golang.org/x/crypto/bcrypt"
)

// One successful bcrypt comparison can cover a short burst of dashboard
// queries. Remote access, lockout and server identity are checked per request.
type managementKeyProof struct {
	tag     [sha256.Size]byte
	expires time.Time
}

const managementProofLifetime = 20 * time.Second

// The process-private key is used only for this comparison. The proof does
// not retain the configured hash, request headers or supplied password.
var managementProofKey = sync.OnceValue(func() []byte {
	key := make([]byte, sha256.Size)
	if _, err := io.ReadFull(rand.Reader, key); err != nil {
		return nil
	}
	return key
})

func managementProofTag(key []byte, hash, provided string) (tag [sha256.Size]byte) {
	mac := hmac.New(sha256.New, key)
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(hash)))
	mac.Write(length[:])
	mac.Write([]byte(hash))
	mac.Write([]byte(provided))
	mac.Sum(tag[:0])
	return tag
}

func (h *Handler) matchesManagementKey(cfg *config.Config, provided string) bool {
	if cfg == nil || cfg.RemoteManagement.SecretKey == "" || provided == "" {
		return false
	}
	hash := cfg.RemoteManagement.SecretKey
	key := managementProofKey()
	// Keep oversized inputs on the original checker, without retaining a proof.
	if key == nil || len(provided) > 72 || len(hash) > 128 {
		return bcrypt.CompareHashAndPassword([]byte(hash), []byte(provided)) == nil
	}
	// Bind the proof to the full hash from this request's immutable snapshot.
	// A changed hash invalidates a hit immediately, even during a hot reload.
	previous := h.access.proof.Load()
	tag := managementProofTag(key, hash, provided)
	if previous != nil && time.Now().Before(previous.expires) && hmac.Equal(previous.tag[:], tag[:]) {
		return true
	}
	if bcrypt.CompareHashAndPassword([]byte(hash), []byte(provided)) != nil {
		return false
	}
	// Never let a slow verifier replace a newer proof or extend a hit.
	if h.settings.published.Load() == cfg {
		h.access.proof.CompareAndSwap(previous, &managementKeyProof{tag: tag, expires: time.Now().Add(managementProofLifetime)})
	}
	return true
}
