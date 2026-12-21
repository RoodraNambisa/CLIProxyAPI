package management

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"sync"
)

// Cursors and file anchors belong to the issuing log reader, even if
// another embedded service uses the same directory.
type logCursorSigner struct {
	once sync.Once
	key  [32]byte
}

func (s *logCursorSigner) digest(scope string, data []byte) []byte {
	s.once.Do(func() { _, _ = rand.Read(s.key[:]) })
	mac := hmac.New(sha256.New, s.key[:])
	_, _ = mac.Write([]byte(scope))
	_, _ = mac.Write([]byte{0})
	_, _ = mac.Write(data)
	return mac.Sum(nil)[:16]
}

func (s *logCursorSigner) encode(scope string, position any) string {
	data, _ := json.Marshal(position)
	return base64.RawURLEncoding.EncodeToString(append(data, s.digest(scope, data)...))
}

func (s *logCursorSigner) decode(scope, raw string, out any) bool {
	if len(raw) > 1024 {
		return false
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(raw)
	if err != nil || len(data) <= 16 {
		return false
	}
	payload, tag := data[:len(data)-16], data[len(data)-16:]
	return hmac.Equal(tag, s.digest(scope, payload)) && json.Unmarshal(payload, out) == nil
}
