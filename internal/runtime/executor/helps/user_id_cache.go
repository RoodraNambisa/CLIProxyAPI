package helps

import "time"

const userIDTTL = time.Hour

func (s *ClientSessions) CachedUserID(apiKey string) string {
	if apiKey == "" {
		return generateFakeUserID()
	}
	key := historyKey("client", "", apiKey)
	ids := s.history().users
	if v, ok := ids.Get(key); ok && isValidUserID(v) {
		return v
	}
	candidate := generateFakeUserID()
	return ids.Update(key, func(v string, ok bool) (string, int64) {
		if !ok || !isValidUserID(v) {
			v = candidate
		}
		return v, int64(len(v))
	})
}
