package live

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (h *Handler) CreateProjectRealtimeSecret(c *gin.Context)    { h.createProjectSecret(c, false) }
func (h *Handler) CreateProjectTranslationSecret(c *gin.Context) { h.createProjectSecret(c, true) }

// These short-lived provider secrets are returned only on explicitly enabled
// paths. They are never added to the local OAuth client-secret store.
func (h *Handler) createProjectSecret(c *gin.Context, translation bool) {
	c.Header("Cache-Control", "no-store")
	p := h.projectRequest(c, projectSecrets)
	if p == nil {
		return
	}
	defer p.finish()
	data := p.readJSON(c)
	if data == nil {
		return
	}
	defer clear(data)
	fields := liveFields(data, "session", "expires_after")
	s, ok := selectProjectSession(fields["session"], translation)
	if c.Request.URL.RawQuery != "" || !ok || !validSecretExpiry(fields["expires_after"]) {
		p.fail(c, 400, "invalid_realtime_session", "Expected a supported Realtime session and expiration")
		return
	}
	l := p.acquire(c, auth.ProjectMediaRequest{Model: s.model})
	if l == nil {
		return
	}
	defer l.Close()
	if !s.permitted(h, p.ctx, l) {
		p.fail(c, 403, "project_not_allowed", "Session requires an additional model on the same project")
		return
	}
	secret, ok := p.issueProjectSecret(c, l, s, data)
	if !ok {
		return
	}
	if p.admission.commit() != nil || l.Context().Err() != nil {
		p.fail(c, 503, "project_unavailable", "Session is no longer available")
		return
	}
	c.JSON(http.StatusOK, secret)
}

func validSecretExpiry(raw json.RawMessage) bool {
	if raw == nil {
		return true
	}
	fields := liveFields(raw, "anchor", "seconds")
	if fields == nil || fields["anchor"] != nil && liveString(fields["anchor"]) != "created_at" {
		return false
	}
	if fields["seconds"] == nil {
		return true
	}
	var seconds int
	return json.Unmarshal(fields["seconds"], &seconds) == nil && seconds >= 10 && seconds <= 7200
}

type projectSecret struct {
	Value   string          `json:"value"`
	Expires int64           `json:"expires_at"`
	Session json.RawMessage `json:"session,omitempty"`
}

func (p *projectRequest) issueProjectSecret(c *gin.Context, l *auth.CodexLiveLease, s realtimeSelection, data []byte) (projectSecret, bool) {
	resp, done := p.send(c, l, projectHTTP{method: http.MethodPost, path: s.path() + "/client_secrets", contentType: "application/json", accept: "application/json", body: bytes.NewReader(data), timeout: projectStartupTimeout})
	if resp == nil {
		return projectSecret{}, false
	}
	defer done()
	raw, err := readLiveEnvelope(resp.Body)
	defer clear(raw)
	if err == nil {
		key := l.CloneAuth().Attributes["api_key"]
		if grant, ok := decodeProjectSecret(raw, key, time.Now().Unix()); ok {
			return grant, true
		}
	}
	p.fail(c, 502, "invalid_project_secret", "Provider returned an invalid temporary credential")
	return projectSecret{}, false
}

// Use only exact wire names. Decoding the whole object into a struct would
// also accept a differently cased field overwriting a validated value.
func decodeProjectSecret(raw []byte, key string, now int64) (projectSecret, bool) {
	fields := liveFields(raw)
	grant := projectSecret{Value: liveString(fields["value"]), Session: fields["session"]}
	if json.Unmarshal(fields["expires_at"], &grant.Expires) != nil || grant.Expires <= now || grant.Expires > now+7200+60 ||
		!strings.HasPrefix(grant.Value, "ek_") || len(grant.Value) < 4 || len(grant.Value) > 8192 ||
		strings.IndexFunc(grant.Value, func(r rune) bool { return r < 33 || r > 126 }) >= 0 ||
		projectKeyEcho(grant.Value, key) || grant.Session != nil && !safeGrantSession(grant.Session, key) {
		return projectSecret{}, false
	}
	return grant, true
}

func projectKeyEcho(value, key string) bool {
	return key != "" && (key == value || len(key) >= 8 && strings.Contains(value, key))
}

// A compatible provider may echo authorization metadata inside session.
// Check decoded strings, including escaped values, before returning the grant.
func safeGrantSession(raw []byte, key string) bool {
	if liveFields(raw) == nil {
		return false
	}
	if key == "" || !bytes.Contains(raw, []byte(key)) && bytes.IndexByte(raw, '\\') < 0 {
		return true
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	for dec.InputOffset() < int64(len(raw)) {
		token, err := dec.Token()
		if err != nil {
			return false
		}
		if value, ok := token.(string); ok && projectKeyEcho(value, key) {
			return false
		}
	}
	return true
}
